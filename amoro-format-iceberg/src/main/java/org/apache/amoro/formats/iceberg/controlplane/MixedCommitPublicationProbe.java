/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.amoro.formats.iceberg.controlplane;

import org.apache.amoro.AmoroTable;
import org.apache.amoro.controlplane.spi.CommitPublicationProbe;
import org.apache.amoro.controlplane.spi.CommitReceipt;
import org.apache.amoro.controlplane.spi.TableVersionStamp;
import org.apache.amoro.exception.OptimizingCommitException;
import org.apache.amoro.formats.iceberg.spi.MixedHiveExtensionLoader;
import org.apache.amoro.table.KeyedTable;
import org.apache.amoro.table.MixedTable;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.Table;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

/**
 * {@link CommitPublicationProbe} for Mixed-Iceberg and Mixed-Hive tables.
 *
 * <p>Refreshes and inspects {@code baseTable()} (and {@code changeTable()} when keyed) snapshot
 * summaries for matching {@code amoro.process-id} or {@code amoro.commit-token} markers. Because
 * {@code UpdateHiveFiles.commitPartitionProperties()} persists Hive partition locations inside the
 * same Iceberg transaction before {@code HiveOperationTransaction} commits HMS operations, if an
 * Iceberg snapshot already reflects the committed token on a Mixed-Hive table, this probe
 * idempotently converges Hive Metastore metadata via {@link
 * MixedHiveExtensionLoader#syncHiveMetadataIdempotently(MixedTable)} before reporting {@link
 * ProbeOutcome#PUBLISHED}, returning {@link ProbeOutcome#INDETERMINATE} on transient HMS failures.
 */
public final class MixedCommitPublicationProbe implements CommitPublicationProbe {

  private static final Logger LOG = LoggerFactory.getLogger(MixedCommitPublicationProbe.class);

  /** Snapshot summary key recording the Amoro optimizing/control-plane process identifier. */
  public static final String PROCESS_ID_SUMMARY_KEY =
      IcebergSnapshotProbeSupport.PROCESS_ID_SUMMARY_KEY;

  /** Snapshot summary key recording the fenced deterministic {@link CommitReceipt} token. */
  public static final String COMMIT_TOKEN_SUMMARY_KEY =
      IcebergSnapshotProbeSupport.COMMIT_TOKEN_SUMMARY_KEY;

  @Override
  public ProbeOutcome probe(AmoroTable<?> table, CommitReceipt receipt) {
    return inspect(table, receipt, null, false).getOutcome();
  }

  @Override
  public boolean isDefinitelyNotPublished(Exception failure) {
    if (failure instanceof OptimizingCommitException) {
      return ((OptimizingCommitException) failure).isDefinitelyNotPublished();
    }
    return IcebergCommitPublicationProbe.definitelyNotPublished(failure);
  }

  /**
   * Fail-closed recovery probe accepting fencing hints ({@code expectedBaseVersion}, {@code
   * processSealed}). Because Mixed/Iceberg metadata cannot distinguish an unpublished commit from a
   * published commit that was subsequently rolled back to {@code expectedBaseVersion}, absence of a
   * matching snapshot across {@code base}/{@code change} stores always returns {@link
   * ProbeOutcome#INDETERMINATE}.
   */
  public ProbeOutcome probe(
      AmoroTable<?> table,
      CommitReceipt receipt,
      @Nullable TableVersionStamp expectedBaseVersion,
      boolean processSealed) {
    return inspect(table, receipt, expectedBaseVersion, processSealed).getOutcome();
  }

  /** Detailed inspection variant returning both {@link ProbeOutcome} and observed version stamp. */
  public IcebergProbeResult inspect(AmoroTable<?> table, CommitReceipt receipt) {
    return inspect(table, receipt, null, false);
  }

  /**
   * Detailed inspection variant returning {@link IcebergProbeResult#indeterminate(String)} when no
   * matching snapshot exists across constituent Mixed stores.
   */
  public IcebergProbeResult inspect(
      AmoroTable<?> table,
      CommitReceipt receipt,
      @Nullable TableVersionStamp expectedBaseVersion,
      boolean processSealed) {
    if (table == null || receipt == null || !receipt.isBound()) {
      return IcebergProbeResult.indeterminate(
          "Mixed publication probe requires non-null bound receipt");
    }
    Object rawTable = table.originalTable();
    if (!(rawTable instanceof MixedTable)) {
      if (rawTable instanceof Table) {
        return new IcebergCommitPublicationProbe()
            .inspect(table, receipt, expectedBaseVersion, processSealed);
      }
      return IcebergProbeResult.indeterminate(
          "Expected MixedTable backing AmoroTable, got "
              + (rawTable == null ? "null" : rawTable.getClass().getName()));
    }
    MixedTable mixedTable = (MixedTable) rawTable;
    try {
      if (mixedTable.isKeyedTable()) {
        return inspectKeyedTable(mixedTable.asKeyedTable(), receipt);
      }
      Table baseStore = mixedTable.asUnkeyedTable();
      if (baseStore == null) {
        return IcebergProbeResult.indeterminate(
            "Unkeyed MixedTable " + mixedTable.name() + " returned null base store");
      }
      Snapshot matchedBase = IcebergSnapshotProbeSupport.findMatchingSnapshot(baseStore, receipt);
      if (matchedBase != null) {
        TableVersionStamp matchedStamp =
            TableVersionStamp.dualDomain(
                matchedBase.snapshotId(), -1L, Math.max(0L, matchedBase.timestampMillis()));
        return convergeHiveAndPublish(
            mixedTable,
            receipt,
            matchedStamp,
            "Found matching commit in unkeyed Mixed base snapshot " + matchedBase.snapshotId());
      }
      return IcebergSnapshotProbeSupport.concludeUnmatched(mixedTable.name());
    } catch (Exception e) {
      LOG.warn(
          "Mixed publication probe failed transiently for table={} processId={}",
          table.id(),
          receipt.getProcessId(),
          e);
      return IcebergProbeResult.indeterminate(
          "Failed to inspect Mixed snapshots for table " + table.id() + ": " + e.getMessage());
    }
  }

  private IcebergProbeResult inspectKeyedTable(KeyedTable keyedTable, CommitReceipt receipt) {
    Table baseTable = keyedTable.baseTable();
    Table changeTable = keyedTable.changeTable();
    if (baseTable == null || changeTable == null) {
      return IcebergProbeResult.indeterminate(
          "Keyed MixedTable " + keyedTable.name() + " has null baseTable or changeTable");
    }
    Snapshot matchedBase = IcebergSnapshotProbeSupport.findMatchingSnapshot(baseTable, receipt);
    Snapshot matchedChange = IcebergSnapshotProbeSupport.findMatchingSnapshot(changeTable, receipt);
    if (matchedBase != null || matchedChange != null) {
      Snapshot currentBase = baseTable.currentSnapshot();
      Snapshot currentChange = changeTable.currentSnapshot();
      long baseId =
          matchedBase != null
              ? matchedBase.snapshotId()
              : (currentBase != null ? currentBase.snapshotId() : -1L);
      long changeId =
          matchedChange != null
              ? matchedChange.snapshotId()
              : (currentChange != null ? currentChange.snapshotId() : -1L);
      long orderMillis =
          Math.max(
              matchedBase != null ? matchedBase.timestampMillis() : 0L,
              matchedChange != null ? matchedChange.timestampMillis() : 0L);
      TableVersionStamp matchedStamp = TableVersionStamp.dualDomain(baseId, changeId, orderMillis);
      return convergeHiveAndPublish(
          keyedTable,
          receipt,
          matchedStamp,
          "Found matching commit in keyed Mixed table (baseMatched="
              + (matchedBase != null)
              + ", changeMatched="
              + (matchedChange != null)
              + ")");
    }
    return IcebergSnapshotProbeSupport.concludeUnmatched(keyedTable.name());
  }

  private static IcebergProbeResult convergeHiveAndPublish(
      MixedTable mixedTable,
      CommitReceipt receipt,
      TableVersionStamp matchedStamp,
      String publishedDetail) {
    if (MixedHiveExtensionLoader.isHiveTable(mixedTable)) {
      try {
        MixedHiveExtensionLoader.syncHiveMetadataIdempotently(mixedTable);
      } catch (Exception e) {
        LOG.warn(
            "Mixed-Hive HMS metadata convergence failed transiently for table={} processId={}",
            mixedTable.id(),
            receipt.getProcessId(),
            e);
        return IcebergProbeResult.indeterminate(
            "Iceberg snapshot published for Mixed-Hive table "
                + mixedTable.name()
                + " but HMS sync failed: "
                + e.getMessage());
      }
    }
    return IcebergProbeResult.published(matchedStamp, publishedDetail);
  }
}
