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
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.Table;
import org.apache.iceberg.exceptions.AlreadyExistsException;
import org.apache.iceberg.exceptions.CommitFailedException;
import org.apache.iceberg.exceptions.CommitStateUnknownException;
import org.apache.iceberg.exceptions.NotFoundException;
import org.apache.iceberg.exceptions.ValidationException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayDeque;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.Set;

/**
 * Strictly read-only {@link CommitPublicationProbe} for Apache Iceberg tables.
 *
 * <p>Refreshes Iceberg table metadata and scans current + retained snapshots for summary properties
 * {@value #PROCESS_ID_SUMMARY_KEY} or {@value #COMMIT_TOKEN_SUMMARY_KEY}. Any metadata refresh or
 * read failure returns {@link ProbeOutcome#INDETERMINATE}.
 */
public final class IcebergCommitPublicationProbe implements CommitPublicationProbe {

  private static final Logger LOG = LoggerFactory.getLogger(IcebergCommitPublicationProbe.class);

  /** Snapshot summary key recording the Amoro optimizing/control-plane process identifier. */
  public static final String PROCESS_ID_SUMMARY_KEY =
      IcebergSnapshotProbeSupport.PROCESS_ID_SUMMARY_KEY;

  /** Snapshot summary key recording the fenced deterministic {@link CommitReceipt} token. */
  public static final String COMMIT_TOKEN_SUMMARY_KEY =
      IcebergSnapshotProbeSupport.COMMIT_TOKEN_SUMMARY_KEY;

  @Override
  public boolean isDefinitelyNotPublished(Exception failure) {
    return CommitPublicationProbe.super.isDefinitelyNotPublished(failure)
        || definitelyNotPublished(failure);
  }

  public static boolean definitelyNotPublished(Throwable failure) {
    boolean rejected = false;
    Set<Throwable> seen = Collections.newSetFromMap(new IdentityHashMap<>());
    ArrayDeque<Throwable> pending = new ArrayDeque<>();
    pending.add(failure);
    while (!pending.isEmpty()) {
      Throwable cause = pending.removeFirst();
      if (!seen.add(cause)) {
        continue;
      }
      if (cause instanceof CommitStateUnknownException
          || cause instanceof IOException
          || cause instanceof UncheckedIOException) {
        return false;
      }
      rejected |=
          cause instanceof CommitFailedException
              || cause instanceof ValidationException
              || cause instanceof AlreadyExistsException
              || cause instanceof NotFoundException
              || cause instanceof IllegalArgumentException;
      if (cause.getCause() != null) {
        pending.add(cause.getCause());
      }
      Collections.addAll(pending, cause.getSuppressed());
    }
    return rejected;
  }

  @Override
  public ProbeOutcome probe(AmoroTable<?> table, CommitReceipt receipt) {
    return inspect(table, receipt, null, false).getOutcome();
  }

  /**
   * Fail-closed recovery probe accepting fencing hints ({@code expectedBaseVersion}, {@code
   * processSealed}). Because Iceberg metadata cannot distinguish an unpublished commit from a
   * published commit that was subsequently rolled back to {@code expectedBaseVersion}, absence of a
   * matching snapshot always returns {@link ProbeOutcome#INDETERMINATE}.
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
   * matching snapshot exists (failing closed under possible rollback).
   */
  public IcebergProbeResult inspect(
      AmoroTable<?> table,
      CommitReceipt receipt,
      @Nullable TableVersionStamp expectedBaseVersion,
      boolean processSealed) {
    if (table == null || receipt == null || !receipt.isBound()) {
      return IcebergProbeResult.indeterminate(
          "Iceberg publication probe requires non-null bound receipt");
    }
    Object rawTable = table.originalTable();
    if (!(rawTable instanceof Table)) {
      return IcebergProbeResult.indeterminate(
          "Expected Iceberg Table backing AmoroTable, got "
              + (rawTable == null ? "null" : rawTable.getClass().getName()));
    }
    Table icebergTable = (Table) rawTable;
    try {
      Snapshot matched = IcebergSnapshotProbeSupport.findMatchingSnapshot(icebergTable, receipt);
      if (matched != null) {
        TableVersionStamp matchedStamp =
            TableVersionStamp.singleDomain(
                matched.snapshotId(), Math.max(0L, matched.timestampMillis()));
        return IcebergProbeResult.published(
            matchedStamp, "Found matching Iceberg commit in snapshot " + matched.snapshotId());
      }
      return IcebergSnapshotProbeSupport.concludeUnmatched(icebergTable.name());
    } catch (Exception e) {
      LOG.warn(
          "Iceberg publication probe failed transiently for table={} processId={}",
          table.id(),
          receipt.getProcessId(),
          e);
      return IcebergProbeResult.indeterminate(
          "Failed to inspect Iceberg snapshots for table " + table.id() + ": " + e.getMessage());
    }
  }
}
