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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import org.apache.amoro.Action;
import org.apache.amoro.AmoroTable;
import org.apache.amoro.IcebergActions;
import org.apache.amoro.ServerTableIdentifier;
import org.apache.amoro.TableFormat;
import org.apache.amoro.TableRuntime;
import org.apache.amoro.config.Configurations;
import org.apache.amoro.config.DataExpirationConfig;
import org.apache.amoro.config.OptimizingConfig;
import org.apache.amoro.config.TableConfiguration;
import org.apache.amoro.config.TagConfiguration;
import org.apache.amoro.controlplane.spi.ActionCommitContext;
import org.apache.amoro.controlplane.spi.ActionConflictPolicy;
import org.apache.amoro.controlplane.spi.ActionDescriptor;
import org.apache.amoro.controlplane.spi.ActionEvalContext;
import org.apache.amoro.controlplane.spi.ActionPlanContext;
import org.apache.amoro.controlplane.spi.ActionUrgency;
import org.apache.amoro.controlplane.spi.CommitPublicationProbe;
import org.apache.amoro.controlplane.spi.CommitPublicationProbe.ProbeOutcome;
import org.apache.amoro.controlplane.spi.CommitReceipt;
import org.apache.amoro.controlplane.spi.DomainVersionedSnapshot;
import org.apache.amoro.controlplane.spi.ExecutionMode;
import org.apache.amoro.controlplane.spi.FormatLifecyclePlugin;
import org.apache.amoro.controlplane.spi.TableActionClass;
import org.apache.amoro.controlplane.spi.TableActionEvaluation;
import org.apache.amoro.controlplane.spi.TableActionPlan;
import org.apache.amoro.controlplane.spi.TableVersionStamp;
import org.apache.amoro.controlplane.spi.TaskRecoveryCodec;
import org.apache.amoro.controlplane.spi.VersionPin;
import org.apache.amoro.exception.OptimizingCommitException;
import org.apache.amoro.formats.iceberg.IcebergRuntimeSupport;
import org.apache.amoro.formats.iceberg.IcebergTable;
import org.apache.amoro.formats.iceberg.maintainer.IcebergTableMaintainer;
import org.apache.amoro.formats.iceberg.maintainer.IcebergTableMaintainerProvider;
import org.apache.amoro.formats.iceberg.maintainer.MixedTableMaintainer;
import org.apache.amoro.formats.iceberg.process.IcebergProcessFactory;
import org.apache.amoro.formats.mixed.MixedSnapshot;
import org.apache.amoro.formats.mixed.MixedTable;
import org.apache.amoro.io.AuthenticatedFileIOAdapter;
import org.apache.amoro.maintainer.MaintainerMetrics;
import org.apache.amoro.maintainer.OptimizingInfo;
import org.apache.amoro.maintainer.TableMaintainerContext;
import org.apache.amoro.maintainer.TableMaintainerProvider;
import org.apache.amoro.mixed.CatalogLoader;
import org.apache.amoro.mixed.MixedFormatCatalog;
import org.apache.amoro.op.OverwriteBaseFiles;
import org.apache.amoro.optimizing.IcebergRewriteExecutorFactory;
import org.apache.amoro.optimizing.OptimizingPlanResult;
import org.apache.amoro.optimizing.OptimizingType;
import org.apache.amoro.optimizing.RewriteFilesInput;
import org.apache.amoro.optimizing.RewriteFilesOutput;
import org.apache.amoro.optimizing.RewriteStageTask;
import org.apache.amoro.optimizing.TableOptimizingCommitter;
import org.apache.amoro.optimizing.TableOptimizingPlanner;
import org.apache.amoro.process.ExecuteEngine;
import org.apache.amoro.process.ProcessFactory;
import org.apache.amoro.process.RecoverProcessFailedException;
import org.apache.amoro.process.StagedTaskDescriptor;
import org.apache.amoro.process.TableProcess;
import org.apache.amoro.process.TableProcessStore;
import org.apache.amoro.properties.CatalogMetaProperties;
import org.apache.amoro.table.KeyedTable;
import org.apache.amoro.table.PrimaryKeySpec;
import org.apache.amoro.table.TableIdentifier;
import org.apache.amoro.table.TableMetaStore;
import org.apache.amoro.table.TableProperties;
import org.apache.amoro.utils.SerializationUtil;
import org.apache.amoro.utils.TablePropertyUtil;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.AppendFiles;
import org.apache.iceberg.CatalogUtil;
import org.apache.iceberg.ContentFile;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.Metrics;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.SystemProperties;
import org.apache.iceberg.Table;
import org.apache.iceberg.exceptions.CommitFailedException;
import org.apache.iceberg.exceptions.CommitStateUnknownException;
import org.apache.iceberg.hadoop.HadoopTables;
import org.apache.iceberg.io.ResolvingFileIO;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InvalidClassException;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.io.ObjectStreamClass;
import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.PriorityQueue;
import java.util.ServiceLoader;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.zip.GZIPInputStream;
import java.util.zip.GZIPOutputStream;

/**
 * Unit and integration tests for thin Iceberg and Mixed-Format control-plane SPI adapters ({@code
 * PR-06}).
 */
@DisplayName("Iceberg & Mixed Control-Plane Adapters")
public class TestIcebergAndMixedControlPlaneAdapters {

  private static final Schema TEST_SCHEMA =
      new Schema(
          Types.NestedField.required(1, "id", Types.LongType.get()),
          Types.NestedField.required(2, "name", Types.StringType.get()));

  @Test
  @DisplayName("MixedSnapshot implements DomainVersionedSnapshot for zero-reflection coordinates")
  void testMixedSnapshotDomainVersionedCoordinates() {
    assertTrue(DomainVersionedSnapshot.class.isAssignableFrom(MixedSnapshot.class));

    Snapshot baseSnap = mock(Snapshot.class);
    when(baseSnap.snapshotId()).thenReturn(882194123491234L);
    when(baseSnap.timestampMillis()).thenReturn(5000L);
    when(baseSnap.operation()).thenReturn("replace");
    when(baseSnap.schemaId()).thenReturn(2);

    Snapshot changeSnap = mock(Snapshot.class);
    when(changeSnap.snapshotId()).thenReturn(42L);
    when(changeSnap.timestampMillis()).thenReturn(6000L);
    when(changeSnap.operation()).thenReturn("append");
    when(changeSnap.schemaId()).thenReturn(3);

    MixedSnapshot dual = new MixedSnapshot(changeSnap, baseSnap);
    Map<String, Long> domainVersions = dual.domainVersions();
    assertEquals(2, domainVersions.size());
    assertEquals(882194123491234L, domainVersions.get(TableVersionStamp.BASE_DOMAIN).longValue());
    assertEquals(42L, domainVersions.get(TableVersionStamp.CHANGE_DOMAIN).longValue());
    assertThrows(
        UnsupportedOperationException.class,
        () -> domainVersions.put(TableVersionStamp.DEFAULT_DOMAIN, 1L));

    TableVersionStamp dualStamp = TableVersionStamp.fromSnapshot(dual);
    assertEquals(
        882194123491234L, dualStamp.versionOf(TableVersionStamp.BASE_DOMAIN).get().longValue());
    assertEquals(42L, dualStamp.versionOf(TableVersionStamp.CHANGE_DOMAIN).get().longValue());
    assertEquals(6000L, dualStamp.getRetentionOrderMillis());

    MixedSnapshot baseOnly = new MixedSnapshot(null, baseSnap);
    assertEquals(
        Collections.singletonMap(TableVersionStamp.BASE_DOMAIN, 882194123491234L),
        baseOnly.domainVersions());
    TableVersionStamp baseStamp = TableVersionStamp.fromSnapshot(baseOnly);
    assertTrue(baseStamp.versionOf(TableVersionStamp.BASE_DOMAIN).isPresent());
    assertFalse(baseStamp.versionOf(TableVersionStamp.CHANGE_DOMAIN).isPresent());

    MixedSnapshot changeOnly = new MixedSnapshot(changeSnap, null);
    assertEquals(
        Collections.singletonMap(TableVersionStamp.CHANGE_DOMAIN, 42L),
        changeOnly.domainVersions());

    MixedSnapshot empty = new MixedSnapshot(null, null);
    assertTrue(empty.domainVersions().isEmpty());
  }

  @Test
  @DisplayName(
      "IcebergCommitPublicationProbe detects published commits and stays INDETERMINATE on uncertainty or I/O errors")
  void testIcebergCommitPublicationProbe(@TempDir Path tempDir) throws Exception {
    IcebergTable icebergAmoroTable = createHadoopIcebergTable(tempDir, "iceberg_probe");
    Table rawIceberg = icebergAmoroTable.originalTable();

    AppendFiles append1 = rawIceberg.newAppend();
    append1.appendFile(dummyDataFile(tempDir, "f1.parquet"));
    append1.commit();
    TableVersionStamp baseStamp =
        TableVersionStamp.fromSnapshot(icebergAmoroTable.currentSnapshot());

    AppendFiles append2 = rawIceberg.newAppend();
    append2.appendFile(dummyDataFile(tempDir, "f2.parquet"));
    append2.set(IcebergCommitPublicationProbe.PROCESS_ID_SUMMARY_KEY, "101");
    append2.set(IcebergCommitPublicationProbe.COMMIT_TOKEN_SUMMARY_KEY, "amoro-101");
    append2.commit();
    long publishedSnapId = rawIceberg.currentSnapshot().snapshotId();

    AppendFiles append3 = rawIceberg.newAppend();
    append3.appendFile(dummyDataFile(tempDir, "f3.parquet"));
    append3.set(IcebergCommitPublicationProbe.COMMIT_TOKEN_SUMMARY_KEY, "tok-token-only-202");
    append3.commit();
    long latestSnapId = rawIceberg.currentSnapshot().snapshotId();

    IcebergCommitPublicationProbe probe = new IcebergCommitPublicationProbe();
    CommitReceipt receipt101 =
        CommitReceipt.empty(101L, 1L, 1000L).markInFlight("amoro-101", 2000L);
    IcebergProbeResult res101 = probe.inspect(icebergAmoroTable, receipt101);
    assertEquals(ProbeOutcome.PUBLISHED, res101.getOutcome());
    assertEquals(
        publishedSnapId,
        res101.getObservedStamp().versionOf(TableVersionStamp.DEFAULT_DOMAIN).get().longValue());

    CommitReceipt tokenOnly =
        CommitReceipt.unbound().markInFlight(202L, 1L, "tok-token-only-202", 2000L);
    assertEquals(ProbeOutcome.PUBLISHED, probe.probe(icebergAmoroTable, tokenOnly));

    // Mismatched token must reject even if process-id summary key matched.
    CommitReceipt wrongToken = CommitReceipt.unbound().markInFlight(101L, 1L, "wrong-token", 2000L);
    assertEquals(ProbeOutcome.INDETERMINATE, probe.probe(icebergAmoroTable, wrongToken));

    // Unmatched commit returns INDETERMINATE under both default and sealed-base probe variants
    // because Iceberg metadata cannot distinguish unpublished vs rolled-back+expired commits.
    CommitReceipt missing999 =
        CommitReceipt.empty(999L, 1L, 1000L).markInFlight("amoro-999", 2000L);
    assertEquals(ProbeOutcome.INDETERMINATE, probe.probe(icebergAmoroTable, missing999));

    TableVersionStamp currentStamp =
        TableVersionStamp.singleDomain(
            latestSnapId, rawIceberg.currentSnapshot().timestampMillis());
    assertEquals(
        ProbeOutcome.INDETERMINATE, probe.probe(icebergAmoroTable, missing999, currentStamp, true));
    assertEquals(
        ProbeOutcome.INDETERMINATE,
        probe.probe(icebergAmoroTable, missing999, currentStamp, false));
    assertEquals(
        ProbeOutcome.INDETERMINATE, probe.probe(icebergAmoroTable, missing999, baseStamp, true));

    // Rollback regression: commit B (stamped with process-id=303), roll back to A, then expire B.
    // Even with currentStamp == A and processSealed == true, probe MUST return INDETERMINATE.
    long beforeRollbackSnapId = rawIceberg.currentSnapshot().snapshotId();
    TableVersionStamp beforeRollbackStamp =
        TableVersionStamp.singleDomain(
            beforeRollbackSnapId, rawIceberg.currentSnapshot().timestampMillis());
    while (System.currentTimeMillis() <= rawIceberg.currentSnapshot().timestampMillis()) {
      Thread.sleep(2L);
    }
    AppendFiles rollbackTargetAppend = rawIceberg.newAppend();
    rollbackTargetAppend.appendFile(dummyDataFile(tempDir, "f_rollback.parquet"));
    rollbackTargetAppend.set(IcebergCommitPublicationProbe.PROCESS_ID_SUMMARY_KEY, "303");
    rollbackTargetAppend.set(IcebergCommitPublicationProbe.COMMIT_TOKEN_SUMMARY_KEY, "tok-303");
    rollbackTargetAppend.commit();
    long rolledBackSnapTs = rawIceberg.currentSnapshot().timestampMillis();
    rawIceberg.manageSnapshots().rollbackTo(beforeRollbackSnapId).commit();
    rawIceberg.expireSnapshots().expireOlderThan(rolledBackSnapTs + 1L).retainLast(1).commit();
    rawIceberg.refresh();
    CommitReceipt receipt303 = CommitReceipt.unbound().markInFlight(303L, 1L, "tok-303", 2000L);
    assertEquals(
        ProbeOutcome.INDETERMINATE,
        probe.probe(icebergAmoroTable, receipt303, beforeRollbackStamp, true));

    // Verbatim summary token check: blank or padded amoro.commit-token rejects without falling back
    // to amoro.process-id.
    AppendFiles blankTokenAppend = rawIceberg.newAppend();
    blankTokenAppend.appendFile(dummyDataFile(tempDir, "f_blank_tok.parquet"));
    blankTokenAppend.set(IcebergCommitPublicationProbe.PROCESS_ID_SUMMARY_KEY, "401");
    blankTokenAppend.set(IcebergCommitPublicationProbe.COMMIT_TOKEN_SUMMARY_KEY, "   ");
    blankTokenAppend.commit();
    CommitReceipt blankFallbackAttempt =
        CommitReceipt.empty(401L, 1L, 1000L).markInFlight("amoro-401", 2000L);
    assertEquals(ProbeOutcome.INDETERMINATE, probe.probe(icebergAmoroTable, blankFallbackAttempt));

    AppendFiles paddedTokenAppend = rawIceberg.newAppend();
    paddedTokenAppend.appendFile(dummyDataFile(tempDir, "f_padded_tok.parquet"));
    paddedTokenAppend.set(IcebergCommitPublicationProbe.PROCESS_ID_SUMMARY_KEY, "402");
    paddedTokenAppend.set(IcebergCommitPublicationProbe.COMMIT_TOKEN_SUMMARY_KEY, " tok-402 ");
    paddedTokenAppend.commit();
    assertEquals(
        ProbeOutcome.INDETERMINATE,
        probe.probe(
            icebergAmoroTable, CommitReceipt.unbound().markInFlight(402L, 1L, "tok-402", 2000L)));
    assertEquals(
        ProbeOutcome.PUBLISHED,
        probe.probe(
            icebergAmoroTable, CommitReceipt.unbound().markInFlight(402L, 1L, " tok-402 ", 2000L)));

    // Unbound receipt or I/O refresh failure -> fail-closed INDETERMINATE.
    assertEquals(
        ProbeOutcome.INDETERMINATE, probe.probe(icebergAmoroTable, CommitReceipt.unbound()));

    Table failingTable = mock(Table.class);
    doThrow(new RuntimeException("catalog timeout")).when(failingTable).refresh();
    @SuppressWarnings("unchecked")
    AmoroTable<Table> failingWrapper = mock(AmoroTable.class);
    when(failingWrapper.id()).thenReturn(TableIdentifier.of("cat", "db", "broken"));
    when(failingWrapper.originalTable()).thenReturn(failingTable);
    assertEquals(ProbeOutcome.INDETERMINATE, probe.probe(failingWrapper, receipt101));
    verify(failingTable).refresh();

    // CommitFailedException (OCC exhaustion) is definitively not published, whereas
    // CommitStateUnknownException (even wrapping CommitFailedException) remains uncertain.
    CommitFailedException occExhausted = new CommitFailedException("OCC retries exhausted");
    assertTrue(IcebergCommitPublicationProbe.definitelyNotPublished(occExhausted));
    assertTrue(probe.isDefinitelyNotPublished(occExhausted));
    CommitStateUnknownException unknownState = new CommitStateUnknownException(occExhausted);
    assertFalse(IcebergCommitPublicationProbe.definitelyNotPublished(unknownState));
    assertFalse(probe.isDefinitelyNotPublished(unknownState));
    OptimizingCommitException classified =
        org.apache.amoro.formats.iceberg.optimizing.UnKeyedTableCommit.classifyCommitFailure(
            occExhausted);
    assertTrue(classified.isDefinitelyNotPublished());
    assertTrue(probe.isDefinitelyNotPublished(classified));
  }

  @Test
  @DisplayName("MixedCommitPublicationProbe inspects both base and change stores read-only")
  void testMixedCommitPublicationProbe(@TempDir Path tempDir) throws Exception {
    KeyedTable keyedTable = createHadoopMixedKeyedTable(tempDir, "mixed_probe");
    MixedTable mixedWrapper = new MixedTable(keyedTable, TableFormat.MIXED_ICEBERG);

    AppendFiles baseAppend = keyedTable.baseTable().newAppend();
    baseAppend.appendFile(dummyDataFile(tempDir, "base1.parquet"));
    baseAppend.set(MixedCommitPublicationProbe.PROCESS_ID_SUMMARY_KEY, "501");
    baseAppend.set(MixedCommitPublicationProbe.COMMIT_TOKEN_SUMMARY_KEY, "amoro-501");
    baseAppend.commit();

    AppendFiles changeAppend = keyedTable.changeTable().newAppend();
    changeAppend.appendFile(dummyDataFile(tempDir, "change1.parquet"));
    changeAppend.set(MixedCommitPublicationProbe.PROCESS_ID_SUMMARY_KEY, "502");
    changeAppend.commit();

    MixedCommitPublicationProbe probe = new MixedCommitPublicationProbe();
    CommitReceipt baseReceipt = CommitReceipt.unbound().markInFlight(501L, 0L, "amoro-501", 1000L);
    IcebergProbeResult baseResult = probe.inspect(mixedWrapper, baseReceipt);
    assertTrue(baseResult.isPublished());
    assertEquals(
        keyedTable.baseTable().currentSnapshot().snapshotId(),
        baseResult.getObservedStamp().versionOf(TableVersionStamp.BASE_DOMAIN).get().longValue());

    CommitReceipt changeReceipt =
        CommitReceipt.unbound().markInFlight(502L, 0L, "amoro-502", 1000L);
    IcebergProbeResult changeResult = probe.inspect(mixedWrapper, changeReceipt);
    assertTrue(changeResult.isPublished());
    assertEquals(
        keyedTable.changeTable().currentSnapshot().snapshotId(),
        changeResult
            .getObservedStamp()
            .versionOf(TableVersionStamp.CHANGE_DOMAIN)
            .get()
            .longValue());

    CommitReceipt absent = CommitReceipt.unbound().markInFlight(777L, 0L, "amoro-777", 1000L);
    assertEquals(ProbeOutcome.INDETERMINATE, probe.probe(mixedWrapper, absent));

    TableVersionStamp unchangedMixedStamp =
        TableVersionStamp.fromSnapshot(mixedWrapper.currentSnapshot());
    assertEquals(
        ProbeOutcome.INDETERMINATE, probe.probe(mixedWrapper, absent, unchangedMixedStamp, true));

    // Any exception refreshing base/change store must stay fail-closed INDETERMINATE.
    KeyedTable failingKeyed = mock(KeyedTable.class);
    org.apache.amoro.table.BaseTable baseMock = mock(org.apache.amoro.table.BaseTable.class);
    org.apache.amoro.table.ChangeTable changeMock = mock(org.apache.amoro.table.ChangeTable.class);
    when(failingKeyed.isKeyedTable()).thenReturn(true);
    when(failingKeyed.asKeyedTable()).thenReturn(failingKeyed);
    when(failingKeyed.baseTable()).thenReturn(baseMock);
    when(failingKeyed.changeTable()).thenReturn(changeMock);
    doThrow(new RuntimeException("change store IO error")).when(changeMock).refresh();
    MixedTable brokenWrapper = new MixedTable(failingKeyed, TableFormat.MIXED_ICEBERG);
    assertEquals(ProbeOutcome.INDETERMINATE, probe.probe(brokenWrapper, baseReceipt));
    verify(baseMock).refresh();
    verify(changeMock).refresh();
  }

  @Test
  @DisplayName(
      "VersionPinRetentionGuard and Iceberg/Mixed maintainers never expire pinned snapshots (TLA-15)")
  void testVersionPinRetentionProtectionTla15(@TempDir Path tempDir) throws Exception {
    VersionPin basePin =
        VersionPin.of(
            1L,
            TableActionClass.REWRITE_DATA,
            TableVersionStamp.BASE_DOMAIN,
            882194123491234L,
            2000L,
            2000L);
    VersionPin changePin =
        VersionPin.of(
            2L, TableActionClass.REWRITE_DATA, TableVersionStamp.CHANGE_DOMAIN, 55L, 5000L, 5000L);

    assertTrue(
        VersionPinRetentionGuard.isSnapshotPinned(
            882194123491234L, Arrays.asList(basePin, changePin), TableVersionStamp.BASE_DOMAIN));
    assertFalse(
        VersionPinRetentionGuard.isSnapshotPinned(
            882194123491234L, Arrays.asList(basePin, changePin), TableVersionStamp.CHANGE_DOMAIN));
    assertEquals(
        1999L,
        VersionPinRetentionGuard.effectiveExpireOlderThan(
            10_000L, Arrays.asList(basePin, changePin), TableVersionStamp.BASE_DOMAIN));
    assertEquals(
        4999L,
        VersionPinRetentionGuard.effectiveExpireOlderThan(
            10_000L, Arrays.asList(basePin, changePin), TableVersionStamp.CHANGE_DOMAIN));
    assertEquals(
        10_000L,
        VersionPinRetentionGuard.effectiveExpireOlderThan(
            10_000L, Collections.singletonList(basePin), TableVersionStamp.DEFAULT_DOMAIN));

    // Real Iceberg table with non-monotonic 64-bit UUID snapshot IDs
    IcebergTable icebergAmoroTable = createHadoopIcebergTable(tempDir, "iceberg_pin");
    Table icebergTable = icebergAmoroTable.originalTable();
    long snap1 = commitWithDistinctTimestamp(icebergTable, tempDir, "s1.parquet", 0L);
    long ts1 = icebergTable.snapshot(snap1).timestampMillis();
    long snap2Pinned = commitWithDistinctTimestamp(icebergTable, tempDir, "s2.parquet", ts1);
    long ts2 = icebergTable.snapshot(snap2Pinned).timestampMillis();
    long snap3Latest = commitWithDistinctTimestamp(icebergTable, tempDir, "s3.parquet", ts2);
    long ts3 = icebergTable.snapshot(snap3Latest).timestampMillis();

    // Verify table-aware guard protects snap2Pinned even if retentionOrderMillis exceeds ts2.
    VersionPin pinSnap2 =
        VersionPin.of(
            11L,
            TableActionClass.REWRITE_DATA,
            TableVersionStamp.DEFAULT_DOMAIN,
            snap2Pinned,
            ts3 + 50_000L,
            ts3);
    IcebergTableMaintainer maintainer =
        new IcebergTableMaintainer(
            icebergTable, icebergAmoroTable.id(), testMaintainerContext(true, 1, 0L, 0L));

    maintainer.expireSnapshots(ts3 + 100_000L, 1, Collections.singletonList(pinSnap2));
    icebergTable.refresh();
    assertNullSafeSnapshotAbsence(icebergTable, snap1);
    assertNotNull(icebergTable.snapshot(snap2Pinned), "Pinned snapshot must NEVER be expired");
    assertNotNull(icebergTable.snapshot(snap3Latest), "Current snapshot must remain");
    assertTrue(
        maintainer.mustOlderThan(ts3 + 100_000L, Collections.singletonList(pinSnap2))
            < pinSnap2.getRetentionOrderMillis());

    // Releasing the pin allows normal expiration to clean snap2Pinned.
    maintainer.expireSnapshots(ts3 + 100_000L, 1, Collections.emptyList());
    icebergTable.refresh();
    assertNullSafeSnapshotAbsence(icebergTable, snap2Pinned);
    assertNotNull(icebergTable.snapshot(snap3Latest));

    // Real Mixed keyed table: independent base & change domain VersionPin isolation
    KeyedTable keyedTable = createHadoopMixedKeyedTable(tempDir, "mixed_pin");
    long base1 = commitWithDistinctTimestamp(keyedTable.baseTable(), tempDir, "b1.parquet", 0L);
    long base2Pinned =
        commitWithDistinctTimestamp(
            keyedTable.baseTable(),
            tempDir,
            "b2.parquet",
            keyedTable.baseTable().snapshot(base1).timestampMillis());
    long base3Latest =
        commitWithDistinctTimestamp(
            keyedTable.baseTable(),
            tempDir,
            "b3.parquet",
            keyedTable.baseTable().snapshot(base2Pinned).timestampMillis());

    long chg1 = commitWithDistinctTimestamp(keyedTable.changeTable(), tempDir, "c1.parquet", 0L);
    long chg2Pinned =
        commitWithDistinctTimestamp(
            keyedTable.changeTable(),
            tempDir,
            "c2.parquet",
            keyedTable.changeTable().snapshot(chg1).timestampMillis());
    long chg3Latest =
        commitWithDistinctTimestamp(
            keyedTable.changeTable(),
            tempDir,
            "c3.parquet",
            keyedTable.changeTable().snapshot(chg2Pinned).timestampMillis());

    long maxTs =
        Math.max(
            keyedTable.baseTable().snapshot(base3Latest).timestampMillis(),
            keyedTable.changeTable().snapshot(chg3Latest).timestampMillis());

    VersionPin mixedBasePin =
        VersionPin.of(
            21L,
            TableActionClass.REWRITE_DATA,
            TableVersionStamp.BASE_DOMAIN,
            base2Pinned,
            maxTs + 5000L,
            maxTs);
    VersionPin mixedChangePin =
        VersionPin.of(
            22L,
            TableActionClass.REWRITE_DATA,
            TableVersionStamp.CHANGE_DOMAIN,
            chg2Pinned,
            maxTs + 5000L,
            maxTs);

    MixedTableMaintainer mixedMaintainer =
        new MixedTableMaintainer(keyedTable, testMaintainerContext(true, 1, 0L, 0L));
    mixedMaintainer.expireSnapshots(
        maxTs + 10_000L, 1, Arrays.asList(mixedBasePin, mixedChangePin));
    keyedTable.refresh();

    assertNullSafeSnapshotAbsence(keyedTable.baseTable(), base1);
    assertNotNull(keyedTable.baseTable().snapshot(base2Pinned));
    assertNotNull(keyedTable.baseTable().snapshot(base3Latest));
    assertNullSafeSnapshotAbsence(keyedTable.changeTable(), chg1);
    assertNotNull(keyedTable.changeTable().snapshot(chg2Pinned));
    assertNotNull(keyedTable.changeTable().snapshot(chg3Latest));

    // Context-driven CHANGE_DOMAIN and BASE_DOMAIN VersionPins (expired TTL, no explicit pin args)
    AtomicReference<Set<Long>> contextBasePins = new AtomicReference<>(Collections.emptySet());
    AtomicReference<Set<Long>> contextChangePins =
        new AtomicReference<>(Collections.singleton(chg2Pinned));
    TableMaintainerContext baseTemplate = testMaintainerContext(true, 1, 0L, 0L);
    TableMaintainerContext domainPinContext =
        new TableMaintainerContext() {
          @Override
          public TableConfiguration getTableConfiguration() {
            return baseTemplate.getTableConfiguration();
          }

          @Override
          public MaintainerMetrics getMetrics() {
            return baseTemplate.getMetrics();
          }

          @Override
          public OptimizingInfo getOptimizingInfo() {
            return new OptimizingInfo() {
              @Override
              public boolean isProcessing() {
                return !contextBasePins.get().isEmpty() || !contextChangePins.get().isEmpty();
              }

              @Override
              public long getTargetSnapshotId() {
                return contextBasePins.get().isEmpty()
                    ? Long.MAX_VALUE
                    : contextBasePins.get().iterator().next();
              }
            };
          }

          @Override
          public Set<String> getHiveLocationPaths() {
            return Collections.emptySet();
          }

          @Override
          public Set<Long> getPinnedVersionIds() {
            return contextBasePins.get();
          }

          @Override
          public Set<Long> getPinnedVersionIds(String versionDomain) {
            if (TableVersionStamp.CHANGE_DOMAIN.equals(versionDomain)) {
              return contextChangePins.get();
            }
            if (TableVersionStamp.BASE_DOMAIN.equals(versionDomain)
                || TableVersionStamp.DEFAULT_DOMAIN.equals(versionDomain)) {
              return contextBasePins.get();
            }
            return Collections.emptySet();
          }
        };

    // Write change files with transaction sequence <= optimizedSequence so change expireFiles() can
    // consider them expired unless pinned.
    DataFile oldPinnedChangeFile =
        DataFiles.builder(keyedTable.spec())
            .withPath(tempDir.resolve("1-I-0-00001-0-00-1.parquet").toString())
            .withFileSizeInBytes(128L)
            .withRecordCount(10L)
            .build();
    AppendFiles oldChangeAppend = keyedTable.changeTable().newAppend();
    oldChangeAppend.appendFile(oldPinnedChangeFile);
    oldChangeAppend.commit();
    long pinnedChangeSnap = keyedTable.changeTable().currentSnapshot().snapshotId();
    while (System.currentTimeMillis()
        <= keyedTable.changeTable().snapshot(pinnedChangeSnap).timestampMillis()) {
      Thread.sleep(2L);
    }
    DataFile newerChangeFile =
        DataFiles.builder(keyedTable.spec())
            .withPath(tempDir.resolve("1-I-0-00002-0-00-2.parquet").toString())
            .withFileSizeInBytes(128L)
            .withRecordCount(10L)
            .build();
    keyedTable.changeTable().newAppend().appendFile(newerChangeFile).commit();
    OverwriteBaseFiles advanceSeq = new OverwriteBaseFiles(keyedTable);
    advanceSeq.addFile(dummyDataFile(tempDir, "base_after_change.parquet"));
    advanceSeq.updateOptimizedSequence(TablePropertyUtil.EMPTY_STRUCT, 999L);
    advanceSeq.commit();
    long afterAdvanceTs = System.currentTimeMillis() + 60_000L;

    contextChangePins.set(Collections.singleton(pinnedChangeSnap));
    MixedTableMaintainer domainMaintainer = new MixedTableMaintainer(keyedTable, domainPinContext);
    domainMaintainer.expireSnapshots();
    domainMaintainer.getChangeMaintainer().expireFiles(afterAdvanceTs);
    keyedTable.refresh();
    assertNotNull(
        keyedTable.changeTable().snapshot(pinnedChangeSnap),
        "CHANGE_DOMAIN context pin must protect change snapshot across expireSnapshots()");
    Set<String> liveChangePaths = new HashSet<>();
    keyedTable
        .changeTable()
        .newScan()
        .planFiles()
        .forEach(task -> liveChangePaths.add(task.file().path().toString()));
    assertTrue(
        liveChangePaths.contains(oldPinnedChangeFile.path().toString()),
        "CHANGE_DOMAIN pin must keep change data files referenced by pinned snapshot");

    // Missing CHANGE_DOMAIN snapshot ID must fail closed
    contextChangePins.set(Collections.singleton(999_999_999L));
    assertThrows(IllegalStateException.class, domainMaintainer::expireSnapshots);

    // Releasing CHANGE_DOMAIN pin allows expireSnapshots() to expire the old change snapshot & file
    contextChangePins.set(Collections.emptySet());
    Thread.sleep(2L);
    domainMaintainer.expireSnapshots();
    keyedTable.refresh();
    assertNullSafeSnapshotAbsence(keyedTable.changeTable(), pinnedChangeSnap);
  }

  @Test
  @DisplayName(
      "Aggressive branch/ref retention on main causes Iceberg/Mixed maintainers to defer expireSnapshots while pinned")
  void testBranchRefRetentionPolicyDeferralWhenPinned(@TempDir Path tempDir) throws Exception {
    IcebergTable icebergAmoroTable = createHadoopIcebergTable(tempDir, "iceberg_ref_pin");
    Table icebergTable = icebergAmoroTable.originalTable();
    long snap1 = commitWithDistinctTimestamp(icebergTable, tempDir, "r1.parquet", 0L);
    long snap2Pinned =
        commitWithDistinctTimestamp(
            icebergTable, tempDir, "r2.parquet", icebergTable.snapshot(snap1).timestampMillis());
    long snap3Latest =
        commitWithDistinctTimestamp(
            icebergTable,
            tempDir,
            "r3.parquet",
            icebergTable.snapshot(snap2Pinned).timestampMillis());
    long ts3 = icebergTable.snapshot(snap3Latest).timestampMillis();

    // Configure aggressive main branch maxSnapshotAgeMs (Iceberg RemoveSnapshots ignores
    // expireOlderThan whenever branch.maxSnapshotAgeMs() != null).
    icebergTable
        .manageSnapshots()
        .setMaxSnapshotAgeMs("main", 1L)
        .setMinSnapshotsToKeep("main", 1)
        .commit();
    Thread.sleep(5L);

    VersionPin pinSnap2 =
        VersionPin.of(
            31L,
            TableActionClass.REWRITE_DATA,
            TableVersionStamp.DEFAULT_DOMAIN,
            snap2Pinned,
            icebergTable.snapshot(snap2Pinned).timestampMillis(),
            ts3);
    assertFalse(
        VersionPinRetentionGuard.canSafelyExpireSnapshots(
            icebergTable,
            icebergTable.snapshot(snap2Pinned).timestampMillis() - 1L,
            Collections.singletonList(pinSnap2),
            TableVersionStamp.DEFAULT_DOMAIN));

    IcebergTableMaintainer maintainer =
        new IcebergTableMaintainer(
            icebergTable, icebergAmoroTable.id(), testMaintainerContext(true, 1, 0L, 0L));
    maintainer.expireSnapshots(ts3 + 100_000L, 1, Collections.singletonList(pinSnap2));
    Map<String, String> expiredCounts =
        maintainer.expireSnapshots(Collections.singletonList(pinSnap2));
    assertEquals("0", expiredCounts.get("snapshot-files-cleaned"));

    icebergTable.refresh();
    assertNotNull(
        icebergTable.snapshot(snap2Pinned), "Deferred expiration must retain pinned snapshot");
    assertNotNull(
        icebergTable.snapshot(snap1), "Deferred expiration skips RemoveSnapshots completely");

    // Same deferral guarantee on MixedTableMaintainer when main carries aggressive maxSnapshotAgeMs
    KeyedTable keyedTable = createHadoopMixedKeyedTable(tempDir, "mixed_ref_pin");
    long base1 = commitWithDistinctTimestamp(keyedTable.baseTable(), tempDir, "mb1.parquet", 0L);
    long base2Pinned =
        commitWithDistinctTimestamp(
            keyedTable.baseTable(),
            tempDir,
            "mb2.parquet",
            keyedTable.baseTable().snapshot(base1).timestampMillis());
    long base3Latest =
        commitWithDistinctTimestamp(
            keyedTable.baseTable(),
            tempDir,
            "mb3.parquet",
            keyedTable.baseTable().snapshot(base2Pinned).timestampMillis());
    keyedTable
        .baseTable()
        .manageSnapshots()
        .setMaxSnapshotAgeMs("main", 1L)
        .setMinSnapshotsToKeep("main", 1)
        .commit();
    Thread.sleep(5L);

    long baseTs3 = keyedTable.baseTable().snapshot(base3Latest).timestampMillis();
    VersionPin mixedPin =
        VersionPin.of(
            32L,
            TableActionClass.REWRITE_DATA,
            TableVersionStamp.BASE_DOMAIN,
            base2Pinned,
            keyedTable.baseTable().snapshot(base2Pinned).timestampMillis(),
            baseTs3);
    MixedTableMaintainer mixedMaintainer =
        new MixedTableMaintainer(keyedTable, testMaintainerContext(true, 1, 0L, 0L));
    mixedMaintainer.expireSnapshots(baseTs3 + 10_000L, 1, Collections.singletonList(mixedPin));
    keyedTable.refresh();
    assertNotNull(keyedTable.baseTable().snapshot(base2Pinned));
    assertNotNull(keyedTable.baseTable().snapshot(base1));
  }

  @Test
  @DisplayName(
      "IcebergFormatLifecyclePlugin delegates to ProcessFactory cleanly and wires probes/discovery")
  void testIcebergFormatLifecyclePluginDelegationAndSpi(@TempDir Path tempDir) throws Exception {
    boolean foundViaSpi = false;
    for (FormatLifecyclePlugin discovered : ServiceLoader.load(FormatLifecyclePlugin.class)) {
      if (discovered instanceof IcebergFormatLifecyclePlugin) {
        foundViaSpi = true;
      }
    }
    assertTrue(foundViaSpi, "ServiceLoader must discover IcebergFormatLifecyclePlugin");

    IcebergTable icebergTable = createHadoopIcebergTable(tempDir, "iceberg_plugin");
    AppendFiles append = icebergTable.originalTable().newAppend();
    append.appendFile(dummyDataFile(tempDir, "p1.parquet"));
    append.commit();
    long snapId = icebergTable.originalTable().currentSnapshot().snapshotId();

    TableRuntime runtime = mock(TableRuntime.class);
    when(runtime.getFormat()).thenReturn(TableFormat.ICEBERG);
    when(runtime.getTableIdentifier())
        .thenReturn(
            ServerTableIdentifier.of(1L, "cat", "db", "iceberg_plugin", TableFormat.ICEBERG));
    TableConfiguration tableConfig = new TableConfiguration();
    OptimizingConfig optimizingConfig = new OptimizingConfig();
    optimizingConfig.setEnabled(true);
    optimizingConfig.setMaxExecuteRetryCount(3);
    tableConfig.setOptimizingConfig(optimizingConfig);
    when(runtime.getTableConfiguration()).thenReturn(tableConfig);
    when(runtime.loadTable()).thenAnswer(inv -> icebergTable);

    @SuppressWarnings("unchecked")
    StagedTaskDescriptor<Object, Object, Object> fakeTask = mock(StagedTaskDescriptor.class);
    TableOptimizingCommitter fakeCommitter = mock(TableOptimizingCommitter.class);
    StubClosablePlanner planner =
        new StubClosablePlanner(77L, snapId, Collections.singletonList(fakeTask));
    DelegatingIcebergFactory delegate = new DelegatingIcebergFactory(planner, fakeCommitter);

    // Default ServiceLoader discovers IcebergProcessFactory, whose committers stamp
    // amoro.commit-token / amoro.process-id summaries and therefore support managed recovery.
    IcebergFormatLifecyclePlugin defaultPlugin = new IcebergFormatLifecyclePlugin();
    assertTrue(defaultPlugin.isManagedCommitRecoveryEnabled());
    assertTrue(defaultPlugin.supportsManagedCommitRecovery(TableFormat.ICEBERG));
    assertTrue(defaultPlugin.supportsManagedCommitRecovery(TableFormat.MIXED_ICEBERG));
    assertTrue(defaultPlugin.supportsManagedCommitRecovery(TableFormat.MIXED_HIVE));
    defaultPlugin.close();

    IcebergFormatLifecyclePlugin legacyPlugin = new IcebergFormatLifecyclePlugin(delegate);
    assertFalse(legacyPlugin.isManagedCommitRecoveryEnabled());
    assertFalse(legacyPlugin.supportsManagedCommitRecovery(TableFormat.ICEBERG));

    IcebergFormatLifecyclePlugin plugin = new IcebergFormatLifecyclePlugin(delegate, true);
    plugin.open(Collections.singletonMap("k", "v"));
    assertEquals("iceberg", plugin.name());
    assertTrue(plugin.isManagedCommitRecoveryEnabled());
    assertTrue(plugin.supportedFormats().contains(TableFormat.ICEBERG));
    assertTrue(plugin.supportedFormats().contains(TableFormat.MIXED_ICEBERG));
    assertTrue(plugin.supportedFormats().contains(TableFormat.MIXED_HIVE));
    assertTrue(plugin.supportsManagedCommitRecovery(TableFormat.ICEBERG));
    assertTrue(plugin.supportsManagedCommitRecovery(TableFormat.MIXED_ICEBERG));
    assertTrue(plugin.supportsManagedCommitRecovery(TableFormat.MIXED_HIVE));
    assertFalse(plugin.supportsManagedCommitRecovery(TableFormat.PAIMON));
    assertTrue(
        plugin.publicationProbe(TableFormat.ICEBERG) instanceof IcebergCommitPublicationProbe);
    assertTrue(
        plugin.publicationProbe(TableFormat.MIXED_ICEBERG) instanceof MixedCommitPublicationProbe);
    assertTrue(
        plugin.publicationProbe(TableFormat.MIXED_HIVE) instanceof MixedCommitPublicationProbe);
    assertSame(CommitPublicationProbe.UNSUPPORTED, plugin.publicationProbe(TableFormat.PAIMON));
    assertSame(ActionConflictPolicy.defaultBaseline(), plugin.conflictPolicy(TableFormat.ICEBERG));

    TableActionEvaluation evaluation =
        plugin.evaluate(ActionEvalContext.builder(runtime, TableActionClass.REWRITE_DATA).build());
    assertTrue(evaluation.isNecessary());
    assertEquals(0, delegate.createPlannerCalls.get());

    TableActionPlan plan =
        plugin.plan(
            ActionPlanContext.builder(runtime, evaluation.getDescriptor())
                .processId(77L)
                .expectedPinnedVersion(evaluation.getPinVersion())
                .build());
    assertTrue(plan.isReady());
    assertEquals(ExecutionMode.OPTIMIZER_TASKS, plan.getMode());
    assertEquals(1, delegate.createPlannerCalls.get());
    assertEquals(1, planner.closeCalls.get());

    // Version drift detection -> REPLAN_REQUIRED
    TableActionPlan drifted =
        plugin.plan(
            ActionPlanContext.builder(runtime, evaluation.getDescriptor())
                .processId(78L)
                .expectedPinnedVersion(TableVersionStamp.singleDomain(snapId + 1L, 999L))
                .build());
    assertTrue(drifted.isReplanRequired());
    assertEquals(2, planner.closeCalls.get());

    Optional<TableOptimizingCommitter> committer =
        plugin.createCommitter(
            ActionCommitContext.builder(icebergTable, evaluation.getDescriptor())
                .processId(77L)
                .targetVersionId(snapId)
                .successTasks(plan.getTasks())
                .build());
    assertTrue(committer.isPresent());
    assertSame(fakeCommitter, committer.get());

    plugin.close();
    assertTrue(delegate.closed);
  }

  @Test
  @DisplayName(
      "SPI providers initialize runtime, accept/reject stores, stamp commit tokens, and allowlist serialized graphs")
  void testIcebergDecouplingSpiAndCommitTokenStamping(@TempDir Path tempDir) throws Exception {
    boolean foundFactory = false;
    for (ProcessFactory pf : ServiceLoader.load(ProcessFactory.class)) {
      if (pf instanceof IcebergProcessFactory) {
        foundFactory = true;
      }
    }
    assertTrue(foundFactory, "ServiceLoader must discover IcebergProcessFactory");

    boolean foundMaintainer = false;
    for (TableMaintainerProvider provider : ServiceLoader.load(TableMaintainerProvider.class)) {
      if (provider instanceof IcebergTableMaintainerProvider) {
        foundMaintainer = true;
      }
    }
    assertTrue(foundMaintainer, "ServiceLoader must discover IcebergTableMaintainerProvider");

    IcebergFormatLifecyclePlugin defaultPlugin = new IcebergFormatLifecyclePlugin();
    defaultPlugin.initializeServerRuntime(new Configurations());
    assertNotNull(System.getProperty(SystemProperties.WORKER_THREAD_POOL_SIZE_PROP));

    // IcebergRuntimeSupport must reject raw Mixed sub-store tables when acting for
    // TableFormat.ICEBERG.
    IcebergRuntimeSupport icebergSupport = new IcebergRuntimeSupport(TableFormat.ICEBERG);
    Map<String, String> mixedStoreProps = new HashMap<>();
    mixedStoreProps.put(TableProperties.TABLE_FORMAT, TableFormat.MIXED_ICEBERG.name());
    mixedStoreProps.put(
        TableProperties.MIXED_FORMAT_TABLE_STORE, TableProperties.MIXED_FORMAT_TABLE_STORE_BASE);
    assertFalse(icebergSupport.acceptsRuntime(mixedStoreProps));
    assertTrue(
        new IcebergRuntimeSupport(TableFormat.MIXED_ICEBERG).acceptsRuntime(mixedStoreProps));

    // Real commit via createCommitter(ActionCommitContext) stamps amoro.process-id &
    // amoro.commit-token so IcebergCommitPublicationProbe resolves PUBLISHED.
    IcebergTable icebergTable = createHadoopIcebergTable(tempDir, "token_commit_iceberg");
    DataFile oldFile = dummyDataFile(tempDir, "old.parquet");
    icebergTable.originalTable().newAppend().appendFile(oldFile).commit();
    long snapId = icebergTable.originalTable().currentSnapshot().snapshotId();

    DataFile newFile = dummyDataFile(tempDir, "new.parquet");
    RewriteFilesInput icebergInput =
        new RewriteFilesInput(
            new DataFile[] {oldFile},
            new DataFile[0],
            new ContentFile<?>[0],
            new ContentFile<?>[0],
            icebergTable.originalTable());
    RewriteStageTask task = new RewriteStageTask(1L, "", icebergInput, Collections.emptyMap());
    task.setOutputBytes(
        SerializationUtil.simpleSerialize(
                new RewriteFilesOutput(
                    new DataFile[] {newFile}, new DeleteFile[0], Collections.emptyMap()))
            .array());

    ActionDescriptor descriptor =
        ActionDescriptor.builder(
                TableActionClass.REWRITE_DATA, "rewrite-data", ActionUrgency.REWRITE)
            .createdAtMillis(1000L)
            .build();
    long processId = 5150L;
    String commitToken = CommitReceipt.defaultCommitToken(processId);
    TableOptimizingCommitter committer =
        defaultPlugin
            .createCommitter(
                ActionCommitContext.builder(icebergTable, descriptor)
                    .processId(processId)
                    .commitToken(commitToken)
                    .targetVersionId(snapId)
                    .successTasks(Collections.singletonList(task))
                    .build())
            .orElseThrow(AssertionError::new);
    committer.commit();

    icebergTable.originalTable().refresh();
    Snapshot committedSnap = icebergTable.originalTable().currentSnapshot();
    assertEquals(
        Long.toString(processId),
        committedSnap.summary().get(IcebergCommitPublicationProbe.PROCESS_ID_SUMMARY_KEY));
    assertEquals(
        commitToken,
        committedSnap.summary().get(IcebergCommitPublicationProbe.COMMIT_TOKEN_SUMMARY_KEY));

    CommitReceipt receipt = CommitReceipt.empty(processId, 1L, commitToken, 10L);
    assertEquals(
        ProbeOutcome.PUBLISHED,
        defaultPlugin.publicationProbe(TableFormat.ICEBERG).probe(icebergTable, receipt));

    // Capture every deserialized non-JDK class in Iceberg and Mixed Keyed RewriteFilesInput graphs
    // and verify IcebergTaskRecoveryCodecProvider permits 100% of them.
    IcebergTaskRecoveryCodecProvider codecProvider = new IcebergTaskRecoveryCodecProvider();
    TaskRecoveryCodec codec =
        codecProvider.codecsByExecutorFactory().get(IcebergRewriteExecutorFactory.class.getName());
    assertNotNull(codec);
    assertAllSerializedClassesAllowed(codec, icebergInput);
    assertAllSerializedClassesAllowed(codec, task.getOutput());

    KeyedTable keyedTable = createHadoopMixedKeyedTable(tempDir, "codec_mixed");
    RewriteFilesInput mixedInput =
        new RewriteFilesInput(
            new DataFile[] {oldFile},
            new DataFile[0],
            new ContentFile<?>[0],
            new ContentFile<?>[0],
            keyedTable);
    assertAllSerializedClassesAllowed(codec, mixedInput);

    // Verify visited Iceberg ResolvingFileIO (file://, plus s3:// when AWS SDK is on classpath),
    // OSSFileIO, and Iceberg Metrics bounds resolve cleanly with zero java.* allowlist skipping.
    ResolvingFileIO resolvingFileIO = new ResolvingFileIO();
    Map<String, String> ioProps = new HashMap<>();
    ioProps.put("warehouse", tempDir.toUri().toString());
    ioProps.put("s3.endpoint", "http://127.0.0.1:9000");
    ioProps.put("s3.access-key-id", "test-ak");
    ioProps.put("s3.secret-access-key", "test-sk");
    ioProps.put("client.region", "us-east-1");
    resolvingFileIO.initialize(ioProps);
    resolvingFileIO.setConf(new Configuration());
    resolvingFileIO.newInputFile(tempDir.resolve("visited_local.parquet").toUri().toString());
    if (isClassPresent("software.amazon.awssdk.services.s3.S3Client")) {
      resolvingFileIO.newInputFile("s3://test-bucket/visited_s3.parquet");
    }
    assertAllSerializedClassesAllowed(codec, new AuthenticatedFileIOAdapter(resolvingFileIO));

    org.apache.iceberg.aliyun.oss.OSSFileIO ossFileIO =
        new org.apache.iceberg.aliyun.oss.OSSFileIO();
    Map<String, String> ossProps = new HashMap<>();
    ossProps.put("oss.endpoint", "http://127.0.0.1:9000");
    ossProps.put("client.access-key-id", "test-ak");
    ossProps.put("client.access-key-secret", "test-sk");
    ossFileIO.initialize(ossProps);
    assertAllSerializedClassesAllowed(codec, new AuthenticatedFileIOAdapter(ossFileIO));

    Metrics boundsMetrics =
        new Metrics(
            10L,
            Collections.singletonMap(1, 100L),
            Collections.singletonMap(1, 10L),
            Collections.singletonMap(1, 0L),
            Collections.singletonMap(1, 0L),
            Collections.singletonMap(1, ByteBuffer.wrap(new byte[] {1, 2})),
            Collections.singletonMap(1, ByteBuffer.wrap(new byte[] {3, 4})));
    DataFile metricsDataFile =
        DataFiles.builder(PartitionSpec.unpartitioned())
            .withPath(tempDir.resolve("with_bounds.parquet").toString())
            .withFileSizeInBytes(256L)
            .withMetrics(boundsMetrics)
            .build();
    assertAllSerializedClassesAllowed(
        codec,
        new RewriteFilesOutput(
            new DataFile[] {metricsDataFile}, new DeleteFile[0], Collections.emptyMap()));
    assertRejectsDisallowedPayload(codec, new PriorityQueue<>(Arrays.asList("a", "b")));

    defaultPlugin.close();
  }

  private static boolean isClassPresent(String className) {
    try {
      Class.forName(
          className, false, TestIcebergAndMixedControlPlaneAdapters.class.getClassLoader());
      return true;
    } catch (ClassNotFoundException | LinkageError ignored) {
      return false;
    }
  }

  private static void assertAllSerializedClassesAllowed(TaskRecoveryCodec codec, Object payload)
      throws Exception {
    ByteArrayOutputStream bos = new ByteArrayOutputStream();
    try (GZIPOutputStream gzip = new GZIPOutputStream(bos);
        ObjectOutputStream oos = new ObjectOutputStream(gzip)) {
      oos.writeObject(payload);
    }
    List<String> disallowed = new ArrayList<>();
    try (GZIPInputStream gunzip = new GZIPInputStream(new ByteArrayInputStream(bos.toByteArray()));
        ObjectInputStream ois =
            new ObjectInputStream(gunzip) {
              @Override
              protected Class<?> resolveClass(ObjectStreamClass desc)
                  throws IOException, ClassNotFoundException {
                String className = desc.getName();
                if (!codec.isClassAllowed(className)) {
                  disallowed.add(className);
                }
                return super.resolveClass(desc);
              }
            }) {
      assertNotNull(ois.readObject());
    }
    assertTrue(
        disallowed.isEmpty(),
        "Missing serialized classes from TaskRecoveryCodec allowlist: " + disallowed);
  }

  private static void assertRejectsDisallowedPayload(TaskRecoveryCodec codec, Object payload)
      throws Exception {
    ByteArrayOutputStream bos = new ByteArrayOutputStream();
    try (GZIPOutputStream gzip = new GZIPOutputStream(bos);
        ObjectOutputStream oos = new ObjectOutputStream(gzip)) {
      oos.writeObject(payload);
    }
    assertThrows(
        InvalidClassException.class,
        () -> {
          try (GZIPInputStream gunzip =
                  new GZIPInputStream(new ByteArrayInputStream(bos.toByteArray()));
              ObjectInputStream ois =
                  new ObjectInputStream(gunzip) {
                    @Override
                    protected Class<?> resolveClass(ObjectStreamClass desc)
                        throws IOException, ClassNotFoundException {
                      if (!codec.isClassAllowed(desc.getName())) {
                        throw new InvalidClassException(desc.getName(), "Denied");
                      }
                      return super.resolveClass(desc);
                    }
                  }) {
            ois.readObject();
          }
        });
  }

  private static IcebergTable createHadoopIcebergTable(Path tempDir, String name) {
    String location = tempDir.resolve(name).toUri().toString();
    HadoopTables tables = new HadoopTables(new Configuration());
    Table raw = tables.create(TEST_SCHEMA, PartitionSpec.unpartitioned(), location);
    return IcebergTable.newIcebergTable(
        TableIdentifier.of("test_iceberg", "db1", name),
        raw,
        TableMetaStore.EMPTY,
        Collections.emptyMap());
  }

  private static KeyedTable createHadoopMixedKeyedTable(Path tempDir, String name) {
    Map<String, String> catalogProps = new HashMap<>();
    catalogProps.put(
        CatalogMetaProperties.KEY_WAREHOUSE, tempDir.resolve(name + "_wh").toUri().toString());
    catalogProps.put(CatalogUtil.ICEBERG_CATALOG_TYPE, CatalogMetaProperties.CATALOG_TYPE_HADOOP);
    catalogProps.put(CatalogMetaProperties.TABLE_FORMATS, TableFormat.MIXED_ICEBERG.name());
    MixedFormatCatalog catalog =
        CatalogLoader.createCatalog(
            "test_mixed_" + name,
            CatalogMetaProperties.CATALOG_TYPE_HADOOP,
            catalogProps,
            TableMetaStore.EMPTY);
    catalog.createDatabase("db1");
    return catalog
        .newTableBuilder(TableIdentifier.of(catalog.name(), "db1", name), TEST_SCHEMA)
        .withPrimaryKeySpec(PrimaryKeySpec.builderFor(TEST_SCHEMA).addColumn("id").build())
        .create()
        .asKeyedTable();
  }

  private static DataFile dummyDataFile(Path tempDir, String filename) {
    return DataFiles.builder(PartitionSpec.unpartitioned())
        .withPath(tempDir.resolve(filename).toString())
        .withFileSizeInBytes(128L)
        .withRecordCount(10L)
        .build();
  }

  private static long commitWithDistinctTimestamp(
      Table table, Path tempDir, String filename, long minPreviousTimestamp)
      throws InterruptedException {
    while (System.currentTimeMillis() <= minPreviousTimestamp) {
      Thread.sleep(2L);
    }
    AppendFiles append = table.newAppend();
    append.appendFile(dummyDataFile(tempDir, filename));
    append.commit();
    return table.currentSnapshot().snapshotId();
  }

  private static void assertNullSafeSnapshotAbsence(Table table, long snapshotId) {
    assertEquals(null, table.snapshot(snapshotId), "Expected expired snapshot " + snapshotId);
  }

  private static TableMaintainerContext testMaintainerContext(
      boolean expireEnabled, int minCount, long snapshotTtlMinutes, long changeTtlMinutes) {
    TableConfiguration config = new TableConfiguration();
    config.setExpireSnapshotEnabled(expireEnabled);
    config.setSnapshotMinCount(minCount);
    config.setSnapshotTTLMinutes(snapshotTtlMinutes);
    config.setChangeDataTTLMinutes(changeTtlMinutes);
    config.setExpiringDataConfig(new DataExpirationConfig());
    config.setTagConfiguration(new TagConfiguration());
    return new TableMaintainerContext() {
      @Override
      public TableConfiguration getTableConfiguration() {
        return config;
      }

      @Override
      public MaintainerMetrics getMetrics() {
        return MaintainerMetrics.NOOP;
      }

      @Override
      public OptimizingInfo getOptimizingInfo() {
        return OptimizingInfo.EMPTY;
      }

      @Override
      public Set<String> getHiveLocationPaths() {
        return Collections.emptySet();
      }
    };
  }

  private static final class StubClosablePlanner implements TableOptimizingPlanner, AutoCloseable {
    private final long processId;
    private final long targetSnapshotId;
    private final java.util.List<StagedTaskDescriptor<?, ?, ?>> tasks;
    private final AtomicInteger closeCalls = new AtomicInteger();

    private StubClosablePlanner(
        long processId,
        long targetSnapshotId,
        java.util.List<? extends StagedTaskDescriptor<?, ?, ?>> tasks) {
      this.processId = processId;
      this.targetSnapshotId = targetSnapshotId;
      this.tasks = new java.util.ArrayList<>(tasks);
    }

    @Override
    public boolean isNecessary() {
      return true;
    }

    @Override
    @SuppressWarnings({"rawtypes", "unchecked"})
    public OptimizingPlanResult<?> plan() {
      return new OptimizingPlanResult(
          processId,
          OptimizingType.MINOR,
          System.currentTimeMillis(),
          targetSnapshotId,
          -1L,
          tasks,
          Collections.emptyMap(),
          Collections.emptyMap());
    }

    @Override
    public OptimizingType getOptimizingType() {
      return OptimizingType.MINOR;
    }

    @Override
    public long getProcessId() {
      return processId;
    }

    @Override
    public long getPlanTime() {
      return 1000L;
    }

    @Override
    public long getTargetSnapshotId() {
      return targetSnapshotId;
    }

    @Override
    public long getTargetChangeSnapshotId() {
      return -1L;
    }

    @Override
    public Map<String, Long> getFromSequence() {
      return Collections.emptyMap();
    }

    @Override
    public Map<String, Long> getToSequence() {
      return Collections.emptyMap();
    }

    @Override
    public void close() {
      closeCalls.incrementAndGet();
    }
  }

  private static final class DelegatingIcebergFactory implements ProcessFactory {
    private final TableOptimizingPlanner planner;
    private final TableOptimizingCommitter committer;
    private final AtomicInteger createPlannerCalls = new AtomicInteger();
    private boolean closed;

    private DelegatingIcebergFactory(
        TableOptimizingPlanner planner, TableOptimizingCommitter committer) {
      this.planner = planner;
      this.committer = committer;
    }

    @Override
    public String name() {
      return "iceberg";
    }

    @Override
    public void open(Map<String, String> properties) {}

    @Override
    public void close() {
      this.closed = true;
    }

    @Override
    public Set<TableFormat> supportedFormats() {
      return new HashSet<>(
          Arrays.asList(TableFormat.ICEBERG, TableFormat.MIXED_ICEBERG, TableFormat.MIXED_HIVE));
    }

    @Override
    public Map<TableFormat, Set<Action>> supportedActions() {
      Map<TableFormat, Set<Action>> map = new HashMap<>();
      Set<Action> maintenance = Collections.singleton(IcebergActions.EXPIRE_SNAPSHOTS);
      for (TableFormat format : supportedFormats()) {
        map.put(format, maintenance);
      }
      return map;
    }

    @Override
    public boolean isOptimizingEligible(TableRuntime tableRuntime) {
      return true;
    }

    @Override
    public TableOptimizingPlanner createPlanner(
        TableRuntime tableRuntime,
        AmoroTable<?> table,
        double availableCore,
        long maxInputSizePerThread) {
      createPlannerCalls.incrementAndGet();
      return planner;
    }

    @Override
    public TableOptimizingCommitter createCommitter(
        AmoroTable<?> table,
        long targetSnapshotId,
        long targetChangeSnapshotId,
        java.util.Collection<? extends StagedTaskDescriptor<?, ?, ?>> successTasks,
        Map<String, Long> fromSequence,
        Map<String, Long> toSequence) {
      return committer;
    }

    @Override
    public Optional<TableProcess> trigger(TableRuntime tableRuntime, Action action) {
      return Optional.empty();
    }

    @Override
    public TableProcess recover(TableRuntime tableRuntime, TableProcessStore store)
        throws RecoverProcessFailedException {
      throw new RecoverProcessFailedException("unused");
    }

    @Override
    public void availableExecuteEngines(java.util.Collection<ExecuteEngine> allAvailableEngines) {}
  }
}
