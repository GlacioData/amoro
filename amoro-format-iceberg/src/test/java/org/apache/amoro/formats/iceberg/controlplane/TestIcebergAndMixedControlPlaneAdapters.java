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
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;
import static org.mockito.Mockito.withSettings;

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
import org.apache.amoro.controlplane.spi.CapabilityTag;
import org.apache.amoro.controlplane.spi.CleanupTimestampField;
import org.apache.amoro.controlplane.spi.CommitPublicationProbe;
import org.apache.amoro.controlplane.spi.CommitPublicationProbe.ProbeOutcome;
import org.apache.amoro.controlplane.spi.CommitReceipt;
import org.apache.amoro.controlplane.spi.DomainVersionedSnapshot;
import org.apache.amoro.controlplane.spi.ExecutionMode;
import org.apache.amoro.controlplane.spi.ExecutionRequirement;
import org.apache.amoro.controlplane.spi.FormatLifecyclePlugin;
import org.apache.amoro.controlplane.spi.LocalActionExecutionContext;
import org.apache.amoro.controlplane.spi.LocalMaintenanceSpec;
import org.apache.amoro.controlplane.spi.PinExclusionCapability;
import org.apache.amoro.controlplane.spi.StandardMaintenanceOp;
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
import org.apache.amoro.formats.iceberg.optimizing.UnKeyedTableCommit;
import org.apache.amoro.formats.mixed.MixedSnapshot;
import org.apache.amoro.formats.mixed.MixedTable;
import org.apache.amoro.io.AuthenticatedFileIO;
import org.apache.amoro.io.AuthenticatedFileIOAdapter;
import org.apache.amoro.io.AuthenticatedFileIOs;
import org.apache.amoro.maintainer.MaintainerMetrics;
import org.apache.amoro.maintainer.OptimizingInfo;
import org.apache.amoro.maintainer.TableMaintainerContext;
import org.apache.amoro.maintainer.TableMaintainerProvider;
import org.apache.amoro.mixed.CatalogLoader;
import org.apache.amoro.mixed.MixedFormatCatalog;
import org.apache.amoro.op.OverwriteBaseFiles;
import org.apache.amoro.optimizing.IcebergRewriteExecutorFactory;
import org.apache.amoro.optimizing.OptimizationContext;
import org.apache.amoro.optimizing.OptimizingType;
import org.apache.amoro.optimizing.RewriteFilesInput;
import org.apache.amoro.optimizing.RewriteFilesOutput;
import org.apache.amoro.optimizing.RewriteStageTask;
import org.apache.amoro.optimizing.TableOptimizingCommitter;
import org.apache.amoro.process.ProcessFactory;
import org.apache.amoro.properties.CatalogMetaProperties;
import org.apache.amoro.table.KeyedTable;
import org.apache.amoro.table.PrimaryKeySpec;
import org.apache.amoro.table.TableCleanupState;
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
import org.apache.iceberg.DeleteFiles;
import org.apache.iceberg.FileMetadata;
import org.apache.iceberg.Metrics;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.RewriteFiles;
import org.apache.iceberg.RowDelta;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.SystemProperties;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableScan;
import org.apache.iceberg.exceptions.CommitFailedException;
import org.apache.iceberg.exceptions.CommitStateUnknownException;
import org.apache.iceberg.exceptions.ValidationException;
import org.apache.iceberg.hadoop.HadoopTables;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.CloseableIterator;
import org.apache.iceberg.io.FileInfo;
import org.apache.iceberg.io.ResolvingFileIO;
import org.apache.iceberg.io.SupportsPrefixOperations;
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
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.FileTime;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.PriorityQueue;
import java.util.ServiceLoader;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.zip.GZIPInputStream;
import java.util.zip.GZIPOutputStream;

/**
 * Unit and integration tests for native Iceberg and Mixed-Format control-plane SPI adapters and
 * pin-aware maintainers ({@code PR-06} / {@code S010-PR4}).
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
    assertEquals(
        IcebergTableMaintainer.OUTCOME_SKIPPED_DEFERRED,
        expiredCounts.get(IcebergTableMaintainer.OUTCOME_KEY));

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
    Map<String, String> mixedDeferredCounts =
        mixedMaintainer.expireSnapshots(Collections.singletonList(mixedPin));
    assertEquals("0", mixedDeferredCounts.get("snapshot-files-cleaned"));
    assertEquals(
        IcebergTableMaintainer.OUTCOME_SKIPPED_DEFERRED,
        mixedDeferredCounts.get(IcebergTableMaintainer.OUTCOME_KEY));
    keyedTable.refresh();
    assertNotNull(keyedTable.baseTable().snapshot(base2Pinned));
    assertNotNull(keyedTable.baseTable().snapshot(base1));
  }

  @Test
  @DisplayName(
      "Mixed partial deferral retains SKIPPED_DEFERRED alongside cleaned snapshot count (#4)")
  void testMixedPartialDeferralRetainsSkippedDeferredOutcome(@TempDir Path tempDir)
      throws Exception {
    KeyedTable keyedTable = createHadoopMixedKeyedTable(tempDir, "mixed_partial_defer");
    DataFile baseOld = dummyDataFile(tempDir, "base_old.parquet");
    keyedTable.baseTable().newAppend().appendFile(baseOld).commit();
    long base1Ts = keyedTable.baseTable().currentSnapshot().timestampMillis();
    while (System.currentTimeMillis() <= base1Ts) {
      Thread.sleep(2L);
    }
    keyedTable.baseTable().newDelete().deleteFile(baseOld).commit();
    long base2Ts = keyedTable.baseTable().currentSnapshot().timestampMillis();
    commitWithDistinctTimestamp(keyedTable.baseTable(), tempDir, "base_new.parquet", base2Ts);

    long chg1 = commitWithDistinctTimestamp(keyedTable.changeTable(), tempDir, "chg1.parquet", 0L);
    long chg2Pinned =
        commitWithDistinctTimestamp(
            keyedTable.changeTable(),
            tempDir,
            "chg2.parquet",
            keyedTable.changeTable().snapshot(chg1).timestampMillis());
    long chg3Latest =
        commitWithDistinctTimestamp(
            keyedTable.changeTable(),
            tempDir,
            "chg3.parquet",
            keyedTable.changeTable().snapshot(chg2Pinned).timestampMillis());
    keyedTable
        .changeTable()
        .manageSnapshots()
        .setMaxSnapshotAgeMs("main", 1L)
        .setMinSnapshotsToKeep("main", 1)
        .commit();
    Thread.sleep(5L);

    VersionPin changePin =
        VersionPin.of(
            33L,
            TableActionClass.REWRITE_DATA,
            TableVersionStamp.CHANGE_DOMAIN,
            chg2Pinned,
            keyedTable.changeTable().snapshot(chg2Pinned).timestampMillis(),
            keyedTable.changeTable().snapshot(chg3Latest).timestampMillis());

    MixedTableMaintainer mixedMaintainer =
        new MixedTableMaintainer(keyedTable, testMaintainerContext(true, 1, 0L, 0L));
    Map<String, String> summary =
        mixedMaintainer.expireSnapshots(Collections.singletonList(changePin));
    assertTrue(
        Long.parseLong(summary.get("snapshot-files-cleaned")) > 0L,
        "Base store should still clean eligible snapshots");
    assertEquals(
        IcebergTableMaintainer.OUTCOME_SKIPPED_DEFERRED,
        summary.get(IcebergTableMaintainer.OUTCOME_KEY),
        "Partial deferral on change store must retain SKIPPED_DEFERRED outcome");
    keyedTable.refresh();
    assertNotNull(keyedTable.changeTable().snapshot(chg2Pinned));
  }

  @Test
  @DisplayName(
      "clean-orphan-files defers cleanly when active VersionPins cannot be resolved in table snapshots (#2)")
  void testOrphanCleanVerifiesActivePinResolvability(@TempDir Path tempDir) throws Exception {
    IcebergTable icebergAmoroTable = createHadoopIcebergTable(tempDir, "iceberg_orphan_pin");
    Table icebergTable = icebergAmoroTable.originalTable();
    long snap1 = commitWithDistinctTimestamp(icebergTable, tempDir, "o1.parquet", 0L);

    Path icebergRoot = tempDir.resolve("iceberg_orphan_pin");
    Path dataOrphan = icebergRoot.resolve("data").resolve("orphan-data.parquet");
    Path metaOrphan = icebergRoot.resolve("metadata").resolve("orphan-meta.avro");
    Files.createDirectories(dataOrphan.getParent());
    Files.write(dataOrphan, Collections.singletonList("orphan-data"));
    Files.write(metaOrphan, Collections.singletonList("orphan-meta"));
    FileTime staleTime = FileTime.fromMillis(System.currentTimeMillis() - 60_000L);
    Files.setLastModifiedTime(dataOrphan, staleTime);
    Files.setLastModifiedTime(metaOrphan, staleTime);

    TableConfiguration orphanCfg = new TableConfiguration();
    orphanCfg.setCleanOrphanEnabled(true);
    orphanCfg.setOrphanExistingMinutes(0L);
    AtomicReference<List<VersionPin>> activePins =
        new AtomicReference<>(
            Collections.singletonList(
                VersionPin.of(
                    71L,
                    TableActionClass.REWRITE_DATA,
                    TableVersionStamp.DEFAULT_DOMAIN,
                    999_999_999L,
                    0L,
                    0L)));
    TableMaintainerContext pinCtx =
        new TableMaintainerContext() {
          @Override
          public TableConfiguration getTableConfiguration() {
            return orphanCfg;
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

          @Override
          public List<VersionPin> getActiveVersionPins(String versionDomain) {
            return TableVersionStamp.DEFAULT_DOMAIN.equals(versionDomain)
                ? activePins.get()
                : Collections.emptyList();
          }
        };

    IcebergTableMaintainer maintainer =
        new IcebergTableMaintainer(icebergTable, icebergAmoroTable.id(), pinCtx);
    Map<String, String> deferred = maintainer.cleanOrphanFiles();
    assertEquals("0", deferred.get("orphan-data-files-cleaned"));
    assertEquals("0", deferred.get("orphan-metadata-files-cleaned"));
    assertEquals(
        IcebergTableMaintainer.OUTCOME_SKIPPED_DEFERRED,
        deferred.get(IcebergTableMaintainer.OUTCOME_KEY));
    assertTrue(Files.exists(dataOrphan));
    assertTrue(Files.exists(metaOrphan));

    // When active pin resolves to a live snapshot, cleanOrphanFiles proceeds and cleans orphans.
    activePins.set(
        Collections.singletonList(
            VersionPin.of(
                71L,
                TableActionClass.REWRITE_DATA,
                TableVersionStamp.DEFAULT_DOMAIN,
                snap1,
                0L,
                0L)));
    Map<String, String> cleaned = maintainer.cleanOrphanFiles();
    assertNull(cleaned.get(IcebergTableMaintainer.OUTCOME_KEY));
    assertEquals("1", cleaned.get("orphan-data-files-cleaned"));
    assertEquals("1", cleaned.get("orphan-metadata-files-cleaned"));
    assertFalse(Files.exists(dataOrphan));
    assertFalse(Files.exists(metaOrphan));

    // Mixed keyed table: unresolvable CHANGE_DOMAIN pin must propagate SKIPPED_DEFERRED upward.
    KeyedTable keyedTable = createHadoopMixedKeyedTable(tempDir, "mixed_orphan_pin");
    commitWithDistinctTimestamp(keyedTable.baseTable(), tempDir, "mo_base.parquet", 0L);
    commitWithDistinctTimestamp(keyedTable.changeTable(), tempDir, "mo_chg.parquet", 0L);
    Path changeOrphan =
        java.nio.file.Paths.get(java.net.URI.create(keyedTable.changeTable().location()))
            .resolve("data")
            .resolve("orphan-chg.parquet");
    Files.createDirectories(changeOrphan.getParent());
    Files.write(changeOrphan, Collections.singletonList("orphan-chg"));
    Files.setLastModifiedTime(changeOrphan, staleTime);

    AtomicReference<List<VersionPin>> mixedChangePins =
        new AtomicReference<>(
            Collections.singletonList(
                VersionPin.of(
                    72L,
                    TableActionClass.REWRITE_DATA,
                    TableVersionStamp.CHANGE_DOMAIN,
                    888_888_888L,
                    0L,
                    0L)));
    TableMaintainerContext mixedPinCtx =
        new TableMaintainerContext() {
          @Override
          public TableConfiguration getTableConfiguration() {
            return orphanCfg;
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

          @Override
          public List<VersionPin> getActiveVersionPins(String versionDomain) {
            return TableVersionStamp.CHANGE_DOMAIN.equals(versionDomain)
                ? mixedChangePins.get()
                : Collections.emptyList();
          }
        };

    MixedTableMaintainer mixedMaintainer = new MixedTableMaintainer(keyedTable, mixedPinCtx);
    Map<String, String> mixedDeferred = mixedMaintainer.cleanOrphanFiles();
    assertEquals(
        IcebergTableMaintainer.OUTCOME_SKIPPED_DEFERRED,
        mixedDeferred.get(IcebergTableMaintainer.OUTCOME_KEY));
    assertEquals("0", mixedDeferred.get("orphan-data-files-cleaned"));
    assertTrue(Files.exists(changeOrphan));
  }

  @Test
  @DisplayName(
      "SupportsPrefixOperations Hive exclusion normalizes URI/trailing-slash boundaries and orphan delete failures fail loud (#3, #9, #12)")
  void testPrefixHiveExclusionDeleteFailureAndCloseableScan(@TempDir Path tempDir)
      throws Exception {
    // #3: Prefix-based FileIO must protect Hive directory and descendants with boundary safety.
    KeyedTable keyedTable = createHadoopMixedKeyedTable(tempDir, "mixed_prefix_hive");
    org.apache.amoro.table.BaseTable baseSpy = org.mockito.Mockito.spy(keyedTable.baseTable());
    when(baseSpy.location()).thenReturn("s3://bucket/table");
    KeyedTable keyedSpy = org.mockito.Mockito.spy(keyedTable);
    when(keyedSpy.baseTable()).thenReturn(baseSpy);

    Set<String> deletedByPrefix = new HashSet<>();
    AuthenticatedFileIO prefixIo =
        mock(
            AuthenticatedFileIO.class,
            withSettings().extraInterfaces(SupportsPrefixOperations.class));
    SupportsPrefixOperations prefixOps = (SupportsPrefixOperations) prefixIo;
    when(prefixIo.supportFileSystemOperations()).thenReturn(false);
    when(prefixIo.supportPrefixOperations()).thenReturn(true);
    when(prefixIo.asPrefixFileIO()).thenReturn(prefixOps);
    when(prefixIo.supportBulkOperations()).thenReturn(false);
    when(prefixOps.listPrefix("s3://bucket/table/data"))
        .thenReturn(
            Arrays.asList(
                new FileInfo("s3://bucket/table/data/hive/f.parquet", 10L, 1L),
                new FileInfo("s3://bucket/table/data/hive/sub/f2.parquet", 10L, 1L),
                new FileInfo("s3://bucket/table/data/hive2/f3.parquet", 10L, 1L)));
    org.mockito.Mockito.doAnswer(
            inv -> {
              deletedByPrefix.add(inv.getArgument(0));
              return null;
            })
        .when(prefixIo)
        .deleteFile(any(String.class));
    when(baseSpy.io()).thenReturn(prefixIo);

    TableConfiguration hiveCfg = new TableConfiguration();
    hiveCfg.setCleanOrphanEnabled(true);
    hiveCfg.setOrphanExistingMinutes(0L);
    TableMaintainerContext hiveCtx =
        new TableMaintainerContext() {
          @Override
          public TableConfiguration getTableConfiguration() {
            return hiveCfg;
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
            return Collections.singleton("/table/data/hive/");
          }
        };

    MixedTableMaintainer hiveMaintainer = new MixedTableMaintainer(keyedSpy, hiveCtx);
    int cleaned =
        hiveMaintainer.getBaseMaintainer().cleanContentFiles(1000L, MaintainerMetrics.NOOP);
    assertEquals(1, cleaned);
    assertEquals(Collections.singleton("s3://bucket/table/data/hive2/f3.parquet"), deletedByPrefix);
    assertTrue(
        hiveMaintainer
            .getBaseMaintainer()
            .expireSnapshotNeedToExcludeFiles()
            .contains("/table/data/hive"));

    // #9: Partial or total orphan file deletion failures must throw instead of succeeding.
    IcebergTable icebergOrphanFail = createHadoopIcebergTable(tempDir, "iceberg_orphan_fail");
    Table rawFailTable = icebergOrphanFail.originalTable();
    commitWithDistinctTimestamp(rawFailTable, tempDir, "live_ok.parquet", 0L);
    Path failOrphan =
        tempDir.resolve("iceberg_orphan_fail").resolve("data").resolve("undeletable.parquet");
    Files.createDirectories(failOrphan.getParent());
    Files.write(failOrphan, Collections.singletonList("locked"));
    Files.setLastModifiedTime(
        failOrphan, FileTime.fromMillis(System.currentTimeMillis() - 60_000L));

    AuthenticatedFileIO failingIo =
        org.mockito.Mockito.spy(AuthenticatedFileIOs.buildHadoopFileIO(TableMetaStore.EMPTY));
    doThrow(new RuntimeException("simulated delete IO failure"))
        .when(failingIo)
        .deleteFile(any(String.class));
    Table spiedFailTable = org.mockito.Mockito.spy(rawFailTable);
    when(spiedFailTable.io()).thenReturn(failingIo);
    AtomicInteger recordedExpected = new AtomicInteger();
    AtomicInteger recordedDeleted = new AtomicInteger();
    TableMaintainerContext failCtx =
        new TableMaintainerContext() {
          @Override
          public TableConfiguration getTableConfiguration() {
            return hiveCfg;
          }

          @Override
          public MaintainerMetrics getMetrics() {
            return new MaintainerMetrics() {
              @Override
              public void recordOrphanDataFilesCleaned(int expected, int deleted) {
                recordedExpected.set(expected);
                recordedDeleted.set(deleted);
              }

              @Override
              public void recordOrphanMetadataFilesCleaned(int expected, int deleted) {}
            };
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
    IcebergTableMaintainer failMaintainer =
        new IcebergTableMaintainer(spiedFailTable, icebergOrphanFail.id(), failCtx);
    IllegalStateException deleteErr =
        assertThrows(IllegalStateException.class, failMaintainer::cleanOrphanFiles);
    assertTrue(deleteErr.getMessage().contains("0 of 1"));
    assertEquals(1, recordedExpected.get());
    assertEquals(0, recordedDeleted.get());

    // #12: expireData / fileScan closes underlying planFiles CloseableIterable reliably.
    Schema expireSchema =
        new Schema(
            Types.NestedField.required(1, "id", Types.LongType.get()),
            Types.NestedField.required(2, "ts", Types.TimestampType.withoutZone()));
    Table expireTable =
        new HadoopTables(new Configuration())
            .create(
                expireSchema,
                PartitionSpec.unpartitioned(),
                tempDir.resolve("iceberg_closeable_scan").toUri().toString());
    expireTable.newAppend().appendFile(dummyDataFile(tempDir, "close_scan.parquet")).commit();
    DataExpirationConfig expireCfg = new DataExpirationConfig();
    expireCfg.setEnabled(true);
    expireCfg.setExpirationField("ts");
    expireCfg.setExpirationLevel(DataExpirationConfig.ExpireLevel.FILE);
    expireCfg.setDateTimePattern("yyyy-MM-dd");
    expireCfg.setNumberDateFormat(IcebergTableMaintainer.EXPIRE_TIMESTAMP_MS);
    expireCfg.setRetentionTime(1000L);
    expireCfg.setBaseOnRule(DataExpirationConfig.BaseOnRule.CURRENT_TIME);
    TableConfiguration expireTableCfg = new TableConfiguration();
    expireTableCfg.setExpiringDataConfig(expireCfg);

    AtomicBoolean tasksClosed = new AtomicBoolean(false);
    Table spiedExpireTable = org.mockito.Mockito.spy(expireTable);
    TableScan realScan = expireTable.newScan();
    TableScan spiedScan = org.mockito.Mockito.spy(realScan);
    org.mockito.Mockito.doReturn(spiedScan).when(spiedScan).filter(any());
    org.mockito.Mockito.doReturn(spiedScan).when(spiedScan).includeColumnStats();
    org.mockito.Mockito.doReturn(spiedScan)
        .when(spiedScan)
        .useSnapshot(org.mockito.ArgumentMatchers.anyLong());
    org.mockito.Mockito.doAnswer(
            inv -> {
              CloseableIterable<org.apache.iceberg.FileScanTask> delegateTasks =
                  expireTable
                      .newScan()
                      .includeColumnStats()
                      .useSnapshot(expireTable.currentSnapshot().snapshotId())
                      .planFiles();
              return new CloseableIterable<org.apache.iceberg.FileScanTask>() {
                @Override
                public CloseableIterator<org.apache.iceberg.FileScanTask> iterator() {
                  return delegateTasks.iterator();
                }

                @Override
                public void close() throws IOException {
                  tasksClosed.set(true);
                  delegateTasks.close();
                }
              };
            })
        .when(spiedScan)
        .planFiles();
    org.mockito.Mockito.doReturn(spiedScan).when(spiedExpireTable).newScan();

    IcebergTableMaintainer expireScanMaintainer =
        new IcebergTableMaintainer(
            spiedExpireTable, icebergOrphanFail.id(), contextWithConfig(expireTableCfg));
    expireScanMaintainer.expireData();
    assertTrue(tasksClosed.get(), "expireData must close underlying planFiles CloseableIterable");
  }

  @Test
  @DisplayName(
      "Full TableMaintainerContext.getActiveVersionPins with retentionOrderMillis=0 protects Iceberg/Mixed tables and marks SKIPPED_DEFERRED")
  void testFullActiveVersionPinsWithZeroRetentionOrderAndOutcome(@TempDir Path tempDir)
      throws Exception {
    // Iceberg table: snap1 (old) -> snap2Pinned -> snap3Latest
    IcebergTable icebergAmoroTable = createHadoopIcebergTable(tempDir, "iceberg_zero_order_pin");
    Table icebergTable = icebergAmoroTable.originalTable();
    long snap1 = commitWithDistinctTimestamp(icebergTable, tempDir, "z1.parquet", 0L);
    long snap2Pinned =
        commitWithDistinctTimestamp(
            icebergTable, tempDir, "z2.parquet", icebergTable.snapshot(snap1).timestampMillis());
    commitWithDistinctTimestamp(
        icebergTable, tempDir, "z3.parquet", icebergTable.snapshot(snap2Pinned).timestampMillis());

    // Simulate DefaultTableMaintainerContext alias + unknown creation order
    // (retentionOrderMillis=0)
    VersionPin zeroOrderPin =
        VersionPin.of(
            41L, TableActionClass.REWRITE_DATA, TableVersionStamp.BASE_DOMAIN, snap2Pinned, 0L, 0L);
    AtomicReference<List<VersionPin>> activeIcebergPins =
        new AtomicReference<>(Collections.singletonList(zeroOrderPin));
    TableMaintainerContext baseTemplate = testMaintainerContext(true, 1, 0L, 0L);
    TableMaintainerContext fullPinContext =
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
            return OptimizingInfo.EMPTY;
          }

          @Override
          public Set<String> getHiveLocationPaths() {
            return Collections.emptySet();
          }

          @Override
          public List<VersionPin> getActiveVersionPins() {
            return activeIcebergPins.get();
          }

          @Override
          public List<VersionPin> getActiveVersionPins(String versionDomain) {
            if (TableVersionStamp.DEFAULT_DOMAIN.equals(versionDomain)
                || TableVersionStamp.BASE_DOMAIN.equals(versionDomain)) {
              return activeIcebergPins.get();
            }
            return Collections.emptyList();
          }
        };

    IcebergTableMaintainer icebergMaintainer =
        new IcebergTableMaintainer(icebergTable, icebergAmoroTable.id(), fullPinContext);
    Map<String, String> deferredSummary = icebergMaintainer.expireSnapshots();
    assertEquals("0", deferredSummary.get("snapshot-files-cleaned"));
    assertEquals(
        IcebergTableMaintainer.OUTCOME_SKIPPED_DEFERRED,
        deferredSummary.get(IcebergTableMaintainer.OUTCOME_KEY));
    icebergTable.refresh();
    assertNotNull(
        icebergTable.snapshot(snap1),
        "Conservative retentionOrderMillis=0 pin must clamp cutoff below 0 and defer snap1 too");
    assertNotNull(icebergTable.snapshot(snap2Pinned));

    // Releasing pin allows normal expiration with no SKIPPED_DEFERRED marker
    activeIcebergPins.set(Collections.emptyList());
    Thread.sleep(2L);
    Map<String, String> clearedSummary = icebergMaintainer.expireSnapshots();
    assertNull(clearedSummary.get(IcebergTableMaintainer.OUTCOME_KEY));
    icebergTable.refresh();
    assertNullSafeSnapshotAbsence(icebergTable, snap1);
    assertNullSafeSnapshotAbsence(icebergTable, snap2Pinned);

    // Mixed keyed table: separate BASE_DOMAIN & CHANGE_DOMAIN zero-order pins via full pin view
    KeyedTable keyedTable = createHadoopMixedKeyedTable(tempDir, "mixed_zero_order_pin");
    long base1 = commitWithDistinctTimestamp(keyedTable.baseTable(), tempDir, "zb1.parquet", 0L);
    long base2Pinned =
        commitWithDistinctTimestamp(
            keyedTable.baseTable(),
            tempDir,
            "zb2.parquet",
            keyedTable.baseTable().snapshot(base1).timestampMillis());
    commitWithDistinctTimestamp(
        keyedTable.baseTable(),
        tempDir,
        "zb3.parquet",
        keyedTable.baseTable().snapshot(base2Pinned).timestampMillis());

    long chg1 = commitWithDistinctTimestamp(keyedTable.changeTable(), tempDir, "zc1.parquet", 0L);
    long chg2Pinned =
        commitWithDistinctTimestamp(
            keyedTable.changeTable(),
            tempDir,
            "zc2.parquet",
            keyedTable.changeTable().snapshot(chg1).timestampMillis());
    commitWithDistinctTimestamp(
        keyedTable.changeTable(),
        tempDir,
        "zc3.parquet",
        keyedTable.changeTable().snapshot(chg2Pinned).timestampMillis());

    VersionPin zeroBasePin =
        VersionPin.of(
            42L, TableActionClass.REWRITE_DATA, TableVersionStamp.BASE_DOMAIN, base2Pinned, 0L, 0L);
    VersionPin zeroChangePin =
        VersionPin.of(
            43L,
            TableActionClass.REWRITE_DATA,
            TableVersionStamp.CHANGE_DOMAIN,
            chg2Pinned,
            0L,
            0L);
    AtomicReference<List<VersionPin>> mixedPins =
        new AtomicReference<>(Arrays.asList(zeroBasePin, zeroChangePin));
    TableMaintainerContext mixedFullPinCtx =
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
            return OptimizingInfo.EMPTY;
          }

          @Override
          public Set<String> getHiveLocationPaths() {
            return Collections.emptySet();
          }

          @Override
          public List<VersionPin> getActiveVersionPins() {
            return mixedPins.get();
          }
        };

    MixedTableMaintainer mixedMaintainer = new MixedTableMaintainer(keyedTable, mixedFullPinCtx);
    Map<String, String> mixedDeferred = mixedMaintainer.expireSnapshots();
    assertEquals("0", mixedDeferred.get("snapshot-files-cleaned"));
    assertEquals(
        IcebergTableMaintainer.OUTCOME_SKIPPED_DEFERRED,
        mixedDeferred.get(IcebergTableMaintainer.OUTCOME_KEY));
    keyedTable.refresh();
    assertNotNull(keyedTable.baseTable().snapshot(base1));
    assertNotNull(keyedTable.baseTable().snapshot(base2Pinned));
    assertNotNull(keyedTable.changeTable().snapshot(chg1));
    assertNotNull(keyedTable.changeTable().snapshot(chg2Pinned));

    // Release all pins -> clean progresses without SKIPPED_DEFERRED marker
    mixedPins.set(Collections.emptyList());
    Thread.sleep(2L);
    Map<String, String> mixedCleared = mixedMaintainer.expireSnapshots();
    assertNull(mixedCleared.get(IcebergTableMaintainer.OUTCOME_KEY));
    keyedTable.refresh();
    assertNullSafeSnapshotAbsence(keyedTable.baseTable(), base1);
    assertNullSafeSnapshotAbsence(keyedTable.baseTable(), base2Pinned);
    assertNullSafeSnapshotAbsence(keyedTable.changeTable(), chg1);
    assertNullSafeSnapshotAbsence(keyedTable.changeTable(), chg2Pinned);

    // Subsequent empty no-op run also reports 0 without SKIPPED_DEFERRED outcome
    Map<String, String> noOpSummary = mixedMaintainer.expireSnapshots();
    assertEquals("0", noOpSummary.get("snapshot-files-cleaned"));
    assertNull(noOpSummary.get(IcebergTableMaintainer.OUTCOME_KEY));
  }

  @Test
  @DisplayName(
      "Maintainers and VersionPinRetentionGuard propagate real failures instead of swallowing exceptions")
  void testMaintainersPropagateExecutionFailuresWithoutSwallowing(@TempDir Path tempDir)
      throws Exception {
    // 1. VersionPinRetentionGuard.canSafelyExpireSnapshots must propagate catalog I/O errors
    Table brokenRefsTable = mock(Table.class);
    when(brokenRefsTable.refs()).thenThrow(new IllegalStateException("catalog refs failure"));
    VersionPin activePin =
        VersionPin.of(
            1L, TableActionClass.REWRITE_DATA, TableVersionStamp.DEFAULT_DOMAIN, 9L, 5L, 5L);
    assertThrows(
        IllegalStateException.class,
        () ->
            VersionPinRetentionGuard.canSafelyExpireSnapshots(
                brokenRefsTable,
                1L,
                Collections.singletonList(activePin),
                TableVersionStamp.DEFAULT_DOMAIN));

    // 2. IcebergTableMaintainer.cleanDanglingDeleteFiles propagates RewriteFiles
    // ValidationException
    IcebergTable icebergDangling = createHadoopIcebergTable(tempDir, "iceberg_dangling_fail");
    Table rawDangling = icebergDangling.originalTable();
    DataFile liveData = dummyDataFile(tempDir, "live_for_del.parquet");
    DeleteFile danglingDelete =
        FileMetadata.deleteFileBuilder(PartitionSpec.unpartitioned())
            .ofPositionDeletes()
            .withPath(tempDir.resolve("dangling-del.parquet").toString())
            .withFileSizeInBytes(64L)
            .withRecordCount(1L)
            .build();
    RowDelta rowDelta = rawDangling.newRowDelta();
    rowDelta.addRows(liveData);
    rowDelta.addDeletes(danglingDelete);
    rowDelta.commit();
    // Mark empty no-op vs failure: remove data file so delete file becomes dangling, then spy
    // commit
    rawDangling.newDelete().deleteFile(liveData).commit();

    Table spyTable = org.mockito.Mockito.spy(rawDangling);
    RewriteFiles failingRewrite = mock(RewriteFiles.class);
    when(failingRewrite.rewriteFiles(any(), any(), any(), any())).thenReturn(failingRewrite);
    when(failingRewrite.set(any(), any())).thenReturn(failingRewrite);
    doThrow(new ValidationException("simulated dangling delete commit conflict"))
        .when(failingRewrite)
        .commit();
    when(spyTable.newRewrite()).thenReturn(failingRewrite);

    TableConfiguration danglingConfig = new TableConfiguration();
    danglingConfig.setDeleteDanglingDeleteFilesEnabled(true);
    TableMaintainerContext danglingContext = contextWithConfig(danglingConfig);
    IcebergTableMaintainer danglingMaintainer =
        new IcebergTableMaintainer(spyTable, icebergDangling.id(), danglingContext);
    assertThrows(ValidationException.class, danglingMaintainer::cleanDanglingDeleteFiles);

    // 3. IcebergTableMaintainer.expireData propagates failures instead of returning empty map
    DataExpirationConfig dataExpireCfg = new DataExpirationConfig();
    dataExpireCfg.setEnabled(true);
    dataExpireCfg.setExpirationField("ts");
    dataExpireCfg.setExpirationLevel(DataExpirationConfig.ExpireLevel.FILE);
    dataExpireCfg.setDateTimePattern("yyyy-MM-dd");
    dataExpireCfg.setNumberDateFormat(IcebergTableMaintainer.EXPIRE_TIMESTAMP_MS);
    dataExpireCfg.setRetentionTime(1000L);
    dataExpireCfg.setBaseOnRule(DataExpirationConfig.BaseOnRule.CURRENT_TIME);
    Schema tsSchema =
        new Schema(
            Types.NestedField.required(1, "id", Types.LongType.get()),
            Types.NestedField.required(2, "ts", Types.TimestampType.withoutZone()));
    Table tsIceberg =
        new HadoopTables(new Configuration())
            .create(
                tsSchema,
                PartitionSpec.unpartitioned(),
                tempDir.resolve("iceberg_expire_data_fail").toUri().toString());
    DataFile oldTsFile =
        DataFiles.builder(PartitionSpec.unpartitioned())
            .withPath(tempDir.resolve("old_ts.parquet").toString())
            .withFileSizeInBytes(128L)
            .withRecordCount(5L)
            .withMetrics(
                new Metrics(
                    5L,
                    null,
                    null,
                    null,
                    null,
                    Collections.singletonMap(2, ByteBuffer.allocate(8)),
                    Collections.singletonMap(2, ByteBuffer.allocate(8))))
            .build();
    tsIceberg.newAppend().appendFile(oldTsFile).commit();
    Table failingExpireTable = org.mockito.Mockito.spy(tsIceberg);
    DeleteFiles failingDelete = mock(DeleteFiles.class);
    when(failingDelete.deleteFile(any(DataFile.class))).thenReturn(failingDelete);
    when(failingDelete.set(any(), any())).thenReturn(failingDelete);
    doThrow(new RuntimeException("simulated expireData delete commit failure"))
        .when(failingDelete)
        .commit();
    when(failingExpireTable.newDelete()).thenReturn(failingDelete);

    TableConfiguration expireDataTableConfig = new TableConfiguration();
    expireDataTableConfig.setExpiringDataConfig(dataExpireCfg);
    IcebergTableMaintainer expireDataMaintainer =
        new IcebergTableMaintainer(
            failingExpireTable, icebergDangling.id(), contextWithConfig(expireDataTableConfig));
    RuntimeException expireErr =
        assertThrows(RuntimeException.class, expireDataMaintainer::expireData);
    assertTrue(
        expireErr.getMessage() != null
            && expireErr.getMessage().contains("simulated expireData delete commit failure"),
        () -> "Unexpected expireErr: " + expireErr);

    // 4. MixedTableMaintainer.expireData propagates failures instead of returning empty map
    KeyedTable mixedKeyed = createHadoopMixedKeyedTable(tempDir, "mixed_expire_fail");
    TableConfiguration brokenMixedConfig = new TableConfiguration();
    brokenMixedConfig.setExpiringDataConfig(null);
    MixedTableMaintainer brokenMixedMaintainer =
        new MixedTableMaintainer(mixedKeyed, contextWithConfig(brokenMixedConfig));
    assertThrows(NullPointerException.class, brokenMixedMaintainer::expireData);

    // 5. MixedTableMaintainer.ChangeTableMaintainer.expireSnapshots propagates change delete
    // failure
    DataFile oldChangeFile =
        DataFiles.builder(mixedKeyed.spec())
            .withPath(tempDir.resolve("1-I-0-00001-0-00-1.parquet").toString())
            .withFileSizeInBytes(128L)
            .withRecordCount(10L)
            .build();
    mixedKeyed.changeTable().newAppend().appendFile(oldChangeFile).commit();
    Thread.sleep(5L);
    OverwriteBaseFiles seqAdvance = new OverwriteBaseFiles(mixedKeyed);
    seqAdvance.addFile(dummyDataFile(tempDir, "mixed_base_seq.parquet"));
    seqAdvance.updateOptimizedSequence(TablePropertyUtil.EMPTY_STRUCT, 999L);
    seqAdvance.commit();

    KeyedTable spiedKeyed = org.mockito.Mockito.spy(mixedKeyed);
    org.apache.amoro.table.ChangeTable spiedChange =
        org.mockito.Mockito.spy(mixedKeyed.changeTable());
    DeleteFiles failingChangeDelete = mock(DeleteFiles.class);
    when(failingChangeDelete.deleteFile(any(DataFile.class))).thenReturn(failingChangeDelete);
    doThrow(new IllegalStateException("simulated change delete commit failure"))
        .when(failingChangeDelete)
        .commit();
    when(spiedChange.newDelete()).thenReturn(failingChangeDelete);
    when(spiedKeyed.changeTable()).thenReturn(spiedChange);

    MixedTableMaintainer failingMixedMaintainer =
        new MixedTableMaintainer(spiedKeyed, testMaintainerContext(true, 1, 0L, 0L));
    IllegalStateException changeErr =
        assertThrows(IllegalStateException.class, failingMixedMaintainer::expireSnapshots);
    assertTrue(changeErr.getMessage().contains("simulated change delete commit failure"));
  }

  @Test
  @DisplayName(
      "IcebergFormatLifecyclePlugin validates all properties strictly without side effects and honors per-format optimizing toggles")
  void testNativePluginDiscoveryPropertyValidationAndOptimizingOverrides() {
    boolean foundViaSpi = false;
    for (FormatLifecyclePlugin discovered : ServiceLoader.load(FormatLifecyclePlugin.class)) {
      if (discovered instanceof IcebergFormatLifecyclePlugin) {
        foundViaSpi = true;
      }
    }
    assertTrue(foundViaSpi, "ServiceLoader must discover IcebergFormatLifecyclePlugin");

    IcebergFormatLifecyclePlugin plugin = new IcebergFormatLifecyclePlugin();
    ProcessFactory legacyFactory = mock(ProcessFactory.class);
    assertSame(plugin, plugin.bindProcessFactory(legacyFactory));
    verifyNoInteractions(legacyFactory);

    // Default state: all 3 formats enabled for optimizing, sync-hive-tables disabled
    assertEquals(IcebergFormatLifecyclePlugin.PLUGIN_NAME, plugin.name());
    assertTrue(plugin.isOptimizingEnabled(TableFormat.ICEBERG));
    assertTrue(plugin.isOptimizingEnabled(TableFormat.MIXED_ICEBERG));
    assertTrue(plugin.isOptimizingEnabled(TableFormat.MIXED_HIVE));
    assertFalse(plugin.isOptimizingEnabled(TableFormat.PAIMON));
    assertFalse(plugin.isOptimizingEnabled(null));
    assertFalse(
        plugin
            .supportedActionClasses(TableFormat.MIXED_HIVE)
            .contains(TableActionClass.SYNC_METADATA));

    // validateProperties accepts null/empty and full 16-key map with ZERO side effect on live
    // config
    plugin.validateProperties(null);
    plugin.validateProperties(Collections.emptyMap());
    Map<String, String> allValid = new LinkedHashMap<>();
    allValid.put(IcebergFormatLifecyclePlugin.OPTIMIZING_ENABLED_KEY, "false");
    allValid.put(IcebergFormatLifecyclePlugin.ICEBERG_OPTIMIZING_ENABLED_KEY, "true");
    allValid.put(IcebergFormatLifecyclePlugin.MIXED_ICEBERG_OPTIMIZING_ENABLED_KEY, "false");
    allValid.put(IcebergFormatLifecyclePlugin.MIXED_HIVE_OPTIMIZING_ENABLED_KEY, "true");
    allValid.put(IcebergFormatLifecyclePlugin.EXPIRE_SNAPSHOTS_ENABLED_KEY, "true");
    allValid.put(IcebergFormatLifecyclePlugin.EXPIRE_SNAPSHOTS_INTERVAL_KEY, "30min");
    allValid.put(IcebergFormatLifecyclePlugin.CLEAN_ORPHAN_FILES_ENABLED_KEY, "false");
    allValid.put(IcebergFormatLifecyclePlugin.CLEAN_ORPHAN_FILES_INTERVAL_KEY, "12h");
    allValid.put(IcebergFormatLifecyclePlugin.CLEAN_DANGLING_DELETE_FILES_ENABLED_KEY, "true");
    allValid.put(IcebergFormatLifecyclePlugin.CLEAN_DANGLING_DELETE_FILES_INTERVAL_KEY, "6h");
    allValid.put(IcebergFormatLifecyclePlugin.EXPIRE_DATA_ENABLED_KEY, "true");
    allValid.put(IcebergFormatLifecyclePlugin.EXPIRE_DATA_INTERVAL_KEY, "48h");
    allValid.put(IcebergFormatLifecyclePlugin.AUTO_CREATE_TAGS_ENABLED_KEY, "false");
    allValid.put(IcebergFormatLifecyclePlugin.AUTO_CREATE_TAGS_INTERVAL_KEY, "2min");
    allValid.put(IcebergFormatLifecyclePlugin.SYNC_HIVE_TABLES_ENABLED_KEY, "true");
    allValid.put(IcebergFormatLifecyclePlugin.SYNC_HIVE_TABLES_INTERVAL_KEY, "15min");
    plugin.validateProperties(allValid);
    // Still un-opened defaults -> MIXED_ICEBERG still enabled, SYNC_METADATA still off!
    assertTrue(plugin.isOptimizingEnabled(TableFormat.MIXED_ICEBERG));
    assertFalse(
        plugin
            .supportedActionClasses(TableFormat.MIXED_HIVE)
            .contains(TableActionClass.SYNC_METADATA));

    // Strict rejections for unknown keys, blank keys/values, invalid booleans, non-positive
    // durations
    assertThrows(
        IllegalArgumentException.class,
        () -> plugin.validateProperties(Collections.singletonMap("unknown.key", "true")));
    assertThrows(
        IllegalArgumentException.class,
        () ->
            plugin.validateProperties(Collections.singletonMap("sync-table-meta.enabled", "true")));
    assertThrows(
        IllegalArgumentException.class,
        () -> plugin.validateProperties(Collections.singletonMap("  ", "true")));
    assertThrows(
        IllegalArgumentException.class,
        () -> plugin.validateProperties(Collections.singletonMap(null, "true")));
    assertThrows(
        IllegalArgumentException.class,
        () ->
            plugin.validateProperties(
                Collections.singletonMap(
                    IcebergFormatLifecyclePlugin.OPTIMIZING_ENABLED_KEY, "yes")));
    assertThrows(
        IllegalArgumentException.class,
        () ->
            plugin.validateProperties(
                Collections.singletonMap(
                    IcebergFormatLifecyclePlugin.EXPIRE_SNAPSHOTS_ENABLED_KEY, "1")));
    assertThrows(
        IllegalArgumentException.class,
        () ->
            plugin.validateProperties(
                Collections.singletonMap(
                    IcebergFormatLifecyclePlugin.EXPIRE_SNAPSHOTS_INTERVAL_KEY, "0s")));
    assertThrows(
        IllegalArgumentException.class,
        () ->
            plugin.validateProperties(
                Collections.singletonMap(
                    IcebergFormatLifecyclePlugin.EXPIRE_SNAPSHOTS_INTERVAL_KEY, "-5min")));
    assertThrows(
        IllegalArgumentException.class,
        () ->
            plugin.validateProperties(
                Collections.singletonMap(
                    IcebergFormatLifecyclePlugin.EXPIRE_SNAPSHOTS_INTERVAL_KEY, "500us")));
    assertThrows(
        IllegalArgumentException.class,
        () ->
            plugin.validateProperties(
                Collections.singletonMap(
                    IcebergFormatLifecyclePlugin.EXPIRE_SNAPSHOTS_INTERVAL_KEY, "30m")));
    assertThrows(
        IllegalArgumentException.class,
        () ->
            plugin.validateProperties(
                Collections.singletonMap(
                    IcebergFormatLifecyclePlugin.EXPIRE_SNAPSHOTS_INTERVAL_KEY, "not-a-duration")));

    // Open with per-format overrides and verify isOptimizingEnabled, supportedActions, and
    // eligibility
    plugin.open(allValid);
    assertTrue(plugin.isOptimizingEnabled(TableFormat.ICEBERG));
    assertFalse(plugin.isOptimizingEnabled(TableFormat.MIXED_ICEBERG));
    assertTrue(plugin.isOptimizingEnabled(TableFormat.MIXED_HIVE));

    assertFalse(
        plugin
            .supportedActionClasses(TableFormat.MIXED_ICEBERG)
            .contains(TableActionClass.REWRITE_DATA));
    assertTrue(
        plugin
            .supportedActionNames(TableFormat.MIXED_ICEBERG, TableActionClass.REWRITE_DATA)
            .isEmpty());
    assertEquals(
        Collections.singletonList("rewrite-data"),
        plugin.supportedActionNames(TableFormat.ICEBERG, TableActionClass.REWRITE_DATA));

    TableRuntime mixedIcebergRuntime =
        mockRuntime(TableFormat.MIXED_ICEBERG, true, false, false, false, false, false);
    assertFalse(plugin.isOptimizingEligible(mixedIcebergRuntime));
    TableRuntime mixedHiveRuntime =
        mockRuntime(TableFormat.MIXED_HIVE, true, false, false, false, false, false);
    assertTrue(plugin.isOptimizingEligible(mixedHiveRuntime));
    TableRuntime mixedHiveTableDisabled =
        mockRuntime(TableFormat.MIXED_HIVE, false, false, false, false, false, false);
    assertFalse(plugin.isOptimizingEligible(mixedHiveTableDisabled));

    // Failed open(invalid) must preserve previous valid config
    assertThrows(
        IllegalArgumentException.class,
        () -> plugin.open(Collections.singletonMap("bad.key", "true")));
    assertTrue(plugin.isOptimizingEnabled(TableFormat.ICEBERG));
    assertFalse(plugin.isOptimizingEnabled(TableFormat.MIXED_ICEBERG));
    plugin.close();
  }

  @Test
  @DisplayName(
      "IcebergFormatLifecyclePlugin scopes actions and scheduleInterval strictly by format")
  void testFormatActionScopingAndScheduleIntervals() {
    IcebergFormatLifecyclePlugin plugin = new IcebergFormatLifecyclePlugin();
    Map<String, String> props = new LinkedHashMap<>();
    props.put(IcebergFormatLifecyclePlugin.EXPIRE_SNAPSHOTS_INTERVAL_KEY, "30min");
    props.put(IcebergFormatLifecyclePlugin.CLEAN_ORPHAN_FILES_INTERVAL_KEY, "12h");
    props.put(IcebergFormatLifecyclePlugin.CLEAN_DANGLING_DELETE_FILES_INTERVAL_KEY, "6h");
    props.put(IcebergFormatLifecyclePlugin.EXPIRE_DATA_INTERVAL_KEY, "48h");
    props.put(IcebergFormatLifecyclePlugin.AUTO_CREATE_TAGS_INTERVAL_KEY, "2min");
    props.put(IcebergFormatLifecyclePlugin.SYNC_HIVE_TABLES_ENABLED_KEY, "true");
    props.put(IcebergFormatLifecyclePlugin.SYNC_HIVE_TABLES_INTERVAL_KEY, "15min");
    plugin.open(props);

    // ICEBERG: REWRITE_DATA, EXPIRE_VERSIONS (all 3), RECLAIM_STORAGE (both), NO SYNC_METADATA
    assertEquals(
        EnumSet.of(
            TableActionClass.REWRITE_DATA,
            TableActionClass.EXPIRE_VERSIONS,
            TableActionClass.RECLAIM_STORAGE),
        plugin.supportedActionClasses(TableFormat.ICEBERG));
    assertEquals(
        Arrays.asList("expire-snapshots", "expire-data", "auto-create-tags"),
        plugin.supportedActionNames(TableFormat.ICEBERG, TableActionClass.EXPIRE_VERSIONS));
    assertEquals(
        Arrays.asList("clean-orphan-files", "clean-dangling-delete-files"),
        plugin.supportedActionNames(TableFormat.ICEBERG, TableActionClass.RECLAIM_STORAGE));
    assertTrue(
        plugin.supportedActionNames(TableFormat.ICEBERG, TableActionClass.SYNC_METADATA).isEmpty());

    // MIXED_ICEBERG: skips auto-create-tags, clean-dangling-delete-files, sync-hive-tables
    assertEquals(
        EnumSet.of(
            TableActionClass.REWRITE_DATA,
            TableActionClass.EXPIRE_VERSIONS,
            TableActionClass.RECLAIM_STORAGE),
        plugin.supportedActionClasses(TableFormat.MIXED_ICEBERG));
    assertEquals(
        Arrays.asList("expire-snapshots", "expire-data"),
        plugin.supportedActionNames(TableFormat.MIXED_ICEBERG, TableActionClass.EXPIRE_VERSIONS));
    assertEquals(
        Collections.singletonList("clean-orphan-files"),
        plugin.supportedActionNames(TableFormat.MIXED_ICEBERG, TableActionClass.RECLAIM_STORAGE));
    assertTrue(
        plugin
            .supportedActionNames(TableFormat.MIXED_ICEBERG, TableActionClass.SYNC_METADATA)
            .isEmpty());

    // MIXED_HIVE: skips auto-create-tags & clean-dangling-delete-files, includes sync-hive-tables
    assertEquals(
        EnumSet.of(
            TableActionClass.REWRITE_DATA,
            TableActionClass.EXPIRE_VERSIONS,
            TableActionClass.RECLAIM_STORAGE,
            TableActionClass.SYNC_METADATA),
        plugin.supportedActionClasses(TableFormat.MIXED_HIVE));
    assertEquals(
        Arrays.asList("expire-snapshots", "expire-data"),
        plugin.supportedActionNames(TableFormat.MIXED_HIVE, TableActionClass.EXPIRE_VERSIONS));
    assertEquals(
        Collections.singletonList("clean-orphan-files"),
        plugin.supportedActionNames(TableFormat.MIXED_HIVE, TableActionClass.RECLAIM_STORAGE));
    assertEquals(
        Collections.singletonList("sync-hive-tables"),
        plugin.supportedActionNames(TableFormat.MIXED_HIVE, TableActionClass.SYNC_METADATA));

    // PAIMON / null: empty
    assertTrue(plugin.supportedActionClasses(TableFormat.PAIMON).isEmpty());
    assertTrue(plugin.supportedActionClasses(null).isEmpty());
    assertTrue(
        plugin
            .supportedActionNames(TableFormat.PAIMON, TableActionClass.EXPIRE_VERSIONS)
            .isEmpty());

    // scheduleInterval checks
    assertEquals(
        Optional.of(Duration.ofMinutes(30)),
        plugin.scheduleInterval(TableFormat.ICEBERG, null, "expire-snapshots"));
    assertEquals(
        Optional.of(Duration.ofHours(12)),
        plugin.scheduleInterval(TableFormat.MIXED_ICEBERG, null, "clean-orphan-files"));
    assertEquals(
        Optional.of(Duration.ofHours(6)),
        plugin.scheduleInterval(TableFormat.ICEBERG, null, "clean-dangling-delete-files"));
    assertEquals(
        Optional.empty(),
        plugin.scheduleInterval(TableFormat.MIXED_ICEBERG, null, "clean-dangling-delete-files"));
    assertEquals(
        Optional.of(Duration.ofMinutes(2)),
        plugin.scheduleInterval(TableFormat.ICEBERG, null, "auto-create-tags"));
    assertEquals(
        Optional.empty(),
        plugin.scheduleInterval(TableFormat.MIXED_HIVE, null, "auto-create-tags"));
    assertEquals(
        Optional.of(Duration.ofMinutes(15)),
        plugin.scheduleInterval(TableFormat.MIXED_HIVE, null, "sync-hive-tables"));
    assertEquals(
        Optional.empty(), plugin.scheduleInterval(TableFormat.ICEBERG, null, "sync-hive-tables"));

    // Disabling clean-orphan-files drops RECLAIM_STORAGE for Mixed even if dangling-delete is
    // enabled
    plugin.open(
        Collections.singletonMap(
            IcebergFormatLifecyclePlugin.CLEAN_ORPHAN_FILES_ENABLED_KEY, "false"));
    assertFalse(
        plugin
            .supportedActionClasses(TableFormat.MIXED_ICEBERG)
            .contains(TableActionClass.RECLAIM_STORAGE));
    assertTrue(
        plugin
            .supportedActionClasses(TableFormat.ICEBERG)
            .contains(TableActionClass.RECLAIM_STORAGE));
    plugin.close();
  }

  @Test
  @DisplayName(
      "IcebergFormatLifecyclePlugin evaluates/plans native REWRITE_DATA, detects drift, commits with tokens, and wires probes")
  void testNativeRewriteDataEvaluatePlanCommitAndDrift(@TempDir Path tempDir) throws Exception {
    IcebergTable icebergTable = createHadoopIcebergTable(tempDir, "native_rewrite_plugin");
    AppendFiles append = icebergTable.originalTable().newAppend();
    append.appendFile(dummyDataFile(tempDir, "r1.parquet"));
    append.appendFile(dummyDataFile(tempDir, "r2.parquet"));
    append.commit();
    long snapId = icebergTable.originalTable().currentSnapshot().snapshotId();
    long snapTs = icebergTable.originalTable().currentSnapshot().timestampMillis();

    TableConfiguration tableConfig = new TableConfiguration();
    OptimizingConfig optimizingConfig = new OptimizingConfig();
    optimizingConfig.setEnabled(true);
    optimizingConfig.setTargetSize(64 * 1024 * 1024L);
    optimizingConfig.setMaxTaskSize(128 * 1024 * 1024L);
    optimizingConfig.setMaxFileCount(10_000);
    optimizingConfig.setOpenFileCost(4 * 1024 * 1024L);
    optimizingConfig.setFragmentRatio(8);
    optimizingConfig.setMinTargetSizeRatio(0.75D);
    optimizingConfig.setMinorLeastFileCount(2);
    optimizingConfig.setMinorLeastInterval(0);
    optimizingConfig.setMajorDuplicateRatio(0.2D);
    optimizingConfig.setFullTriggerInterval(-1);
    optimizingConfig.setMaxExecuteRetryCount(3);
    tableConfig.setOptimizingConfig(optimizingConfig);

    TableRuntime runtime =
        mock(TableRuntime.class, withSettings().extraInterfaces(OptimizationContext.class));
    when(runtime.getFormat()).thenReturn(TableFormat.ICEBERG);
    when(runtime.getTableIdentifier())
        .thenReturn(
            ServerTableIdentifier.of(
                1L, "cat", "db", "native_rewrite_plugin", TableFormat.ICEBERG));
    when(runtime.getTableConfiguration()).thenReturn(tableConfig);
    when(runtime.loadTable()).thenAnswer(inv -> icebergTable);
    OptimizationContext optCtx = (OptimizationContext) runtime;
    when(optCtx.getOptimizingConfig()).thenReturn(optimizingConfig);
    when(optCtx.getCurrentSnapshotId()).thenReturn(snapId);
    when(optCtx.getCurrentChangeSnapshotId()).thenReturn(-1L);

    IcebergFormatLifecyclePlugin plugin = new IcebergFormatLifecyclePlugin();
    plugin.open(Collections.emptyMap());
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

    // Evaluate with no reconciled version -> necessary + OPTIMIZER_TASKS(CPU_GENERAL)
    TableActionEvaluation evaluation =
        plugin.evaluate(ActionEvalContext.builder(runtime, TableActionClass.REWRITE_DATA).build());
    assertTrue(evaluation.isNecessary());
    assertEquals(
        ExecutionRequirement.optimizerTasks(CapabilityTag.CPU_GENERAL),
        evaluation.getExecutionRequirement());
    assertEquals(
        snapId, evaluation.getPinVersion().versionOf(TableVersionStamp.DEFAULT_DOMAIN).get());

    // Unchanged lastReconciledVersion short-circuits unless forceEvaluate=true
    TableActionEvaluation shortCircuited =
        plugin.evaluate(
            ActionEvalContext.builder(runtime, TableActionClass.REWRITE_DATA)
                .observedVersion(evaluation.getObservedVersion())
                .lastReconciledVersion(evaluation.getObservedVersion())
                .build());
    assertFalse(shortCircuited.isNecessary());
    TableActionEvaluation forced =
        plugin.evaluate(
            ActionEvalContext.builder(runtime, TableActionClass.REWRITE_DATA)
                .observedVersion(evaluation.getObservedVersion())
                .lastReconciledVersion(evaluation.getObservedVersion())
                .forceEvaluate(true)
                .build());
    assertTrue(forced.isNecessary());

    // Plan natively with IcebergOptimizingPlanner
    TableActionPlan plan =
        plugin.plan(
            ActionPlanContext.builder(runtime, evaluation.getDescriptor())
                .table(icebergTable)
                .processId(77L)
                .expectedPinnedVersion(evaluation.getPinVersion())
                .admittedRequirement(ExecutionRequirement.optimizerTasks(CapabilityTag.CPU_GENERAL))
                .build());
    assertTrue(plan.isReady());
    assertEquals(ExecutionMode.OPTIMIZER_TASKS, plan.getMode());
    assertTrue(plan.isRequiresCentralCommit());
    assertFalse(plan.getTasks().isEmpty());
    assertEquals(3, plan.getMaxTaskRetries());
    assertEquals(OptimizingType.MINOR, plan.getOptimizingType());

    // Admitted requirement drift -> REPLAN_REQUIRED
    TableActionPlan requirementDrift =
        plugin.plan(
            ActionPlanContext.builder(runtime, evaluation.getDescriptor())
                .table(icebergTable)
                .processId(78L)
                .expectedPinnedVersion(evaluation.getPinVersion())
                .admittedRequirement(ExecutionRequirement.optimizerTasks(CapabilityTag.HIGH_MEM))
                .build());
    assertTrue(requirementDrift.isReplanRequired());

    // Version drift -> REPLAN_REQUIRED
    TableActionPlan versionDrift =
        plugin.plan(
            ActionPlanContext.builder(runtime, evaluation.getDescriptor())
                .table(icebergTable)
                .processId(79L)
                .expectedPinnedVersion(TableVersionStamp.singleDomain(snapId + 1L, snapTs))
                .admittedRequirement(ExecutionRequirement.optimizerTasks(CapabilityTag.CPU_GENERAL))
                .build());
    assertTrue(versionDrift.isReplanRequired());

    // Native UnKeyedTableCommit stamps commit tokens for Managed Commit Recovery probe
    DataFile newFile = dummyDataFile(tempDir, "rewritten.parquet");
    RewriteStageTask plannedTask = (RewriteStageTask) plan.getTasks().get(0);
    plannedTask.setOutputBytes(
        SerializationUtil.simpleSerialize(
                new RewriteFilesOutput(
                    new DataFile[] {newFile}, new DeleteFile[0], Collections.emptyMap()))
            .array());
    String commitToken = CommitReceipt.defaultCommitToken(77L);
    Optional<TableOptimizingCommitter> committer =
        plugin.createCommitter(
            ActionCommitContext.builder(icebergTable, evaluation.getDescriptor())
                .processId(77L)
                .commitToken(commitToken)
                .targetVersionId(snapId)
                .successTasks(Collections.singletonList(plannedTask))
                .build());
    assertTrue(committer.isPresent());
    assertTrue(committer.get() instanceof UnKeyedTableCommit);
    committer.get().commit();
    assertEquals(
        ProbeOutcome.PUBLISHED,
        plugin
            .publicationProbe(TableFormat.ICEBERG)
            .probe(icebergTable, CommitReceipt.empty(77L, 1L, commitToken, 100L)));

    plugin.close();
  }

  @Test
  @DisplayName(
      "IcebergFormatLifecyclePlugin implements all 6 LOCAL_AMS_MAINTENANCE actions, enforces format gating, and fails loud when MixedHiveExtension is missing")
  void testNativeMaintenanceActionsEvaluatePlanAndFailLoudHiveSync() {
    IcebergFormatLifecyclePlugin plugin = new IcebergFormatLifecyclePlugin();
    Map<String, String> props = new LinkedHashMap<>();
    props.put(IcebergFormatLifecyclePlugin.EXPIRE_SNAPSHOTS_INTERVAL_KEY, "1h");
    props.put(IcebergFormatLifecyclePlugin.CLEAN_ORPHAN_FILES_INTERVAL_KEY, "1d");
    props.put(IcebergFormatLifecyclePlugin.CLEAN_DANGLING_DELETE_FILES_INTERVAL_KEY, "1d");
    props.put(IcebergFormatLifecyclePlugin.EXPIRE_DATA_INTERVAL_KEY, "1d");
    props.put(IcebergFormatLifecyclePlugin.AUTO_CREATE_TAGS_INTERVAL_KEY, "1min");
    props.put(IcebergFormatLifecyclePlugin.SYNC_HIVE_TABLES_ENABLED_KEY, "true");
    props.put(IcebergFormatLifecyclePlugin.SYNC_HIVE_TABLES_INTERVAL_KEY, "10min");
    plugin.open(props);

    long now = 1_700_000_000_000L;
    TableRuntime icebergAllEnabled =
        mockRuntime(TableFormat.ICEBERG, true, true, true, true, true, true);
    TableRuntime mixedIcebergAllEnabled =
        mockRuntime(TableFormat.MIXED_ICEBERG, true, true, true, true, true, true);
    TableRuntime mixedHiveAllEnabled =
        mockRuntime(TableFormat.MIXED_HIVE, true, true, true, true, true, true);

    // 1. expire-snapshots (ICEBERG, MIXED_ICEBERG, MIXED_HIVE) -> FINE_GRAINED_LOCAL_MAINTAINER
    assertMaintenanceEvaluateAndPlan(
        plugin,
        icebergAllEnabled,
        TableActionClass.EXPIRE_VERSIONS,
        "expire-snapshots",
        PinExclusionCapability.FINE_GRAINED_LOCAL_MAINTAINER,
        StandardMaintenanceOp.EXPIRE_SNAPSHOTS,
        CleanupTimestampField.LAST_SNAPSHOTS_EXPIRING_TIME,
        now);
    assertMaintenanceEvaluateAndPlan(
        plugin,
        mixedIcebergAllEnabled,
        TableActionClass.EXPIRE_VERSIONS,
        "expire-snapshots",
        PinExclusionCapability.FINE_GRAINED_LOCAL_MAINTAINER,
        StandardMaintenanceOp.EXPIRE_SNAPSHOTS,
        CleanupTimestampField.LAST_SNAPSHOTS_EXPIRING_TIME,
        now);
    // Not due yet when lastSnapshotsExpiringTime is recent
    when(icebergAllEnabled.getState(TableCleanupState.KEY))
        .thenReturn(new TableCleanupState().setLastSnapshotsExpiringTime(now - 10_000L));
    TableActionEvaluation notDueSnap =
        plugin.evaluate(
            ActionEvalContext.builder(icebergAllEnabled, TableActionClass.EXPIRE_VERSIONS)
                .actionName("expire-snapshots")
                .evaluateTimeMillis(now)
                .build());
    assertFalse(notDueSnap.isNecessary());
    assertEquals(Duration.ofHours(1).toMillis() - 10_000L, notDueSnap.getNextCheckDelayMillis());
    when(icebergAllEnabled.getState(TableCleanupState.KEY)).thenReturn(new TableCleanupState());

    // 2. clean-orphan-files (ICEBERG, MIXED_ICEBERG, MIXED_HIVE) -> FINE_GRAINED_LOCAL_MAINTAINER
    assertMaintenanceEvaluateAndPlan(
        plugin,
        mixedHiveAllEnabled,
        TableActionClass.RECLAIM_STORAGE,
        "clean-orphan-files",
        PinExclusionCapability.FINE_GRAINED_LOCAL_MAINTAINER,
        StandardMaintenanceOp.CLEAN_ORPHAN_FILES,
        CleanupTimestampField.LAST_ORPHAN_FILES_CLEAN_TIME,
        now);

    // 3. clean-dangling-delete-files -> ICEBERG ONLY, PinExclusionCapability.NONE
    assertMaintenanceEvaluateAndPlan(
        plugin,
        icebergAllEnabled,
        TableActionClass.RECLAIM_STORAGE,
        "clean-dangling-delete-files",
        PinExclusionCapability.NONE,
        StandardMaintenanceOp.CLEAN_DANGLING_DELETE_FILES,
        CleanupTimestampField.LAST_DANGLING_DELETE_FILES_CLEAN_TIME,
        now);
    assertFalse(
        plugin
            .evaluate(
                ActionEvalContext.builder(mixedIcebergAllEnabled, TableActionClass.RECLAIM_STORAGE)
                    .actionName("clean-dangling-delete-files")
                    .evaluateTimeMillis(now)
                    .build())
            .isNecessary());
    assertFalse(
        plugin
            .evaluate(
                ActionEvalContext.builder(mixedHiveAllEnabled, TableActionClass.RECLAIM_STORAGE)
                    .actionName("clean-dangling-delete-files")
                    .evaluateTimeMillis(now)
                    .build())
            .isNecessary());

    // 4. expire-data (ICEBERG, MIXED_ICEBERG, MIXED_HIVE) -> PinExclusionCapability.NONE
    assertMaintenanceEvaluateAndPlan(
        plugin,
        mixedIcebergAllEnabled,
        TableActionClass.EXPIRE_VERSIONS,
        "expire-data",
        PinExclusionCapability.NONE,
        StandardMaintenanceOp.EXPIRE_DATA,
        CleanupTimestampField.LAST_DATA_EXPIRING_TIME,
        now);

    // 5. auto-create-tags -> ICEBERG ONLY, PinExclusionCapability.NONE, CleanupTimestampField.NONE
    assertMaintenanceEvaluateAndPlan(
        plugin,
        icebergAllEnabled,
        TableActionClass.EXPIRE_VERSIONS,
        "auto-create-tags",
        PinExclusionCapability.NONE,
        StandardMaintenanceOp.AUTO_CREATE_TAGS,
        CleanupTimestampField.NONE,
        now);
    for (TableRuntime mixedRuntime : Arrays.asList(mixedIcebergAllEnabled, mixedHiveAllEnabled)) {
      List<TableActionEvaluation> evals =
          plugin.evaluateAll(
              ActionEvalContext.builder(mixedRuntime, TableActionClass.EXPIRE_VERSIONS)
                  .evaluateTimeMillis(now)
                  .build());
      assertTrue(
          evals.stream()
              .noneMatch(
                  e ->
                      e.getDescriptor() != null
                          && "auto-create-tags"
                              .equalsIgnoreCase(e.getDescriptor().getActionName())),
          "Mixed formats must never plan auto-create-tags");
    }

    // 6. sync-hive-tables -> MIXED_HIVE ONLY, PinExclusionCapability.NONE, custom task fails loud
    assertFalse(
        plugin
            .evaluate(
                ActionEvalContext.builder(icebergAllEnabled, TableActionClass.SYNC_METADATA)
                    .actionName("sync-hive-tables")
                    .evaluateTimeMillis(now)
                    .build())
            .isNecessary());
    assertFalse(
        plugin
            .evaluate(
                ActionEvalContext.builder(mixedIcebergAllEnabled, TableActionClass.SYNC_METADATA)
                    .actionName("sync-hive-tables")
                    .evaluateTimeMillis(now)
                    .build())
            .isNecessary());

    TableActionEvaluation hiveSyncEval =
        plugin.evaluate(
            ActionEvalContext.builder(mixedHiveAllEnabled, TableActionClass.SYNC_METADATA)
                .actionName("sync-hive-tables")
                .evaluateTimeMillis(now)
                .build());
    assertTrue(hiveSyncEval.isNecessary());
    assertEquals("sync-hive-tables", hiveSyncEval.getDescriptor().getActionName());
    ExecutionRequirement expectedHiveReq =
        ExecutionRequirement.localMaintenance(0, PinExclusionCapability.NONE);
    assertEquals(expectedHiveReq, hiveSyncEval.getExecutionRequirement());

    TableActionPlan hiveSyncPlan =
        plugin.plan(
            ActionPlanContext.builder(mixedHiveAllEnabled, hiveSyncEval.getDescriptor())
                .processId(91L)
                .admittedRequirement(expectedHiveReq)
                .build());
    assertTrue(hiveSyncPlan.isReady());
    assertEquals(ExecutionMode.LOCAL_AMS_MAINTENANCE, hiveSyncPlan.getMode());
    LocalMaintenanceSpec hiveSpec = hiveSyncPlan.getLocalMaintenanceSpec();
    assertNotNull(hiveSpec);
    assertFalse(hiveSpec.isStandardOp());
    assertEquals(CleanupTimestampField.NONE, hiveSpec.getTimestampField());
    assertNotNull(hiveSpec.getCustomTask());

    // Drifted admittedRequirement on maintenance plan -> REPLAN_REQUIRED
    TableActionPlan driftedHivePlan =
        plugin.plan(
            ActionPlanContext.builder(mixedHiveAllEnabled, hiveSyncEval.getDescriptor())
                .processId(92L)
                .admittedRequirement(
                    ExecutionRequirement.localMaintenance(
                        0, PinExclusionCapability.FINE_GRAINED_LOCAL_MAINTAINER))
                .build());
    assertTrue(driftedHivePlan.isReplanRequired());

    // Fail loud via MixedHiveExtensionLoader.require() when MixedHiveExtension is absent
    ServerTableIdentifier mixedHiveId = mixedHiveAllEnabled.getTableIdentifier();
    LocalActionExecutionContext execContext = mock(LocalActionExecutionContext.class);
    when(execContext.getTableIdentifier()).thenReturn(mixedHiveId);
    when(execContext.isCancelled()).thenReturn(false);
    IllegalStateException missingExtError =
        assertThrows(
            IllegalStateException.class, () -> hiveSpec.getCustomTask().execute(execContext));
    assertTrue(missingExtError.getMessage().contains("MixedHiveExtension"));

    // Table-level disable switch stops evaluation
    TableRuntime disabledSnapTable =
        mockRuntime(TableFormat.ICEBERG, true, false, false, false, false, false);
    assertFalse(
        plugin
            .evaluate(
                ActionEvalContext.builder(disabledSnapTable, TableActionClass.EXPIRE_VERSIONS)
                    .actionName("expire-snapshots")
                    .evaluateTimeMillis(now)
                    .build())
            .isNecessary());

    plugin.close();
  }

  @Test
  @DisplayName(
      "IcebergFormatLifecyclePlugin.isActionEnabled reflects plugin and per-action table switches without I/O or gc.enabled bleed")
  void testIcebergIsActionEnabled() {
    IcebergFormatLifecyclePlugin plugin = new IcebergFormatLifecyclePlugin();
    plugin.open(
        Collections.singletonMap(
            IcebergFormatLifecyclePlugin.SYNC_HIVE_TABLES_ENABLED_KEY, "true"));

    ActionDescriptor rewriteDesc =
        ActionDescriptor.builder(
                TableActionClass.REWRITE_DATA, "rewrite-data", ActionUrgency.REWRITE)
            .build();
    ActionDescriptor legacyRewriteDesc =
        ActionDescriptor.builder(
                TableActionClass.REWRITE_DATA,
                IcebergActions.REWRITE.getName(),
                ActionUrgency.REWRITE)
            .build();
    ActionDescriptor expireSnapDesc =
        ActionDescriptor.builder(
                TableActionClass.EXPIRE_VERSIONS,
                "expire-snapshots",
                ActionUrgency.NORMAL_MAINTENANCE)
            .build();
    ActionDescriptor expireDataDesc =
        ActionDescriptor.builder(
                TableActionClass.EXPIRE_VERSIONS, "expire-data", ActionUrgency.NORMAL_MAINTENANCE)
            .build();
    ActionDescriptor autoTagDesc =
        ActionDescriptor.builder(
                TableActionClass.EXPIRE_VERSIONS,
                "auto-create-tags",
                ActionUrgency.NORMAL_MAINTENANCE)
            .build();
    ActionDescriptor cleanOrphanDesc =
        ActionDescriptor.builder(
                TableActionClass.RECLAIM_STORAGE, "clean-orphan-files", ActionUrgency.LOW_GC)
            .build();
    ActionDescriptor cleanDanglingDesc =
        ActionDescriptor.builder(
                TableActionClass.RECLAIM_STORAGE,
                "clean-dangling-delete-files",
                ActionUrgency.LOW_GC)
            .build();
    ActionDescriptor syncHiveDesc =
        ActionDescriptor.builder(
                TableActionClass.SYNC_METADATA,
                "sync-hive-tables",
                ActionUrgency.NORMAL_MAINTENANCE)
            .build();

    TableRuntime icebergAllEnabled =
        mockRuntime(TableFormat.ICEBERG, true, true, true, true, true, true);
    TableRuntime icebergAllDisabled =
        mockRuntime(TableFormat.ICEBERG, false, false, false, false, false, false);
    TableRuntime icebergTagOnlyNoGc =
        mockRuntime(TableFormat.ICEBERG, false, false, false, false, false, true);
    TableRuntime mixedIcebergAllEnabled =
        mockRuntime(TableFormat.MIXED_ICEBERG, true, true, true, true, true, true);
    TableRuntime mixedHiveAllEnabled =
        mockRuntime(TableFormat.MIXED_HIVE, true, true, true, true, true, true);

    assertFalse(plugin.isActionEnabled(null, rewriteDesc));
    assertFalse(plugin.isActionEnabled(icebergAllEnabled, null));

    TableRuntime paimonRuntime = mock(TableRuntime.class);
    when(paimonRuntime.getFormat()).thenReturn(TableFormat.PAIMON);
    assertFalse(plugin.isActionEnabled(paimonRuntime, rewriteDesc));

    // Mismatched actionClass / actionName pairs and unsupported classes must return false
    assertFalse(
        plugin.isActionEnabled(
            icebergAllEnabled,
            ActionDescriptor.builder(
                    TableActionClass.REWRITE_DATA, "expire-snapshots", ActionUrgency.REWRITE)
                .build()));
    assertFalse(
        plugin.isActionEnabled(
            icebergAllEnabled,
            ActionDescriptor.builder(
                    TableActionClass.EXPIRE_VERSIONS,
                    "clean-orphan-files",
                    ActionUrgency.NORMAL_MAINTENANCE)
                .build()));
    assertFalse(
        plugin.isActionEnabled(
            icebergAllEnabled,
            ActionDescriptor.builder(
                    TableActionClass.BUILD_INDEX, "build-index", ActionUrgency.REWRITE)
                .build()));

    // auto-create-tags is governed by tag.auto-create.enabled and plugin switch, NOT gc.enabled
    assertTrue(plugin.isActionEnabled(icebergTagOnlyNoGc, autoTagDesc));
    assertFalse(plugin.isActionEnabled(icebergAllDisabled, autoTagDesc));
    assertFalse(plugin.isActionEnabled(mixedIcebergAllEnabled, autoTagDesc));
    assertFalse(plugin.isActionEnabled(mixedHiveAllEnabled, autoTagDesc));

    // All actions enabled when both plugin & table config enable them (and format permits)
    assertTrue(plugin.isActionEnabled(icebergAllEnabled, rewriteDesc));
    assertTrue(plugin.isActionEnabled(icebergAllEnabled, legacyRewriteDesc));
    assertTrue(plugin.isActionEnabled(icebergAllEnabled, expireSnapDesc));
    assertTrue(plugin.isActionEnabled(icebergAllEnabled, expireDataDesc));
    assertTrue(plugin.isActionEnabled(icebergAllEnabled, cleanOrphanDesc));
    assertTrue(plugin.isActionEnabled(icebergAllEnabled, cleanDanglingDesc));
    assertFalse(plugin.isActionEnabled(icebergAllEnabled, syncHiveDesc));

    assertTrue(plugin.isActionEnabled(mixedIcebergAllEnabled, rewriteDesc));
    assertTrue(plugin.isActionEnabled(mixedIcebergAllEnabled, expireSnapDesc));
    assertTrue(plugin.isActionEnabled(mixedIcebergAllEnabled, expireDataDesc));
    assertTrue(plugin.isActionEnabled(mixedIcebergAllEnabled, cleanOrphanDesc));
    assertFalse(plugin.isActionEnabled(mixedIcebergAllEnabled, cleanDanglingDesc));
    assertFalse(plugin.isActionEnabled(mixedIcebergAllEnabled, syncHiveDesc));

    assertTrue(plugin.isActionEnabled(mixedHiveAllEnabled, rewriteDesc));
    assertTrue(plugin.isActionEnabled(mixedHiveAllEnabled, syncHiveDesc));

    // Table-level disables
    assertFalse(plugin.isActionEnabled(icebergAllDisabled, rewriteDesc));
    assertFalse(plugin.isActionEnabled(icebergAllDisabled, expireSnapDesc));
    assertFalse(plugin.isActionEnabled(icebergAllDisabled, expireDataDesc));
    assertFalse(plugin.isActionEnabled(icebergAllDisabled, cleanOrphanDesc));
    assertFalse(plugin.isActionEnabled(icebergAllDisabled, cleanDanglingDesc));

    // Plugin-level disables override enabled table configs
    Map<String, String> pluginDisabled = new LinkedHashMap<>();
    pluginDisabled.put(IcebergFormatLifecyclePlugin.ICEBERG_OPTIMIZING_ENABLED_KEY, "false");
    pluginDisabled.put(IcebergFormatLifecyclePlugin.EXPIRE_SNAPSHOTS_ENABLED_KEY, "false");
    pluginDisabled.put(IcebergFormatLifecyclePlugin.CLEAN_ORPHAN_FILES_ENABLED_KEY, "false");
    pluginDisabled.put(
        IcebergFormatLifecyclePlugin.CLEAN_DANGLING_DELETE_FILES_ENABLED_KEY, "false");
    pluginDisabled.put(IcebergFormatLifecyclePlugin.EXPIRE_DATA_ENABLED_KEY, "false");
    pluginDisabled.put(IcebergFormatLifecyclePlugin.AUTO_CREATE_TAGS_ENABLED_KEY, "false");
    pluginDisabled.put(IcebergFormatLifecyclePlugin.SYNC_HIVE_TABLES_ENABLED_KEY, "false");
    plugin.open(pluginDisabled);

    assertFalse(plugin.isActionEnabled(icebergAllEnabled, rewriteDesc));
    assertTrue(plugin.isActionEnabled(mixedIcebergAllEnabled, rewriteDesc));
    assertFalse(plugin.isActionEnabled(icebergAllEnabled, expireSnapDesc));
    assertFalse(plugin.isActionEnabled(icebergAllEnabled, expireDataDesc));
    assertFalse(plugin.isActionEnabled(icebergAllEnabled, autoTagDesc));
    assertFalse(plugin.isActionEnabled(icebergTagOnlyNoGc, autoTagDesc));
    assertFalse(plugin.isActionEnabled(icebergAllEnabled, cleanOrphanDesc));
    assertFalse(plugin.isActionEnabled(icebergAllEnabled, cleanDanglingDesc));
    assertFalse(plugin.isActionEnabled(mixedHiveAllEnabled, syncHiveDesc));

    verify(icebergAllEnabled, never()).loadTable();
    verify(icebergTagOnlyNoGc, never()).loadTable();
    verify(mixedIcebergAllEnabled, never()).loadTable();
    verify(mixedHiveAllEnabled, never()).loadTable();
    plugin.close();
  }

  @Test
  @DisplayName(
      "SPI providers initialize runtime, accept/reject stores, stamp commit tokens, and allowlist serialized graphs")
  void testIcebergDecouplingSpiAndCommitTokenStamping(@TempDir Path tempDir) throws Exception {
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

  private static void assertMaintenanceEvaluateAndPlan(
      IcebergFormatLifecyclePlugin plugin,
      TableRuntime runtime,
      TableActionClass actionClass,
      String actionName,
      PinExclusionCapability expectedPinCapability,
      StandardMaintenanceOp expectedOp,
      CleanupTimestampField expectedTimestampField,
      long now) {
    TableActionEvaluation eval =
        plugin.evaluate(
            ActionEvalContext.builder(runtime, actionClass)
                .actionName(actionName)
                .evaluateTimeMillis(now)
                .build());
    assertTrue(
        eval.isNecessary(), "Expected necessary for " + actionName + " on " + runtime.getFormat());
    assertEquals(actionName, eval.getDescriptor().getActionName());
    ExecutionRequirement expectedReq =
        ExecutionRequirement.localMaintenance(0, expectedPinCapability);
    assertEquals(expectedReq, eval.getExecutionRequirement());

    TableActionPlan plan =
        plugin.plan(
            ActionPlanContext.builder(runtime, eval.getDescriptor())
                .processId(10L)
                .admittedRequirement(expectedReq)
                .build());
    assertTrue(plan.isReady());
    assertEquals(ExecutionMode.LOCAL_AMS_MAINTENANCE, plan.getMode());
    assertFalse(plan.isRequiresCentralCommit());
    LocalMaintenanceSpec spec = plan.getLocalMaintenanceSpec();
    assertNotNull(spec);
    assertTrue(spec.isStandardOp());
    assertEquals(expectedOp, spec.getStandardOp());
    assertEquals(expectedTimestampField, spec.getTimestampField());

    // Drifted requirement must request REPLAN_REQUIRED
    TableActionPlan drifted =
        plugin.plan(
            ActionPlanContext.builder(runtime, eval.getDescriptor())
                .processId(11L)
                .admittedRequirement(ExecutionRequirement.optimizerTasks(CapabilityTag.CPU_GENERAL))
                .build());
    assertTrue(drifted.isReplanRequired());
  }

  private static TableRuntime mockRuntime(
      TableFormat format,
      boolean optimizingEnabled,
      boolean expireSnapshotEnabled,
      boolean cleanOrphanEnabled,
      boolean cleanDanglingEnabled,
      boolean expireDataEnabled,
      boolean autoCreateTag) {
    TableConfiguration cfg = new TableConfiguration();
    OptimizingConfig opt = new OptimizingConfig();
    opt.setEnabled(optimizingEnabled);
    cfg.setOptimizingConfig(opt);
    cfg.setExpireSnapshotEnabled(expireSnapshotEnabled);
    cfg.setCleanOrphanEnabled(cleanOrphanEnabled);
    cfg.setDeleteDanglingDeleteFilesEnabled(cleanDanglingEnabled);
    DataExpirationConfig dataCfg = new DataExpirationConfig();
    dataCfg.setEnabled(expireDataEnabled);
    cfg.setExpiringDataConfig(dataCfg);
    TagConfiguration tagCfg = new TagConfiguration();
    tagCfg.setAutoCreateTag(autoCreateTag);
    cfg.setTagConfiguration(tagCfg);

    TableRuntime runtime = mock(TableRuntime.class);
    when(runtime.getFormat()).thenReturn(format);
    when(runtime.getTableIdentifier())
        .thenReturn(ServerTableIdentifier.of(1L, "cat", "db", "tbl_" + format.name(), format));
    when(runtime.getTableConfiguration()).thenReturn(cfg);
    when(runtime.getState(TableCleanupState.KEY)).thenReturn(new TableCleanupState());
    return runtime;
  }

  private static TableMaintainerContext contextWithConfig(TableConfiguration config) {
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

  private static TableMaintainerContext testMaintainerContext(
      boolean expireEnabled, int minCount, long snapshotTtlMinutes, long changeTtlMinutes) {
    TableConfiguration config = new TableConfiguration();
    config.setExpireSnapshotEnabled(expireEnabled);
    config.setSnapshotMinCount(minCount);
    config.setSnapshotTTLMinutes(snapshotTtlMinutes);
    config.setChangeDataTTLMinutes(changeTtlMinutes);
    config.setExpiringDataConfig(new DataExpirationConfig());
    config.setTagConfiguration(new TagConfiguration());
    return contextWithConfig(config);
  }
}
