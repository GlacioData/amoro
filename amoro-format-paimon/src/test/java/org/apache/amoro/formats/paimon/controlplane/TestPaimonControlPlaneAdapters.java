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

package org.apache.amoro.formats.paimon.controlplane;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;
import static org.mockito.Mockito.withSettings;

import org.apache.amoro.AmoroTable;
import org.apache.amoro.ServerTableIdentifier;
import org.apache.amoro.TableFormat;
import org.apache.amoro.TableRuntime;
import org.apache.amoro.TableSnapshot;
import org.apache.amoro.config.OptimizingConfig;
import org.apache.amoro.config.TableConfiguration;
import org.apache.amoro.controlplane.spi.ActionCommitContext;
import org.apache.amoro.controlplane.spi.ActionConflictPolicy;
import org.apache.amoro.controlplane.spi.ActionDescriptor;
import org.apache.amoro.controlplane.spi.ActionEvalContext;
import org.apache.amoro.controlplane.spi.ActionPlanContext;
import org.apache.amoro.controlplane.spi.ActionUrgency;
import org.apache.amoro.controlplane.spi.CleanupTimestampField;
import org.apache.amoro.controlplane.spi.CommitPublicationProbe;
import org.apache.amoro.controlplane.spi.CommitPublicationProbe.ProbeOutcome;
import org.apache.amoro.controlplane.spi.CommitReceipt;
import org.apache.amoro.controlplane.spi.ExecutionMode;
import org.apache.amoro.controlplane.spi.ExecutionRequirement;
import org.apache.amoro.controlplane.spi.ExternalAsyncJobSpec;
import org.apache.amoro.controlplane.spi.FormatLifecyclePlugin;
import org.apache.amoro.controlplane.spi.LocalActionExecutionContext;
import org.apache.amoro.controlplane.spi.LocalActionTask;
import org.apache.amoro.controlplane.spi.LocalMaintenanceSpec;
import org.apache.amoro.controlplane.spi.PinExclusionCapability;
import org.apache.amoro.controlplane.spi.TableActionClass;
import org.apache.amoro.controlplane.spi.TableActionEvaluation;
import org.apache.amoro.controlplane.spi.TableActionPlan;
import org.apache.amoro.controlplane.spi.TableVersionStamp;
import org.apache.amoro.controlplane.spi.TaskRecoveryCodec;
import org.apache.amoro.controlplane.spi.TaskRecoveryCodecProvider;
import org.apache.amoro.controlplane.spi.VersionPin;
import org.apache.amoro.exception.OptimizingCommitException;
import org.apache.amoro.exception.RuntimeStateConflictException;
import org.apache.amoro.formats.paimon.PaimonCatalogFactory;
import org.apache.amoro.formats.paimon.PaimonTable;
import org.apache.amoro.formats.paimon.PaimonTableCreationTime;
import org.apache.amoro.formats.paimon.controlplane.PaimonCommitPublicationProbe.PaimonCommitIdentity;
import org.apache.amoro.formats.paimon.controlplane.PaimonVersionPinGuard.RetentionFloor;
import org.apache.amoro.formats.paimon.optimizing.PaimonCompactionExecutorFactory;
import org.apache.amoro.formats.paimon.optimizing.PaimonCompactionInput;
import org.apache.amoro.formats.paimon.optimizing.PaimonCompactionOutput;
import org.apache.amoro.formats.paimon.optimizing.PaimonCompactionTask;
import org.apache.amoro.formats.paimon.optimizing.PaimonOptimizingEligibility;
import org.apache.amoro.formats.paimon.optimizing.health.PaimonAppendSnapshotAnalysis;
import org.apache.amoro.formats.paimon.optimizing.health.PaimonHealthEvaluationContext;
import org.apache.amoro.formats.paimon.optimizing.plan.PaimonOptimizingPlanner;
import org.apache.amoro.formats.paimon.optimizing.primary.PaimonBucketCompactionUnit;
import org.apache.amoro.formats.paimon.optimizing.primary.PaimonPrimaryKeyCompactionExecutorFactory;
import org.apache.amoro.formats.paimon.optimizing.primary.PaimonPrimaryKeyCompactionInput;
import org.apache.amoro.formats.paimon.optimizing.primary.PaimonPrimaryKeyCompactionOutput;
import org.apache.amoro.maintainer.ExternalTableMetadataSnapshot;
import org.apache.amoro.optimizing.FormatTableAnalysis;
import org.apache.amoro.optimizing.OptimizationContext;
import org.apache.amoro.optimizing.OptimizingType;
import org.apache.amoro.optimizing.TableOptimizingCommitter;
import org.apache.amoro.optimizing.TableOptimizingPlanner;
import org.apache.amoro.process.HttpRemoteSparkStandAloneSubmit;
import org.apache.amoro.table.TableCleanupState;
import org.apache.amoro.table.TableIdentifier;
import org.apache.amoro.utils.JacksonUtil;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hive.conf.HiveConf;
import org.apache.paimon.CoreOptions;
import org.apache.paimon.Snapshot;
import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.fs.FileIO;
import org.apache.paimon.fs.ResolvingFileIO;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.hive.HiveCatalogLoader;
import org.apache.paimon.hive.HiveCatalogLockContext;
import org.apache.paimon.hive.HiveCatalogLockFactory;
import org.apache.paimon.hive.SerializableHiveConf;
import org.apache.paimon.jdbc.JdbcCatalogLoader;
import org.apache.paimon.jdbc.JdbcCatalogLockContext;
import org.apache.paimon.jdbc.JdbcCatalogLockFactory;
import org.apache.paimon.options.CatalogOptions;
import org.apache.paimon.options.ExpireConfig;
import org.apache.paimon.options.Options;
import org.apache.paimon.privilege.AllGrantedPrivilegeChecker;
import org.apache.paimon.privilege.FileBasedPrivilegeManagerLoader;
import org.apache.paimon.privilege.PrivilegeCheckerImpl;
import org.apache.paimon.privilege.PrivilegeType;
import org.apache.paimon.privilege.PrivilegedCatalogLoader;
import org.apache.paimon.privilege.PrivilegedFileStoreTable;
import org.apache.paimon.rest.RESTCatalogLoader;
import org.apache.paimon.rest.RESTToken;
import org.apache.paimon.rest.RESTTokenFileIO;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.table.AppendOnlyFileStoreTable;
import org.apache.paimon.table.CatalogEnvironment;
import org.apache.paimon.table.ExpireSnapshots;
import org.apache.paimon.table.FallbackReadFileStoreTable;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.FileStoreTableFactory;
import org.apache.paimon.table.Table;
import org.apache.paimon.table.sink.BatchTableCommit;
import org.apache.paimon.table.sink.BatchTableWrite;
import org.apache.paimon.table.sink.BatchWriteBuilder;
import org.apache.paimon.table.sink.CommitMessage;
import org.apache.paimon.table.sink.StreamTableCommit;
import org.apache.paimon.table.sink.StreamTableWrite;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.utils.SnapshotManager;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.ArgumentCaptor;
import org.mockito.InOrder;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.io.InvalidClassException;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.io.ObjectStreamClass;
import java.nio.file.Path;
import java.sql.Timestamp;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.PriorityQueue;
import java.util.ServiceLoader;
import java.util.UUID;
import java.util.concurrent.CancellationException;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.zip.GZIPInputStream;
import java.util.zip.GZIPOutputStream;

/** Unit and integration tests for Paimon control-plane adapters and lifecycle actions. */
@DisplayName("Paimon Control-Plane Adapters")
public class TestPaimonControlPlaneAdapters {

  @Test
  void publicationClassifierRequiresPreWriteEvidenceAcrossBothAttempts() {
    PaimonCommitPublicationProbe probe = new PaimonCommitPublicationProbe();
    IOException storage = new IOException("cannot write temp manifest");
    RuntimeException prepare =
        new RuntimeException(
            "Exception occurs when preparing snapshot #3 by user test with hash 1 and kind COMPACT. Clean up.",
            storage);
    OptimizingCommitException rejected =
        new OptimizingCommitException("commit failed during manifest preparation", prepare);
    assertTrue(probe.isDefinitelyNotPublished(rejected));

    rejected.addSuppressed(
        new IllegalStateException(
            "direct attempt lost response", new IOException("catalog commit reply lost")));
    assertFalse(probe.isDefinitelyNotPublished(rejected));
    assertFalse(
        probe.isDefinitelyNotPublished(
            new OptimizingCommitException("commit response lost", true)));
    assertFalse(
        probe.isDefinitelyNotPublished(
            PaimonCommitPublicationProbe.rejectBeforeCommit(
                TableOptimizingCommitter.CommitMode.RECOVERY_REPLAY, prepare)));
  }

  @Test
  void fullRecoveryReplansOnlyPrimaryKeyWork(@TempDir Path warehouse) throws Exception {
    PaimonFormatLifecyclePlugin plugin = new PaimonFormatLifecyclePlugin();
    PaimonTable append = createAppendTable(warehouse, "append_full");
    PaimonTable primaryKey = createPrimaryKeyTable(warehouse, "pk_full");
    assertFalse(plugin.supportsReplanOnRecovery(() -> append, OptimizingType.FULL));
    assertTrue(plugin.supportsReplanOnRecovery(() -> primaryKey, OptimizingType.FULL));
    assertFalse(plugin.supportsReplanOnRecovery(() -> primaryKey, OptimizingType.MAJOR));
  }

  @Test
  @DisplayName(
      "PaimonCommitPublicationProbe detects real Paimon COMPACT commits and rejects non-COMPACT or unreadable history")
  void testPaimonCommitPublicationProbeRealAndMocked(@TempDir Path warehouse) throws Exception {
    PaimonTable pkTable = createPrimaryKeyTable(warehouse, "pk_probe");
    FileStoreTable storeTable = (FileStoreTable) pkTable.originalTable();

    String appendUser = "append-writer-" + UUID.randomUUID();
    long appendId = 101L;
    commitStreamAppend(storeTable, appendUser, appendId, 1, "alpha");

    String compactUser = CoreOptions.createCommitUser(storeTable.coreOptions().toConfiguration());
    long compactProcessId = 202L;
    commitFullCompact(storeTable, compactUser, compactProcessId);

    // Subsequent append leaves the COMPACT snapshot strictly behind latestSnapshot.
    commitStreamAppend(storeTable, appendUser, 102L, 2, "beta");

    Snapshot compactSnap = findSnapshotByUser(storeTable.snapshotManager(), compactUser);
    assertNotNull(compactSnap);
    assertEquals(Snapshot.CommitKind.COMPACT, compactSnap.commitKind());

    PaimonCommitPublicationProbe probe = new PaimonCommitPublicationProbe();

    // Direct commitUser token, composite paimon:<user>:<id>, and default token + override/property.
    CommitReceipt directReceipt =
        CommitReceipt.unbound().markInFlight(compactProcessId, 1L, compactUser, 1000L);
    PaimonProbeResult directResult = probe.inspect(pkTable, directReceipt);
    assertTrue(directResult.isPublished());
    assertEquals(
        compactSnap.id(),
        directResult
            .getObservedStamp()
            .versionOf(TableVersionStamp.DEFAULT_DOMAIN)
            .get()
            .longValue());

    CommitReceipt compositeReceipt =
        CommitReceipt.unbound()
            .markInFlight(
                compactProcessId,
                1L,
                PaimonCommitPublicationProbe.formatCommitToken(compactUser, compactProcessId),
                1000L);
    assertEquals(ProbeOutcome.PUBLISHED, probe.probe(pkTable, compositeReceipt));

    CommitReceipt defaultReceipt =
        CommitReceipt.empty(compactProcessId, 1L, 1000L)
            .markInFlight(CommitReceipt.defaultCommitToken(compactProcessId), 2000L);
    assertEquals(
        ProbeOutcome.PUBLISHED,
        probe.probe(
            pkTable,
            defaultReceipt,
            null,
            Collections.singletonMap(PaimonOptimizingPlanner.COMMIT_USER_PROPERTY, compactUser)));
    assertEquals(ProbeOutcome.PUBLISHED, probe.probe(pkTable, defaultReceipt, compactUser));

    // APPEND snapshot with matching user & id MUST NOT be classified as COMPACT publication.
    CommitReceipt appendReceipt =
        CommitReceipt.unbound().markInFlight(appendId, 1L, appendUser, 1000L);
    assertEquals(ProbeOutcome.INDETERMINATE, probe.probe(pkTable, appendReceipt));

    // Verbatim lossless token encoding/decoding with leading/trailing whitespace & colons.
    String verbatimUser = "  user:pk:1  ";
    long verbatimId = 303L;
    commitFullCompact(storeTable, verbatimUser, verbatimId);
    String encodedVerbatim =
        PaimonCommitPublicationProbe.encodeCommitToken(verbatimUser, verbatimId);
    // Even if control-plane receipt processId differs from planner commitIdentifier, decoded pair
    // binds exact (commitUser, commitIdentifier).
    CommitReceipt encodedReceipt =
        CommitReceipt.empty(1L, 0L, encodedVerbatim, 1000L).markInFlight(encodedVerbatim, 2000L);
    PaimonCommitIdentity resolvedVerbatim =
        PaimonCommitPublicationProbe.resolveCommitIdentity(encodedReceipt, null, null);
    assertNotNull(resolvedVerbatim);
    assertEquals(verbatimUser, resolvedVerbatim.getCommitUser());
    assertEquals(verbatimId, resolvedVerbatim.getCommitIdentifier());
    assertEquals(ProbeOutcome.PUBLISHED, probe.probe(pkTable, encodedReceipt));

    // Real Paimon rollback regression: commit COMPACT B, rollback to A -> latestSnapshot == A,
    // processSealed == true -> MUST return INDETERMINATE rather than NOT_PUBLISHED.
    Snapshot beforeRollback = storeTable.snapshotManager().latestSnapshot();
    TableVersionStamp beforeRollbackStamp =
        TableVersionStamp.singleDomain(
            beforeRollback.id(), Math.max(0L, beforeRollback.timeMillis()));
    String rollbackUser = "rb-user-" + UUID.randomUUID();
    commitFullCompact(storeTable, rollbackUser, 505L);
    storeTable.rollbackTo(beforeRollback.id());
    CommitReceipt rolledBackReceipt =
        CommitReceipt.unbound()
            .markInFlight(
                505L,
                1L,
                PaimonCommitPublicationProbe.encodeCommitToken(rollbackUser, 505L),
                2000L);
    assertEquals(
        ProbeOutcome.INDETERMINATE,
        probe.probe(pkTable, rolledBackReceipt, beforeRollbackStamp, true));

    // Bare amoro-<processId> without explicit/encoded commitUser MUST fail closed as INDETERMINATE,
    // even if a snapshot happened to commit under user "amoro-<processId>".
    long guessedId = 404L;
    String accidentalAmoroUser = CommitReceipt.defaultCommitToken(guessedId);
    commitStreamAppend(storeTable, appendUser, 103L, 3, "gamma");
    commitFullCompact(storeTable, accidentalAmoroUser, guessedId);
    CommitReceipt bareDefaultReceipt =
        CommitReceipt.empty(guessedId, 1L, 1000L).markInFlight(accidentalAmoroUser, 2000L);
    assertEquals(ProbeOutcome.INDETERMINATE, probe.probe(pkTable, bareDefaultReceipt));
    assertEquals(
        ProbeOutcome.PUBLISHED, probe.probe(pkTable, bareDefaultReceipt, accidentalAmoroUser));

    // Unmatched process stays INDETERMINATE (including with expectedBaseVersion + processSealed
    // due to snapshot rollback ambiguity).
    Snapshot latest = storeTable.snapshotManager().latestSnapshot();
    TableVersionStamp latestStamp =
        TableVersionStamp.singleDomain(latest.id(), Math.max(0L, latest.timeMillis()));
    CommitReceipt missing = CommitReceipt.unbound().markInFlight(999L, 1L, "missing-user", 1000L);
    assertEquals(ProbeOutcome.INDETERMINATE, probe.probe(pkTable, missing));
    assertEquals(ProbeOutcome.INDETERMINATE, probe.probe(pkTable, missing, latestStamp, true));
    assertEquals(ProbeOutcome.INDETERMINATE, probe.probe(pkTable, missing, latestStamp, false));

    // Strict CommitKind.COMPACT checks: real mocked COMPACT passes, null & APPEND reject.
    Snapshot snap1 = mock(Snapshot.class);
    when(snap1.id()).thenReturn(1L);
    when(snap1.timeMillis()).thenReturn(1000L);
    when(snap1.commitUser()).thenReturn("u1");
    when(snap1.commitIdentifier()).thenReturn(55L);
    when(snap1.commitKind()).thenReturn(Snapshot.CommitKind.COMPACT);

    Snapshot snapNullKind = mock(Snapshot.class);
    when(snapNullKind.id()).thenReturn(1L);
    when(snapNullKind.timeMillis()).thenReturn(1000L);
    when(snapNullKind.commitUser()).thenReturn("u1");
    when(snapNullKind.commitIdentifier()).thenReturn(55L);
    when(snapNullKind.commitKind()).thenReturn(null);
    SnapshotManager nullKindManager = mock(SnapshotManager.class);
    when(nullKindManager.latestSnapshot()).thenReturn(snapNullKind);
    when(nullKindManager.earliestSnapshotId()).thenReturn(1L);
    FileStoreTable nullKindTable = mock(FileStoreTable.class);
    when(nullKindTable.snapshotManager()).thenReturn(nullKindManager);
    PaimonTable nullKindWrapper = mock(PaimonTable.class);
    when(nullKindWrapper.id()).thenReturn(TableIdentifier.of("cat", "db", "null_kind"));
    when(nullKindWrapper.originalTable()).thenReturn(nullKindTable);
    CommitReceipt u1Receipt = CommitReceipt.unbound().markInFlight(55L, 1L, "u1", 1000L);
    assertEquals(ProbeOutcome.INDETERMINATE, probe.probe(nullKindWrapper, u1Receipt));

    SnapshotManager gapManager = mock(SnapshotManager.class);
    Snapshot snap3 = mock(Snapshot.class);
    when(snap3.id()).thenReturn(3L);
    when(snap3.timeMillis()).thenReturn(3000L);
    when(gapManager.latestSnapshot()).thenReturn(snap3);
    when(gapManager.earliestSnapshotId()).thenReturn(1L);
    when(gapManager.tryGetSnapshot(2L)).thenThrow(new FileNotFoundException("expired 2"));

    FileStoreTable gapTable = mock(FileStoreTable.class);
    when(gapTable.snapshotManager()).thenReturn(gapManager);
    PaimonTable mockWrapper = mock(PaimonTable.class);
    when(mockWrapper.id()).thenReturn(TableIdentifier.of("cat", "db", "gap"));
    when(mockWrapper.originalTable()).thenReturn(gapTable);
    CommitReceipt gapReceipt = CommitReceipt.unbound().markInFlight(55L, 1L, "u1", 1000L);
    assertEquals(ProbeOutcome.INDETERMINATE, probe.probe(mockWrapper, gapReceipt));

    // Bounded probe budget exhaustion -> INDETERMINATE
    SnapshotManager longManager = mock(SnapshotManager.class);
    Snapshot snap4 = mock(Snapshot.class);
    when(snap4.id()).thenReturn(4L);
    when(snap4.timeMillis()).thenReturn(4000L);
    Snapshot snap2 = mock(Snapshot.class);
    when(snap2.id()).thenReturn(2L);
    when(snap2.timeMillis()).thenReturn(2000L);
    when(longManager.latestSnapshot()).thenReturn(snap4);
    when(longManager.earliestSnapshotId()).thenReturn(1L);
    when(longManager.tryGetSnapshot(3L)).thenReturn(snap3);
    when(longManager.tryGetSnapshot(2L)).thenReturn(snap2);
    when(longManager.tryGetSnapshot(1L)).thenReturn(snap1);
    FileStoreTable longTable = mock(FileStoreTable.class);
    when(longTable.snapshotManager()).thenReturn(longManager);
    PaimonTable longWrapper = mock(PaimonTable.class);
    when(longWrapper.id()).thenReturn(TableIdentifier.of("cat", "db", "budget"));
    when(longWrapper.originalTable()).thenReturn(longTable);

    PaimonCommitPublicationProbe narrowProbe = new PaimonCommitPublicationProbe(2);
    assertEquals(ProbeOutcome.INDETERMINATE, narrowProbe.probe(longWrapper, gapReceipt));
    assertEquals(
        ProbeOutcome.PUBLISHED, new PaimonCommitPublicationProbe(4).probe(longWrapper, gapReceipt));

    // Unreadable latestSnapshot -> INDETERMINATE
    @SuppressWarnings("unchecked")
    AmoroTable<FileStoreTable> unreadable = mock(AmoroTable.class);
    SnapshotManager failingManager = mock(SnapshotManager.class);
    when(failingManager.latestSnapshot()).thenThrow(new RuntimeException("io error"));
    FileStoreTable failingTable = mock(FileStoreTable.class);
    when(failingTable.snapshotManager()).thenReturn(failingManager);
    when(unreadable.id()).thenReturn(TableIdentifier.of("cat", "db", "io"));
    when(unreadable.originalTable()).thenReturn(failingTable);
    assertEquals(ProbeOutcome.INDETERMINATE, probe.probe(unreadable, gapReceipt));
  }

  @Test
  @DisplayName(
      "PaimonVersionPinGuard computes snapshot ID + order floors and prevents Paimon ExpireSnapshots from deleting pinned snapshots (TLA-15)")
  void testPaimonVersionPinGuardRetentionTla15(@TempDir Path warehouse) throws Exception {
    VersionPin pinSnap2 = VersionPin.of(10L, TableActionClass.REWRITE_DATA, 2L, 2000L, 2000L);
    VersionPin pinSnap4 = VersionPin.of(11L, TableActionClass.REWRITE_DATA, 4L, 4000L, 4000L);
    VersionPin otherDomain =
        VersionPin.of(12L, TableActionClass.REWRITE_DATA, "other", 1L, 500L, 500L);
    List<VersionPin> pins = Arrays.asList(pinSnap2, pinSnap4, otherDomain);

    RetentionFloor floor = PaimonVersionPinGuard.retentionFloor(pins);
    assertTrue(floor.hasActivePins());
    assertEquals(Long.valueOf(2L), floor.getMinPinnedSnapshotId().get());
    assertEquals(2000L, floor.getMinRetentionOrderMillis());
    assertEquals(1999L, floor.effectiveExpireOlderThan(9999L));
    assertEquals(21, floor.effectiveRetainMax(5, 22L));
    assertEquals(21, floor.effectiveRetainMin(1, 22L));
    assertEquals(2L, floor.clampExpireUntilExclusive(5L));
    assertEquals(Long.valueOf(1L), floor.maxExpirableSnapshotId().get());
    assertEquals(Long.valueOf(1L), PaimonVersionPinGuard.maxExpirableSnapshotId(pins).get());
    assertFalse(PaimonVersionPinGuard.maxExpirableSnapshotId(Collections.emptyList()).isPresent());
    assertFalse(PaimonVersionPinGuard.isSafeUnderConcurrentWrites(pins));
    assertFalse(floor.isSafeUnderConcurrentWrites());
    assertTrue(PaimonVersionPinGuard.isSafeUnderConcurrentWrites(pins, true));
    assertTrue(PaimonVersionPinGuard.isSafeUnderConcurrentWrites(Collections.emptyList()));
    assertTrue(floor.protectsSnapshot(2L, 2000L));
    assertFalse(floor.protectsSnapshot(1L, 1000L));

    // SnapshotManager failure fails closed to Long.MIN_VALUE / Integer.MAX_VALUE.
    SnapshotManager brokenManager = mock(SnapshotManager.class);
    when(brokenManager.tryGetSnapshot(2L)).thenThrow(new FileNotFoundException("missing"));
    when(brokenManager.latestSnapshotId()).thenThrow(new RuntimeException("hdfs down"));
    assertEquals(
        Long.MIN_VALUE, PaimonVersionPinGuard.effectiveExpireOlderThan(brokenManager, 9999L, pins));
    assertEquals(
        Integer.MAX_VALUE, PaimonVersionPinGuard.effectiveRetainMax(5, brokenManager, pins));
    assertEquals(
        Integer.MAX_VALUE, PaimonVersionPinGuard.effectiveRetainMin(1, brokenManager, pins));

    // Real Paimon ExpireSnapshots execution with 5 commits and snapshot #2 pinned
    PaimonTable appendTable = createAppendTable(warehouse, "append_pin");
    FileStoreTable store = (FileStoreTable) appendTable.originalTable();
    for (int i = 1; i <= 5; i++) {
      commitBatchAppend(store, i, "row-" + i);
      Thread.sleep(5L);
    }
    SnapshotManager sm = store.snapshotManager();
    long latestId = sm.latestSnapshotId();
    assertEquals(5L, latestId);
    Snapshot snap2 = sm.snapshot(2L);
    VersionPin realPin =
        VersionPin.of(
            77L, TableActionClass.REWRITE_DATA, 2L, snap2.timeMillis(), snap2.timeMillis());

    long now = System.currentTimeMillis();
    long safeCutoff =
        PaimonVersionPinGuard.effectiveExpireOlderThan(
            sm, now + 10_000L, Collections.singletonList(realPin));
    int safeRetainMax =
        PaimonVersionPinGuard.effectiveRetainMax(2, sm, Collections.singletonList(realPin));
    int safeRetainMin =
        PaimonVersionPinGuard.effectiveRetainMin(1, sm, Collections.singletonList(realPin));
    assertTrue(safeCutoff < snap2.timeMillis());
    assertEquals(4, safeRetainMax);
    assertEquals(4, safeRetainMin);

    long retainMillis = Math.max(0L, now - safeCutoff);
    ExpireSnapshots expireSnapshots = store.newExpireSnapshots();
    expireSnapshots.config(
        ExpireConfig.builder()
            .snapshotRetainMin(safeRetainMin)
            .snapshotRetainMax(safeRetainMax)
            .snapshotTimeRetain(Duration.ofMillis(retainMillis))
            .build());
    expireSnapshots.expire();

    // Snapshot 1 expires while pinned snapshot 2 through 5 MUST survive.
    assertFalse(sm.snapshotExists(1L), "Unpinned snapshot #1 before pin floor may expire");
    assertTrue(sm.snapshotExists(2L), "Pinned Paimon snapshot #2 must NEVER expire");
    assertNotNull(sm.tryGetSnapshot(2L));
    assertNotNull(sm.tryGetSnapshot(5L));
  }

  @Test
  void unifiedPropertiesAreValidatedWithoutChangingTheOpenPlugin() {
    boolean discovered = false;
    for (FormatLifecyclePlugin candidate : ServiceLoader.load(FormatLifecyclePlugin.class)) {
      if (candidate instanceof PaimonFormatLifecyclePlugin) {
        discovered = true;
      }
    }
    assertTrue(discovered);
    PaimonFormatLifecyclePlugin plugin = new PaimonFormatLifecyclePlugin();
    plugin.open(Collections.emptyMap());
    TableRuntime runtime = maintenanceRuntime(Collections.emptyMap(), new TableCleanupState());
    assertEquals("paimon", plugin.name());
    assertEquals(Collections.singleton(TableFormat.PAIMON), plugin.supportedFormats());
    assertTrue(plugin.requiredStates(TableFormat.PAIMON).isEmpty());
    assertTrue(plugin.isOptimizingEnabled(TableFormat.PAIMON));
    assertFalse(plugin.isOptimizingEnabled(TableFormat.ICEBERG));
    assertEquals(
        EnumSet.of(
            TableActionClass.REWRITE_DATA,
            TableActionClass.SYNC_METADATA,
            TableActionClass.EXPIRE_VERSIONS,
            TableActionClass.RECLAIM_STORAGE),
        plugin.supportedActionClasses(TableFormat.PAIMON));
    assertTrue(plugin.supportedActionClasses(TableFormat.ICEBERG).isEmpty());
    assertEquals(
        Collections.singletonList("sync-table-meta"),
        plugin.supportedActionNames(TableFormat.PAIMON, TableActionClass.SYNC_METADATA));
    assertEquals(
        Collections.singletonList("expire-snapshots"),
        plugin.supportedActionNames(TableFormat.PAIMON, TableActionClass.EXPIRE_VERSIONS));
    assertEquals(
        Collections.singletonList("clean-orphans"),
        plugin.supportedActionNames(TableFormat.PAIMON, TableActionClass.RECLAIM_STORAGE));
    assertEquals(
        Optional.of(Duration.ofHours(48)),
        plugin.scheduleInterval(TableFormat.PAIMON, runtime, "sync-table-meta"));
    assertEquals(
        Optional.of(Duration.ofHours(24)),
        plugin.scheduleInterval(TableFormat.PAIMON, runtime, "expire-snapshots"));
    assertEquals(
        Optional.of(Duration.ofHours(24)),
        plugin.scheduleInterval(TableFormat.PAIMON, null, "expire-snapshots"));
    assertEquals(
        Optional.of(Duration.ofHours(48)),
        plugin.scheduleInterval(TableFormat.PAIMON, runtime, "clean-orphans"));
    assertEquals(Optional.empty(), plugin.initialDelay(TableFormat.PAIMON, "sync-table-meta"));
    plugin.validateProperties(Collections.singletonMap("optimizing.enabled", "false"));
    assertTrue(plugin.isOptimizingEnabled(TableFormat.PAIMON));
    String[][] invalid = {
      {"unknown", "true"},
      {"optimizing.enabled", "yes"},
      {"clean-orphans.enabled", "1"},
      {"sync-table-meta.enabled", ""},
      {"expire-snapshots.enabled", "invalid"},
      {"sync-table-meta.initial-delay", "-1s"},
      {"sync-table-meta.initial-delay", "bad"},
      {"sync-table-meta.initial-delay", "9223372036854775807ms"},
      {"sync-table-meta.trigger-parallelism", "2147483648"},
      {"sync-table-meta.interval", "0s"},
      {"sync-table-meta.interval", "-1s"},
      {"sync-table-meta.trigger-parallelism", "0"},
      {"sync-table-meta.trigger-parallelism", "1.5"},
      {"expire-snapshots.interval", "0"},
      {"expire-snapshots.interval", "42xx"},
      {"clean-orphans.interval", "0s"},
      {"clean-orphans.static-table-threshold", "0d"},
      {"clean-orphans.static-table-threshold", "-2d"},
      {"clean-orphans.engine", " "},
      {"expire-snapshots.engine", "\t"},
      {"spark-version", ""},
      {"spark-version", "3.5.4"},
      {"spark-version", "abc"},
      {"spark-version", "0"}
    };
    for (String[] pair : invalid) {
      Map<String, String> properties = Collections.singletonMap(pair[0], pair[1]);
      assertThrows(
          IllegalArgumentException.class, () -> plugin.validateProperties(properties), pair[0]);
      assertThrows(IllegalArgumentException.class, () -> plugin.open(properties), pair[0]);
    }
    assertTrue(plugin.isOptimizingEnabled(TableFormat.PAIMON));
    Map<String, String> disabled = new HashMap<>();
    disabled.put("sync-table-meta.enabled", "false");
    disabled.put("expire-snapshots.enabled", "false");
    disabled.put("clean-orphans.enabled", "false");
    clearInvocations(runtime);
    plugin.open(disabled);
    assertEquals(
        Collections.singleton(TableActionClass.REWRITE_DATA),
        plugin.supportedActionClasses(TableFormat.PAIMON));
    for (TableActionClass action :
        Arrays.asList(
            TableActionClass.SYNC_METADATA,
            TableActionClass.EXPIRE_VERSIONS,
            TableActionClass.RECLAIM_STORAGE)) {
      assertFalse(plugin.evaluate(evaluation(runtime, action, Long.MAX_VALUE)).isNecessary());
      assertTrue(plugin.supportedActionNames(TableFormat.PAIMON, action).isEmpty());
    }
    assertEquals(
        Optional.empty(), plugin.scheduleInterval(TableFormat.PAIMON, runtime, "expire-snapshots"));
    verify(runtime, never()).getTableConfig();
  }

  @Test
  void metadataStartupDistinguishesMissingDelayFromExplicitZero() {
    PaimonFormatLifecyclePlugin plugin = new PaimonFormatLifecyclePlugin();
    TableRuntime runtime = maintenanceRuntime(Collections.emptyMap(), new TableCleanupState());
    long before = System.currentTimeMillis();
    plugin.open(Collections.singletonMap("sync-table-meta.initial-delay", ""));
    assertEquals(Optional.empty(), plugin.initialDelay(TableFormat.PAIMON, "sync-table-meta"));
    TableActionEvaluation waiting =
        plugin.evaluate(evaluation(runtime, TableActionClass.SYNC_METADATA, before));
    assertFalse(waiting.isNecessary());
    assertTrue(waiting.getNextCheckDelayMillis() >= Duration.ofHours(48).toMillis() + 10_000L);
    long due = before + waiting.getNextCheckDelayMillis();
    TableActionEvaluation ready =
        plugin.evaluate(evaluation(runtime, TableActionClass.SYNC_METADATA, due));
    assertEquals(
        ExecutionRequirement.localMaintenance(2, PinExclusionCapability.NONE),
        ready.getExecutionRequirement());

    Map<String, String> properties = new HashMap<>();
    properties.put("sync-table-meta.initial-delay", "0s");
    properties.put("sync-table-meta.trigger-parallelism", "5");
    properties.put("sync-table-meta.interval", "15min");
    properties.put("optimizing.enabled", "false");
    before = System.currentTimeMillis();
    plugin.open(properties);
    long after = System.currentTimeMillis();
    assertEquals(
        Optional.of(Duration.ZERO), plugin.initialDelay(TableFormat.PAIMON, "sync-table-meta"));
    assertEquals(
        Optional.of(Duration.ofMinutes(15)),
        plugin.scheduleInterval(TableFormat.PAIMON, runtime, "sync-table-meta"));
    assertFalse(
        plugin
            .evaluate(evaluation(runtime, TableActionClass.SYNC_METADATA, before + 9999))
            .isNecessary());
    TableActionEvaluation enabled =
        plugin.evaluate(evaluation(runtime, TableActionClass.SYNC_METADATA, after + 10_000));
    assertEquals(
        ExecutionRequirement.localMaintenance(5, PinExclusionCapability.NONE),
        enabled.getExecutionRequirement());
    assertTrue(plugin.plan(planning(runtime, ready, due)).isReplanRequired());
    verify(runtime, never()).getTableConfig();
    verify(runtime, never()).loadTable();
  }

  @Test
  void metadataSyncFencesCreationBeforePublishingAndPropagatesEpochConflict(@TempDir Path warehouse)
      throws Exception {
    PaimonFormatLifecyclePlugin plugin = new PaimonFormatLifecyclePlugin();
    plugin.open(Collections.singletonMap("sync-table-meta.initial-delay", "0s"));
    TableRuntime runtime = maintenanceRuntime(Collections.emptyMap(), new TableCleanupState());
    long due = System.currentTimeMillis() + 10_000L;
    TableActionEvaluation evaluated =
        plugin.evaluate(evaluation(runtime, TableActionClass.SYNC_METADATA, due));
    assertEquals(
        ExecutionMode.LOCAL_AMS_MAINTENANCE,
        plugin
            .plan(planning(runtime, evaluated, due).toBuilder().admittedRequirement(null).build())
            .getMode());
    TableActionPlan plan = plugin.plan(planning(runtime, evaluated, due));
    assertEquals(ExecutionMode.LOCAL_AMS_MAINTENANCE, plan.getMode());
    assertEquals(CleanupTimestampField.NONE, plan.getLocalMaintenanceSpec().getTimestampField());
    LocalActionTask task = plan.getLocalMaintenanceSpec().getCustomTask();
    PaimonTable table = createPrimaryKeyTable(warehouse, "sync_test");
    commitBatchAppend(table.originalTable(), 1, "alpha");
    LocalActionExecutionContext context = mock(LocalActionExecutionContext.class);
    ServerTableIdentifier trusted =
        ServerTableIdentifier.of(23L, "cat", "db1", "sync_test", TableFormat.PAIMON);
    when(context.getTableIdentifier()).thenReturn(trusted);
    doReturn(table).when(context).loadTable();
    RuntimeStateConflictException conflict =
        new RuntimeStateConflictException(23L, "paimon_table_creation_time");
    doThrow(conflict)
        .doThrow(new IllegalStateException("wrapped fence", conflict))
        .doThrow(new CancellationException())
        .doThrow(new IllegalStateException("storage unavailable"))
        .doNothing()
        .when(context)
        .updateFormatStateFenced(eq(PaimonTableCreationTime.KEY), any());
    assertSame(
        conflict, assertThrows(RuntimeStateConflictException.class, () -> task.execute(context)));
    assertSame(
        conflict, assertThrows(RuntimeStateConflictException.class, () -> task.execute(context)));
    assertThrows(CancellationException.class, () -> task.execute(context));
    verify(context, never()).syncExternalTableMetadata(any());
    assertTrue(task.execute(context).isEmpty());
    ArgumentCaptor<ExternalTableMetadataSnapshot> metadata =
        ArgumentCaptor.forClass(ExternalTableMetadataSnapshot.class);
    verify(context).syncExternalTableMetadata(metadata.capture());
    ExternalTableMetadataSnapshot snapshot = metadata.getValue();
    assertSame(trusted, snapshot.getTableIdentifier());
    assertEquals("id", snapshot.getPrimaryKey());
    assertEquals(Integer.valueOf(1), snapshot.getNumBuckets());
    assertEquals("1", snapshot.getSnapshotId());
    assertTrue(snapshot.getSchemaJson().contains("name"));
    assertNotNull(snapshot.getBaseLocation());
    assertNotNull(snapshot.getTableLocation());
    clearInvocations(context);
    InOrder order = inOrder(context);
    task.execute(context);
    order.verify(context).updateFormatStateFenced(eq(PaimonTableCreationTime.KEY), any());
    order.verify(context).syncExternalTableMetadata(any());
  }

  @Test
  void expirationAppliesEligibilityThenEffectiveIntervalThenStrictSnapshotCount() {
    PaimonFormatLifecyclePlugin plugin = new PaimonFormatLifecyclePlugin();
    Map<String, String> config = new HashMap<>();
    config.put("optimizing.enabled", "false");
    config.put("expire-snapshots.interval", "4h");
    plugin.open(config);
    long now = Duration.ofDays(10).toMillis();
    Map<String, String> properties = eligibleProperties();
    TableCleanupState cleanup =
        new TableCleanupState().setLastSnapshotsExpiringTime(now - Duration.ofHours(2).toMillis());
    TableRuntime runtime = maintenanceRuntime(properties, cleanup);
    ActionEvalContext context = evaluation(runtime, TableActionClass.EXPIRE_VERSIONS, now);
    properties.put("snapshot.time-retained", "2 h");
    properties.put("write-only", "false");
    assertFalse(plugin.evaluate(context).isNecessary());
    properties.put("write-only", "true");
    properties.put("self-optimizing.enabled", "false");
    assertFalse(plugin.evaluate(context).isNecessary());
    verify(runtime, never()).getState(TableCleanupState.KEY);
    properties.put("self-optimizing.enabled", "true");
    properties.put("snapshot.time-retained", "1h");
    assertEquals(
        Optional.of(Duration.ofHours(4)),
        plugin.scheduleInterval(TableFormat.PAIMON, runtime, "expire-snapshots"));
    properties.put("snapshot.time-retained", "9223372036854776s");
    assertEquals(
        Optional.of(Duration.ofHours(4)),
        plugin.scheduleInterval(TableFormat.PAIMON, runtime, "expire-snapshots"));
    assertFalse(plugin.evaluate(context).isNecessary());
    properties.put("snapshot.time-retained", "2 h");
    assertEquals(
        Optional.of(Duration.ofHours(2)),
        plugin.scheduleInterval(TableFormat.PAIMON, runtime, "expire-snapshots"));
    assertEquals(
        1L,
        plugin
            .evaluate(context.toBuilder().evaluateTimeMillis(now - 1).build())
            .getNextCheckDelayMillis());
    VersionPin pin = VersionPin.of(1L, TableActionClass.REWRITE_DATA, 1L, 1000L, 1000L);
    assertTrue(
        plugin
            .evaluate(context.toBuilder().activePins(Collections.singletonList(pin)).build())
            .isRetryable());
    verify(runtime, never()).loadTable();
    PaimonTable table = mock(PaimonTable.class);
    doReturn(table).when(runtime).loadTable();
    when(table.snapshotCount()).thenReturn(10L, 11L, 12L, 13L);
    properties.put("snapshot.num-retained.max", "5");
    assertFalse(plugin.evaluate(context).isNecessary());
    assertTrue(plugin.evaluate(context).isNecessary());
    properties.put("snapshot.num-retained.max", "12");
    assertFalse(plugin.evaluate(context).isNecessary());
    TableActionEvaluation evaluation = plugin.evaluate(context);
    assertEquals(
        ExecutionRequirement.externalAsyncEngine("sl-spark-http", PinExclusionCapability.NONE),
        evaluation.getExecutionRequirement());
    assertFalse(evaluation.hasVersionPin());
    HttpRemoteSparkStandAloneSubmit engine = new HttpRemoteSparkStandAloneSubmit();
    plugin.availableExecuteEngines(Collections.singletonList(engine));
    ActionPlanContext planning = planning(runtime, evaluation, now + 500L);
    assertEquals(
        "sljdp", plugin.plan(planning).getExternalJobSpec().getParameters().get("curUser"));
    engine.open(Collections.singletonMap("execute.user", "paimon-user"));
    plugin.availableExecuteEngines(Collections.singletonList(engine));
    assertTrue(
        plugin
            .plan(
                planning
                    .toBuilder()
                    .admittedRequirement(ExecutionRequirement.externalAsyncEngine("other"))
                    .build())
            .isReplanRequired());
    assertEquals(
        ExecutionMode.EXTERNAL_ASYNC_ENGINE,
        plugin.plan(planning.toBuilder().admittedRequirement(null).build()).getMode());
    TableActionPlan plan = plugin.plan(planning);
    assertEquals(ExecutionMode.EXTERNAL_ASYNC_ENGINE, plan.getMode());
    ExternalAsyncJobSpec spec = plan.getExternalJobSpec();
    assertEquals("sl-spark-http", spec.getExecutionEngine());
    assertEquals(
        CleanupTimestampField.LAST_SNAPSHOTS_EXPIRING_TIME, spec.getCleanupTimestampField());
    assertNull(spec.getCleanupTimestampOverrideMillis());
    assertNull(spec.getPreparedProcess());
    Map<String, String> frozen = spec.getParameters();
    String olderThan = new Timestamp(now + 500L - Duration.ofHours(2).toMillis()).toString();
    assertEquals(olderThan, frozen.get("older_than"));
    assertEquals(
        "CALL sys.expire_snapshots(table => 'db.orders', retain_max => 12, older_than => '"
            + olderThan
            + "', options => 'snapshot.expire.limit=500,snapshot.expire.execution-mode=async,"
            + "snapshot.ignore-empty-commit=true,snapshot.clean-empty-directories=true')",
        frozen.get("hql"));
    assertEquals("paimon-user", frozen.get("curUser"));
    assertEquals("354", frozen.get("sparkVersion"));
    assertEquals(
        "{\"sparkVersion\":\"354\",\"spark.custom.paimon.version\":\"1.3\"}", frozen.get("conf"));
    properties.put("snapshot.time-retained", "3h");
    assertEquals(olderThan, frozen.get("older_than"));
    assertTrue(frozen.get("hql").contains(olderThan));
    assertThrows(UnsupportedOperationException.class, () -> frozen.put("hql", "changed"));
    assertEquals(
        spec, JacksonUtil.parseObject(JacksonUtil.toJSONString(spec), ExternalAsyncJobSpec.class));
    engine.close();
  }

  @Test
  void expirationValidatesOptionsAndEscapesTableLiteralBeforePublication() {
    PaimonFormatLifecyclePlugin plugin = new PaimonFormatLifecyclePlugin();
    Map<String, String> config = new HashMap<>();
    config.put("expire-snapshots.engine", "custom-engine");
    config.put("spark-version", "355");
    plugin.open(config);
    Map<String, String> properties = eligibleProperties();
    properties.put("snapshot.expire.limit", "123");
    properties.put("snapshot.expire.execution-mode", "sync");
    properties.put("snapshot.ignore-empty-commit", "false");
    properties.put("snapshot.clean-empty-directories", "false");
    TableRuntime runtime = maintenanceRuntime(properties, new TableCleanupState());
    when(runtime.getTableIdentifier())
        .thenReturn(ServerTableIdentifier.of(23L, "cat", "d'b", "t\\x", TableFormat.PAIMON));
    PaimonTable table = mock(PaimonTable.class);
    when(table.snapshotCount()).thenReturn(15L);
    long now = Duration.ofDays(10).toMillis();
    TableActionEvaluation evaluation =
        plugin.evaluate(
            evaluation(runtime, TableActionClass.EXPIRE_VERSIONS, now)
                .toBuilder()
                .table(table)
                .build());
    ActionPlanContext planning = planning(runtime, evaluation, now);
    ExternalAsyncJobSpec job = plugin.plan(planning).getExternalJobSpec();
    assertEquals("custom-engine", job.getExecutionEngine());
    assertEquals("355", job.getParameters().get("sparkVersion"));
    String sql = job.getParameters().get("hql");
    assertTrue(sql.contains("table => 'd\\'b.t\\\\x'"));
    assertTrue(
        sql.contains(
            "snapshot.expire.limit=123,snapshot.expire.execution-mode=sync,"
                + "snapshot.ignore-empty-commit=false,snapshot.clean-empty-directories=false"));
    HttpRemoteSparkStandAloneSubmit.validateSparkSql(sql);
    for (String key :
        Arrays.asList(
            "snapshot.expire.limit",
            "snapshot.expire.execution-mode",
            "snapshot.ignore-empty-commit",
            "snapshot.clean-empty-directories",
            "snapshot.num-retained.max",
            "snapshot.time-retained")) {
      String original = properties.put(key, "1,untrusted=2");
      assertThrows(IllegalArgumentException.class, () -> plugin.plan(planning), key);
      if (original == null) {
        properties.remove(key);
      } else {
        properties.put(key, original);
      }
    }
    when(runtime.getTableIdentifier())
        .thenReturn(ServerTableIdentifier.of(23L, "cat", "db", "${unsafe}", TableFormat.PAIMON));
    assertThrows(IllegalArgumentException.class, () -> plugin.plan(planning));
  }

  @Test
  void cleanOrphansChecksEligibilityAndIntervalBeforeReadingAndFailsOnUnreadableCommit() {
    PaimonFormatLifecyclePlugin plugin = new PaimonFormatLifecyclePlugin();
    plugin.open(Collections.singletonMap("clean-orphans.interval", "1h"));
    Map<String, String> properties = eligibleProperties();
    long now = Duration.ofDays(10).toMillis();
    long last = now - Duration.ofHours(1).toMillis();
    TableCleanupState cleanup = new TableCleanupState().setLastOrphanFilesCleanTime(last);
    TableRuntime runtime = maintenanceRuntime(properties, cleanup);
    ActionEvalContext context = evaluation(runtime, TableActionClass.RECLAIM_STORAGE, now);
    properties.remove("write-only");
    assertFalse(plugin.evaluate(context).isNecessary());
    properties.put("write-only", "true");
    assertFalse(
        plugin.evaluate(context.toBuilder().evaluateTimeMillis(now - 1).build()).isNecessary());
    verify(runtime, never()).loadTable();
    PaimonTable table = mock(PaimonTable.class);
    doReturn(table).when(runtime).loadTable();
    TableSnapshot snapshot = mock(TableSnapshot.class);
    when(snapshot.commitTime()).thenReturn(last);
    IllegalStateException unreadable = new IllegalStateException("snapshot unavailable");
    when(table.currentSnapshot()).thenReturn(null).thenThrow(unreadable).thenReturn(snapshot);
    assertThrows(IllegalStateException.class, () -> plugin.evaluate(context));
    assertSame(
        unreadable,
        assertThrows(IllegalStateException.class, () -> plugin.evaluate(context)).getCause());
    assertFalse(plugin.evaluate(context).isNecessary());
    assertEquals(last, cleanup.getLastOrphanFilesCleanTime());
  }

  @Test
  void cleanOrphansPrioritizesStaticWatermarkAndReplansBothDirections() throws Exception {
    PaimonFormatLifecyclePlugin plugin = new PaimonFormatLifecyclePlugin();
    plugin.open(Collections.singletonMap("clean-orphans.engine", "spark-clean"));
    long now = Duration.ofDays(10).toMillis();
    long threshold = now - Duration.ofDays(6).toMillis();
    long last = now - Duration.ofHours(48).toMillis();
    TableCleanupState cleanup = new TableCleanupState().setLastOrphanFilesCleanTime(last);
    TableRuntime runtime = maintenanceRuntime(eligibleProperties(), cleanup);
    when(runtime.getTableIdentifier())
        .thenReturn(ServerTableIdentifier.of(23L, "cat", "d\\b", "t'x", TableFormat.PAIMON));
    TableSnapshot snapshot = mock(TableSnapshot.class);
    when(snapshot.commitTime()).thenReturn(threshold);
    PaimonTable table = mock(PaimonTable.class);
    when(table.currentSnapshot()).thenReturn(snapshot);
    doReturn(table).when(runtime).loadTable();
    ActionEvalContext context = evaluation(runtime, TableActionClass.RECLAIM_STORAGE, now);
    TableActionEvaluation local = plugin.evaluate(context);
    assertEquals(
        ExecutionRequirement.localMaintenance(0, PinExclusionCapability.NONE),
        local.getExecutionRequirement());
    ActionPlanContext staticPlan = planning(runtime, local, now + 100L);
    TableActionPlan plan = plugin.plan(staticPlan);
    assertEquals(ExecutionMode.LOCAL_AMS_MAINTENANCE, plan.getMode());
    LocalMaintenanceSpec localSpec = plan.getLocalMaintenanceSpec();
    assertEquals(CleanupTimestampField.LAST_ORPHAN_FILES_CLEAN_TIME, localSpec.getTimestampField());
    assertEquals(Long.valueOf(now), localSpec.getTimestampOverrideMillis());
    LocalActionExecutionContext noOp = mock(LocalActionExecutionContext.class);
    assertTrue(localSpec.getCustomTask().execute(noOp).isEmpty());
    verifyNoInteractions(noOp);
    when(snapshot.commitTime()).thenReturn(last + 1L);
    assertTrue(plugin.plan(staticPlan).isReplanRequired());
    TableActionEvaluation remote = plugin.evaluate(context);
    assertEquals(
        ExecutionRequirement.externalAsyncEngine("spark-clean", PinExclusionCapability.NONE),
        remote.getExecutionRequirement());
    ActionPlanContext remotePlan = planning(runtime, remote, now + 200L);
    ExternalAsyncJobSpec job = plugin.plan(remotePlan).getExternalJobSpec();
    assertEquals("spark-clean", job.getExecutionEngine());
    assertEquals(
        CleanupTimestampField.LAST_ORPHAN_FILES_CLEAN_TIME, job.getCleanupTimestampField());
    assertEquals(Long.valueOf(now + 200L), job.getCleanupTimestampOverrideMillis());
    assertEquals(Long.toString(now + 200L), job.getParameters().get("clean-orphans-trigger-time"));
    assertEquals(
        "CALL sys.remove_orphan_files(table => 'd\\\\b.t\\'x')", job.getParameters().get("hql"));
    assertThrows(UnsupportedOperationException.class, () -> job.getParameters().clear());
    assertEquals(
        job, JacksonUtil.parseObject(JacksonUtil.toJSONString(job), ExternalAsyncJobSpec.class));
    when(snapshot.commitTime()).thenReturn(threshold);
    assertTrue(plugin.plan(remotePlan).isReplanRequired());
    plugin.open(Collections.singletonMap("clean-orphans.static-table-threshold", "7d"));
    assertFalse(plugin.evaluate(context).isNecessary());
    assertEquals(last, cleanup.getLastOrphanFilesCleanTime());
    verify(runtime, never()).updateState(eq(TableCleanupState.KEY), any());
  }

  @Test
  @DisplayName(
      "PaimonFormatLifecyclePlugin.isActionEnabled enforces Paimon eligibility without reading Iceberg switches or performing I/O")
  void testPaimonIsActionEnabled() {
    PaimonFormatLifecyclePlugin plugin = new PaimonFormatLifecyclePlugin();
    plugin.open(Collections.emptyMap());

    ActionDescriptor rewriteDesc =
        ActionDescriptor.builder(
                TableActionClass.REWRITE_DATA, "rewrite-data", ActionUrgency.REWRITE)
            .build();
    ActionDescriptor syncDesc =
        ActionDescriptor.builder(
                TableActionClass.SYNC_METADATA, "sync-table-meta", ActionUrgency.NORMAL_MAINTENANCE)
            .build();
    ActionDescriptor expireDesc =
        ActionDescriptor.builder(
                TableActionClass.EXPIRE_VERSIONS,
                "expire-snapshots",
                ActionUrgency.NORMAL_MAINTENANCE)
            .build();
    ActionDescriptor cleanDesc =
        ActionDescriptor.builder(
                TableActionClass.RECLAIM_STORAGE, "clean-orphans", ActionUrgency.LOW_GC)
            .build();

    Map<String, String> properties = eligibleProperties();
    TableRuntime runtime = maintenanceRuntime(properties, new TableCleanupState());
    // Attach an Iceberg-style TableConfiguration with snapshot.expire.enabled=false and
    // self-optimizing.enabled=false to ensure Paimon never consults Iceberg toggles.
    TableConfiguration icebergDisabledCfg = new TableConfiguration();
    icebergDisabledCfg.setExpireSnapshotEnabled(false);
    icebergDisabledCfg.setCleanOrphanEnabled(false);
    OptimizingConfig icebergOptCfg = new OptimizingConfig();
    icebergOptCfg.setEnabled(false);
    icebergDisabledCfg.setOptimizingConfig(icebergOptCfg);
    when(runtime.getTableConfiguration()).thenReturn(icebergDisabledCfg);

    assertFalse(plugin.isActionEnabled(null, expireDesc));
    assertFalse(plugin.isActionEnabled(runtime, null));

    TableRuntime icebergRuntime = mock(TableRuntime.class);
    when(icebergRuntime.getFormat()).thenReturn(TableFormat.ICEBERG);
    assertFalse(plugin.isActionEnabled(icebergRuntime, expireDesc));

    // Mismatched name / action class
    assertFalse(
        plugin.isActionEnabled(
            runtime,
            ActionDescriptor.builder(
                    TableActionClass.EXPIRE_VERSIONS,
                    "clean-orphans",
                    ActionUrgency.NORMAL_MAINTENANCE)
                .build()));
    assertFalse(
        plugin.isActionEnabled(
            runtime,
            ActionDescriptor.builder(
                    TableActionClass.BUILD_INDEX, "build-index", ActionUrgency.REWRITE)
                .build()));

    // Eligible Paimon table: all 4 actions enabled even when Iceberg expire/clean/opt are false
    assertTrue(plugin.isActionEnabled(runtime, rewriteDesc));
    assertTrue(plugin.isActionEnabled(runtime, expireDesc));
    assertTrue(plugin.isActionEnabled(runtime, cleanDesc));
    assertTrue(plugin.isActionEnabled(runtime, syncDesc));

    // write-only=false disables rewrite/expire/clean, while sync-table-meta remains enabled
    properties.put(CoreOptions.WRITE_ONLY.key(), "false");
    assertFalse(plugin.isActionEnabled(runtime, rewriteDesc));
    assertFalse(plugin.isActionEnabled(runtime, expireDesc));
    assertFalse(plugin.isActionEnabled(runtime, cleanDesc));
    assertTrue(plugin.isActionEnabled(runtime, syncDesc));

    // write-only=true, self-optimizing.enabled=false disables rewrite/expire/clean, not sync
    properties.put(CoreOptions.WRITE_ONLY.key(), "true");
    properties.put(PaimonOptimizingEligibility.SELF_OPTIMIZING_ENABLED, "false");
    assertFalse(plugin.isActionEnabled(runtime, rewriteDesc));
    assertFalse(plugin.isActionEnabled(runtime, expireDesc));
    assertFalse(plugin.isActionEnabled(runtime, cleanDesc));
    assertTrue(plugin.isActionEnabled(runtime, syncDesc));

    // Restore table eligibility and test plugin-level switches
    properties.put(PaimonOptimizingEligibility.SELF_OPTIMIZING_ENABLED, "true");
    Map<String, String> pluginDisabled = new HashMap<>();
    pluginDisabled.put("optimizing.enabled", "false");
    pluginDisabled.put("expire-snapshots.enabled", "false");
    pluginDisabled.put("clean-orphans.enabled", "false");
    plugin.open(pluginDisabled);
    assertFalse(plugin.isActionEnabled(runtime, rewriteDesc));
    assertFalse(plugin.isActionEnabled(runtime, expireDesc));
    assertFalse(plugin.isActionEnabled(runtime, cleanDesc));
    assertTrue(plugin.isActionEnabled(runtime, syncDesc));

    plugin.open(Collections.singletonMap("sync-table-meta.enabled", "false"));
    assertFalse(plugin.isActionEnabled(runtime, syncDesc));
    assertTrue(plugin.isActionEnabled(runtime, expireDesc));
    assertTrue(plugin.isActionEnabled(runtime, cleanDesc));

    // Verify default FormatLifecyclePlugin.isActionEnabled contract on a minimal SPI plugin
    FormatLifecyclePlugin defaultSpi =
        new FormatLifecyclePlugin() {
          @Override
          public java.util.Set<TableFormat> supportedFormats() {
            return Collections.singleton(TableFormat.PAIMON);
          }

          @Override
          public void open(Map<String, String> properties) {}

          @Override
          public void close() {}

          @Override
          public String name() {
            return "default-spi";
          }

          @Override
          public java.util.Set<TableActionClass> supportedActionClasses(TableFormat format) {
            return format == TableFormat.PAIMON
                ? EnumSet.of(TableActionClass.REWRITE_DATA, TableActionClass.SYNC_METADATA)
                : Collections.emptySet();
          }

          @Override
          public boolean isOptimizingEligible(TableRuntime rt) {
            return Boolean.parseBoolean(rt.getTableConfig().get("eligible"));
          }

          @Override
          public TableActionEvaluation evaluate(ActionEvalContext context) {
            throw new UnsupportedOperationException();
          }

          @Override
          public TableActionPlan plan(ActionPlanContext context) {
            throw new UnsupportedOperationException();
          }

          @Override
          public Optional<TableOptimizingCommitter> createCommitter(ActionCommitContext context) {
            return Optional.empty();
          }
        };
    ActionDescriptor defaultSync =
        ActionDescriptor.builder(
                TableActionClass.SYNC_METADATA,
                TableActionClass.SYNC_METADATA.defaultActionName(),
                ActionUrgency.NORMAL_MAINTENANCE)
            .build();
    properties.put("eligible", "false");
    assertFalse(defaultSpi.isActionEnabled(runtime, rewriteDesc));
    assertTrue(defaultSpi.isActionEnabled(runtime, defaultSync));
    properties.put("eligible", "true");
    assertTrue(defaultSpi.isActionEnabled(runtime, rewriteDesc));
    assertFalse(defaultSpi.isActionEnabled(runtime, expireDesc));
    assertFalse(defaultSpi.isActionEnabled(runtime, syncDesc));

    verify(runtime, never()).loadTable();
    plugin.close();
  }

  private static TableRuntime maintenanceRuntime(
      Map<String, String> properties, TableCleanupState cleanup) {
    TableRuntime runtime = mock(TableRuntime.class);
    when(runtime.getFormat()).thenReturn(TableFormat.PAIMON);
    when(runtime.getTableIdentifier())
        .thenReturn(ServerTableIdentifier.of(23L, "cat", "db", "orders", TableFormat.PAIMON));
    when(runtime.getTableConfig()).thenReturn(properties);
    when(runtime.getState(TableCleanupState.KEY)).thenReturn(cleanup);
    return runtime;
  }

  private static Map<String, String> eligibleProperties() {
    Map<String, String> properties = new HashMap<>();
    properties.put(CoreOptions.WRITE_ONLY.key(), "true");
    properties.put(PaimonOptimizingEligibility.SELF_OPTIMIZING_ENABLED, "true");
    return properties;
  }

  private static ActionEvalContext evaluation(
      TableRuntime runtime, TableActionClass action, long now) {
    return ActionEvalContext.builder(runtime, action).evaluateTimeMillis(now).build();
  }

  private static ActionPlanContext planning(
      TableRuntime runtime, TableActionEvaluation evaluation, long now) {
    assertTrue(evaluation.isNecessary());
    return ActionPlanContext.builder(runtime, evaluation.getDescriptor())
        .admittedRequirement(evaluation.getExecutionRequirement())
        .processId(234L)
        .planTimeMillis(now)
        .build();
  }

  @Test
  void nativeRewritePlansAndRecoversAppendAndPrimaryKeyTasks(@TempDir Path warehouse)
      throws Exception {
    PaimonFormatLifecyclePlugin plugin = new PaimonFormatLifecyclePlugin();
    assertTrue(plugin.supportsManagedCommitRecovery(TableFormat.PAIMON));
    assertFalse(plugin.supportsManagedCommitRecovery(TableFormat.ICEBERG));
    assertTrue(plugin.publicationProbe(TableFormat.PAIMON) instanceof PaimonCommitPublicationProbe);
    assertSame(CommitPublicationProbe.UNSUPPORTED, plugin.publicationProbe(TableFormat.ICEBERG));
    assertSame(ActionConflictPolicy.defaultBaseline(), plugin.conflictPolicy(TableFormat.PAIMON));
    assertTrue(plugin.supportsRecoveryCommitReplay());
    assertTrue(plugin.supportsReplanOnRecovery(OptimizingType.FULL));
    assertFalse(plugin.supportsReplanOnRecovery(OptimizingType.MINOR));
    assertFalse(plugin.supportsReplanOnRecovery(OptimizingType.MAJOR));
    assertTrue(plugin.supportsReadOnlyFullReconciliation());

    PaimonTaskRecoveryCodecProvider codecProvider = null;
    for (TaskRecoveryCodecProvider discovered :
        ServiceLoader.load(TaskRecoveryCodecProvider.class)) {
      if (discovered instanceof PaimonTaskRecoveryCodecProvider) {
        codecProvider = (PaimonTaskRecoveryCodecProvider) discovered;
      }
    }
    assertNotNull(codecProvider, "ServiceLoader must discover PaimonTaskRecoveryCodecProvider");
    TaskRecoveryCodec appendCodec =
        codecProvider
            .codecsByExecutorFactory()
            .get(PaimonCompactionExecutorFactory.class.getName());
    TaskRecoveryCodec pkCodec =
        codecProvider
            .codecsByExecutorFactory()
            .get(PaimonPrimaryKeyCompactionExecutorFactory.class.getName());
    assertNotNull(appendCodec);
    assertNotNull(pkCodec);
    assertFalse(appendCodec.isTolerantReadOnlyOutput());
    assertTrue(pkCodec.isTolerantReadOnlyOutput());

    plugin.open(Collections.singletonMap("optimizing.enabled", "false"));
    assertFalse(plugin.isOptimizingEnabled(TableFormat.PAIMON));
    assertFalse(
        plugin.supportedActionClasses(TableFormat.PAIMON).contains(TableActionClass.REWRITE_DATA));
    assertTrue(
        plugin
            .supportedActionClasses(TableFormat.PAIMON)
            .contains(TableActionClass.EXPIRE_VERSIONS));

    PaimonTable appendTable = createAppendTable(warehouse, "append_plugin");
    commitBatchAppend(appendTable.originalTable(), 1, "one");
    commitBatchAppend(appendTable.originalTable(), 2, "two");

    TableRuntime runtime = mock(TableRuntime.class);
    when(runtime.getFormat()).thenReturn(TableFormat.PAIMON);
    when(runtime.getTableIdentifier())
        .thenReturn(
            ServerTableIdentifier.of(10L, "cat", "db1", "append_plugin", TableFormat.PAIMON));
    when(runtime.getTableConfig()).thenReturn(appendTable.properties());
    TableConfiguration tableConfig = new TableConfiguration();
    OptimizingConfig optimizingConfig = new OptimizingConfig();
    optimizingConfig.setEnabled(true);
    optimizingConfig.setMaxExecuteRetryCount(4);
    optimizingConfig.setMinorLeastInterval(0);
    optimizingConfig.setFullTriggerInterval(-1);
    optimizingConfig.setMaxTaskSize(64L * 1024L * 1024L);
    tableConfig.setOptimizingConfig(optimizingConfig);
    when(runtime.getTableConfiguration()).thenReturn(tableConfig);
    when(runtime.loadTable()).thenAnswer(inv -> appendTable);

    TableActionEvaluation disabledEval =
        plugin.evaluate(
            ActionEvalContext.builder(runtime, TableActionClass.REWRITE_DATA)
                .table(appendTable)
                .build());
    assertFalse(disabledEval.isNecessary());

    plugin.open(Collections.emptyMap());
    OptimizationContext optimization = mock(OptimizationContext.class);
    when(optimization.getOptimizingConfig()).thenReturn(optimizingConfig);
    ActionEvalContext rewrite =
        ActionEvalContext.builder(runtime, TableActionClass.REWRITE_DATA)
            .table(appendTable)
            .optimizationContext(optimization)
            .build();
    TableActionEvaluation enabledEval = plugin.evaluate(rewrite);
    assertNotNull(enabledEval.getReusableAnalysis());
    assertFalse(
        plugin
            .evaluate(
                rewrite.toBuilder().lastReconciledVersion(enabledEval.getObservedVersion()).build())
            .isNecessary());
    assertTrue(enabledEval.isNecessary());

    assertEquals(ExecutionMode.OPTIMIZER_TASKS, enabledEval.getExecutionRequirement().getMode());
    TableActionPlan plan =
        plugin.plan(
            ActionPlanContext.builder(runtime, enabledEval.getDescriptor())
                .table(appendTable)
                .processId(1000L)
                .admittedRequirement(enabledEval.getExecutionRequirement())
                .reusableAnalysis(enabledEval.getReusableAnalysis())
                .expectedPinnedVersion(enabledEval.getPinVersion())
                .build());
    assertTrue(plan.isReady());
    assertEquals(ExecutionMode.OPTIMIZER_TASKS, plan.getMode());
    assertEquals(4, plan.getMaxTaskRetries());
    assertTrue(plan.isRequiresCentralCommit());
    assertEquals(
        enabledEval.getPinVersion().getRetentionOrderMillis(),
        plan.getPinnedVersion().getRetentionOrderMillis());
    assertFalse(plan.getTasks().isEmpty());
    assertTrue(plan.getTasks().get(0).getInput() instanceof PaimonCompactionInput);
    PaimonCompactionInput input = (PaimonCompactionInput) plan.getTasks().get(0).getInput();
    assertNotNull(input.getCommitUser());
    assertTrue(input.getCommitIdentifier() > 0L);

    Optional<String> extractedAppendToken = plugin.extractCommitToken(plan);
    assertEquals(extractedAppendToken, plugin.recoveryCommitToken(plan.getTasks()));
    assertTrue(extractedAppendToken.isPresent());
    assertEquals(
        PaimonCommitPublicationProbe.encodeCommitToken(
            input.getCommitUser(), input.getCommitIdentifier()),
        extractedAppendToken.get());
    PaimonCommitIdentity appendIdentity =
        PaimonCommitPublicationProbe.resolveCommitIdentity(
            CommitReceipt.empty(1L, 0L, extractedAppendToken.get(), 1000L)
                .markInFlight(extractedAppendToken.get(), 2000L),
            null,
            null);
    assertNotNull(appendIdentity);
    assertEquals(input.getCommitUser(), appendIdentity.getCommitUser());
    assertEquals(input.getCommitIdentifier(), appendIdentity.getCommitIdentifier());

    // Also test extractCommitToken on a real PaimonPrimaryKeyOptimizingPlanner plan
    PaimonTable pkTable = createPrimaryKeyTable(warehouse, "pk_plugin");
    for (int i = 1; i <= 5; i++) {
      commitBatchAppend(pkTable.originalTable(), i, "k" + i);
    }
    TableRuntime pkRuntime = mock(TableRuntime.class);
    when(pkRuntime.getFormat()).thenReturn(TableFormat.PAIMON);
    when(pkRuntime.getTableIdentifier())
        .thenReturn(ServerTableIdentifier.of(11L, "cat", "db1", "pk_plugin", TableFormat.PAIMON));
    when(pkRuntime.getTableConfig()).thenReturn(pkTable.properties());
    when(pkRuntime.getTableConfiguration()).thenReturn(tableConfig);
    when(pkRuntime.loadTable()).thenAnswer(inv -> pkTable);
    TableActionEvaluation pkEval =
        plugin.evaluate(
            ActionEvalContext.builder(pkRuntime, TableActionClass.REWRITE_DATA)
                .table(pkTable)
                .build());
    assertTrue(pkEval.isNecessary());
    TableActionPlan pkPlan =
        plugin.plan(
            ActionPlanContext.builder(pkRuntime, pkEval.getDescriptor())
                .table(pkTable)
                .processId(1001L)
                .expectedPinnedVersion(pkEval.getPinVersion())
                .build());
    assertTrue(pkPlan.isReady());
    assertFalse(pkPlan.getTasks().isEmpty());
    assertTrue(pkPlan.getTasks().get(0).getInput() instanceof PaimonPrimaryKeyCompactionInput);
    PaimonPrimaryKeyCompactionInput pkInput =
        (PaimonPrimaryKeyCompactionInput) pkPlan.getTasks().get(0).getInput();
    Optional<String> extractedPkToken = plugin.extractCommitToken(pkPlan);
    assertTrue(extractedPkToken.isPresent());
    assertEquals(
        PaimonCommitPublicationProbe.encodeCommitToken(
            pkInput.getCommitUser(), pkInput.getCommitIdentifier()),
        extractedPkToken.get());

    assertAllSerializedClassesAllowed(appendCodec, input);
    assertAllSerializedClassesAllowed(
        appendCodec, new PaimonCompactionOutput(new byte[] {1, 2}, 1, 2L, 100L, 1L, 50L));
    assertAllSerializedClassesAllowed(pkCodec, pkInput);
    assertAllSerializedClassesAllowed(
        pkCodec,
        new PaimonPrimaryKeyCompactionOutput(
            Collections.singletonList(new byte[] {3, 4}), 1, 2L, 100L, 10L, 1L, 50L));
    @SuppressWarnings("unchecked")
    Map<String, String> paimonShadedMultiToken =
        (Map<String, String>)
            Class.forName("org.apache.paimon.shade.guava30.com.google.common.collect.ImmutableMap")
                .getMethod("of", Object.class, Object.class, Object.class, Object.class)
                .invoke(null, "fs.s3.access-key", "ak", "fs.s3.secret-key", "sk");
    @SuppressWarnings("unchecked")
    Map<String, String> paimonShadedSingleToken =
        (Map<String, String>)
            Class.forName("org.apache.paimon.shade.guava30.com.google.common.collect.ImmutableMap")
                .getMethod("of", Object.class, Object.class)
                .invoke(null, "token", "single");
    Object paimonShadedList =
        Class.forName("org.apache.paimon.shade.guava30.com.google.common.collect.ImmutableList")
            .getMethod("of", Object.class, Object.class)
            .invoke(null, "one", "two");
    Object paimonShadedSet =
        Class.forName("org.apache.paimon.shade.guava30.com.google.common.collect.ImmutableSet")
            .getMethod("of", Object.class, Object.class)
            .invoke(null, "alpha", "beta");

    assertAllSerializedClassesAllowed(appendCodec, new RESTToken(paimonShadedMultiToken, 123456L));
    assertAllSerializedClassesAllowed(appendCodec, new RESTToken(paimonShadedSingleToken, 123456L));
    assertAllSerializedClassesAllowed(appendCodec, paimonShadedList);
    assertAllSerializedClassesAllowed(appendCodec, paimonShadedSet);

    Options ioOptions = new Options();
    ioOptions.set(CatalogOptions.WAREHOUSE, warehouse.toUri().toString());
    ioOptions.set("s3.access-key", "test-ak");
    ioOptions.set("s3.secret-key", "test-sk");
    ioOptions.set("fs.oss.endpoint", "http://127.0.0.1:9000");
    ioOptions.set("fs.oss.accessKeyId", "test-ak");
    ioOptions.set("fs.oss.accessKeySecret", "test-sk");
    CatalogContext ioContext = CatalogContext.create(ioOptions, new Configuration());
    ResolvingFileIO visitedResolvingFileIO = new ResolvingFileIO();
    visitedResolvingFileIO.configure(ioContext);
    // Visit local, S3, and OSS paths to populate ResolvingFileIO$CacheKey and delegate FileIOs
    assertTrue(visitedResolvingFileIO.exists(new org.apache.paimon.fs.Path(warehouse.toUri())));
    visitedResolvingFileIO.fileIO(new org.apache.paimon.fs.Path("s3://test-bucket/paimon-s3"));
    visitedResolvingFileIO.fileIO(new org.apache.paimon.fs.Path("oss://test-bucket/paimon-oss"));
    assertAllSerializedClassesAllowed(appendCodec, visitedResolvingFileIO);

    RESTTokenFileIO restTokenFileIO =
        new RESTTokenFileIO(
            ioContext,
            null,
            Identifier.create("db1", "append_plugin"),
            new org.apache.paimon.fs.Path(warehouse.toUri()));
    assertAllSerializedClassesAllowed(appendCodec, restTokenFileIO);
    assertRejectsDisallowedPayload(appendCodec, new PriorityQueue<>(Arrays.asList("a", "b")));

    Optional<TableOptimizingCommitter> committer =
        plugin.createCommitter(
            ActionCommitContext.builder(appendTable, enabledEval.getDescriptor())
                .processId(plan.getPlannedProcessId())
                .targetVersionId(
                    enabledEval.getPinVersion().versionOf(TableVersionStamp.DEFAULT_DOMAIN).get())
                .successTasks(plan.getTasks())
                .build());
    assertTrue(committer.isPresent());

    assertTrue(
        plugin
            .createCommitter(
                ActionCommitContext.builder(pkTable, pkEval.getDescriptor())
                    .processId(pkPlan.getPlannedProcessId())
                    .successTasks(pkPlan.getTasks())
                    .build())
            .isPresent());
    assertEquals(extractedPkToken, plugin.recoveryCommitToken(pkPlan.getTasks()));
    ActionCommitContext mixed =
        ActionCommitContext.builder(pkTable, pkEval.getDescriptor())
            .successTasks(Arrays.asList(plan.getTasks().get(0), pkPlan.getTasks().get(0)))
            .build();
    IllegalStateException mixedEx =
        assertThrows(IllegalStateException.class, () -> plugin.createCommitter(mixed));
    assertTrue(mixedEx.getMessage().contains("mixed Paimon task types"));
    PaimonCompactionTask other =
        new PaimonCompactionTask(
            1L,
            "other",
            new PaimonCompactionInput(
                appendTable,
                new byte[] {1},
                2,
                input.getCommitUser(),
                "other",
                2L,
                input.getCommitIdentifier() + 1),
            new HashMap<>());
    ActionCommitContext inconsistent =
        ActionCommitContext.builder(appendTable, enabledEval.getDescriptor())
            .successTasks(Arrays.asList(plan.getTasks().get(0), other))
            .build();
    assertThrows(IllegalStateException.class, () -> plugin.createCommitter(inconsistent));
    PaimonCompactionTask otherUser =
        new PaimonCompactionTask(
            1L,
            "other-user",
            new PaimonCompactionInput(
                appendTable,
                new byte[] {1},
                2,
                input.getCommitUser() + "-other",
                "other",
                2L,
                input.getCommitIdentifier()),
            new HashMap<>());
    assertThrows(
        IllegalStateException.class,
        () ->
            plugin.createCommitter(
                ActionCommitContext.builder(appendTable, enabledEval.getDescriptor())
                    .successTasks(Arrays.asList(plan.getTasks().get(0), otherUser))
                    .build()));
    assertThrows(
        IllegalStateException.class,
        () ->
            plugin.createCommitter(
                ActionCommitContext.builder(appendTable, enabledEval.getDescriptor())
                    .successTasks(Collections.emptyList())
                    .build()));
    assertThrows(
        IllegalStateException.class,
        () ->
            plugin.createCommitter(
                ActionCommitContext.builder(appendTable, enabledEval.getDescriptor())
                    .successTasks(
                        Collections.singletonList(
                            new PaimonCompactionTask(
                                1L,
                                "missing-user",
                                new PaimonCompactionInput(
                                    appendTable, new byte[] {1}, 2, "", "p", 3L, 101L),
                                new HashMap<>())))
                    .build()));
    assertThrows(
        IllegalStateException.class,
        () ->
            plugin.createCommitter(
                ActionCommitContext.builder(appendTable, enabledEval.getDescriptor())
                    .successTasks(
                        Collections.singletonList(
                            new PaimonCompactionTask(
                                1L,
                                "missing-id",
                                new PaimonCompactionInput(
                                    appendTable, new byte[] {1}, 2, "user-abc", "p", 3L, 0L),
                                new HashMap<>())))
                    .build()));
    TableActionPlan drifted =
        plugin.plan(
            ActionPlanContext.builder(runtime, enabledEval.getDescriptor())
                .table(appendTable)
                .expectedPinnedVersion(TableVersionStamp.singleDomain(999L, 1L))
                .build());
    assertTrue(drifted.isReplanRequired());
    assertEquals(
        TableVersionStamp.UNKNOWN_ORDER, drifted.getPinnedVersion().getRetentionOrderMillis());
    plugin.close();
  }

  @Test
  @DisplayName(
      "PaimonFormatLifecyclePlugin.plan forwards reusable analysis and recaptures mutated runtime state")
  void planForwardsReusableAnalysisAndRecapturesMutatedRuntimeContext(@TempDir Path warehouse)
      throws Exception {
    PaimonFormatLifecyclePlugin plugin = new PaimonFormatLifecyclePlugin();
    plugin.open(Collections.emptyMap());

    PaimonTable appendTable = createAppendTable(warehouse, "append_reuse_recapture");
    commitBatchAppend(appendTable.originalTable(), 1, "a");
    commitBatchAppend(appendTable.originalTable(), 2, "b");

    OptimizingConfig minorConfig =
        new OptimizingConfig()
            .setEnabled(true)
            .setMinorLeastInterval(0)
            .setFullTriggerInterval(-1)
            .setFullRewriteAllFiles(false)
            .setMaxTaskSize(64L * 1024L * 1024L);
    OptimizingConfig fullConfig =
        new OptimizingConfig()
            .setEnabled(true)
            .setMinorLeastInterval(3600000)
            .setFullTriggerInterval(1)
            .setFullRewriteAllFiles(true)
            .setMaxTaskSize(64L * 1024L * 1024L);

    TableRuntime forwardingRuntime =
        mock(TableRuntime.class, withSettings().extraInterfaces(OptimizationContext.class));
    when(forwardingRuntime.getFormat()).thenReturn(TableFormat.PAIMON);
    when(forwardingRuntime.getTableIdentifier())
        .thenReturn(
            ServerTableIdentifier.of(
                12L, "cat", "db1", "append_reuse_recapture", TableFormat.PAIMON));
    when(forwardingRuntime.getTableConfig()).thenReturn(appendTable.properties());
    when(forwardingRuntime.getTableConfiguration()).thenReturn(null);
    OptimizationContext forwardingOpt = (OptimizationContext) forwardingRuntime;
    when(forwardingOpt.getOptimizingConfig()).thenReturn(fullConfig);

    TableActionEvaluation forwardedEval =
        plugin.evaluate(
            ActionEvalContext.builder(forwardingRuntime, TableActionClass.REWRITE_DATA)
                .table(appendTable)
                .optimizationContext(forwardingOpt)
                .build());
    assertTrue(forwardedEval.isNecessary());
    FormatTableAnalysis analysis = forwardedEval.getReusableAnalysis();
    assertTrue(analysis instanceof PaimonAppendSnapshotAnalysis);

    TableOptimizingPlanner directPlanner =
        new PaimonOptimizingPlanner(
            appendTable,
            12L,
            1L,
            1.0,
            64L * 1024L * 1024L,
            fullConfig,
            0L,
            0L,
            0L,
            null,
            forwardingOpt,
            analysis);
    assertTrue(directPlanner.isNecessary());
    assertTrue(directPlanner.tableAnalysis().isPresent());
    assertSame(analysis, directPlanner.tableAnalysis().get());

    // Fresh evaluate -> plugin.plan forwards and consumes the prepared scope in reusableAnalysis.
    TableActionEvaluation pluginEval =
        plugin.evaluate(
            ActionEvalContext.builder(forwardingRuntime, TableActionClass.REWRITE_DATA)
                .table(appendTable)
                .optimizationContext(forwardingOpt)
                .build());
    PaimonAppendSnapshotAnalysis pluginAnalysis =
        (PaimonAppendSnapshotAnalysis) pluginEval.getReusableAnalysis();
    assertNotNull(pluginAnalysis);
    TableActionPlan forwardedPlan =
        plugin.plan(
            ActionPlanContext.builder(forwardingRuntime, pluginEval.getDescriptor())
                .table(appendTable)
                .processId(2000L)
                .reusableAnalysis(pluginAnalysis)
                .build());
    assertTrue(forwardedPlan.isReady());
    assertEquals(OptimizingType.FULL, forwardedPlan.getOptimizingType());
    assertFalse(forwardedPlan.getTasks().isEmpty());
    assertNull(pluginAnalysis.consumePreparedScope());

    // Mutate config and baseline after evaluation -> plugin.plan recaptures live runtime state
    // instead of reusing the stale analysis.
    AtomicReference<OptimizingConfig> configRef = new AtomicReference<>(fullConfig);
    AtomicLong baselineId = new AtomicLong(10L);
    TableRuntime mutableRuntime =
        mock(TableRuntime.class, withSettings().extraInterfaces(OptimizationContext.class));
    when(mutableRuntime.getFormat()).thenReturn(TableFormat.PAIMON);
    when(mutableRuntime.getTableIdentifier())
        .thenReturn(
            ServerTableIdentifier.of(
                13L, "cat", "db1", "append_reuse_recapture", TableFormat.PAIMON));
    when(mutableRuntime.getTableConfig()).thenReturn(appendTable.properties());
    when(mutableRuntime.getTableConfiguration()).thenReturn(null);
    OptimizationContext mutableOpt = (OptimizationContext) mutableRuntime;
    when(mutableOpt.getOptimizingConfig()).thenAnswer(ignored -> configRef.get());
    when(mutableOpt.getLastOptimizedSnapshotId()).thenAnswer(ignored -> baselineId.get());

    TableActionEvaluation staleEval =
        plugin.evaluate(
            ActionEvalContext.builder(mutableRuntime, TableActionClass.REWRITE_DATA)
                .table(appendTable)
                .optimizationContext(mutableOpt)
                .build());
    PaimonAppendSnapshotAnalysis supplied =
        (PaimonAppendSnapshotAnalysis) staleEval.getReusableAnalysis();
    assertNotNull(supplied);

    TableOptimizingPlanner recapturingPlanner =
        new PaimonOptimizingPlanner(
            appendTable,
            13L,
            2L,
            1.0,
            64L * 1024L * 1024L,
            fullConfig,
            0L,
            0L,
            0L,
            null,
            mutableOpt,
            supplied);

    configRef.set(minorConfig);
    baselineId.set(11L);

    TableActionPlan recapturedPlan =
        plugin.plan(
            ActionPlanContext.builder(mutableRuntime, staleEval.getDescriptor())
                .table(appendTable)
                .processId(2001L)
                .reusableAnalysis(supplied)
                .build());
    assertTrue(recapturedPlan.isReady());
    assertFalse(recapturedPlan.getTasks().isEmpty());
    assertEquals(OptimizingType.MINOR, recapturedPlan.getOptimizingType());
    assertNotNull(supplied.consumePreparedScope());

    assertTrue(recapturingPlanner.isNecessary());
    assertTrue(recapturingPlanner.tableAnalysis().isPresent());
    assertFalse(recapturingPlanner.tableAnalysis().get() == supplied);
    assertEquals(
        PaimonHealthEvaluationContext.capture(
                (FileStoreTable) appendTable.originalTable(),
                appendTable.id().toString(),
                mutableOpt)
            .key(),
        recapturingPlanner.tableAnalysis().get().key());

    plugin.close();
  }

  @Test
  void hiveCatalogAndWrappedTablesRoundTripThroughAllowlist(@TempDir Path warehouse)
      throws Exception {
    PaimonTaskRecoveryCodecProvider provider = new PaimonTaskRecoveryCodecProvider();
    TaskRecoveryCodec appendCodec =
        provider.codecsByExecutorFactory().get(PaimonCompactionExecutorFactory.class.getName());
    TaskRecoveryCodec pkCodec =
        provider
            .codecsByExecutorFactory()
            .get(PaimonPrimaryKeyCompactionExecutorFactory.class.getName());
    assertNotNull(appendCodec);
    assertNotNull(pkCodec);

    PaimonTable basePk = createPrimaryKeyTable(warehouse, "pk_hive_allowlist");
    FileStoreTable storeTable = (FileStoreTable) basePk.originalTable();
    String warehouseUri = warehouse.toUri().toString();
    Map<String, String> singleProp =
        Collections.singletonMap(CatalogOptions.WAREHOUSE.key(), warehouseUri);
    Options ioOptions = Options.fromMap(singleProp);
    CatalogContext ioContext = CatalogContext.create(ioOptions, new Configuration());
    FileIO fileIO = new LocalFileIO();
    HiveConf hiveConf = new HiveConf();
    hiveConf.set("hive.metastore.uris", "thrift://127.0.0.1:9083");
    String clientClass = "org.apache.hadoop.hive.metastore.HiveMetaStoreClient";
    HiveCatalogLoader hiveCatalogLoader =
        new HiveCatalogLoader(
            fileIO, new SerializableHiveConf(hiveConf), clientClass, ioContext, warehouseUri);
    HiveCatalogLockContext hiveLockContext =
        new HiveCatalogLockContext(new SerializableHiveConf(hiveConf), clientClass, ioOptions);
    CatalogEnvironment hiveEnv =
        new CatalogEnvironment(
            Identifier.create("db1", "pk_hive_allowlist"),
            "uuid-hive-pk",
            hiveCatalogLoader,
            new HiveCatalogLockFactory(),
            hiveLockContext,
            ioContext,
            false,
            false);
    FileStoreTable hiveBackedPk =
        FileStoreTableFactory.create(
            fileIO, storeTable.location(), storeTable.schema(), new Options(), hiveEnv);
    FileStoreTable fallbackTable = new FallbackReadFileStoreTable(hiveBackedPk, hiveBackedPk, true);
    FileStoreTable privilegedFallback =
        PrivilegedFileStoreTable.wrap(
            fallbackTable,
            new PrivilegeCheckerImpl(
                "alice",
                Collections.singletonMap(
                    "db1.pk_hive_allowlist", Collections.singleton(PrivilegeType.SELECT))),
            Identifier.create("db1", "pk_hive_allowlist"));

    // Single-entry catalogProperties exercises Guava32 SingletonImmutableBiMap ->
    // ImmutableBiMap$SerializedForm.
    PaimonTable wrappedPkTable =
        new PaimonTable(
            TableIdentifier.of("hive_paimon", "db1", "pk_hive_allowlist"),
            privilegedFallback,
            singleProp);
    PaimonPrimaryKeyCompactionInput pkInput =
        new PaimonPrimaryKeyCompactionInput(
            wrappedPkTable,
            Collections.singletonList(
                new PaimonBucketCompactionUnit(new byte[] {1, 2}, 0, 2L, 1L, 128L, 10L, 1000L)),
            OptimizingType.MINOR,
            false,
            1L,
            "hive-commit-user",
            42L);
    PaimonPrimaryKeyCompactionInput restored =
        (PaimonPrimaryKeyCompactionInput) assertAllSerializedClassesAllowed(pkCodec, pkInput);
    assertEquals("hive-commit-user", restored.getCommitUser());
    assertEquals(42L, restored.getCommitIdentifier());
    PrivilegedFileStoreTable restoredPk =
        (PrivilegedFileStoreTable) restored.getTable().originalTable();
    FallbackReadFileStoreTable restoredFallback = (FallbackReadFileStoreTable) restoredPk.wrapped();
    CatalogEnvironment restoredEnv = restoredFallback.wrapped().catalogEnvironment();
    assertTrue(restoredEnv.catalogLoader() instanceof HiveCatalogLoader);
    assertHiveMetastoreUri(restoredEnv);

    String appendName = "append_hive_allowlist";
    Identifier appendId = Identifier.create("db1", appendName);
    FileStoreTable baseAppend =
        (FileStoreTable) createAppendTable(warehouse, appendName).originalTable();
    PrivilegedCatalogLoader privilegedCatalogLoader =
        new PrivilegedCatalogLoader(
            hiveCatalogLoader,
            new FileBasedPrivilegeManagerLoader(
                warehouseUri, fileIO, "test-user", "test-password"));
    CatalogEnvironment appendEnv =
        new CatalogEnvironment(
            appendId,
            "uuid-hive-append",
            privilegedCatalogLoader,
            new HiveCatalogLockFactory(),
            hiveLockContext,
            ioContext,
            false,
            false);
    FileStoreTable hiveBackedAppend =
        FileStoreTableFactory.create(
            fileIO, baseAppend.location(), baseAppend.schema(), new Options(), appendEnv);
    PaimonTable wrappedAppendTable =
        new PaimonTable(
            TableIdentifier.of("hive_paimon", "db1", appendName),
            PrivilegedFileStoreTable.wrap(
                hiveBackedAppend, new AllGrantedPrivilegeChecker(), appendId),
            singleProp);
    PaimonCompactionInput appendInput =
        new PaimonCompactionInput(
            wrappedAppendTable, new byte[] {1, 2}, 1, "hive-append-user", "", 1L, 43L);
    PaimonCompactionInput restoredAppend =
        (PaimonCompactionInput) assertAllSerializedClassesAllowed(appendCodec, appendInput);
    PrivilegedFileStoreTable restoredAppendTable =
        (PrivilegedFileStoreTable) restoredAppend.getTable().originalTable();
    assertTrue(restoredAppendTable.wrapped() instanceof AppendOnlyFileStoreTable);
    assertTrue(
        restoredAppendTable.catalogEnvironment().catalogLoader()
            instanceof PrivilegedCatalogLoader);
    assertHiveMetastoreUri(restoredAppendTable.catalogEnvironment());

    assertAllSerializedClassesAllowed(
        appendCodec, new JdbcCatalogLoader(fileIO, "jdbc-test", ioContext, warehouseUri));
    assertAllSerializedClassesAllowed(
        appendCodec, new JdbcCatalogLockContext("jdbc-test", ioOptions));
    assertAllSerializedClassesAllowed(appendCodec, new JdbcCatalogLockFactory());
    assertAllSerializedClassesAllowed(appendCodec, new RESTCatalogLoader(ioContext));
  }

  private static void assertHiveMetastoreUri(CatalogEnvironment environment) {
    HiveCatalogLockContext lockContext = (HiveCatalogLockContext) environment.lockContext();
    assertEquals(
        "thrift://127.0.0.1:9083", lockContext.hiveConf().conf().get("hive.metastore.uris"));
  }

  @FunctionalInterface
  private interface ThrowingSupplier {
    Object get() throws Exception;
  }

  private static void assertAllSerializedClassesAllowedIfPresent(
      TaskRecoveryCodec codec, String className, ThrowingSupplier supplier) throws Exception {
    try {
      Class.forName(className);
    } catch (ClassNotFoundException absent) {
      return;
    }
    assertAllSerializedClassesAllowed(codec, supplier.get());
  }

  private static Object assertAllSerializedClassesAllowed(TaskRecoveryCodec codec, Object payload)
      throws Exception {
    ByteArrayOutputStream bos = new ByteArrayOutputStream();
    try (GZIPOutputStream gzip = new GZIPOutputStream(bos);
        ObjectOutputStream oos = new ObjectOutputStream(gzip)) {
      oos.writeObject(payload);
    }
    List<String> disallowed = new ArrayList<>();
    Object decoded;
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
      decoded = ois.readObject();
    }
    assertTrue(
        disallowed.isEmpty(),
        "Missing serialized classes from TaskRecoveryCodec allowlist: " + disallowed);
    assertNotNull(decoded);
    return decoded;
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

  private static PaimonTable createAppendTable(Path warehouse, String tableName) throws Exception {
    Catalog catalog = openCatalog(warehouse);
    catalog.createDatabase("db1", true);
    Schema schema =
        Schema.newBuilder()
            .column("id", DataTypes.INT())
            .column("name", DataTypes.STRING())
            .option("bucket", "-1")
            .option("target-file-size", "1 kb")
            .option(CoreOptions.COMPACTION_MIN_FILE_NUM.key(), "2")
            .option(CoreOptions.WRITE_ONLY.key(), "true")
            .option(PaimonOptimizingEligibility.SELF_OPTIMIZING_ENABLED, "true")
            .build();
    Identifier id = Identifier.create("db1", tableName);
    catalog.createTable(id, schema, true);
    return new PaimonTable(
        TableIdentifier.of("test_paimon", "db1", tableName), catalog.getTable(id));
  }

  private static PaimonTable createPrimaryKeyTable(Path warehouse, String tableName)
      throws Exception {
    Catalog catalog = openCatalog(warehouse);
    catalog.createDatabase("db1", true);
    Schema schema =
        Schema.newBuilder()
            .column("id", DataTypes.INT())
            .column("name", DataTypes.STRING())
            .primaryKey("id")
            .option("bucket", "1")
            .option(CoreOptions.WRITE_ONLY.key(), "true")
            .option(PaimonOptimizingEligibility.SELF_OPTIMIZING_ENABLED, "true")
            .build();
    Identifier id = Identifier.create("db1", tableName);
    catalog.createTable(id, schema, true);
    return new PaimonTable(
        TableIdentifier.of("test_paimon", "db1", tableName), catalog.getTable(id));
  }

  private static Catalog openCatalog(Path warehouse) {
    Map<String, String> props = new HashMap<>();
    props.put(CatalogOptions.WAREHOUSE.key(), warehouse.toUri().toString());
    return PaimonCatalogFactory.paimonCatalog(props, new Configuration());
  }

  private static void commitBatchAppend(Table table, int id, String name) throws Exception {
    BatchWriteBuilder builder = table.newBatchWriteBuilder();
    try (BatchTableWrite write = builder.newWrite();
        BatchTableCommit commit = builder.newCommit()) {
      write.write(GenericRow.of(id, BinaryString.fromString(name)));
      List<CommitMessage> messages = write.prepareCommit();
      commit.commit(messages);
    }
  }

  private static void commitStreamAppend(
      FileStoreTable table, String commitUser, long commitIdentifier, int id, String name)
      throws Exception {
    try (StreamTableWrite write = table.newWrite(commitUser);
        StreamTableCommit commit = table.newCommit(commitUser)) {
      write.write(GenericRow.of(id, BinaryString.fromString(name)));
      List<CommitMessage> messages = write.prepareCommit(false, commitIdentifier);
      commit.commit(commitIdentifier, messages);
    }
  }

  private static void commitFullCompact(
      FileStoreTable table, String commitUser, long commitIdentifier) throws Exception {
    FileStoreTable writableCopy =
        table.copy(Collections.singletonMap(CoreOptions.WRITE_ONLY.key(), "false"));
    try (StreamTableWrite write = writableCopy.newWrite(commitUser);
        StreamTableCommit commit = writableCopy.newCommit(commitUser)) {
      write.compact(org.apache.paimon.data.BinaryRow.EMPTY_ROW, 0, true);
      List<CommitMessage> messages = write.prepareCommit(true, commitIdentifier);
      commit.commit(commitIdentifier, messages);
    }
  }

  private static Snapshot findSnapshotByUser(SnapshotManager manager, String commitUser)
      throws Exception {
    Snapshot latest = manager.latestSnapshot();
    for (long id = latest.id(); id >= Snapshot.FIRST_SNAPSHOT_ID; id--) {
      Snapshot snapshot = manager.tryGetSnapshot(id);
      if (snapshot != null && commitUser.equals(snapshot.commitUser())) {
        return snapshot;
      }
    }
    return null;
  }
}
