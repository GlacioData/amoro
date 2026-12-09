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
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import org.apache.amoro.Action;
import org.apache.amoro.AmoroTable;
import org.apache.amoro.PaimonActions;
import org.apache.amoro.ServerTableIdentifier;
import org.apache.amoro.TableFormat;
import org.apache.amoro.TableRuntime;
import org.apache.amoro.config.OptimizingConfig;
import org.apache.amoro.config.TableConfiguration;
import org.apache.amoro.controlplane.spi.ActionCommitContext;
import org.apache.amoro.controlplane.spi.ActionConflictPolicy;
import org.apache.amoro.controlplane.spi.ActionEvalContext;
import org.apache.amoro.controlplane.spi.ActionPlanContext;
import org.apache.amoro.controlplane.spi.CommitPublicationProbe;
import org.apache.amoro.controlplane.spi.CommitPublicationProbe.ProbeOutcome;
import org.apache.amoro.controlplane.spi.CommitReceipt;
import org.apache.amoro.controlplane.spi.ExecutionMode;
import org.apache.amoro.controlplane.spi.FormatLifecyclePlugin;
import org.apache.amoro.controlplane.spi.TableActionClass;
import org.apache.amoro.controlplane.spi.TableActionEvaluation;
import org.apache.amoro.controlplane.spi.TableActionPlan;
import org.apache.amoro.controlplane.spi.TableVersionStamp;
import org.apache.amoro.controlplane.spi.TaskRecoveryCodec;
import org.apache.amoro.controlplane.spi.TaskRecoveryCodecProvider;
import org.apache.amoro.controlplane.spi.VersionPin;
import org.apache.amoro.exception.OptimizingCommitException;
import org.apache.amoro.formats.paimon.PaimonCatalogFactory;
import org.apache.amoro.formats.paimon.PaimonTable;
import org.apache.amoro.formats.paimon.controlplane.PaimonCommitPublicationProbe.PaimonCommitIdentity;
import org.apache.amoro.formats.paimon.controlplane.PaimonVersionPinGuard.RetentionFloor;
import org.apache.amoro.formats.paimon.optimizing.PaimonCompactionExecutorFactory;
import org.apache.amoro.formats.paimon.optimizing.PaimonCompactionInput;
import org.apache.amoro.formats.paimon.optimizing.PaimonCompactionOutput;
import org.apache.amoro.formats.paimon.optimizing.PaimonOptimizingEligibility;
import org.apache.amoro.formats.paimon.optimizing.plan.PaimonOptimizingPlanner;
import org.apache.amoro.formats.paimon.optimizing.primary.PaimonBucketCompactionUnit;
import org.apache.amoro.formats.paimon.optimizing.primary.PaimonPrimaryKeyCompactionExecutorFactory;
import org.apache.amoro.formats.paimon.optimizing.primary.PaimonPrimaryKeyCompactionInput;
import org.apache.amoro.formats.paimon.optimizing.primary.PaimonPrimaryKeyCompactionOutput;
import org.apache.amoro.formats.paimon.process.PaimonProcessFactory;
import org.apache.amoro.optimizing.OptimizingType;
import org.apache.amoro.optimizing.TableOptimizingCommitter;
import org.apache.amoro.process.ProcessFactory;
import org.apache.amoro.process.RecoverProcessFailedException;
import org.apache.amoro.process.TableProcess;
import org.apache.amoro.process.TableProcessStore;
import org.apache.amoro.table.TableIdentifier;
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

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.io.InvalidClassException;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.io.ObjectStreamClass;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.PriorityQueue;
import java.util.ServiceLoader;
import java.util.Set;
import java.util.UUID;
import java.util.zip.GZIPInputStream;
import java.util.zip.GZIPOutputStream;

/** Unit and integration tests for thin Paimon control-plane SPI adapters ({@code PR-06}). */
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
  @DisplayName(
      "PaimonFormatLifecyclePlugin honors ServiceLoader discovery, kill-switch, delegation, and maintenance composition")
  void testPaimonFormatLifecyclePluginDelegationAndKillSwitch(@TempDir Path warehouse)
      throws Exception {
    boolean foundViaSpi = false;
    for (FormatLifecyclePlugin plugin : ServiceLoader.load(FormatLifecyclePlugin.class)) {
      if (plugin instanceof PaimonFormatLifecyclePlugin) {
        foundViaSpi = true;
      }
    }
    assertTrue(foundViaSpi, "ServiceLoader must discover PaimonFormatLifecyclePlugin");

    PaimonFormatLifecyclePlugin defaultPlugin = new PaimonFormatLifecyclePlugin();
    defaultPlugin.open(Collections.emptyMap());
    assertEquals(PaimonProcessFactory.PLUGIN_NAME, defaultPlugin.name());
    assertTrue(defaultPlugin.supportedFormats().isEmpty());
    defaultPlugin.close();

    PaimonFormatLifecyclePlugin plugin =
        new PaimonFormatLifecyclePlugin(new PaimonProcessFactory());
    assertEquals(PaimonProcessFactory.PLUGIN_NAME, plugin.name());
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

    // Kill-switch default off -> empty optimizing formats/actions
    plugin.open(Collections.emptyMap());
    assertTrue(plugin.supportedFormats().isEmpty());
    assertTrue(plugin.supportedActionClasses(TableFormat.PAIMON).isEmpty());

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

    // Enable Paimon optimizing via paimon-optimizer.enabled=true
    plugin.open(Collections.singletonMap(PaimonProcessFactory.OPTIMIZER_ENABLED.key(), "true"));
    assertEquals(Collections.singleton(TableFormat.PAIMON), plugin.supportedFormats());
    assertEquals(
        Collections.singleton(TableActionClass.REWRITE_DATA),
        plugin.supportedActionClasses(TableFormat.PAIMON));

    TableActionEvaluation enabledEval =
        plugin.evaluate(
            ActionEvalContext.builder(runtime, TableActionClass.REWRITE_DATA)
                .table(appendTable)
                .build());
    assertTrue(enabledEval.isNecessary());

    // Plan against PaimonProcessFactory and verify PaimonCompactionTask with commit identity
    TableActionPlan plan =
        plugin.plan(
            ActionPlanContext.builder(runtime, enabledEval.getDescriptor())
                .table(appendTable)
                .processId(1000L)
                .expectedPinnedVersion(enabledEval.getPinVersion())
                .build());
    assertTrue(plan.isReady());
    assertEquals(ExecutionMode.OPTIMIZER_TASKS, plan.getMode());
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

    // Optional companion maintenance ProcessFactory routing & config isolation:
    // open() MUST NOT clobber maintenance delegate with optimizing properties, and ONLY forwards
    // stripped "maintain.*" entries when explicitly provided.
    StubMaintenanceFactory maintainFactory = new StubMaintenanceFactory(runtime);
    PaimonFormatLifecyclePlugin combined =
        new PaimonFormatLifecyclePlugin(new PaimonProcessFactory(), maintainFactory);
    combined.open(Collections.singletonMap(PaimonProcessFactory.OPTIMIZER_ENABLED.key(), "false"));
    assertEquals(0, maintainFactory.openCount);
    assertEquals("initial-maintain-value", maintainFactory.preConfiguredSetting);

    Map<String, String> scopedProps = new HashMap<>();
    scopedProps.put(PaimonProcessFactory.OPTIMIZER_ENABLED.key(), "false");
    scopedProps.put(
        PaimonFormatLifecyclePlugin.MAINTENANCE_CONFIG_PREFIX + "retention.hours", "48");
    combined.open(scopedProps);
    assertEquals(1, maintainFactory.openCount);
    assertEquals(
        Collections.singletonMap("retention.hours", "48"), maintainFactory.lastOpenedProperties);
    assertEquals("48", maintainFactory.retentionHours);
    assertEquals("initial-maintain-value", maintainFactory.preConfiguredSetting);
    assertEquals(Collections.singleton(TableFormat.PAIMON), combined.supportedFormats());
    assertEquals(
        Collections.singleton(TableActionClass.EXPIRE_VERSIONS),
        combined.supportedActionClasses(TableFormat.PAIMON));
    assertFalse(
        combined
            .supportedActionClasses(TableFormat.PAIMON)
            .contains(TableActionClass.REWRITE_DATA));

    // Active VersionPin defers legacy maintenance expiration
    TableActionEvaluation deferredMaint =
        combined.evaluate(
            ActionEvalContext.builder(runtime, TableActionClass.EXPIRE_VERSIONS)
                .table(appendTable)
                .activePins(
                    Collections.singletonList(
                        VersionPin.of(1L, TableActionClass.REWRITE_DATA, 1L, 1000L, 1000L)))
                .build());
    assertFalse(deferredMaint.isNecessary());
    assertTrue(deferredMaint.isRetryable());
    assertTrue(deferredMaint.getNextCheckDelayMillis() > 0L);
    assertFalse(maintainFactory.triggered);

    TableActionEvaluation readyMaint =
        combined.evaluate(
            ActionEvalContext.builder(runtime, TableActionClass.EXPIRE_VERSIONS)
                .table(appendTable)
                .build());
    assertTrue(readyMaint.isNecessary());
    TableActionPlan maintPlan =
        combined.plan(
            ActionPlanContext.builder(runtime, readyMaint.getDescriptor())
                .table(appendTable)
                .processId(2000L)
                .build());
    assertTrue(maintPlan.isReady());
    assertEquals(ExecutionMode.EXTERNAL_ASYNC_ENGINE, maintPlan.getMode());
    assertTrue(maintainFactory.triggered);
    combined.close();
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

  private static final class StubMaintenanceFactory implements ProcessFactory {
    private final TableRuntime runtime;
    private boolean triggered;
    private int openCount;
    private Map<String, String> lastOpenedProperties = Collections.emptyMap();
    private String preConfiguredSetting = "initial-maintain-value";
    private String retentionHours;

    private StubMaintenanceFactory(TableRuntime runtime) {
      this.runtime = runtime;
    }

    @Override
    public String name() {
      return "paimon-maintain";
    }

    @Override
    public void open(Map<String, String> properties) {
      openCount++;
      lastOpenedProperties =
          properties == null ? Collections.emptyMap() : new HashMap<>(properties);
      if (properties != null && properties.containsKey("retention.hours")) {
        retentionHours = properties.get("retention.hours");
      }
      if (properties != null && properties.containsKey("preConfiguredSetting")) {
        preConfiguredSetting = properties.get("preConfiguredSetting");
      }
    }

    @Override
    public void close() {}

    @Override
    public Map<TableFormat, Set<Action>> supportedActions() {
      return Collections.singletonMap(
          TableFormat.PAIMON, Collections.singleton(PaimonActions.EXPIRE_SNAPSHOTS));
    }

    @Override
    public Optional<TableProcess> trigger(TableRuntime tableRuntime, Action action) {
      triggered = true;
      TableProcess process = mock(TableProcess.class);
      when(process.getAction()).thenReturn(PaimonActions.EXPIRE_SNAPSHOTS);
      when(process.getExecutionEngine()).thenReturn("local");
      when(process.getProcessParameters()).thenReturn(Collections.singletonMap("hql", "CALL"));
      return Optional.of(process);
    }

    @Override
    public TableProcess recover(TableRuntime tableRuntime, TableProcessStore store)
        throws RecoverProcessFailedException {
      return trigger(runtime, store.getAction())
          .orElseThrow(() -> new RecoverProcessFailedException("missing"));
    }
  }
}
