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

package org.apache.amoro.server.controlplane;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import org.apache.amoro.Action;
import org.apache.amoro.ServerTableIdentifier;
import org.apache.amoro.api.CatalogMeta;
import org.apache.amoro.api.TableIdentifier;
import org.apache.amoro.config.Configurations;
import org.apache.amoro.controlplane.spi.ActionDescriptor;
import org.apache.amoro.controlplane.spi.ActionUrgency;
import org.apache.amoro.controlplane.spi.CleanupTimestampField;
import org.apache.amoro.controlplane.spi.CommitReceipt;
import org.apache.amoro.controlplane.spi.ExecutionMode;
import org.apache.amoro.controlplane.spi.ExecutionRequirement;
import org.apache.amoro.controlplane.spi.FormatLifecyclePlugin;
import org.apache.amoro.controlplane.spi.LocalMaintenanceSpec;
import org.apache.amoro.controlplane.spi.TableActionClass;
import org.apache.amoro.controlplane.spi.TableActionPlan;
import org.apache.amoro.controlplane.spi.TableVersionStamp;
import org.apache.amoro.controlplane.spi.VersionPin;
import org.apache.amoro.exception.ObjectNotExistsException;
import org.apache.amoro.exception.RuntimeStateConflictException;
import org.apache.amoro.process.ExecuteEngine;
import org.apache.amoro.process.ProcessStatus;
import org.apache.amoro.process.ProcessStatusInfo;
import org.apache.amoro.server.AmoroManagementConf;
import org.apache.amoro.server.catalog.CatalogManager;
import org.apache.amoro.server.catalog.InternalCatalog;
import org.apache.amoro.server.controlplane.commit.FencedTableTransaction;
import org.apache.amoro.server.controlplane.dispatch.ReadyProcessRing;
import org.apache.amoro.server.controlplane.envelope.ControlPhase;
import org.apache.amoro.server.controlplane.envelope.TableControlEnvelope;
import org.apache.amoro.server.controlplane.persistence.ActionLaneEntry;
import org.apache.amoro.server.controlplane.persistence.ActionLaneStore;
import org.apache.amoro.server.controlplane.persistence.CommitReceiptStore;
import org.apache.amoro.server.controlplane.persistence.ProcessRecoveryEvidence;
import org.apache.amoro.server.controlplane.persistence.VersionPinStore;
import org.apache.amoro.server.controlplane.reconcile.ActionArbiter;
import org.apache.amoro.server.controlplane.reconcile.LifecycleCheckpoint;
import org.apache.amoro.server.controlplane.reconcile.LifecycleMetrics;
import org.apache.amoro.server.controlplane.reconcile.TableLifecycleController;
import org.apache.amoro.server.controlplane.reconcile.TableTransitions;
import org.apache.amoro.server.controlplane.reconcile.UnifiedProcessCancelService;
import org.apache.amoro.server.controlplane.scheduler.AsyncExternalActionTracker;
import org.apache.amoro.server.controlplane.scheduler.BoundedAsyncStagePools;
import org.apache.amoro.server.controlplane.scheduler.LocalMaintenanceExecutor;
import org.apache.amoro.server.controlplane.sharding.EpochShardCoordinator;
import org.apache.amoro.server.persistence.NestedSqlSession;
import org.apache.amoro.server.persistence.SqlSessionFactoryProvider;
import org.apache.amoro.server.persistence.TableRuntimeMeta;
import org.apache.amoro.server.persistence.TableRuntimeState;
import org.apache.amoro.server.persistence.mapper.TableMetaMapper;
import org.apache.amoro.server.persistence.mapper.TableProcessMapper;
import org.apache.amoro.server.persistence.mapper.TableRuntimeMapper;
import org.apache.amoro.server.process.TableProcessMeta;
import org.apache.amoro.server.table.DefaultTableManager;
import org.apache.amoro.server.table.DefaultTableRuntime;
import org.apache.amoro.server.table.DefaultTableRuntimeFactory;
import org.apache.amoro.server.table.DefaultTableService;
import org.apache.amoro.server.table.DefaultTableService.DropGuard;
import org.apache.amoro.server.table.TableMetadata;
import org.apache.ibatis.session.SqlSession;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.InOrder;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

class TestSafeTwoPhaseTableDrop {
  private static final long EPOCH = 1L;
  private static final long PID = 101L;
  private static final String ENGINE = "sl-spark-http";
  private static final String JOB = "spark-101";
  private static final String ACTION = "clean-orphans";
  private static final Map<String, String> PARAMETERS = Map.of("older_than", "12345");

  private final ControlPlaneDerbyFixture derby = new ControlPlaneDerbyFixture();
  private final ServerTableIdentifier id = derby.createTable("two_phase_drop", EPOCH);
  private final long tableId = id.getId();
  private final TableIdentifier name = id.getIdentifier().buildTableIdentifier();
  private final InternalCatalog catalog = mock(InternalCatalog.class);
  private final CatalogManager catalogs = mock(CatalogManager.class);
  private final Configurations config = new Configurations();
  private final DefaultTableManager manager = new DefaultTableManager(config, catalogs);
  private DefaultTableService tables;

  @AfterEach
  void tearDown() {
    try {
      if (tables != null) {
        tables.dispose();
      }
    } finally {
      ControlPlaneDerbyFixture.clearAll();
    }
  }

  private void startService(Duration drainTimeout) {
    config.set(AmoroManagementConf.LIFECYCLE_LOCAL_MAINTENANCE_DRAIN_TIMEOUT, drainTimeout);
    CatalogMeta meta = new CatalogMeta();
    meta.setCatalogName(id.getCatalog());
    when(catalogs.listCatalogMetas()).thenReturn(List.of(meta));
    tables = spy(new DefaultTableService(config, catalogs, new DefaultTableRuntimeFactory()));
    tables.setRemoteDropWaitMillis(0);
    manager.setTableService(tables);
  }

  private void internalTable() {
    TableMetadata metadata =
        TableMetadata.fromExternalTable(
            id,
            "/warehouse/table",
            "/warehouse/base",
            null,
            "key",
            Map.of("owner", "test"),
            "schema",
            null,
            null,
            "snapshot-1",
            "keep until safe");
    derby.write(TableMetaMapper.class, mapper -> mapper.insertTableMeta(metadata));
    when(catalogs.getInternalCatalog(id.getCatalog())).thenReturn(catalog);
    when(catalog.tableExists(id.getDatabase(), id.getTableName()))
        .thenAnswer(call -> identifier() != null);
    when(catalog.dropTable(id.getDatabase(), id.getTableName()))
        .thenAnswer(
            call -> {
              assertTrue(NestedSqlSession.hasActiveSession());
              assertDropLocks();
              assertTrue(tables.isTableDropping(tableId));
              derby.write(
                  TableMetaMapper.class,
                  mapper -> {
                    assertEquals(1, mapper.deleteTableIdById(tableId));
                    mapper.deleteTableMetaById(tableId);
                  });
              return id;
            });
  }

  // At the catalog boundary, Derby must still show both exclusive locks in one transaction.
  private static void assertDropLocks() throws SQLException {
    try (SqlSession observer = SqlSessionFactoryProvider.getInstance().get().openSession();
        Statement query = observer.getConnection().createStatement();
        ResultSet locks =
            query.executeQuery(
                "SELECT XID FROM SYSCS_DIAG.LOCK_TABLE WHERE MODE = 'X' AND STATE = 'GRANT' "
                    + "AND TABLENAME IN ('TABLE_IDENTIFIER', 'TABLE_RUNTIME') GROUP BY XID "
                    + "HAVING COUNT(DISTINCT TABLENAME) = 2")) {
      assertTrue(locks.next(), "Drop must hold both identifier and runtime row locks");
    }
  }

  @Test
  void preparePersistsIntentAndWaitsForRemoteConfirmationBeforeLockedCatalogDrop() {
    startService(Duration.ofSeconds(10));
    internalTable();
    tables.initialize();
    DefaultTableRuntime runtime = (DefaultTableRuntime) tables.getRuntime(tableId);
    assertNotNull(runtime);
    seedRemote(ProcessStatus.RUNNING, ProcessRecoveryEvidence.TRACKING, JOB);
    tables.setRemoteDropWaitMillis(10000L);
    ExecuteEngine engine = mock(ExecuteEngine.class);
    AtomicBoolean cancelSent = new AtomicBoolean();
    AtomicInteger pollsAfterCancel = new AtomicInteger();
    when(engine.tryCancelTableProcess(any(), eq(JOB)))
        .thenAnswer(
            call -> {
              assertFalse(NestedSqlSession.hasActiveSession());
              assertTrue(tables.isTableDropping(tableId));
              assertTrue(checkpoint().isCancelRequested());
              assertEquals(ProcessStatus.CANCELING, derby.process(PID).getStatus());
              cancelSent.set(true);
              return ProcessStatus.CANCELING;
            });
    when(engine.getStatusInfo(JOB))
        .thenAnswer(
            call -> {
              assertFalse(NestedSqlSession.hasActiveSession());
              if (!cancelSent.get()) {
                return ProcessStatusInfo.of(ProcessStatus.RUNNING);
              }
              assertTrue(tables.isTableDropping(tableId));
              assertEquals(ProcessStatus.CANCELING, derby.process(PID).getStatus());
              return ProcessStatusInfo.of(
                  pollsAfterCancel.incrementAndGet() == 1
                      ? ProcessStatus.CANCELING
                      : ProcessStatus.KILLED);
            });
    try (BoundedAsyncStagePools pools = new BoundedAsyncStagePools(1, 1, 1, 8, 1, 8);
        AsyncExternalActionTracker tracker =
            new AsyncExternalActionTracker(pools, 15, 1000, System::nanoTime, new long[] {10, 20});
        LifecycleMetrics metrics = new LifecycleMetrics()) {
      recoverRemote(runtime, engine, tracker, pools, metrics, mock(FormatLifecyclePlugin.class));
      tables.setDropCancelHook(
          (key, blocking) -> {
            assertFalse(NestedSqlSession.hasActiveSession());
            assertEquals(tableId, key);
            assertEquals(1, blocking.size());
            assertEquals(PID, blocking.get(0).getProcessId());
            assertEquals(1L, derby.process(PID).getStateVersion());
            assertTrue(tracker.cancelProcess(key, PID, "drop"));
          });

      DropGuard guard = tables.prepareTableDrop(tableId);
      assertEquals(tableId, guard.getTableId());
      assertEquals(EPOCH, guard.getExpectedShardEpoch());
      assertTrue(guard.isRuntimePresent());
      assertTrue(tables.isTableDropping(tableId));
      assertEquals(2, pollsAfterCancel.get());
      assertEquals(ProcessStatus.KILLED, derby.process(PID).getStatus());
      assertEquals(ControlPhase.IDLE, checkpoint().getPhase());
      assertSame(runtime, tables.getRuntime(tableId));
      verify(engine).tryCancelTableProcess(any(), eq(JOB));
      verify(engine, never()).submitTableProcess(any(), any());
      verify(catalog, never()).dropTable(any(), any());
      manager.dropTableMetadata(name, false, guard);
      InOrder order = inOrder(tables, catalog);
      order.verify(tables).verifyDropGuardInTransaction(any(), eq(guard));
      order.verify(catalog).dropTable(id.getDatabase(), id.getTableName());
      order.verify(tables).onTableDropped(catalog, id);
      assertNull(tables.getRuntime(tableId));
      assertNull(metadata());
      assertClean();
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void localWorkerMustExitBeforeCatalogDrop(boolean delayExit) throws Exception {
    startService(delayExit ? Duration.ofMillis(50) : Duration.ofSeconds(10));
    internalTable();
    tables.initialize();
    DefaultTableRuntime runtime = (DefaultTableRuntime) tables.getRuntime(tableId);
    Action.register(ACTION);
    ActionLaneStore lanes = new ActionLaneStore();
    CountDownLatch started = new CountDownLatch(1);
    CountDownLatch allowExit = new CountDownLatch(delayExit ? 1 : 0);
    CompletableFuture<LocalMaintenanceExecutor.Outcome> completed = new CompletableFuture<>();
    LocalMaintenanceSpec spec =
        LocalMaintenanceSpec.custom(
            context -> {
              assertFalse(NestedSqlSession.hasActiveSession());
              started.countDown();
              try {
                new CountDownLatch(1).await(20, TimeUnit.SECONDS);
                throw new AssertionError("Worker was never interrupted");
              } catch (InterruptedException stop) {
                assertTrue(checkpoint().isCancelRequested());
                assertEquals(ProcessStatus.CANCELING, derby.process(PID).getStatus());
                assertTrue(allowExit.await(15, TimeUnit.SECONDS));
                throw stop;
              }
            },
            CleanupTimestampField.NONE,
            null,
            PARAMETERS);
    try (BoundedAsyncStagePools pools = new BoundedAsyncStagePools(1, 1, 1, 8, 1, 8);
        LifecycleMetrics metrics = new LifecycleMetrics()) {
      LocalMaintenanceExecutor local =
          new LocalMaintenanceExecutor(
              pools,
              metrics,
              lanes,
              new VersionPinStore(),
              TableTransitions.localCheckpointTransitions(),
              tables);
      try {
        admitLocal(runtime, local, lanes, spec, completed);
        assertTrue(started.await(10, TimeUnit.SECONDS));
        if (delayExit) {
          assertRejected(
              () -> manager.dropTableMetadata(name, false), EpochShardCoordinator.LOCAL_WORKER_KEY);
          assertTrue(local.isTracked(tableId, PID));
          assertFalse(completed.isDone());
          assertTrue(checkpoint().isCancelRequested());
          assertFalse(checkpoint().isLocalGracefulReleased());
          assertEquals(tables.localOwnerIncarnationId(), checkpoint().getLocalOwnerIncarnationId());
          assertEquals(
              PID, new ActionLaneStore().loadOrGetActiveLanes(tableId).get(0).getProcessId());
          assertSame(runtime, tables.getRuntime(tableId));
          assertEquals(PARAMETERS, derby.process(PID).getProcessParameters());
        } else {
          manager.dropTableMetadata(name, false);
        }
      } finally {
        allowExit.countDown();
      }
      assertEquals(LocalMaintenanceExecutor.Outcome.CANCELLED, completed.get(10, TimeUnit.SECONDS));
      assertEquals(ProcessStatus.CANCELED, derby.process(PID).getStatus());
      if (delayExit) {
        assertEquals(ControlPhase.IDLE, checkpoint().getPhase());
        manager.dropTableMetadata(name, false);
      }
      verify(catalog).dropTable(id.getDatabase(), id.getTableName());
      assertClean();
    }
  }

  private void admitLocal(
      DefaultTableRuntime runtime,
      LocalMaintenanceExecutor local,
      ActionLaneStore lanes,
      LocalMaintenanceSpec spec,
      CompletableFuture<LocalMaintenanceExecutor.Outcome> completed) {
    try (LocalMaintenanceExecutor.Reservation reservation = local.tryReserve()) {
      assertNotNull(reservation);
      LifecycleCheckpoint planning =
          cursor(ControlPhase.PLANNING, ExecutionMode.LOCAL_AMS_MAINTENANCE);
      save(planning);
      ExecutionRequirement requirement = ExecutionRequirement.localMaintenance(1);
      lanes.registerLane(
          tableId, ActionArbiter.planningLaneEntry(PID, planning.getAction(), requirement), EPOCH);
      TableActionPlan plan =
          TableActionPlan.localMaintenance(
              planning.getAction(), TableVersionStamp.empty(), PID, spec);
      new FencedTableTransaction()
          .execute(
              tableId,
              EPOCH,
              session -> {
                ActionArbiter.PublishValidation validation =
                    new ActionArbiter()
                        .publishOwnedPlan(
                            PID, plan, requirement, lanes.loadOrGetActiveLanes(tableId));
                reservation.admit(
                    session,
                    runtime,
                    EPOCH,
                    validation,
                    plan,
                    (outcome, failure) -> completed.complete(outcome));
                return null;
              });
    }
  }

  private void recoverRemote(
      DefaultTableRuntime runtime,
      ExecuteEngine engine,
      AsyncExternalActionTracker tracker,
      BoundedAsyncStagePools pools,
      LifecycleMetrics metrics,
      FormatLifecyclePlugin plugin) {
    TableTransitions transitions =
        new TableTransitions(
                new VersionPinStore(),
                new ActionLaneStore(),
                new CommitReceiptStore(),
                new ReadyProcessRing(),
                tracker,
                pools,
                key -> ENGINE.equals(key) ? engine : null,
                TimeUnit.SECONDS.toNanos(30))
            .enableUnifiedMaintenance(null, metrics, config, tables::isTableDropping);
    TableLifecycleController controller =
        new TableLifecycleController(
            envelope(),
            runtime,
            plugin,
            () -> derby.table(id),
            () -> EPOCH,
            () -> true,
            ignored -> {},
            transitions);
    assertEquals(0L, controller.recoverAtStartup());
    assertTrue(tracker.isTracked(tableId, PID));
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void repeatedCancelRetainsLaneAndPinUntilSubmitReturns(boolean accepted) throws Exception {
    startService(Duration.ZERO);
    internalTable();
    tables.initialize();
    DefaultTableRuntime runtime = (DefaultTableRuntime) tables.getRuntime(tableId);
    seedRemote(ProcessStatus.PENDING, ProcessRecoveryEvidence.PREPARED, null);
    registerRemoteResources();
    FormatLifecyclePlugin plugin = mock(FormatLifecyclePlugin.class);
    when(plugin.supportedActionClasses(any())).thenReturn(Set.of(TableActionClass.RECLAIM_STORAGE));
    when(plugin.isActionEnabled(any(), any())).thenReturn(true);
    CountDownLatch submitting = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    ExecuteEngine engine = mock(ExecuteEngine.class);
    when(engine.submitTableProcess(any(), eq(intent())))
        .thenAnswer(
            call -> {
              submitting.countDown();
              assertTrue(release.await(15, TimeUnit.SECONDS));
              return accepted ? JOB : null;
            });
    when(engine.tryCancelTableProcess(any(), eq(JOB))).thenReturn(ProcessStatus.KILLED);
    try (BoundedAsyncStagePools pools = new BoundedAsyncStagePools(1, 1, 1, 8, 1, 8);
        AsyncExternalActionTracker tracker = new AsyncExternalActionTracker(pools);
        LifecycleMetrics metrics = new LifecycleMetrics()) {
      UnifiedProcessCancelService service =
          UnifiedProcessCancelService.builder()
              .remoteProcessCanceller(tracker::latchCancel)
              .build();
      try {
        recoverRemote(runtime, engine, tracker, pools, metrics, plugin);
        assertTrue(submitting.await(10, TimeUnit.SECONDS));
        service.cancel(tableId, PID);
        long version = state(TableTransitions.STATE_KEY).getStateVersion();
        service.cancel(tableId, PID);
        assertEquals(version, state(TableTransitions.STATE_KEY).getStateVersion());
        assertEquals(ProcessRecoveryEvidence.DISPATCHING, checkpoint().getRemoteSubmitState());
        assertTrue(checkpoint().isCancelRequested());
        assertEquals(ProcessStatus.PENDING, derby.process(PID).getStatus());
        assertEquals(1, new ActionLaneStore().loadOrGetActiveLanes(tableId).size());
        assertEquals(1, new VersionPinStore().loadOrGetActivePins(tableId).size());
      } finally {
        release.countDown();
      }
      pools.asyncExternalPollerExecutor().submit(() -> {}).get(10, TimeUnit.SECONDS);
      if (accepted) {
        verify(engine).tryCancelTableProcess(any(), eq(JOB));
        assertEquals(JOB, derby.process(PID).getExternalProcessIdentifier());
        assertEquals(ProcessStatus.KILLED, derby.process(PID).getStatus());
      } else {
        assertEquals(
            ProcessRecoveryEvidence.UNKNOWN_SUBMIT_HOLD, checkpoint().getRemoteSubmitState());
        service.cancel(tableId, PID);
        assertEquals(ProcessStatus.CANCELED, derby.process(PID).getStatus());
        verify(engine, never()).tryCancelTableProcess(any(), any());
      }
      assertEquals(ControlPhase.IDLE, checkpoint().getPhase());
      assertTrue(new ActionLaneStore().loadOrGetActiveLanes(tableId).isEmpty());
      assertTrue(new VersionPinStore().loadOrGetActivePins(tableId).isEmpty());
    }
  }

  private void registerRemoteResources() {
    new ActionLaneStore()
        .registerLane(
            tableId,
            ActionArbiter.planningLaneEntry(
                PID, checkpoint().getAction(), ExecutionRequirement.externalAsyncEngine(ENGINE)),
            EPOCH);
    new VersionPinStore()
        .addPin(tableId, VersionPin.of(PID, TableActionClass.RECLAIM_STORAGE, 55L, 1L, 1L), EPOCH);
  }

  @Test
  void repeatedBoundHoldCancelReleasesResourcesOnlyAfterLastRpc() throws Exception {
    startService(Duration.ZERO);
    internalTable();
    tables.initialize();
    DefaultTableRuntime runtime = (DefaultTableRuntime) tables.getRuntime(tableId);
    seedRemote(ProcessStatus.RUNNING, ProcessRecoveryEvidence.UNKNOWN_SUBMIT_HOLD, JOB);
    registerRemoteResources();
    ExecuteEngine engine = mock(ExecuteEngine.class);
    CountDownLatch first = new CountDownLatch(1);
    CountDownLatch second = new CountDownLatch(1);
    when(engine.tryCancelTableProcess(any(), eq(JOB)))
        .thenAnswer(
            call -> {
              first.countDown();
              return ProcessStatus.UNKNOWN;
            })
        .thenAnswer(
            call -> {
              second.countDown();
              throw new IllegalStateException("History purged");
            });
    try (BoundedAsyncStagePools pools = new BoundedAsyncStagePools(1, 1, 1, 8, 1, 8);
        LifecycleMetrics metrics = new LifecycleMetrics();
        AsyncExternalActionTracker tracker = new AsyncExternalActionTracker(pools, 0L, metrics)) {
      recoverRemote(runtime, engine, tracker, pools, metrics, mock(FormatLifecyclePlugin.class));
      UnifiedProcessCancelService service =
          UnifiedProcessCancelService.builder()
              .remoteProcessCanceller(tracker::latchCancel)
              .build();
      service.cancel(tableId, PID);
      assertTrue(first.await(10, TimeUnit.SECONDS));
      pools.asyncExternalPollerExecutor().submit(() -> {}).get(10, TimeUnit.SECONDS);
      assertEquals(
          ProcessRecoveryEvidence.UNKNOWN_SUBMIT_HOLD, checkpoint().getRemoteSubmitState());
      assertEquals(ProcessStatus.CANCELING, derby.process(PID).getStatus());
      assertEquals(1, new ActionLaneStore().loadOrGetActiveLanes(tableId).size());
      assertEquals(1, new VersionPinStore().loadOrGetActivePins(tableId).size());
      service.cancel(tableId, PID);
      assertTrue(second.await(10, TimeUnit.SECONDS));
      pools.asyncExternalPollerExecutor().submit(() -> {}).get(10, TimeUnit.SECONDS);
      assertEquals(ProcessStatus.CANCELED, derby.process(PID).getStatus());
      assertEquals(ControlPhase.IDLE, checkpoint().getPhase());
      assertTrue(new ActionLaneStore().loadOrGetActiveLanes(tableId).isEmpty());
      assertTrue(new VersionPinStore().loadOrGetActivePins(tableId).isEmpty());
      assertFalse(tracker.isTracked(tableId, PID));
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void dropPreservesPendingUnboundHoldForFastCancel(boolean barrier) {
    startService(Duration.ZERO);
    internalTable();
    if (barrier) {
      insertProcess(ENGINE, null, ProcessStatus.PENDING, "unknown_submit_hold");
      save(LifecycleCheckpoint.initial(envelope()).withLegacyRecoveryBarrierActive(true));
    } else {
      seedRemote(ProcessStatus.PENDING, ProcessRecoveryEvidence.UNKNOWN_SUBMIT_HOLD, null);
    }
    assertRejected(() -> manager.dropTableMetadata(name, false), "table_process");
    assertEquals(ProcessStatus.PENDING, derby.process(PID).getStatus());
    assertEquals(0L, derby.process(PID).getStateVersion());
    UnifiedProcessCancelService.builder().build().cancel(tableId, PID);
    assertEquals(ProcessStatus.CANCELED, derby.process(PID).getStatus());
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void unresolvedSubmissionAndUnconfirmedCancellationPreserveCredentials(boolean hold) {
    startService(Duration.ZERO);
    internalTable();
    String remoteState =
        hold ? ProcessRecoveryEvidence.UNKNOWN_SUBMIT_HOLD : ProcessRecoveryEvidence.CANCELING;
    ProcessStatus status = hold ? ProcessStatus.UNKNOWN : ProcessStatus.CANCELING;
    String job = hold ? "" : JOB;
    seedRemote(status, remoteState, job);
    assertRejected(() -> manager.dropTableMetadata(name, false), "table_process");
    assertEquals(status, derby.process(PID).getStatus());
    assertEquals(job, derby.process(PID).getExternalProcessIdentifier());
    assertEquals(PARAMETERS, derby.process(PID).getProcessParameters());
    assertEquals(remoteState, checkpoint().getRemoteSubmitState());
    assertEquals(PID, checkpoint().getProcessId());
    assertTrue(checkpoint().isCancelRequested());
    assertEquals(intent(), checkpoint().getSubmitIntentKey());
  }

  @Test
  void bucketTransferAfterPrepareInvalidatesGuardBeforeCatalogMutation() {
    startService(Duration.ZERO);
    internalTable();
    EpochShardCoordinator shards = new EpochShardCoordinator();
    String bucket = "b1";
    assertTrue(shards.transferBucket("cluster", bucket, null, "old", 0L));
    TableRuntimeMeta meta = runtimeMeta();
    meta.setBucketId(bucket);
    derby.write(TableRuntimeMapper.class, mapper -> assertEquals(1, mapper.updateRuntime(meta)));
    DropGuard guard = tables.prepareTableDrop(tableId);
    assertEquals(EPOCH, guard.getExpectedShardEpoch());
    assertTrue(shards.transferBucket("cluster", bucket, "old", "new", EPOCH));
    assertEquals(EPOCH + 1, shards.getAuthoritativeEpoch("cluster", bucket));
    assertEquals(EPOCH + 1, runtimeMeta().getShardEpoch());

    assertRejected(() -> manager.dropTableMetadata(name, false, guard), "table_runtime");
    verify(tables).verifyDropGuardInTransaction(any(), eq(guard));
    assertEquals(EPOCH + 1, runtimeMeta().getShardEpoch());
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        "table_process",
        TableTransitions.STATE_KEY,
        ActionLaneStore.STATE_KEY,
        VersionPinStore.STATE_KEY,
        CommitReceiptStore.STATE_KEY
      })
  void lockedRecheckRejectsLateWorkEvenWhenTheProcessHasAlreadyFinished(String blocker) {
    startService(Duration.ZERO);
    internalTable();
    DropGuard guard = tables.prepareTableDrop(tableId);
    switch (blocker) {
      case "table_process":
        insertProcess(ENGINE, JOB, ProcessStatus.RUNNING);
        break;
      case TableTransitions.STATE_KEY:
        seedRemote(ProcessStatus.RUNNING, ProcessRecoveryEvidence.TRACKING, JOB);
        // The engine has stopped, but its checkpoint has not yet been settled.
        confirmStopped();
        break;
      case ActionLaneStore.STATE_KEY:
        new ActionLaneStore()
            .registerLane(
                tableId,
                new ActionLaneEntry(
                    PID,
                    TableActionClass.RECLAIM_STORAGE,
                    ACTION,
                    ActionUrgency.NORMAL_MAINTENANCE,
                    ENGINE,
                    null,
                    1L),
                EPOCH);
        break;
      case VersionPinStore.STATE_KEY:
        new VersionPinStore()
            .addPin(tableId, VersionPin.of(PID, TableActionClass.REWRITE_DATA, 55L, 1L, 1L), EPOCH);
        break;
      case CommitReceiptStore.STATE_KEY:
        CommitReceiptStore receipts = new CommitReceiptStore();
        receipts.bindEmpty(tableId, CommitReceipt.empty(PID, EPOCH, "commit-token", 1L), EPOCH);
        receipts.markInFlight(tableId, PID, EPOCH, "commit-token", 2L, EPOCH);
        break;
      default:
        throw new AssertionError(blocker);
    }
    String saved = "table_process".equals(blocker) ? null : state(blocker).getStateValue();
    assertRejected(() -> manager.dropTableMetadata(name, false, guard), blocker);
    verify(tables).verifyDropGuardInTransaction(any(), eq(guard));
    if (saved != null) {
      assertEquals(saved, state(blocker).getStateValue());
    } else {
      assertEquals(ProcessStatus.RUNNING, derby.process(PID).getStatus());
      assertEquals(JOB, derby.process(PID).getExternalProcessIdentifier());
    }
    if (TableTransitions.STATE_KEY.equals(blocker)) {
      assertEquals(ProcessStatus.KILLED, derby.process(PID).getStatus());
    }
  }

  @Test
  void preparePreventsNewLocalAdmissionAndDuplicateReleaseCannotClearAnotherGuard() {
    startService(Duration.ZERO);
    internalTable();
    DropGuard first = tables.prepareTableDrop(tableId);
    DropGuard second = tables.prepareTableDrop(tableId);
    tables.releaseDropGuard(first);
    tables.releaseDropGuard(first);
    assertTrue(tables.isTableDropping(tableId));
    // Even with a valid local checkpoint, registration must roll back while the hold is live.
    save(
        cursor(ControlPhase.EXECUTING, ExecutionMode.LOCAL_AMS_MAINTENANCE)
            .withLocalExecution(
                tables.localOwnerNodeKey(), tables.localOwnerIncarnationId(), 0L, 0L, false));
    RuntimeStateConflictException conflict =
        assertThrows(
            RuntimeStateConflictException.class,
            () ->
                new FencedTableTransaction()
                    .execute(
                        tableId,
                        EPOCH,
                        session ->
                            tables.registerLocalWorker(session, tableId, PID, EPOCH, () -> {})));
    assertTrue(conflict.getMessage().contains(EpochShardCoordinator.LOCAL_WORKER_KEY));
    assertNull(state(EpochShardCoordinator.LOCAL_WORKER_KEY));
    settleCheckpoint();
    manager.dropTableMetadata(name, false, second);
    assertClean();
    assertThrows(ObjectNotExistsException.class, () -> manager.dropTableMetadata(name, false));
    verify(catalog).dropTable(id.getDatabase(), id.getTableName());
    tables.disposeTable(id);
    tables.disposeTable(id);
    assertClean();
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void vanishedExternalTableKeepsProcessAndCheckpointUntilBothSettle(boolean persistedRuntime) {
    startService(Duration.ZERO);
    if (!persistedRuntime) {
      derby.write(
          TableRuntimeMapper.class, mapper -> assertEquals(1, mapper.deleteRuntime(tableId)));
    }
    seedRemote(ProcessStatus.RUNNING, ProcessRecoveryEvidence.TRACKING, JOB);
    assertThrows(RuntimeStateConflictException.class, () -> tables.disposeTable(id));
    assertFalse(tables.isTableDropping(tableId));
    assertEquals(id, identifier());
    assertEquals(persistedRuntime, runtimeMeta() != null);
    assertEquals(ProcessStatus.CANCELING, derby.process(PID).getStatus());
    assertEquals(JOB, derby.process(PID).getExternalProcessIdentifier());
    assertEquals(PARAMETERS, derby.process(PID).getProcessParameters());
    assertTrue(checkpoint().isCancelRequested());
    assertEquals(intent(), checkpoint().getSubmitIntentKey());
    confirmStopped();
    assertThrows(RuntimeStateConflictException.class, () -> tables.disposeTable(id));
    assertEquals(id, identifier());
    assertEquals(persistedRuntime, runtimeMeta() != null);
    assertEquals(PID, checkpoint().getProcessId());
    settleCheckpoint();
    DropGuard guard = tables.prepareTableDrop(tableId);
    assertEquals(persistedRuntime, guard.isRuntimePresent());
    assertEquals(persistedRuntime ? EPOCH : -1L, guard.getExpectedShardEpoch());
    tables.disposeTable(id, guard);
    assertClean();
    tables.disposeTable(id);
    assertClean();
    assertEquals(ProcessStatus.KILLED, derby.process(PID).getStatus());
    verify(catalog, never()).dropTable(any(), any());
  }

  private void assertRejected(Runnable drop, String key) {
    RuntimeStateConflictException conflict =
        assertThrows(RuntimeStateConflictException.class, drop::run);
    assertTrue(conflict.getMessage().contains(key), conflict::getMessage);
    verify(catalog, never()).dropTable(any(), any());
    assertFalse(tables.isTableDropping(tableId));
    assertEquals(id, identifier());
    assertNotNull(runtimeMeta());
    TableMetadata preserved = metadata();
    assertEquals("snapshot-1", preserved.getSnapshotId());
    assertEquals(Map.of("owner", "test"), preserved.getProperties());
    assertEquals("/warehouse/table", preserved.getTableLocation());
  }

  private void assertClean() {
    assertFalse(tables.isTableDropping(tableId));
    assertNull(identifier());
    assertNull(runtimeMeta());
    assertTrue(
        derby
            .read(
                TableRuntimeMapper.class, mapper -> mapper.selectStatesByTableIds(List.of(tableId)))
            .isEmpty());
    assertTrue(
        derby
            .read(
                TableProcessMapper.class,
                mapper ->
                    mapper.selectNonTerminalProcesses(List.of(tableId), tableId, Long.MIN_VALUE, 1))
            .isEmpty());
  }

  private ServerTableIdentifier identifier() {
    return derby.read(TableMetaMapper.class, mapper -> mapper.getTableIdentifier(tableId));
  }

  private TableMetadata metadata() {
    return derby.read(TableMetaMapper.class, mapper -> mapper.selectTableMetaById(tableId));
  }

  private TableRuntimeMeta runtimeMeta() {
    return derby.read(TableRuntimeMapper.class, mapper -> mapper.selectRuntime(tableId));
  }

  private TableRuntimeState state(String key) {
    return derby.read(TableRuntimeMapper.class, mapper -> mapper.getState(tableId, key));
  }

  private LifecycleCheckpoint checkpoint() {
    return LifecycleCheckpoint.decode(state(TableTransitions.STATE_KEY));
  }

  private TableControlEnvelope envelope() {
    TableControlEnvelope envelope = new TableControlEnvelope(tableId, (byte) 1);
    envelope.setShardEpoch(EPOCH);
    return envelope;
  }

  private LifecycleCheckpoint cursor(ControlPhase phase, ExecutionMode mode) {
    return TableTransitions.recoveredCursor(
        LifecycleCheckpoint.initial(envelope()),
        phase,
        PID,
        ActionDescriptor.builder(
                TableActionClass.RECLAIM_STORAGE, ACTION, ActionUrgency.NORMAL_MAINTENANCE)
            .build(),
        TableVersionStamp.empty(),
        mode);
  }

  private void save(LifecycleCheckpoint checkpoint) {
    derby.write(
        TableRuntimeMapper.class,
        mapper -> mapper.saveState(tableId, TableTransitions.STATE_KEY, checkpoint.encode()));
  }

  private String intent() {
    return ProcessRecoveryEvidence.intentKey(tableId, PID, 0);
  }

  private void seedRemote(ProcessStatus status, String remoteState, String job) {
    insertProcess(ENGINE, job, status);
    save(
        cursor(ControlPhase.EXECUTING, ExecutionMode.EXTERNAL_ASYNC_ENGINE)
            .withRemoteSubmission(intent(), remoteState, 0));
  }

  private void insertProcess(String engine, String externalId, ProcessStatus status) {
    insertProcess(engine, externalId, status, "executing");
  }

  private void insertProcess(String engine, String externalId, ProcessStatus status, String stage) {
    derby.write(
        TableProcessMapper.class,
        mapper ->
            mapper.insertProcessWithActionClass(
                tableId,
                PID,
                externalId,
                status,
                ACTION,
                stage,
                engine,
                0,
                1L,
                PARAMETERS,
                Map.of(),
                TableActionClass.RECLAIM_STORAGE.name()));
  }

  private void confirmStopped() {
    TableProcessMeta row = derby.process(PID);
    derby.write(
        TableProcessMapper.class,
        mapper ->
            assertEquals(
                1,
                mapper.updateProcessIfVersion(
                    tableId,
                    PID,
                    row.getExternalProcessIdentifier(),
                    ProcessStatus.KILLED,
                    "finished",
                    row.getRetryNumber(),
                    System.currentTimeMillis(),
                    null,
                    row.getProcessParameters(),
                    row.getSummary(),
                    row.getStateVersion())));
  }

  private void settleCheckpoint() {
    LifecycleCheckpoint current = checkpoint();
    derby.write(
        TableRuntimeMapper.class,
        mapper ->
            assertEquals(
                1,
                mapper.setStateValueIfVersion(
                    tableId,
                    TableTransitions.STATE_KEY,
                    current.getVersion(),
                    TableTransitions.settleAttempt(current, true).encode())));
  }
}
