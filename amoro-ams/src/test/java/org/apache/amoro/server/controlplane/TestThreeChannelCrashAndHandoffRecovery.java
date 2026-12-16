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

import static org.apache.amoro.server.controlplane.persistence.ProcessRecoveryEvidence.CANCELING;
import static org.apache.amoro.server.controlplane.persistence.ProcessRecoveryEvidence.DISPATCHING;
import static org.apache.amoro.server.controlplane.persistence.ProcessRecoveryEvidence.PREPARED;
import static org.apache.amoro.server.controlplane.persistence.ProcessRecoveryEvidence.TRACKING;
import static org.apache.amoro.server.controlplane.persistence.ProcessRecoveryEvidence.UNKNOWN_SUBMIT_HOLD;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import org.apache.amoro.Action;
import org.apache.amoro.AmoroTable;
import org.apache.amoro.ServerTableIdentifier;
import org.apache.amoro.TableFormat;
import org.apache.amoro.api.OptimizingTask;
import org.apache.amoro.api.OptimizingTaskId;
import org.apache.amoro.api.OptimizingTaskResult;
import org.apache.amoro.client.AmsServerInfo;
import org.apache.amoro.config.Configurations;
import org.apache.amoro.controlplane.spi.ActionDescriptor;
import org.apache.amoro.controlplane.spi.ActionUrgency;
import org.apache.amoro.controlplane.spi.CapabilityTag;
import org.apache.amoro.controlplane.spi.CleanupTimestampField;
import org.apache.amoro.controlplane.spi.CommitPublicationProbe;
import org.apache.amoro.controlplane.spi.CommitReceipt;
import org.apache.amoro.controlplane.spi.ExecutionMode;
import org.apache.amoro.controlplane.spi.ExecutionRequirement;
import org.apache.amoro.controlplane.spi.ExternalAsyncJobSpec;
import org.apache.amoro.controlplane.spi.FormatLifecyclePlugin;
import org.apache.amoro.controlplane.spi.LocalMaintenanceSpec;
import org.apache.amoro.controlplane.spi.TableActionClass;
import org.apache.amoro.controlplane.spi.TableActionEvaluation;
import org.apache.amoro.controlplane.spi.TableActionPlan;
import org.apache.amoro.controlplane.spi.TableVersionStamp;
import org.apache.amoro.controlplane.spi.VersionPin;
import org.apache.amoro.exception.RuntimeStateConflictException;
import org.apache.amoro.formats.paimon.PaimonTableCreationTime;
import org.apache.amoro.maintainer.ExternalTableMetadataSnapshot;
import org.apache.amoro.metrics.Gauge;
import org.apache.amoro.metrics.MetricRegistry;
import org.apache.amoro.optimizing.BaseOptimizingInput;
import org.apache.amoro.optimizing.OptimizingType;
import org.apache.amoro.optimizing.RewriteFilesInput;
import org.apache.amoro.optimizing.RewriteFilesOutput;
import org.apache.amoro.optimizing.RewriteStageTask;
import org.apache.amoro.optimizing.TaskProperties;
import org.apache.amoro.process.ExecuteEngine;
import org.apache.amoro.process.HttpRemoteSparkStandAloneSubmit;
import org.apache.amoro.process.ProcessEvent;
import org.apache.amoro.process.ProcessStatus;
import org.apache.amoro.process.ProcessStatusInfo;
import org.apache.amoro.process.RemoteSubmitRejectedBeforeDispatchException;
import org.apache.amoro.process.StagedTaskDescriptor;
import org.apache.amoro.process.SubmitProbeResult;
import org.apache.amoro.process.SubmitRecoveryCapability;
import org.apache.amoro.process.TableProcess;
import org.apache.amoro.server.AmoroManagementConf;
import org.apache.amoro.server.BucketAssignStore;
import org.apache.amoro.server.DefaultOptimizingService;
import org.apache.amoro.server.catalog.CatalogManager;
import org.apache.amoro.server.controlplane.commit.FencedCommitCoordinator;
import org.apache.amoro.server.controlplane.commit.FencedCommitCoordinator.CommitOutcome;
import org.apache.amoro.server.controlplane.commit.FencedTableTransaction;
import org.apache.amoro.server.controlplane.dispatch.ReadyProcessRing;
import org.apache.amoro.server.controlplane.dispatch.TaskTimeoutReaper;
import org.apache.amoro.server.controlplane.envelope.ControlPhase;
import org.apache.amoro.server.controlplane.envelope.TableControlEnvelope;
import org.apache.amoro.server.controlplane.optimizing.ManagedOptimizingProcess;
import org.apache.amoro.server.controlplane.optimizing.ManagedProcessFinalizer;
import org.apache.amoro.server.controlplane.optimizing.ManagedReadyProcessRing;
import org.apache.amoro.server.controlplane.optimizing.OptimizingControlPlaneRuntime;
import org.apache.amoro.server.controlplane.optimizing.OptimizingRecoveryCoordinator;
import org.apache.amoro.server.controlplane.optimizing.PlanningMemoryBudget;
import org.apache.amoro.server.controlplane.optimizing.QuotaLedger;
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
import org.apache.amoro.server.controlplane.scheduler.AsyncExternalActionTracker.ExternalStatusReportResult;
import org.apache.amoro.server.controlplane.scheduler.BoundedAsyncStagePools;
import org.apache.amoro.server.controlplane.scheduler.LocalMaintenanceExecutor;
import org.apache.amoro.server.controlplane.scheduler.SingleFlightMailBoxScheduler;
import org.apache.amoro.server.controlplane.sharding.EpochShardCoordinator;
import org.apache.amoro.server.controlplane.sharding.EpochShardCoordinator.LocalExitReceipt;
import org.apache.amoro.server.controlplane.sharding.OwnerLivenessProbe.Observation;
import org.apache.amoro.server.controlplane.sharding.OwnerLivenessProbe.OwnerLiveness;
import org.apache.amoro.server.controlplane.sharding.TableRemovalCause;
import org.apache.amoro.server.ha.DataBaseHighAvailabilityContainer;
import org.apache.amoro.server.manager.FormatLifecyclePluginManager;
import org.apache.amoro.server.manager.MetricManager;
import org.apache.amoro.server.optimizing.OptimizingTaskMeta;
import org.apache.amoro.server.optimizing.TaskRuntime;
import org.apache.amoro.server.persistence.NestedSqlSession;
import org.apache.amoro.server.persistence.TableRuntimeMeta;
import org.apache.amoro.server.persistence.TableRuntimeState;
import org.apache.amoro.server.persistence.TaskFilesPersistence;
import org.apache.amoro.server.persistence.mapper.OptimizingProcessMapper;
import org.apache.amoro.server.persistence.mapper.TableMetaMapper;
import org.apache.amoro.server.persistence.mapper.TableProcessMapper;
import org.apache.amoro.server.persistence.mapper.TableRuntimeMapper;
import org.apache.amoro.server.process.DefaultTableProcessStore;
import org.apache.amoro.server.process.ExecuteEngineManager;
import org.apache.amoro.server.process.TableProcessMeta;
import org.apache.amoro.server.resource.OptimizerManager;
import org.apache.amoro.server.table.DefaultTableRuntime;
import org.apache.amoro.server.table.DefaultTableRuntimeFactory;
import org.apache.amoro.server.table.DefaultTableRuntimeStore;
import org.apache.amoro.server.table.DefaultTableService;
import org.apache.amoro.server.table.ExternalTableMetadataSyncerImpl;
import org.apache.amoro.server.table.RuntimeHandlerChain;
import org.apache.amoro.server.table.TableService;
import org.apache.amoro.table.StateKey;
import org.apache.amoro.table.TableCleanupState;
import org.apache.amoro.utils.SerializationUtil;
import org.apache.iceberg.ContentFile;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DeleteFile;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.MockedStatic;

import java.lang.reflect.Constructor;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

/** Recovery boundaries exercised against the same durable rows before and after owner changes. */
class TestThreeChannelCrashAndHandoffRecovery {
  private static final String CLUSTER = "recovery";
  private static final String BUCKET = "b1";
  private static final long PID = 47101L;
  private static final long WINDOW = 30_000L;
  private static final long EXPIRY = 100_000L;
  private static final long WATERMARK = 412_345L;
  private static final String ENGINE = HttpRemoteSparkStandAloneSubmit.ENGINE_NAME;
  private static final String LEGACY_TRIGGER = "clean-orphans-trigger-time";
  private static final ActionDescriptor CLEAN =
      ActionDescriptor.builder(
              TableActionClass.RECLAIM_STORAGE, "clean-orphans", ActionUrgency.NORMAL_MAINTENANCE)
          .build();
  private static final ExecutionRequirement LOCAL = ExecutionRequirement.localMaintenance(1);
  private static final ExecutionRequirement REMOTE =
      ExecutionRequirement.externalAsyncEngine(ENGINE);

  private final ControlPlaneDerbyFixture db = new ControlPlaneDerbyFixture();
  private final EpochShardCoordinator shards = new EpochShardCoordinator();
  private final FencedTableTransaction fence = new FencedTableTransaction();
  private ServerTableIdentifier id;
  private long tableId;

  @BeforeAll
  static void initializeDatabase() {
    ControlPlaneDerbyFixture.clearAll();
  }

  @BeforeEach
  void assignBucket() {
    Action.register(CLEAN.getActionName());
    id = createTable("handoff");
    tableId = id.getId();
    assertTrue(shards.transferBucket(CLUSTER, BUCKET, null, "old:1261", 0));
    assertEquals(1L, epoch());
  }

  @AfterEach
  void clearTables() {
    ControlPlaneDerbyFixture.clearAll();
  }

  private ServerTableIdentifier createTable(String name) {
    ServerTableIdentifier table = db.createTable(name, 0L);
    db.write(
        TableRuntimeMapper.class,
        mapper -> assertEquals(1, mapper.updateBucketIdIfNull(table.getId(), BUCKET)));
    return table;
  }

  private long epoch() {
    return db.read(TableRuntimeMapper.class, mapper -> mapper.selectShardEpoch(tableId));
  }

  private void transfer() {
    assertTrue(shards.transferBucket(CLUSTER, BUCKET, "old:1261", "new:1261", 1L));
    assertEquals(2L, epoch());
  }

  private TableRuntimeState state(String key) {
    return db.read(TableRuntimeMapper.class, mapper -> mapper.getCurrentState(tableId, key));
  }

  private LifecycleCheckpoint checkpoint() {
    return LifecycleCheckpoint.decode(state(TableTransitions.STATE_KEY));
  }

  private TableControlEnvelope envelope(long epoch) {
    TableControlEnvelope envelope = new TableControlEnvelope(tableId, (byte) 1);
    envelope.setShardEpoch(epoch);
    envelope.setGroupName("group");
    return envelope;
  }

  private DefaultTableRuntime runtime() {
    List<StateKey<?>> keys = new ArrayList<>(DefaultTableRuntime.REQUIRED_STATES);
    keys.add(DefaultTableRuntime.DEFAULT_PENDING_INPUT_KEY);
    keys.add(PaimonTableCreationTime.KEY);
    TableRuntimeMeta meta = db.read(TableRuntimeMapper.class, m -> m.selectRuntime(tableId));
    DefaultTableRuntimeStore store =
        new DefaultTableRuntimeStore(
            id,
            meta,
            keys,
            db.read(
                TableRuntimeMapper.class,
                m -> m.selectStatesByTableIds(Collections.singletonList(tableId))));
    AmoroTable<?> table = db.table(id);
    when(table.format()).thenReturn(id.getFormat());
    DefaultTableRuntime runtime = new DefaultTableRuntime(store, () -> table);
    store.setTableRuntime(runtime);
    runtime.enableManagedLifecycle();
    return runtime;
  }

  private LifecycleCheckpoint executing(ExecutionMode mode) {
    return TableTransitions.recoveredCursor(
        LifecycleCheckpoint.initial(envelope(1L)),
        ControlPhase.EXECUTING,
        PID,
        CLEAN,
        TableVersionStamp.empty(),
        mode);
  }

  private void insertMaintenance(
      LifecycleCheckpoint cursor,
      ProcessStatus status,
      String externalId,
      Map<String, String> parameters,
      Map<String, String> summary) {
    boolean local = cursor.getMode() == ExecutionMode.LOCAL_AMS_MAINTENANCE;
    String stage =
        local ? "executing" : cursor.getRemoteSubmitState().toLowerCase(java.util.Locale.ROOT);
    fence.execute(
        tableId,
        1L,
        session -> {
          db.write(
              TableProcessMapper.class,
              mapper ->
                  mapper.insertProcessWithActionClass(
                      tableId,
                      PID,
                      externalId,
                      status,
                      CLEAN.getActionName(),
                      stage,
                      local ? ActionArbiter.LOCAL_AMS_ENGINE : ENGINE,
                      0,
                      1L,
                      parameters,
                      summary,
                      CLEAN.getActionClass().name()));
          db.write(
              TableRuntimeMapper.class,
              mapper -> mapper.saveState(tableId, TableTransitions.STATE_KEY, cursor.encode()));
          new ActionLaneStore()
              .registerLane(
                  tableId, ActionArbiter.planningLaneEntry(PID, CLEAN, local ? LOCAL : REMOTE), 1L);
          return null;
        });
  }

  private void assertHeld(ControlPhase phase) {
    LifecycleCheckpoint current = checkpoint();
    assertEquals(phase, current.getPhase());
    assertEquals(PID, current.getProcessId());
    List<ActionLaneEntry> lanes = new ActionLaneStore().loadOrGetActiveLanes(tableId);
    assertEquals(1, lanes.size());
    assertEquals(PID, lanes.get(0).getProcessId());
  }

  private void assertSettled(ProcessStatus status) {
    TableProcessMeta row = db.process(PID);
    assertEquals(status, row.getStatus());
    if (status == ProcessStatus.FAILED) {
      assertEquals("failed_terminal", row.getProcessStage());
    }
    assertEquals(ControlPhase.IDLE, checkpoint().getPhase());
    assertEquals(0L, checkpoint().getProcessId());
    assertTrue(new ActionLaneStore().loadOrGetActiveLanes(tableId).isEmpty());
    assertTrue(new VersionPinStore().loadOrGetActivePins(tableId).isEmpty());
  }

  private static void await(CountDownLatch latch) throws InterruptedException {
    assertTrue(latch.await(10, TimeUnit.SECONDS), "Worker did not reach the expected barrier");
  }

  private static long gauge(MetricRegistry registry, String name) {
    return registry.getMetrics().entrySet().stream()
        .filter(entry -> name.equals(entry.getKey().getDefine().getName()))
        .mapToLong(entry -> ((Number) ((Gauge<?>) entry.getValue()).getValue()).longValue())
        .findFirst()
        .orElseThrow(() -> new AssertionError("Missing gauge " + name));
  }

  // Q2. The HA doubles supply membership and heartbeat evidence only. The service performs the
  // real admission, drain, receipt delivery and transferBucket CAS in embedded Derby.
  private final class Node implements AutoCloseable {
    final DataBaseHighAvailabilityContainer ha = mock(DataBaseHighAvailabilityContainer.class);
    final BucketAssignStore assignments = mock(BucketAssignStore.class);
    final MetricRegistry registry = new MetricRegistry();
    final LifecycleMetrics metrics = new LifecycleMetrics(registry);
    final BoundedAsyncStagePools pools = new BoundedAsyncStagePools(1, 1, 1, 4, 1, 1);
    final DefaultTableService service;
    final LocalMaintenanceExecutor executor;
    final DefaultTableRuntime runtime;
    final AtomicReference<OwnerLiveness> liveness = new AtomicReference<>(OwnerLiveness.ALIVE);
    final AtomicInteger probes = new AtomicInteger();
    final AtomicBoolean leaseEntered = new AtomicBoolean();

    Node(String host, long drainMs) throws Exception {
      AmsServerInfo self = server(host);
      when(ha.getOptimizingServiceServerInfo()).thenReturn(self);
      when(ha.ownerLivenessProbe())
          .thenReturn(
              (owner, previous, now) -> {
                assertFalse(NestedSqlSession.hasActiveSession());
                assertEquals("old:1261", owner);
                probes.incrementAndGet();
                return new Observation(liveness.get(), EXPIRY, "controlled heartbeat");
              });
      when(assignments.getAssignments(self)).thenReturn(Collections.singletonList(BUCKET));
      Configurations config = new Configurations();
      config.set(AmoroManagementConf.HA_CLUSTER_NAME, CLUSTER);
      config.set(AmoroManagementConf.HA_USE_MASTER_SLAVE_MODE, true);
      config.set(AmoroManagementConf.HA_BUCKET_TABLE_SYNC_INTERVAL, Duration.ofHours(1));
      config.set(
          AmoroManagementConf.LIFECYCLE_LOCAL_MAINTENANCE_DRAIN_TIMEOUT,
          Duration.ofMillis(drainMs));
      // Both simulated JVMs are alive concurrently. Give each service its own catalog gauges.
      MetricManager manager = mock(MetricManager.class);
      metrics.register();
      when(manager.getGlobalRegistry()).thenReturn(registry);
      try (MockedStatic<MetricManager> isolated = mockStatic(MetricManager.class)) {
        isolated.when(MetricManager::getInstance).thenReturn(manager);
        service =
            new DefaultTableService(
                config,
                mock(CatalogManager.class),
                new DefaultTableRuntimeFactory(),
                ha,
                assignments);
      }
      service.initialize();
      runtime = (DefaultTableRuntime) service.getRuntime(tableId);
      assertNotNull(runtime);
      assertTrue(service.ownsCurrentShard(runtime));
      executor =
          new LocalMaintenanceExecutor(
              pools,
              metrics,
              new ActionLaneStore(),
              new VersionPinStore(),
              TableTransitions.localCheckpointTransitions(),
              service);
    }

    void migrate(boolean expectGraceful) throws Exception {
      when(assignments.getAllAssignments())
          .thenReturn(Collections.singletonMap(server("new"), Collections.singletonList(BUCKET)));
      when(ha.hasLeadership()).thenReturn(true);
      doAnswer(
              call -> {
                assertFalse(NestedSqlSession.hasActiveSession());
                leaseEntered.set(true);
                assertEquals(1L, epoch());
                assertEquals(expectGraceful, checkpoint().isLocalGracefulReleased());
                call.<Runnable>getArgument(0).run();
                return null;
              })
          .when(ha)
          .runIfLeaseOwned(any());
      // Drive one sync pass explicitly instead of waiting for the periodic scheduler.
      Method sync = DefaultTableService.class.getDeclaredMethod("syncBucketTables");
      sync.setAccessible(true);
      sync.invoke(service);
      assertTrue(leaseEntered.get());
      assertEquals(2L, epoch());
    }

    boolean recover(long now, boolean death, boolean bounded) {
      return executor.reconcileRecoveredLocalMaintenance(
          runtime, PID, 2L, now, WINDOW, death, bounded);
    }

    @Override
    public void close() {
      service.dispose();
      pools.close();
      metrics.close();
    }
  }

  private static AmsServerInfo server(String host) {
    AmsServerInfo info = new AmsServerInfo();
    info.setHost(host);
    info.setThriftBindPort(1261);
    return info;
  }

  private void seedWorker(String incarnation) {
    insertMaintenance(
        executing(ExecutionMode.LOCAL_AMS_MAINTENANCE)
            .withLocalExecution("old:1261", incarnation, EXPIRY - 1, EXPIRY, false),
        ProcessStatus.RUNNING,
        "",
        Collections.emptyMap(),
        Collections.emptyMap());
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void migrationAndShutdownWaitForFinallyBeforeTakingLease(boolean shutdown) throws Exception {
    long second = createTable("other").getId();
    ExecutorService threads = Executors.newFixedThreadPool(2);
    SlowDelete storage = new SlowDelete();
    CountDownLatch stopped = new CountDownLatch(1);
    try (Node old = new Node("old", 30_000L)) {
      String incarnation = old.service.localOwnerIncarnationId();
      seedWorker(incarnation);
      // Keep the cursor busy to exercise the graceful-release proof if normal settlement is lost.
      DefaultTableService.LocalWorker worker =
          fence.execute(
              tableId,
              1L,
              session ->
                  old.service.registerLocalWorker(
                      session,
                      tableId,
                      PID,
                      1L,
                      () -> {
                        assertFalse(NestedSqlSession.hasActiveSession());
                        stopped.countDown();
                      }));
      Future<?> io =
          threads.submit(
              () -> {
                try {
                  assertTrue(worker.canStart());
                  storage.delete();
                } finally {
                  worker.exited();
                }
                return null;
              });
      try {
        await(storage.entered);
        Future<?> drain =
            threads.submit(
                () -> {
                  if (shutdown) {
                    old.service.dispose();
                  } else {
                    old.migrate(true);
                  }
                  return null;
                });
        await(stopped);
        assertFalse(drain.isDone());
        assertFalse(old.leaseEntered.get());
        assertFalse(worker.canStart());
        assertEquals(1, storage.active.get());
        assertTrue(shards.hasPendingWorkers(Collections.singleton(BUCKET)));
        // Another table in the same bucket must also reject admission. This is independent of
        // duplicate-PID protection and of the existing worker's cancellation bit.
        LifecycleCheckpoint other =
            executing(ExecutionMode.LOCAL_AMS_MAINTENANCE)
                .withLocalExecution("old:1261", incarnation, 0L, 0L, false);
        db.write(
            TableRuntimeMapper.class,
            m -> m.saveState(second, TableTransitions.STATE_KEY, other.encode()));
        assertThrows(
            RuntimeStateConflictException.class,
            () ->
                fence.execute(
                    second,
                    1L,
                    session ->
                        old.service.registerLocalWorker(session, second, PID, 1L, () -> {})));
        fence.execute(
            tableId,
            1L,
            session -> {
              assertFalse(checkpoint().isLocalGracefulReleased());
              return null;
            });
        assertFalse(drain.isDone());
        storage.release.countDown();
        io.get(10, TimeUnit.SECONDS);
        drain.get(10, TimeUnit.SECONDS);
        assertTrue(checkpoint().isLocalGracefulReleased());
        assertNull(state(EpochShardCoordinator.LOCAL_WORKER_KEY));
        if (shutdown) {
          assertEquals(1L, epoch());
          transfer();
        }
      } finally {
        storage.release.countDown();
      }
    } finally {
      threads.shutdownNow();
      assertTrue(threads.awaitTermination(10, TimeUnit.SECONDS));
    }
    try (Node next = new Node("new", 0)) {
      assertTrue(next.recover(EXPIRY, false, false));
      assertSettled(ProcessStatus.FAILED);
      assertSuccessorRunsAlone(next, storage);
    }
  }

  /** A storage call can outlive the interrupt sent by the drain hook. */
  private static final class SlowDelete {
    final CountDownLatch entered = new CountDownLatch(1);
    final CountDownLatch interrupted = new CountDownLatch(1);
    final CountDownLatch release = new CountDownLatch(1);
    final AtomicInteger active = new AtomicInteger();
    final AtomicInteger peak = new AtomicInteger();
    final AtomicInteger calls = new AtomicInteger();

    Map<String, String> delete() throws InterruptedException {
      assertFalse(NestedSqlSession.hasActiveSession());
      calls.incrementAndGet();
      peak.accumulateAndGet(active.incrementAndGet(), Math::max);
      entered.countDown();
      try {
        try {
          await(release);
        } catch (InterruptedException ignored) {
          interrupted.countDown();
          await(release);
        }
        return Collections.emptyMap();
      } finally {
        active.decrementAndGet();
      }
    }
  }

  private void assertSuccessorRunsAlone(Node next, SlowDelete storage) throws Exception {
    assertEquals(
        LocalMaintenanceExecutor.Outcome.SUCCEEDED,
        submitDelete(next, PID + 1, storage).get(10, TimeUnit.SECONDS));
    assertEquals(ProcessStatus.SUCCESS, db.process(PID + 1).getStatus());
    assertEquals(2, storage.calls.get());
    assertEquals(1, storage.peak.get());
    assertEquals(0, storage.active.get());
  }

  private CompletableFuture<LocalMaintenanceExecutor.Outcome> submitDelete(
      Node node, long pid, SlowDelete storage) {
    long epoch = epoch();
    ActionLaneStore lanes = new ActionLaneStore();
    ActionArbiter arbiter = new ActionArbiter();
    CompletableFuture<LocalMaintenanceExecutor.Outcome> result = new CompletableFuture<>();
    TableActionPlan plan =
        TableActionPlan.localMaintenance(
            CLEAN,
            TableVersionStamp.empty(),
            pid,
            LocalMaintenanceSpec.custom(ctx -> storage.delete(), CleanupTimestampField.NONE));
    try (LocalMaintenanceExecutor.Reservation reservation = node.executor.tryReserve()) {
      assertNotNull(reservation);
      return fence.execute(
          tableId,
          epoch,
          session -> {
            if (arbiter.rejectionReason(
                    CLEAN,
                    lanes.loadOrGetActiveLanes(tableId),
                    Collections.emptyList(),
                    Collections.emptyList(),
                    EXPIRY)
                == ActionArbiter.RejectionReason.ACTIVE_CONFLICT) {
              return null;
            }
            TableRuntimeState saved = state(TableTransitions.STATE_KEY);
            LifecycleCheckpoint planning =
                TableTransitions.recoveredCursor(
                    saved == null
                        ? LifecycleCheckpoint.initial(envelope(epoch))
                        : LifecycleCheckpoint.decode(saved),
                    ControlPhase.PLANNING,
                    pid,
                    CLEAN,
                    TableVersionStamp.empty(),
                    null);
            db.write(
                TableRuntimeMapper.class,
                m -> OptimizingRecoveryCoordinator.updateCheckpoint(m, tableId, saved, planning));
            ActionLaneEntry lane = ActionArbiter.planningLaneEntry(pid, CLEAN, LOCAL);
            lanes.registerLane(tableId, lane, epoch);
            reservation.admit(
                session,
                node.runtime,
                epoch,
                arbiter.publishOwnedPlan(pid, plan, LOCAL, Collections.singletonList(lane)),
                plan,
                (outcome, failure) -> result.complete(outcome));
            return result;
          });
    }
  }

  @ParameterizedTest
  @EnumSource(
      value = OwnerLiveness.class,
      names = {"ALIVE", "EXPIRED"})
  void lateExitAfter31SecondsAndUnboundedDeleteNeverOverlap(OwnerLiveness liveness)
      throws Exception {
    SlowDelete storage = new SlowDelete();
    try (Node old = new Node("old", 0)) {
      CompletableFuture<LocalMaintenanceExecutor.Outcome> exit = submitDelete(old, PID, storage);
      try {
        await(storage.entered);
        long started = checkpoint().getLocalStartedAtMs();
        assertTrue(started > 0);
        old.migrate(false);
        await(storage.interrupted);
        try (Node next = new Node("new", 0)) {
          next.liveness.set(liveness);
          // Zero real drain budget. Advance the takeover clock without waiting 31 wall seconds.
          long now = started + 31_000L;
          for (long checkAt : new long[] {started + WINDOW, now}) {
            assertFalse(next.recover(checkAt, false, false));
            assertHeld(ControlPhase.DRAINING);
            assertEquals(1L, gauge(next.registry, "ams_lifecycle_local_handoff_wait_tables"));
            assertNull(state(EpochShardCoordinator.LOCAL_EXIT_KEY));
            assertNull(submitDelete(next, PID + 1, storage));
            assertEquals(1, storage.active.get());
            assertEquals(1, storage.calls.get());
          }
          assertEquals(2, next.probes.get());
          String incarnation = old.service.localOwnerIncarnationId();
          assertFalse(
              shards.recordLocalExit(
                  new LocalExitReceipt(
                      tableId,
                      PID,
                      1L,
                      old.service.localOwnerNodeKey(),
                      incarnation + "-other",
                      now)));
          assertFalse(exit.isDone());
          storage.release.countDown();
          assertEquals(LocalMaintenanceExecutor.Outcome.EPOCH_LOST, exit.get(10, TimeUnit.SECONDS));
          assertEquals(ProcessStatus.RUNNING, db.process(PID).getStatus());
          assertHeld(ControlPhase.DRAINING);
          TableRuntimeState receipt = state(EpochShardCoordinator.LOCAL_EXIT_KEY);
          assertEquals(0L, receipt.getStateVersion());
          LocalExitReceipt proof = LocalExitReceipt.decode(receipt.getStateValue());
          assertEquals(tableId, proof.tableId);
          assertEquals(PID, proof.processId);
          assertEquals(1L, proof.oldEpoch);
          assertEquals(incarnation, proof.ownerIncarnationId);
          assertTrue(proof.exitedAtMillis > 0);
          assertFalse(shards.recordLocalExit(proof));
          assertFalse(
              shards.consumeLocalExit(
                  tableId,
                  PID + 1,
                  2L,
                  (s, cp) -> {
                    throw new AssertionError("Wrong process consumed the receipt");
                  }));
          assertEquals(
              receipt.getStateValue(), state(EpochShardCoordinator.LOCAL_EXIT_KEY).getStateValue());
          assertTrue(next.recover(now, false, false));
          assertEquals(2, next.probes.get());
          assertSettled(ProcessStatus.FAILED);
          assertNull(state(EpochShardCoordinator.LOCAL_EXIT_KEY));
          assertNull(state(EpochShardCoordinator.LOCAL_WORKER_KEY));
          assertEquals(0, gauge(next.registry, "ams_lifecycle_local_handoff_wait_tables"));
          assertSuccessorRunsAlone(next, storage);
        }
      } finally {
        storage.release.countDown();
      }
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void onlyIndependentDeathOrAllThreeExpiryConditionsReleaseAStartedWorker(boolean death)
      throws Exception {
    seedWorker("crashed-jvm");
    transfer();
    try (Node next = new Node("new", 0)) {
      long boundary = EXPIRY + WINDOW;
      for (OwnerLiveness live : Arrays.asList(OwnerLiveness.ALIVE, OwnerLiveness.UNKNOWN)) {
        next.liveness.set(live);
        assertFalse(next.recover(boundary, false, true));
        assertHeld(ControlPhase.DRAINING);
      }
      next.liveness.set(OwnerLiveness.EXPIRED);
      assertFalse(next.recover(boundary - 1, false, true));
      assertFalse(next.recover(boundary, false, false));
      assertHeld(ControlPhase.DRAINING);
      assertEquals(1L, gauge(next.registry, "ams_lifecycle_local_handoff_wait_tables"));
      if (death) {
        next.liveness.set(OwnerLiveness.ALIVE);
        assertTrue(next.recover(boundary, true, false));
      } else {
        assertTrue(next.recover(boundary, false, true));
      }
      assertSettled(ProcessStatus.FAILED);
      assertEquals(0L, gauge(next.registry, "ams_lifecycle_local_handoff_wait_tables"));
    }
  }

  @Test
  void everyOldEpochWriteIsRejectedAndLeavesDurableStateUntouched() {
    seedWorker("old-jvm");
    DefaultTableRuntime old = runtime();
    DefaultTableRuntimeStore store = (DefaultTableRuntimeStore) old.store();
    DefaultTableProcessStore process =
        new DefaultTableProcessStore(old, db.process(PID), Action.valueOf(CLEAN.getActionName()));
    ExternalTableMetadataSyncerImpl syncer = new ExternalTableMetadataSyncerImpl();
    ExternalTableMetadataSnapshot snapshot =
        ExternalTableMetadataSnapshot.builder(id)
            .tableLocation("lake/table")
            .snapshotId("stale")
            .build();
    PaimonTableCreationTime stale = new PaimonTableCreationTime();
    stale.setCreateTime(123L);
    transfer();
    for (int i = 0; i < 3; i++) {
      assertThrows(
          RuntimeStateConflictException.class,
          () ->
              fence.execute(
                  tableId,
                  1L,
                  session -> {
                    process.begin().updateTableProcessStatus(ProcessStatus.SUCCESS).commit();
                    return null;
                  }));
      assertThrows(
          RuntimeStateConflictException.class,
          () ->
              store
                  .begin()
                  .updateState(
                      TableCleanupState.KEY,
                      previous -> new TableCleanupState().setLastOrphanFilesCleanTime(WATERMARK))
                  .commit());
      assertThrows(
          RuntimeStateConflictException.class,
          () -> store.begin().updateState(PaimonTableCreationTime.KEY, previous -> stale).commit());
      assertThrows(
          RuntimeStateConflictException.class, () -> syncer.syncFenced(tableId, 1L, snapshot));
      assertThrows(
          RuntimeStateConflictException.class,
          () -> store.begin().updateGroup(group -> "stale").commit());
    }
    assertEquals(ProcessStatus.RUNNING, db.process(PID).getStatus());
    assertEquals(
        "group", db.read(TableRuntimeMapper.class, m -> m.selectRuntime(tableId)).getGroupName());
    assertNull(db.read(TableMetaMapper.class, m -> m.selectTableMetaById(tableId)));
    assertEquals(0L, runtime().getState(TableCleanupState.KEY).getLastOrphanFilesCleanTime());
    assertEquals(0L, runtime().getState(PaimonTableCreationTime.KEY).getCreateTime());
  }

  // Q1. Each restart builds a new tracker, controller, runtime and set of persistence caches.
  private final ExecuteEngine engine = mock(ExecuteEngine.class);
  private final AtomicLong millis = new AtomicLong(EXPIRY);
  private static final long RETRY_MS = 500L;

  private String key(int attempt) {
    return ProcessRecoveryEvidence.intentKey(tableId, PID, attempt);
  }

  private ExternalAsyncJobSpec spec() {
    Map<String, String> parameters = new HashMap<>();
    parameters.put("hql", "CALL clean_orphans()");
    parameters.put("older_than", "1234");
    parameters.put(LEGACY_TRIGGER, "1235");
    return ExternalAsyncJobSpec.of(
        CLEAN.getActionName(),
        ENGINE,
        parameters,
        0,
        CleanupTimestampField.LAST_ORPHAN_FILES_CLEAN_TIME,
        WATERMARK);
  }

  private void seedRemote(String phase, boolean cancel) {
    boolean canceling = CANCELING.equals(phase);
    boolean tracking = TRACKING.equals(phase) || canceling;
    insertMaintenance(
        executing(ExecutionMode.EXTERNAL_ASYNC_ENGINE)
            .withRemoteSubmission(key(0), phase, 0L)
            .withCancelRequested(cancel),
        canceling
            ? ProcessStatus.CANCELING
            : tracking ? ProcessStatus.RUNNING : ProcessStatus.PENDING,
        tracking ? "qid" : null,
        AsyncExternalActionTracker.frozenParameters(spec()),
        Collections.singletonMap(LEGACY_TRIGGER, "999"));
  }

  /** Use the scheduler's test constructor to advance exactly one RPC per timer firing. */
  private final class ManualTimer extends ScheduledThreadPoolExecutor {
    final AtomicReference<Runnable> pending = new AtomicReference<>();

    ManualTimer() {
      super(1);
    }

    BoundedAsyncStagePools pools() throws Exception {
      Constructor<BoundedAsyncStagePools> constructor =
          BoundedAsyncStagePools.class.getDeclaredConstructor(
              int.class,
              int.class,
              int.class,
              int.class,
              int.class,
              ScheduledThreadPoolExecutor.class);
      constructor.setAccessible(true);
      return constructor.newInstance(1, 1, 1, 4, 1, this);
    }

    @Override
    public ScheduledFuture<?> schedule(Runnable dispatch, long delay, TimeUnit unit) {
      pending.set(
          () -> {
            millis.addAndGet(unit.toMillis(delay));
            dispatch.run();
          });
      return mock(ScheduledFuture.class);
    }

    void fire() {
      Runnable dispatch = pending.getAndSet(null);
      assertNotNull(dispatch, "No external poll scheduled");
      dispatch.run();
    }
  }

  private final class Remote implements AutoCloseable {
    final ManualTimer timer = new ManualTimer();
    final BoundedAsyncStagePools pools;
    final MetricRegistry registry = new MetricRegistry();
    final LifecycleMetrics metrics = new LifecycleMetrics(registry);
    final AsyncExternalActionTracker tracker;
    final FormatLifecyclePlugin plugin = mock(FormatLifecyclePlugin.class);
    final DefaultTableRuntime runtime = runtime();
    final TableLifecycleController controller;
    final AtomicBoolean failRelease = new AtomicBoolean();
    final Semaphore wakeups = new Semaphore(0);

    Remote(int maxRetries) throws Exception {
      this(maxRetries, PID);
    }

    Remote(int maxRetries, long nextPid) throws Exception {
      metrics.register();
      pools = timer.pools();
      tracker =
          new AsyncExternalActionTracker(
              pools,
              20L,
              3000L,
              () -> TimeUnit.MILLISECONDS.toNanos(millis.get()),
              new long[] {5, 10, 15},
              millis::get,
              metrics);
      Configurations config = new Configurations();
      config.set(AmoroManagementConf.LIFECYCLE_REMOTE_MAINTENANCE_MAX_RETRY_COUNT, maxRetries);
      config.set(
          AmoroManagementConf.LIFECYCLE_REMOTE_MAINTENANCE_RETRY_DELAY,
          Duration.ofMillis(RETRY_MS));
      when(plugin.supportedActionClasses(TableFormat.ICEBERG))
          .thenReturn(Collections.singleton(CLEAN.getActionClass()));
      when(plugin.isActionEnabled(any(), any())).thenReturn(true);
      when(plugin.conflictPolicy(TableFormat.ICEBERG)).thenCallRealMethod();
      ActionLaneStore lanes =
          new ActionLaneStore() {
            @Override
            public void removeLane(long id, long pid, Long expectedEpoch) {
              super.removeLane(id, pid, expectedEpoch);
              if (failRelease.get()) {
                // Fail after both SQL writes, before the shared fence commits.
                assertTrue(FencedTableTransaction.hasRuntimeLock());
                assertEquals(ProcessStatus.SUCCESS, db.process(pid).getStatus());
                assertEquals(WATERMARK, persistedWatermark());
                failRelease.set(false);
                throw new IllegalStateException("Injected rollback during terminal lane release");
              }
            }
          };
      TableTransitions transitions =
          new TableTransitions(
                  new VersionPinStore(),
                  lanes,
                  new CommitReceiptStore(),
                  new ReadyProcessRing(),
                  tracker,
                  pools,
                  name -> engine,
                  () -> nextPid,
                  TimeUnit.SECONDS.toNanos(45))
              .enableUnifiedMaintenance(null, metrics, config);
      long currentEpoch = epoch();
      controller =
          new TableLifecycleController(
              envelope(currentEpoch),
              runtime,
              plugin,
              runtime::loadTable,
              () -> currentEpoch,
              () -> true,
              ignored -> wakeups.release(),
              transitions);
    }

    void reconcileOnce() throws Exception {
      assertTrue(controller.reconcile().isRight());
      assertTrue(wakeups.tryAcquire(10, TimeUnit.SECONDS));
      assertTrue(controller.reconcile().isRight());
    }

    void recover() {
      assertEquals(0L, controller.recoverAtStartup());
      assertTrue(tracker.isTracked(tableId, PID));
    }

    void step() throws Exception {
      timer.fire();
      pools.asyncExternalPollerExecutor().submit(() -> {}).get(10, TimeUnit.SECONDS);
    }

    void preparedRetry(boolean archived) {
      assertHeld(ControlPhase.EXECUTING);
      assertEquals(PREPARED, checkpoint().getRemoteSubmitState());
      assertEquals(key(1), checkpoint().getSubmitIntentKey());
      assertEquals(millis.get() + RETRY_MS, checkpoint().getNextRetryAtMs());
      TableProcessMeta row = db.process(PID);
      assertEquals(ProcessStatus.PENDING, row.getStatus());
      assertEquals(1, row.getRetryNumber());
      assertNull(row.getExternalProcessIdentifier());
      assertEquals(AsyncExternalActionTracker.frozenParameters(spec()), row.getProcessParameters());
      if (archived) {
        assertEquals("[\"qid\"]", row.getSummary().get("qids"));
      } else {
        assertFalse(row.getSummary().containsKey("qids"));
        verify(engine, never()).buildRetrySummary(any(), any());
      }
      assertEquals(0L, gauge(registry, "ams_lifecycle_remote_unknown_processes"));
    }

    void unknown() {
      assertHeld(ControlPhase.EXECUTING);
      assertEquals(UNKNOWN_SUBMIT_HOLD, checkpoint().getRemoteSubmitState());
      assertEquals(1L, gauge(registry, "ams_lifecycle_remote_unknown_processes"));
      assertTrue(tracker.isTracked(tableId, PID));
      assertThrows(RejectedExecutionException.class, pools::reserveTimerSlot);
    }

    void terminal(ProcessStatus status) {
      assertSettled(status);
      assertEquals(0, tracker.trackedCount());
      assertEquals(0L, gauge(registry, "ams_lifecycle_remote_unknown_processes"));
      pools.reserveTimerSlot().close();
    }

    @Override
    public void close() {
      tracker.close();
      pools.close();
      assertEquals(0L, gauge(registry, "ams_lifecycle_remote_unknown_processes"));
      metrics.close();
    }
  }

  private long persistedWatermark() {
    TableRuntimeState saved = state(TableCleanupState.KEY.getKey());
    return saved == null
        ? 0L
        : TableCleanupState.KEY.deserialize(saved.getStateValue()).getLastOrphanFilesCleanTime();
  }

  @Test
  void timerSaturationRejectsPlanningBeforeAnyProcessOrLaneExists() throws Exception {
    try (Remote owner = new Remote(1);
        BoundedAsyncStagePools.TimerSlot occupied = owner.pools.reserveTimerSlot()) {
      when(owner.plugin.evaluateAll(any()))
          .thenReturn(
              Collections.singletonList(
                  TableActionEvaluation.necessaryWithRequirement(
                      CLEAN,
                      TableVersionStamp.singleDomain(41L, 100L),
                      TableVersionStamp.empty(),
                      REMOTE)));
      assertEquals(0L, owner.controller.recoverAtStartup());
      owner.reconcileOnce();
      owner.reconcileOnce();
      assertEquals(1L, owner.pools.timerRejectionCount());
      assertTrue(new ActionLaneStore().loadOrGetActiveLanes(tableId).isEmpty());
      assertNull(db.process(PID));
      verify(owner.plugin, never()).plan(any());
      verify(engine, never()).submitTableProcess(any(), any());
      assertEquals(0L, gauge(owner.registry, "ams_lifecycle_remote_unknown_processes"));
    }
  }

  @Test
  void saturatedPollerBacksOffWithoutEnteringDispatching() throws Exception {
    seedRemote(PREPARED, false);
    when(engine.submitTableProcess(any(), eq(key(0)))).thenReturn("qid");
    try (Remote owner = new Remote(1)) {
      CountDownLatch started = new CountDownLatch(1);
      CountDownLatch release = new CountDownLatch(1);
      ExecutorService poller = owner.pools.asyncExternalPollerExecutor();
      Future<?> blocked =
          poller.submit(
              () -> {
                started.countDown();
                await(release);
                return null;
              });
      CountDownLatch queued = new CountDownLatch(4);
      try {
        await(started);
        for (int i = 0; i < 4; i++) {
          poller.execute(queued::countDown);
        }
        owner.recover();
        owner.timer.fire();
        assertEquals(1, owner.pools.externalPollerRejectionCount());
        assertEquals(PREPARED, checkpoint().getRemoteSubmitState());
        assertEquals(0, db.process(PID).getRetryNumber());
        assertEquals(0, owner.metrics.getRemoteUnknownProcesses());
        verify(engine, never()).submitTableProcess(any(), any());
      } finally {
        release.countDown();
      }
      blocked.get(10, TimeUnit.SECONDS);
      await(queued);
      owner.step();
      assertEquals(TRACKING, checkpoint().getRemoteSubmitState());
      verify(engine).submitTableProcess(any(), eq(key(0)));
    }
  }

  @Test
  void rejectedBeforeDispatchReturnsToPreparedWithoutInventingAQid() throws Exception {
    seedRemote(PREPARED, false);
    when(engine.submitTableProcess(any(), eq(key(0))))
        .thenThrow(new RemoteSubmitRejectedBeforeDispatchException("No request sent"));
    try (Remote owner = new Remote(1)) {
      owner.recover();
      owner.step();
      owner.preparedRetry(false);
      verify(engine, never()).probeSubmitIntent(any());
      verify(engine, never()).submitTableProcess(any(), eq(key(1)));
    }
  }

  @ParameterizedTest
  @ValueSource(ints = {0, 1})
  void initialAndLastPreparedAttemptsDispatchButCannotExceedBudget(int max) throws Exception {
    seedRemote(PREPARED, false);
    HttpRemoteSparkStandAloneSubmit spark = new HttpRemoteSparkStandAloneSubmit();
    when(engine.buildRetrySummary(any(), any()))
        .thenAnswer(call -> spark.buildRetrySummary(call.getArgument(0), call.getArgument(1)));
    when(engine.submitTableProcess(any(), any()))
        .thenAnswer(
            call -> {
              assertFalse(NestedSqlSession.hasActiveSession());
              assertEquals(DISPATCHING, checkpoint().getRemoteSubmitState());
              assertEquals(checkpoint().getSubmitIntentKey(), call.getArgument(1, String.class));
              assertEquals("dispatching", db.process(PID).getProcessStage());
              assertEquals(
                  AsyncExternalActionTracker.frozenParameters(spec()),
                  call.<TableProcess>getArgument(0).getProcessParameters());
              return db.process(PID).getRetryNumber() == 0 ? "qid" : "last";
            });
    when(engine.getStatusInfo(any())).thenReturn(ProcessStatusInfo.of(ProcessStatus.FAILED));
    try (Remote owner = new Remote(max)) {
      owner.recover();
      for (int attempt = 0; attempt <= max; attempt++) {
        assertTrue(
            AsyncExternalActionTracker.canDispatchPreparedAttempt(
                false, true, false, attempt, max));
        assertEquals(
            attempt < max,
            AsyncExternalActionTracker.canCreateNextAttempt(false, true, false, attempt, max));
        long due = checkpoint().getNextRetryAtMs();
        owner.step();
        assertTrue(millis.get() >= due);
        verify(engine).submitTableProcess(any(), eq(key(attempt)));
        assertEquals(TRACKING, checkpoint().getRemoteSubmitState());
        assertEquals(ProcessStatus.SUBMITTED, db.process(PID).getStatus());
        owner.step();
        if (attempt < max) {
          owner.preparedRetry(true);
          verify(engine, never()).submitTableProcess(any(), eq(key(1)));
        }
      }
      owner.terminal(ProcessStatus.FAILED);
      assertEquals(max, db.process(PID).getRetryNumber());
      verify(engine, times(max + 1)).submitTableProcess(any(), any());
      verify(engine, times(max)).buildRetrySummary(eq("qid"), any());
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void lookupAfterDispatchCrashAttachesOrRetriesOnlyOnDefinitiveAbsence(boolean found)
      throws Exception {
    seedRemote(DISPATCHING, false);
    when(engine.submitRecoveryCapability()).thenReturn(SubmitRecoveryCapability.LOOKUP);
    when(engine.probeSubmitIntent(key(0)))
        .thenReturn(
            found ? SubmitProbeResult.found("qid") : SubmitProbeResult.definitelyNotSubmitted());
    when(engine.submitTableProcess(any(), eq(key(1)))).thenReturn("qid");
    when(engine.getStatusInfo("qid")).thenReturn(ProcessStatusInfo.of(ProcessStatus.SUCCESS));
    try (Remote owner = new Remote(1)) {
      owner.recover();
      owner.step();
      verify(engine).probeSubmitIntent(key(0));
      verify(engine, never()).submitTableProcess(any(), any());
      if (!found) {
        owner.preparedRetry(false);
        owner.step();
        verify(engine).submitTableProcess(any(), eq(key(1)));
      }
      assertEquals("qid", db.process(PID).getExternalProcessIdentifier());
      assertEquals(TRACKING, checkpoint().getRemoteSubmitState());
      owner.step();
      owner.terminal(ProcessStatus.SUCCESS);
      verify(engine).getStatusInfo("qid");
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void idempotentReplayReusesExactKeyUnlessCancellationWasDurable(boolean cancel) throws Exception {
    seedRemote(DISPATCHING, cancel);
    when(engine.submitRecoveryCapability()).thenReturn(SubmitRecoveryCapability.IDEMPOTENT_SUBMIT);
    when(engine.submitTableProcess(any(), eq(key(0)))).thenReturn("qid");
    when(engine.getStatusInfo("qid")).thenReturn(ProcessStatusInfo.of(ProcessStatus.SUCCESS));
    try (Remote owner = new Remote(0)) {
      owner.recover();
      owner.step();
      if (cancel) {
        owner.step();
        owner.unknown();
        assertTrue(checkpoint().isCancelRequested());
        verify(engine, never()).submitTableProcess(any(), any());
      } else {
        assertEquals(key(0), checkpoint().getSubmitIntentKey());
        assertEquals(0, db.process(PID).getRetryNumber());
        owner.step();
        owner.terminal(ProcessStatus.SUCCESS);
        verify(engine).submitTableProcess(any(), eq(key(0)));
      }
      verify(engine, never()).probeSubmitIntent(any());
    }
  }

  @Test
  void canceledHoldStillProbesAfterRecoveryAndRepeatedPatrols() throws Exception {
    seedRemote(UNKNOWN_SUBMIT_HOLD, true);
    when(engine.submitRecoveryCapability()).thenReturn(SubmitRecoveryCapability.LOOKUP);
    when(engine.probeSubmitIntent(key(0)))
        .thenReturn(SubmitProbeResult.unknown(), SubmitProbeResult.found("qid"));
    when(engine.tryCancelTableProcess(any(), eq("qid"))).thenReturn(ProcessStatus.KILLED);
    try (Remote owner = new Remote(1)) {
      owner.recover();
      owner.reconcileOnce();
      owner.step();
      owner.unknown();
      assertTrue(checkpoint().isCancelRequested());
      owner.reconcileOnce();
      owner.step();
      owner.terminal(ProcessStatus.KILLED);
      assertEquals("qid", db.process(PID).getExternalProcessIdentifier());
      verify(engine, times(2)).probeSubmitIntent(key(0));
      verify(engine).tryCancelTableProcess(any(), eq("qid"));
      verify(engine, never()).submitTableProcess(any(), any());
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void delayedDispatchCancelPreservesLookupUntilFoundOrExplicitHoldCancel(boolean cancelAgain)
      throws Exception {
    seedRemote(DISPATCHING, false);
    new VersionPinStore()
        .addPin(tableId, VersionPin.of(PID, CLEAN.getActionClass(), 41L, 100L, 1L), 1L);
    CountDownLatch probed = new CountDownLatch(1);
    AtomicBoolean visible = new AtomicBoolean();
    when(engine.submitRecoveryCapability()).thenReturn(SubmitRecoveryCapability.LOOKUP);
    when(engine.probeSubmitIntent(key(0)))
        .thenAnswer(
            call -> {
              assertFalse(FencedTableTransaction.hasRuntimeLock());
              probed.countDown();
              return visible.get() ? SubmitProbeResult.found("qid") : SubmitProbeResult.unknown();
            });
    when(engine.tryCancelTableProcess(any(), eq("qid")))
        .thenAnswer(
            call -> {
              assertFalse(FencedTableTransaction.hasRuntimeLock());
              return ProcessStatus.KILLED;
            });
    try (OptimizingControlPlaneRuntime controlPlane =
        new OptimizingControlPlaneRuntime(
            new Configurations(),
            Collections.emptyMap(),
            ignored -> true,
            new TaskTimeoutReaper(60_000L, 60_000L))) {
      controlPlane.bindEngines(ignored -> engine);
      // The first notification can reach a new owner after it has already adopted the hold.
      AtomicReference<Runnable> notification = new AtomicReference<>();
      UnifiedProcessCancelService.builder()
          .remoteProcessCanceller(
              (id, pid, reason) ->
                  notification.set(() -> controlPlane.cancelExternalProcess(id, pid, reason)))
          .build()
          .cancel(tableId, PID);
      assertTrue(checkpoint().isCancelRequested());
      assertEquals(DISPATCHING, checkpoint().getRemoteSubmitState());
      assertHeld(ControlPhase.EXECUTING);
      assertEquals(1, new VersionPinStore().loadOrGetActivePins(tableId).size());
      controlPlane.attachAndRecover(runtime(), null);
      await(probed);
      // Synchronize with the first probe without changing the persisted attempt.
      assertEquals(
          ExternalStatusReportResult.ACCEPTED_TRACKING,
          controlPlane.reportExternalProcessStatus(
              tableId, PID, key(0), null, ProcessStatusInfo.of(ProcessStatus.UNKNOWN)));
      visible.set(!cancelAgain);
      notification.get().run();
      if (cancelAgain) {
        controlPlane.cancelService().cancel(tableId, PID);
        assertSettled(ProcessStatus.CANCELED);
        verify(engine, never()).tryCancelTableProcess(any(), any());
      } else {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (controlPlane.externalTracker().isTracked(tableId, PID)
            && System.nanoTime() < deadline) {
          TimeUnit.MILLISECONDS.sleep(10L);
        }
        assertSettled(ProcessStatus.KILLED);
        assertEquals("qid", db.process(PID).getExternalProcessIdentifier());
        verify(engine).tryCancelTableProcess(any(), eq("qid"));
      }
      assertFalse(controlPlane.externalTracker().isTracked(tableId, PID));
      assertEquals(0, controlPlane.lifecycleMetrics().getRemoteUnknownProcesses());
      verify(engine, never()).submitTableProcess(any(), any());
    }
  }

  @Test
  void duplicateCancelingReportLeavesBothRowVersionsUnchanged() throws Exception {
    seedRemote(TRACKING, false);
    try (Remote owner = new Remote(1)) {
      owner.recover();
      ProcessStatusInfo canceling =
          ProcessStatusInfo.of(ProcessStatus.CANCELING, "stopping", "job/url");
      assertEquals(
          ExternalStatusReportResult.ACCEPTED_TRACKING,
          owner.tracker.reportExternalStatus(tableId, PID, key(0), "qid", canceling));
      assertEquals(ProcessStatus.CANCELING, db.process(PID).getStatus());
      assertTrue(checkpoint().isCancelRequested());
      long processVersion = db.process(PID).getStateVersion();
      long checkpointVersion = state(TableTransitions.STATE_KEY).getStateVersion();
      assertEquals(
          ExternalStatusReportResult.ACCEPTED_TRACKING,
          owner.tracker.reportExternalStatus(tableId, PID, null, "qid", canceling));
      assertEquals(processVersion, db.process(PID).getStateVersion());
      assertEquals(checkpointVersion, state(TableTransitions.STATE_KEY).getStateVersion());
      assertHeld(ControlPhase.EXECUTING);
    }
  }

  @Test
  void retriedReportAfterRollbackPublishesIdAndWatermarkTogether() throws Exception {
    seedRemote(DISPATCHING, false);
    when(engine.submitRecoveryCapability()).thenReturn(SubmitRecoveryCapability.NONE);
    try (Remote owner = new Remote(1)) {
      owner.recover();
      owner.step();
      owner.unknown();
      ProcessStatusInfo success = ProcessStatusInfo.of(ProcessStatus.SUCCESS, "done", "job/url");
      owner.failRelease.set(true);
      assertThrows(
          IllegalStateException.class,
          () -> owner.tracker.reportExternalStatus(tableId, PID, key(0), "job", success));
      owner.unknown();
      assertNull(db.process(PID).getExternalProcessIdentifier());
      assertEquals(0L, persistedWatermark());
      assertEquals(0L, owner.runtime.getState(TableCleanupState.KEY).getLastOrphanFilesCleanTime());
      assertEquals(
          ExternalStatusReportResult.ACCEPTED_TERMINAL,
          owner.tracker.reportExternalStatus(tableId, PID, key(0), "job", success));
      owner.terminal(ProcessStatus.SUCCESS);
      assertEquals("job", db.process(PID).getExternalProcessIdentifier());
      assertEquals(WATERMARK, persistedWatermark());
    }
  }

  @Test
  void fencedReportObservesConcurrentCancelEvenAfterCursorRelease() throws Exception {
    seedRemote(DISPATCHING, false);
    when(engine.submitRecoveryCapability()).thenReturn(SubmitRecoveryCapability.NONE);
    try (Remote owner = new Remote(1)) {
      owner.recover();
      owner.step();
      owner.unknown();
      // Simulate lost after-commit notification. Only the locked row reveals the cancellation.
      UnifiedProcessCancelService.builder().build().cancel(tableId, PID);
      assertTrue(owner.tracker.isTracked(tableId, PID));
      assertEquals(
          ExternalStatusReportResult.IGNORED_ALREADY_TERMINAL,
          owner.tracker.reportExternalStatus(
              tableId, PID, key(0), "job", ProcessStatusInfo.of(ProcessStatus.SUCCESS)));
      owner.terminal(ProcessStatus.CANCELED);
      assertEquals(0L, persistedWatermark());
    }
  }

  @Test
  void expiredRemoteHoldLetsTheNextEvaluationAdmitCompaction() throws Exception {
    seedRemote(PREPARED, false);
    long rewritePid = PID + 1;
    ActionDescriptor rewrite =
        ActionDescriptor.builder(TableActionClass.REWRITE_DATA, "MAJOR", ActionUrgency.REWRITE)
            .build();
    TableVersionStamp version = TableVersionStamp.singleDomain(41L, 100L);
    when(engine.submitRecoveryCapability()).thenReturn(SubmitRecoveryCapability.NONE);
    when(engine.submitTableProcess(any(), eq(key(0))))
        .thenAnswer(
            call -> {
              assertFalse(FencedTableTransaction.hasRuntimeLock());
              throw new IllegalStateException("remote submission timed out");
            });
    try (Remote owner = new Remote(3, rewritePid)) {
      when(owner.plugin.supportedActionClasses(TableFormat.ICEBERG))
          .thenReturn(EnumSet.of(CLEAN.getActionClass(), TableActionClass.REWRITE_DATA));
      when(owner.plugin.evaluateAll(any()))
          .thenReturn(
              Collections.singletonList(
                  TableActionEvaluation.necessary(rewrite, version, version)));
      owner.recover();
      owner.step();
      owner.unknown();
      long started = checkpoint().getUnknownHoldSinceMs();
      assertEquals(millis.get(), started);
      owner.reconcileOnce();
      owner.unknown();
      verify(owner.plugin, never()).evaluateAll(any());

      millis.set(started + TimeUnit.MINUTES.toMillis(10));
      owner.step();
      owner.terminal(ProcessStatus.FAILED);
      assertEquals(0, db.process(PID).getRetryNumber());
      assertTrue(db.process(PID).getFailMessage().contains("remote submission timed out"));
      assertTrue(owner.wakeups.tryAcquire(10, TimeUnit.SECONDS));
      owner.reconcileOnce(); // reload the settled cursor
      owner.reconcileOnce(); // enter evaluation
      owner.reconcileOnce(); // arbitrate the next action
      assertEquals(ControlPhase.PLANNING, checkpoint().getPhase());
      assertEquals(rewritePid, checkpoint().getProcessId());
      assertEquals(TableActionClass.REWRITE_DATA, checkpoint().getAction().getActionClass());
      List<ActionLaneEntry> lanes = new ActionLaneStore().loadOrGetActiveLanes(tableId);
      assertEquals(1, lanes.size());
      assertEquals(rewritePid, lanes.get(0).getProcessId());
      assertEquals(TableActionClass.REWRITE_DATA, lanes.get(0).getActionClass());
      verify(engine).submitTableProcess(any(), any());
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void runtimeReleasesUnboundHoldAndWakesMailboxOnReportOrCancel(boolean cancel) throws Exception {
    seedRemote(UNKNOWN_SUBMIT_HOLD, false);
    Configurations config = new Configurations();
    // A pre-fix row created at 1 ms would immediately expire under the default policy.
    config.set(
        AmoroManagementConf.LIFECYCLE_REMOTE_MAINTENANCE_UNKNOWN_HOLD_TIMEOUT, Duration.ZERO);
    CountDownLatch recovered = new CountDownLatch(1);
    DefaultTableRuntime runtime = runtime();
    when(engine.submitRecoveryCapability())
        .thenAnswer(
            call -> {
              assertFalse(FencedTableTransaction.hasRuntimeLock());
              recovered.countDown();
              return SubmitRecoveryCapability.NONE;
            });
    try (OptimizingControlPlaneRuntime controlPlane =
        new OptimizingControlPlaneRuntime(
            config,
            Collections.emptyMap(),
            ignored -> true,
            new TaskTimeoutReaper(60_000L, 60_000L))) {
      controlPlane.bindEngines(ignored -> engine);
      controlPlane.attachAndRecover(runtime, null);
      await(recovered);
      assertEquals(1, controlPlane.lifecycleMetrics().getRemoteUnknownProcesses());
      TableControlEnvelope active = registeredEnvelope(controlPlane);
      assertEquals(PID, active.getActiveProcessId());
      if (cancel) {
        controlPlane.cancelService().cancel(tableId, PID);
        assertSettled(ProcessStatus.CANCELED);
        assertEquals(0L, persistedWatermark());
      } else {
        ProcessStatusInfo success =
            ProcessStatusInfo.of(ProcessStatus.SUCCESS, "completed", "job/url");
        assertThrows(
            NullPointerException.class,
            () -> controlPlane.reportExternalProcessStatus(tableId + 1, PID, key(0), "job", null));
        assertEquals(
            ExternalStatusReportResult.REJECTED_STALE_OR_MISMATCH,
            controlPlane.reportExternalProcessStatus(tableId + 1, PID, key(0), "job", success));
        assertEquals(
            ExternalStatusReportResult.ACCEPTED_TERMINAL,
            controlPlane.reportExternalProcessStatus(tableId, PID, key(0), "job", success));
        assertSettled(ProcessStatus.SUCCESS);
        assertEquals("job", db.process(PID).getExternalProcessIdentifier());
        assertEquals("job/url", db.process(PID).getSummary().get("trackUri"));
        assertEquals(WATERMARK, persistedWatermark());
        assertEquals(
            WATERMARK, runtime.getState(TableCleanupState.KEY).getLastOrphanFilesCleanTime());
      }
      assertFalse(controlPlane.externalTracker().isTracked(tableId, PID));
      assertEquals(0, controlPlane.lifecycleMetrics().getRemoteUnknownProcesses());
      // Maintenance publishes to the mailbox envelope, leaving the optimizing projection alone.
      long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
      while (active.getActiveProcessId() != 0L && System.nanoTime() < deadline) {
        TimeUnit.MILLISECONDS.sleep(10L);
      }
      assertEquals(0L, active.getActiveProcessId());
      verify(engine, never()).tryCancelTableProcess(any(), any());
    }
  }

  private TableControlEnvelope registeredEnvelope(OptimizingControlPlaneRuntime controlPlane)
      throws ReflectiveOperationException {
    Field tables = OptimizingControlPlaneRuntime.class.getDeclaredField("tables");
    tables.setAccessible(true);
    Object registration = ((Map<?, ?>) tables.get(controlPlane)).get(tableId);
    Field envelope = registration.getClass().getDeclaredField("envelope");
    envelope.setAccessible(true);
    return (TableControlEnvelope) envelope.get(registration);
  }

  @Test
  void dispatchCrashWithoutEngineEvidenceRetainsSlotAndAlarmAcrossRestart() throws Exception {
    seedRemote(DISPATCHING, false);
    SubmitRecoveryCapability capability =
        new HttpRemoteSparkStandAloneSubmit().submitRecoveryCapability();
    assertEquals(SubmitRecoveryCapability.NONE, capability);
    when(engine.submitRecoveryCapability()).thenReturn(capability);
    for (int boot = 0; boot < 2; boot++) {
      try (Remote owner = new Remote(1)) {
        owner.recover();
        owner.step();
        owner.unknown();
        assertNull(db.process(PID).getExternalProcessIdentifier());
      }
    }
    verify(engine, never()).submitTableProcess(any(), any());
    verify(engine, never()).probeSubmitIntent(any());
  }

  @ParameterizedTest
  @EnumSource(
      value = ProcessStatus.class,
      names = {"KILLED", "CANCELED", "SUCCESS", "FAILED"})
  void cancelingSurvivesRestartAndUnknownUntilConfirmedTerminal(ProcessStatus terminal)
      throws Exception {
    seedRemote(TRACKING, true);
    when(engine.tryCancelTableProcess(any(), eq("qid"))).thenReturn(ProcessStatus.CANCELING);
    when(engine.getStatusInfo("qid"))
        .thenReturn(ProcessStatusInfo.of(ProcessStatus.UNKNOWN), ProcessStatusInfo.of(terminal));
    try (Remote old = new Remote(1)) {
      old.recover();
      old.step();
      assertEquals(ProcessStatus.CANCELING, db.process(PID).getStatus());
      assertEquals(CANCELING, checkpoint().getRemoteSubmitState());
      assertTrue(checkpoint().isCancelRequested());
    }
    try (Remote owner = new Remote(1)) {
      owner.recover();
      owner.step();
      assertHeld(ControlPhase.EXECUTING);
      assertEquals(CANCELING, checkpoint().getRemoteSubmitState());
      assertEquals(ProcessStatus.CANCELING, db.process(PID).getStatus());
      // The new owner reissues cancellation before polling for the terminal result.
      verify(engine, times(2)).tryCancelTableProcess(any(), eq("qid"));
      owner.step();
      assertHeld(ControlPhase.EXECUTING);
      owner.step();
      owner.terminal(terminal);
      assertEquals(0, db.process(PID).getRetryNumber());
      assertEquals(terminal == ProcessStatus.SUCCESS ? WATERMARK : 0L, persistedWatermark());
      verify(engine, times(2)).tryCancelTableProcess(any(), eq("qid"));
      verify(engine, times(2)).getStatusInfo("qid");
      verify(engine, never()).submitTableProcess(any(), any());
    }
  }

  @ParameterizedTest
  @CsvSource({
    "KILLED,KILL_REQUESTED",
    "CANCELED,CANCEL_REQUESTED",
    "SUCCESS,COMPLETE_SUCCESS",
    "FAILED,COMPLETE_FAILED"
  })
  void processStoreAcceptsTheActualTerminalAfterCanceling(
      ProcessStatus terminal, ProcessEvent event) {
    seedRemote(CANCELING, true);
    DefaultTableProcessStore store =
        new DefaultTableProcessStore(
            runtime(), db.process(PID), Action.valueOf(CLEAN.getActionName()));
    fence.execute(
        tableId,
        1L,
        session -> {
          assertTrue(
              store.tryTransitState(
                  terminal,
                  event,
                  "qid",
                  "confirmed",
                  store.getProcessParameters(),
                  store.getSummary()));
          return null;
        });
    assertEquals(terminal, db.process(PID).getStatus());
    assertEquals(
        terminal == ProcessStatus.FAILED ? "failed_terminal" : "finished",
        db.process(PID).getProcessStage());
    assertEquals(0, db.process(PID).getRetryNumber());
  }

  @Test
  void cancellationCommittedDuringFailedPollPreventsAnotherAttempt() throws Exception {
    seedRemote(TRACKING, false);
    when(engine.getStatusInfo("qid"))
        .thenAnswer(
            call -> {
              fence.execute(
                  tableId,
                  1L,
                  session -> {
                    TableRuntimeState saved = state(TableTransitions.STATE_KEY);
                    db.write(
                        TableRuntimeMapper.class,
                        mapper ->
                            OptimizingRecoveryCoordinator.updateCheckpoint(
                                mapper,
                                tableId,
                                saved,
                                LifecycleCheckpoint.decode(saved).withCancelRequested(true)));
                    return null;
                  });
              return ProcessStatusInfo.of(ProcessStatus.FAILED);
            });
    try (Remote owner = new Remote(1)) {
      owner.recover();
      owner.step();
      owner.terminal(ProcessStatus.FAILED);
      assertEquals(0, db.process(PID).getRetryNumber());
      verify(engine, never()).buildRetrySummary(any(), any());
      verify(engine, never()).submitTableProcess(any(), any());
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void disabledPluginRestartsAndCommitsFrozenOr009WatermarkAtomically(boolean legacy)
      throws Exception {
    if (legacy) {
      db.write(
          TableProcessMapper.class,
          mapper ->
              mapper.insertProcessWithActionClass(
                  tableId,
                  PID,
                  "qid",
                  ProcessStatus.RUNNING,
                  CLEAN.getActionName(),
                  "running",
                  ENGINE,
                  0,
                  1L,
                  Collections.emptyMap(),
                  Collections.singletonMap(LEGACY_TRIGGER, Long.toString(WATERMARK)),
                  null));
      new ActionLaneStore()
          .registerLane(tableId, ActionArbiter.planningLaneEntry(PID, CLEAN, REMOTE), 1L);
    } else {
      seedRemote(TRACKING, false);
    }
    when(engine.getStatusInfo("qid")).thenReturn(ProcessStatusInfo.of(ProcessStatus.SUCCESS));
    try (Remote old = new Remote(1)) {
      when(old.plugin.supportedActionClasses(TableFormat.ICEBERG))
          .thenReturn(Collections.emptySet());
      old.failRelease.set(true);
      old.recover();
      old.step();
      assertFalse(old.failRelease.get());
      assertEquals(ProcessStatus.RUNNING, db.process(PID).getStatus());
      assertHeld(ControlPhase.EXECUTING);
      assertEquals(0, persistedWatermark());
      assertEquals(0, old.runtime.getState(TableCleanupState.KEY).getLastOrphanFilesCleanTime());
      verify(old.plugin, never()).open(any());
    }
    try (Remote next = new Remote(1)) {
      when(next.plugin.supportedActionClasses(TableFormat.ICEBERG))
          .thenReturn(Collections.emptySet());
      next.recover();
      next.step();
      next.terminal(ProcessStatus.SUCCESS);
      assertEquals(WATERMARK, persistedWatermark());
      assertEquals(
          WATERMARK, next.runtime.getState(TableCleanupState.KEY).getLastOrphanFilesCleanTime());
      verify(next.plugin, never()).open(any());
      verify(next.plugin, never()).recoverExternalAction(any(), any());
      verify(engine, never()).submitTableProcess(any(), any());
    }
  }

  @Test
  void shardMigratedDetachesWithoutKillAndSuccessorPollsTheSameExternalId() throws Exception {
    seedRemote(TRACKING, false);
    DefaultTableRuntime runtime = runtime();
    TableService tables = mock(TableService.class);
    when(tables.isCurrentRuntime(runtime)).thenReturn(true);
    ExecuteEngineManager engines = mock(ExecuteEngineManager.class);
    when(engines.engineResolver()).thenReturn(name -> engine);
    when(engine.getStatusInfo("qid")).thenReturn(ProcessStatusInfo.of(ProcessStatus.RUNNING));
    DefaultOptimizingService service =
        new DefaultOptimizingService(
            new Configurations(),
            mock(CatalogManager.class),
            mock(OptimizerManager.class),
            tables,
            null,
            null,
            mock(FormatLifecyclePluginManager.class),
            engines,
            null);
    try {
      RuntimeHandlerChain handler = service.getTableRuntimeHandler();
      handler.initialize(Collections.emptyList());
      service.controlPlane().attachAndRecover(runtime, null);
      AsyncExternalActionTracker tracker = service.controlPlane().externalTracker();
      assertTrue(tracker.isTracked(tableId, PID));
      transfer();
      handler.fireTableRemoved(runtime, TableRemovalCause.SHARD_MIGRATED);
      assertFalse(tracker.isTracked(tableId, PID));
      assertFalse(tracker.nudge(tableId, PID));
      assertEquals("qid", db.process(PID).getExternalProcessIdentifier());
      assertEquals(ProcessStatus.RUNNING, db.process(PID).getStatus());
    } finally {
      service.dispose();
    }

    when(engine.getStatusInfo("qid")).thenReturn(ProcessStatusInfo.of(ProcessStatus.SUCCESS));
    try (Remote successor = new Remote(1)) {
      successor.recover();
      successor.step();
      successor.terminal(ProcessStatus.SUCCESS);
      assertEquals("qid", db.process(PID).getExternalProcessIdentifier());
      verify(engine, never()).tryCancelTableProcess(any(), any());
      verify(engine, never()).submitTableProcess(any(), any());
    }
  }

  // OPTIMIZER_TASKS. Persist the real descriptor and input blobs. Only the native publication
  // and worker RPC boundary are simulated. Each recovery reloads the task rows and attempt IDs.
  private void publishRewrite() {
    ActionDescriptor rewrite =
        ActionDescriptor.builder(TableActionClass.REWRITE_DATA, "MAJOR", ActionUrgency.REWRITE)
            .build();
    TableVersionStamp version = TableVersionStamp.singleDomain(41L, 100L);
    List<RewriteStageTask> descriptors = new ArrayList<>();
    List<TaskRuntime<? extends StagedTaskDescriptor<? extends BaseOptimizingInput, ?, ?>>> tasks =
        new ArrayList<>();
    for (int tid = 1; tid <= 2; tid++) {
      RewriteStageTask descriptor =
          new RewriteStageTask(
              tableId,
              "p=" + tid,
              new RewriteFilesInput(
                  new DataFile[0],
                  new DataFile[0],
                  new ContentFile<?>[0],
                  new ContentFile<?>[0],
                  null),
              new HashMap<>());
      descriptors.add(descriptor);
      tasks.add(new TaskRuntime<>(new OptimizingTaskId(PID, tid), descriptor));
    }
    TableActionPlan plan =
        TableActionPlan.optimizerTasks(
            rewrite,
            version,
            PID,
            true,
            descriptors,
            Collections.emptyMap(),
            Collections.emptyMap(),
            0,
            OptimizingType.MAJOR);
    byte[] inputs = TaskFilesPersistence.encodeTaskInputs(tasks);
    LifecycleCheckpoint cursor =
        TableTransitions.recoveredCursor(
            LifecycleCheckpoint.initial(envelope(1)),
            ControlPhase.EXECUTING,
            PID,
            rewrite,
            version,
            ExecutionMode.OPTIMIZER_TASKS);
    fence.execute(
        tableId,
        1L,
        session -> {
          OptimizingRecoveryCoordinator.persistOptimizerProcessPublication(
              session,
              tableId,
              PID,
              rewrite,
              OptimizingType.MAJOR,
              version,
              plan,
              tasks,
              inputs,
              millis.get());
          db.write(
              TableRuntimeMapper.class,
              mapper -> {
                mapper.saveState(tableId, TableTransitions.STATE_KEY, cursor.encode());
                mapper.saveState(tableId, "process_id", Long.toString(PID));
              });
          new ActionLaneStore()
              .registerLane(
                  tableId,
                  new ActionLaneEntry(
                      PID,
                      rewrite.getActionClass(),
                      rewrite.getActionName(),
                      rewrite.getUrgency(),
                      ActionArbiter.OPTIMIZER_ENGINE,
                      null,
                      1L),
                  1L);
          new VersionPinStore()
              .addPin(tableId, VersionPin.of(PID, rewrite.getActionClass(), 41L, 100L, 1L), 1L);
          return null;
        });
  }

  private final class OptimizerOwner {
    final TableControlEnvelope envelope = envelope(epoch());
    final ManagedReadyProcessRing ready = new ManagedReadyProcessRing();
    final VersionPinStore pins = new VersionPinStore();
    final ActionLaneStore lanes = new ActionLaneStore();
    final CommitReceiptStore receipts = new CommitReceiptStore();
    final FencedCommitCoordinator commits = new FencedCommitCoordinator(receipts, pins, lanes);
    final ManagedProcessFinalizer finalizer =
        new ManagedProcessFinalizer(commits, receipts, pins, lanes);
    final OptimizingRecoveryCoordinator recovery =
        new OptimizingRecoveryCoordinator(
            ready, new PlanningMemoryBudget(16L << 20), receipts, finalizer, millis::get);

    ManagedOptimizingProcess recover(OptimizingRecoveryCoordinator.Route expected) {
      ready.configure("group", 2, null);
      OptimizingRecoveryCoordinator.Result result =
          recovery.recover(
              envelope,
              mock(FormatLifecyclePlugin.class),
              new QuotaLedger(),
              false,
              CapabilityTag.CPU_GENERAL,
              null,
              null,
              null,
              mock(SingleFlightMailBoxScheduler.class));
      assertEquals(expected, result.route);
      assertEquals(epoch(), result.shardEpoch);
      return ready.get(PID);
    }

    CommitOutcome commit(AtomicInteger publishes) {
      return commits.commit(
          tableId,
          PID,
          envelope.getShardEpoch(),
          CommitReceipt.defaultCommitToken(PID),
          db.table(id),
          () -> false,
          publishes::incrementAndGet,
          CommitPublicationProbe.unsupported());
    }
  }

  private OptimizingTask pollAndAck(ManagedOptimizingProcess process) {
    OptimizingTask task = process.poll("optimizer", 1, millis.incrementAndGet(), 2);
    assertNotNull(task);
    assertEquals(PID, task.getTaskId().getProcessId());
    assertTrue(process.ack(task.getTaskId(), "optimizer", 1, attempt(task)));
    return task;
  }

  private static long attempt(OptimizingTask task) {
    return Long.parseLong(task.getProperties().get(TaskProperties.TASK_ATTEMPT_ID));
  }

  private void complete(ManagedOptimizingProcess process, OptimizingTask task) {
    RewriteFilesOutput output =
        new RewriteFilesOutput(new DataFile[0], new DeleteFile[0], Collections.emptyMap());
    OptimizingTaskResult result =
        new OptimizingTaskResult(task.getTaskId(), 1)
            .setSummary(task.getProperties())
            .setTaskOutput(SerializationUtil.simpleSerialize(output).array());
    assertTrue(process.complete("optimizer", result, millis.incrementAndGet(), 0));
  }

  @Test
  void optimizerRestartThenHandoffRestoresOutstandingWorkAndPublishesOnce() {
    publishRewrite();
    OptimizerOwner first = new OptimizerOwner();
    ManagedOptimizingProcess initial = first.recover(OptimizingRecoveryCoordinator.Route.RUNNING);
    OptimizingTask finished = pollAndAck(initial);
    complete(initial, finished);
    OptimizingTask outstanding = pollAndAck(initial);
    assertFalse(finished.getTaskId().equals(outstanding.getTaskId()));
    initial.detach();

    OptimizerOwner restarted = new OptimizerOwner();
    ManagedOptimizingProcess restored =
        restarted.recover(OptimizingRecoveryCoordinator.Route.RUNNING);
    assertTrue(restored.hasTask(outstanding.getTaskId()));
    assertEquals(ProcessStatus.RUNNING, db.process(PID).getStatus());
    transfer();
    assertThrows(RuntimeStateConflictException.class, () -> complete(restored, outstanding));
    restored.detach();

    OptimizerOwner next = new OptimizerOwner();
    ManagedOptimizingProcess adopted = next.recover(OptimizingRecoveryCoordinator.Route.RUNNING);
    assertEquals(2L, adopted.getShardEpoch());
    assertEquals(1, adopted.inFlightCount());
    assertNull(adopted.poll("another", 2, millis.incrementAndGet(), 2));
    complete(adopted, outstanding);
    assertEquals(ControlPhase.COMMITTING, adopted.getPhase());
    List<OptimizingTaskMeta> persisted =
        db.read(
            OptimizingProcessMapper.class,
            mapper -> mapper.selectOptimizeTaskMetasWithoutFailReasonByProcess(tableId, PID));
    assertEquals(2, persisted.size());
    persisted.forEach(task -> assertEquals(TaskRuntime.Status.SUCCESS, task.getStatus()));
    AtomicInteger publishes = new AtomicInteger();
    assertEquals(CommitOutcome.COMMITTED, next.commit(publishes));
    adopted.detach();
    // Crash between publication and final controller cleanup. A fresh coordinator must not
    // publish again, even when the previous in-memory receipt cache is gone.
    OptimizerOwner replay = new OptimizerOwner();
    assertEquals(CommitOutcome.COMMITTED, replay.commit(publishes));
    assertEquals(1, publishes.get());
    assertNull(replay.recover(OptimizingRecoveryCoordinator.Route.CLOSED));
    assertSettled(ProcessStatus.SUCCESS);
    assertFalse(new CommitReceiptStore().loadOrGetReceipt(tableId).isBound());
  }
}
