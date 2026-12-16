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

package org.apache.amoro.server.controlplane.scheduler;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import org.apache.amoro.Action;
import org.apache.amoro.AmoroTable;
import org.apache.amoro.ServerTableIdentifier;
import org.apache.amoro.controlplane.spi.ActionDescriptor;
import org.apache.amoro.controlplane.spi.ActionUrgency;
import org.apache.amoro.controlplane.spi.CleanupTimestampField;
import org.apache.amoro.controlplane.spi.ExecutionMode;
import org.apache.amoro.controlplane.spi.ExecutionRequirement;
import org.apache.amoro.controlplane.spi.LocalMaintenanceSpec;
import org.apache.amoro.controlplane.spi.TableActionClass;
import org.apache.amoro.controlplane.spi.TableActionPlan;
import org.apache.amoro.controlplane.spi.TableVersionStamp;
import org.apache.amoro.controlplane.spi.VersionPin;
import org.apache.amoro.formats.paimon.PaimonTableCreationTime;
import org.apache.amoro.maintainer.ExternalTableMetadataSyncer;
import org.apache.amoro.metrics.MetricRegistry;
import org.apache.amoro.process.ProcessStatus;
import org.apache.amoro.server.controlplane.ControlPlaneDerbyFixture;
import org.apache.amoro.server.controlplane.commit.FencedTableTransaction;
import org.apache.amoro.server.controlplane.envelope.ControlPhase;
import org.apache.amoro.server.controlplane.envelope.TableControlEnvelope;
import org.apache.amoro.server.controlplane.optimizing.OptimizingRecoveryCoordinator;
import org.apache.amoro.server.controlplane.persistence.ActionLaneEntry;
import org.apache.amoro.server.controlplane.persistence.ActionLaneStore;
import org.apache.amoro.server.controlplane.persistence.VersionPinStore;
import org.apache.amoro.server.controlplane.reconcile.ActionArbiter;
import org.apache.amoro.server.controlplane.reconcile.LifecycleCheckpoint;
import org.apache.amoro.server.controlplane.reconcile.LifecycleMetrics;
import org.apache.amoro.server.controlplane.reconcile.TableTransitions;
import org.apache.amoro.server.controlplane.sharding.EpochShardCoordinator;
import org.apache.amoro.server.controlplane.sharding.EpochShardCoordinator.LocalExitReceipt;
import org.apache.amoro.server.controlplane.sharding.OwnerLivenessProbe.Observation;
import org.apache.amoro.server.optimizing.maintainer.TableMaintainerRegistry;
import org.apache.amoro.server.persistence.NestedSqlSession;
import org.apache.amoro.server.persistence.TableRuntimeMeta;
import org.apache.amoro.server.persistence.TableRuntimeState;
import org.apache.amoro.server.persistence.mapper.TableProcessMapper;
import org.apache.amoro.server.persistence.mapper.TableRuntimeMapper;
import org.apache.amoro.server.process.TableProcessMeta;
import org.apache.amoro.server.table.DefaultTableRuntime;
import org.apache.amoro.server.table.DefaultTableRuntimeStore;
import org.apache.amoro.server.table.DefaultTableService;
import org.apache.amoro.table.StateKey;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiConsumer;

class TestLocalMaintenanceExecutorHardening {
  private static final long PID = 58201L;
  private static final long EPOCH = 1L;
  private static final String FOREIGN_NODE = "old-pod:1261";
  private static final String FOREIGN_INCARNATION = "old-incarnation";
  private static final String LOCAL_NODE = "new-pod:1261";
  private static final String LOCAL_INCARNATION = "new-incarnation";
  private static final ActionDescriptor CLEAN =
      ActionDescriptor.builder(
              TableActionClass.RECLAIM_STORAGE, "clean-orphans", ActionUrgency.NORMAL_MAINTENANCE)
          .build();
  private static final ExecutionRequirement LOCAL = ExecutionRequirement.localMaintenance(1);

  private final ControlPlaneDerbyFixture db = new ControlPlaneDerbyFixture();
  private final EpochShardCoordinator shards = new EpochShardCoordinator();
  private final FencedTableTransaction fence = new FencedTableTransaction();
  private final ActionLaneStore lanes = new ActionLaneStore();
  private final VersionPinStore pins = new VersionPinStore();
  private BoundedAsyncStagePools pools;
  private LifecycleMetrics metrics;
  private LocalMaintenanceExecutor executor;
  private ServerTableIdentifier id;
  private long tableId;
  private DefaultTableRuntime runtime;

  @BeforeAll
  static void initializeDatabase() {
    ControlPlaneDerbyFixture.clearAll();
  }

  @BeforeEach
  void setUp() {
    Action.register(CLEAN.getActionName());
    id = db.createTable("hardening", EPOCH);
    tableId = id.getId();
    runtime = loadRuntime();
    pools = new BoundedAsyncStagePools(1, 1, 1, 4, 1, 1);
    metrics = new LifecycleMetrics(new MetricRegistry());
    executor =
        new LocalMaintenanceExecutor(
            pools,
            metrics,
            lanes,
            pins,
            TableTransitions.localCheckpointTransitions(),
            LOCAL_NODE,
            LOCAL_INCARNATION,
            (owner, previous, now) -> Observation.unknown("test"),
            new LocalMaintenanceExecutor.Workers() {
              @Override
              public LocalMaintenanceExecutor.Binding register(
                  NestedSqlSession session,
                  long tid,
                  long pid,
                  long epoch,
                  DefaultTableService.LocalMaintenanceDrainHook drain) {
                shards.bindLocalWorker(session, tid, pid, epoch);
                return new LocalMaintenanceExecutor.Binding(() -> true, () -> {});
              }

              @Override
              public boolean consumeExit(
                  long tid,
                  long pid,
                  long epoch,
                  BiConsumer<NestedSqlSession, LifecycleCheckpoint> converge) {
                return false;
              }
            },
            TableMaintainerRegistry.instance(),
            Collections.singletonList(mock(ExternalTableMetadataSyncer.class)));
  }

  @AfterEach
  void tearDown() {
    if (pools != null) {
      pools.close();
    }
    if (metrics != null) {
      metrics.close();
    }
    ControlPlaneDerbyFixture.clearAll();
  }

  @Test
  void workerRunCatchesNonVmErrorAndSettlesFailedAndReleasesLaneAndPin() throws Exception {
    runTaskThrowingErrorAndAssertSettledFailed(false);
  }

  @Test
  void workerRunPreservesFailedOutcomeWhenTaskInterruptsAndThrowsError() throws Exception {
    runTaskThrowingErrorAndAssertSettledFailed(true);
  }

  private void runTaskThrowingErrorAndAssertSettledFailed(boolean interruptThread)
      throws Exception {
    ActionArbiter arbiter = new ActionArbiter();
    CompletableFuture<LocalMaintenanceExecutor.Outcome> outcomeFuture = new CompletableFuture<>();
    AtomicReference<Throwable> failureRef = new AtomicReference<>();
    TableActionPlan plan =
        TableActionPlan.localMaintenance(
            CLEAN,
            TableVersionStamp.empty(),
            PID,
            LocalMaintenanceSpec.custom(
                ctx -> {
                  if (interruptThread) {
                    Thread.currentThread().interrupt();
                  }
                  throw new AssertionError("injected storage invariant error");
                },
                CleanupTimestampField.NONE));

    try (LocalMaintenanceExecutor.Reservation reservation = executor.tryReserve()) {
      assertNotNull(reservation);
      fence.execute(
          tableId,
          EPOCH,
          session -> {
            TableRuntimeState saved = state(TableTransitions.STATE_KEY);
            LifecycleCheckpoint planning =
                TableTransitions.recoveredCursor(
                    saved == null
                        ? LifecycleCheckpoint.initial(envelope(EPOCH))
                        : LifecycleCheckpoint.decode(saved),
                    ControlPhase.PLANNING,
                    PID,
                    CLEAN,
                    TableVersionStamp.empty(),
                    null);
            db.write(
                TableRuntimeMapper.class,
                m -> OptimizingRecoveryCoordinator.updateCheckpoint(m, tableId, saved, planning));
            ActionLaneEntry lane = ActionArbiter.planningLaneEntry(PID, CLEAN, LOCAL);
            lanes.registerLane(tableId, lane, EPOCH);
            pins.addPin(tableId, VersionPin.of(PID, CLEAN.getActionClass(), 41L, 100L, 1L), EPOCH);
            reservation.admit(
                session,
                runtime,
                EPOCH,
                arbiter.publishOwnedPlan(PID, plan, LOCAL, Collections.singletonList(lane)),
                plan,
                (outcome, failure) -> {
                  failureRef.set(failure);
                  outcomeFuture.complete(outcome);
                });
            return null;
          });
    }

    assertEquals(LocalMaintenanceExecutor.Outcome.FAILED, outcomeFuture.get(10, TimeUnit.SECONDS));
    assertInstanceOf(AssertionError.class, failureRef.get());
    assertFalse(executor.isTracked(tableId, PID));

    TableProcessMeta process = db.process(PID);
    assertEquals(ProcessStatus.FAILED, process.getStatus());
    assertEquals("failed_terminal", process.getProcessStage());
    assertTrue(process.getFailMessage().contains("AssertionError"));
    assertEquals(ControlPhase.IDLE, checkpoint().getPhase());
    assertEquals(0L, checkpoint().getProcessId());
    assertTrue(lanes.loadOrGetActiveLanes(tableId).isEmpty());
    assertTrue(pins.loadOrGetActivePins(tableId).isEmpty());
  }

  @Test
  void forceReleaseStuckLocalHandoffConvergesForeignDrainingAndValidatesReason() throws Exception {
    long newEpoch = EPOCH + 1;
    db.write(
        TableRuntimeMapper.class,
        mapper -> assertEquals(1, mapper.updateShardEpochIfMatch(tableId, EPOCH, newEpoch)));

    LifecycleCheckpoint draining =
        TableTransitions.recoveredCursor(
                LifecycleCheckpoint.initial(envelope(newEpoch)),
                ControlPhase.DRAINING,
                PID,
                CLEAN,
                TableVersionStamp.empty(),
                ExecutionMode.LOCAL_AMS_MAINTENANCE)
            .withLocalExecution(FOREIGN_NODE, FOREIGN_INCARNATION, 1_000L, 5_000L, false);

    fence.execute(
        tableId,
        newEpoch,
        session -> {
          db.write(
              TableProcessMapper.class,
              mapper ->
                  mapper.insertProcessWithActionClass(
                      tableId,
                      PID,
                      "",
                      ProcessStatus.RUNNING,
                      CLEAN.getActionName(),
                      "executing",
                      ActionArbiter.LOCAL_AMS_ENGINE,
                      0,
                      1L,
                      Collections.emptyMap(),
                      Collections.emptyMap(),
                      CLEAN.getActionClass().name()));
          db.write(
              TableRuntimeMapper.class,
              mapper -> {
                mapper.saveState(tableId, TableTransitions.STATE_KEY, draining.encode());
                mapper.saveState(
                    tableId,
                    EpochShardCoordinator.LOCAL_WORKER_KEY,
                    new LocalExitReceipt(tableId, PID, EPOCH, FOREIGN_NODE, FOREIGN_INCARNATION, 0L)
                        .encode());
              });
          lanes.registerLane(tableId, ActionArbiter.planningLaneEntry(PID, CLEAN, LOCAL), newEpoch);
          pins.addPin(tableId, VersionPin.of(PID, CLEAN.getActionClass(), 41L, 100L, 1L), newEpoch);
          return null;
        });

    assertThrows(
        IllegalArgumentException.class,
        () -> executor.forceReleaseStuckLocalHandoff(runtime, PID, newEpoch, "   "));
    assertThrows(
        IllegalArgumentException.class,
        () -> executor.forceReleaseStuckLocalHandoff(runtime, PID, newEpoch, "\u3000"));
    assertThrows(
        IllegalArgumentException.class,
        () -> executor.forceReleaseStuckLocalHandoff(runtime, PID, newEpoch, null));
    assertEquals(ControlPhase.DRAINING, checkpoint().getPhase());
    assertEquals(ProcessStatus.RUNNING, db.process(PID).getStatus());

    String operatorReason = "confirmed old pod terminated in k8s";
    assertTrue(executor.forceReleaseStuckLocalHandoff(runtime, PID, newEpoch, operatorReason));

    LifecycleCheckpoint settled = checkpoint();
    assertEquals(ControlPhase.IDLE, settled.getPhase());
    assertEquals(0L, settled.getProcessId());
    assertNull(settled.getMode());
    assertNull(settled.getLocalOwnerNodeKey());
    assertEquals(0L, settled.getLocalStartedAtMs());

    TableProcessMeta process = db.process(PID);
    assertEquals(ProcessStatus.FAILED, process.getStatus());
    assertEquals("failed_terminal", process.getProcessStage());
    assertEquals(
        "Local maintenance force-released by operator: " + operatorReason,
        process.getFailMessage());

    assertTrue(lanes.loadOrGetActiveLanes(tableId).isEmpty());
    assertTrue(pins.loadOrGetActivePins(tableId).isEmpty());
    assertNull(state(EpochShardCoordinator.LOCAL_WORKER_KEY));
  }

  @Test
  void forceReleaseRefusesLiveSameIncarnationWorker() throws Exception {
    ActionArbiter arbiter = new ActionArbiter();
    CountDownLatch entered = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    CompletableFuture<LocalMaintenanceExecutor.Outcome> outcomeFuture = new CompletableFuture<>();
    TableActionPlan plan =
        TableActionPlan.localMaintenance(
            CLEAN,
            TableVersionStamp.empty(),
            PID,
            LocalMaintenanceSpec.custom(
                ctx -> {
                  entered.countDown();
                  release.await();
                  return Collections.emptyMap();
                },
                CleanupTimestampField.NONE));

    try (LocalMaintenanceExecutor.Reservation reservation = executor.tryReserve()) {
      assertNotNull(reservation);
      fence.execute(
          tableId,
          EPOCH,
          session -> {
            TableRuntimeState saved = state(TableTransitions.STATE_KEY);
            LifecycleCheckpoint planning =
                TableTransitions.recoveredCursor(
                    saved == null
                        ? LifecycleCheckpoint.initial(envelope(EPOCH))
                        : LifecycleCheckpoint.decode(saved),
                    ControlPhase.PLANNING,
                    PID,
                    CLEAN,
                    TableVersionStamp.empty(),
                    null);
            db.write(
                TableRuntimeMapper.class,
                m -> OptimizingRecoveryCoordinator.updateCheckpoint(m, tableId, saved, planning));
            ActionLaneEntry lane = ActionArbiter.planningLaneEntry(PID, CLEAN, LOCAL);
            lanes.registerLane(tableId, lane, EPOCH);
            reservation.admit(
                session,
                runtime,
                EPOCH,
                arbiter.publishOwnedPlan(PID, plan, LOCAL, Collections.singletonList(lane)),
                plan,
                (outcome, failure) -> outcomeFuture.complete(outcome));
            return null;
          });
    }

    try {
      assertTrue(entered.await(10, TimeUnit.SECONDS));
      assertThrows(
          IllegalStateException.class,
          () -> executor.forceReleaseStuckLocalHandoff(runtime, PID, EPOCH, "live worker check"));
      assertEquals(ControlPhase.EXECUTING, checkpoint().getPhase());
      assertEquals(ProcessStatus.RUNNING, db.process(PID).getStatus());
    } finally {
      release.countDown();
    }
    assertEquals(
        LocalMaintenanceExecutor.Outcome.SUCCEEDED, outcomeFuture.get(10, TimeUnit.SECONDS));
  }

  private DefaultTableRuntime loadRuntime() {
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
    DefaultTableRuntime loaded = new DefaultTableRuntime(store, () -> table);
    store.setTableRuntime(loaded);
    loaded.enableManagedLifecycle();
    return loaded;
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
}
