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

package org.apache.amoro.server.controlplane.reconcile;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import org.apache.amoro.AmoroTable;
import org.apache.amoro.ServerTableIdentifier;
import org.apache.amoro.TableFormat;
import org.apache.amoro.api.OptimizingTask;
import org.apache.amoro.api.OptimizingTaskId;
import org.apache.amoro.config.Configurations;
import org.apache.amoro.controlplane.TransitionResult;
import org.apache.amoro.controlplane.spi.ActionDescriptor;
import org.apache.amoro.controlplane.spi.ActionPlanContext;
import org.apache.amoro.controlplane.spi.ActionUrgency;
import org.apache.amoro.controlplane.spi.CapabilityTag;
import org.apache.amoro.controlplane.spi.CommitReceipt;
import org.apache.amoro.controlplane.spi.ExecutionMode;
import org.apache.amoro.controlplane.spi.ExecutionRequirement;
import org.apache.amoro.controlplane.spi.FormatLifecyclePlugin;
import org.apache.amoro.controlplane.spi.TableActionClass;
import org.apache.amoro.controlplane.spi.TableActionEvaluation;
import org.apache.amoro.controlplane.spi.TableActionPlan;
import org.apache.amoro.controlplane.spi.TableVersionStamp;
import org.apache.amoro.controlplane.spi.VersionPin;
import org.apache.amoro.exception.RuntimeStateConflictException;
import org.apache.amoro.optimizing.RewriteFilesInput;
import org.apache.amoro.optimizing.RewriteStageTask;
import org.apache.amoro.process.ExecuteEngine;
import org.apache.amoro.process.ProcessStatus;
import org.apache.amoro.process.ProcessStatusInfo;
import org.apache.amoro.server.controlplane.ControlPlaneDerbyFixture;
import org.apache.amoro.server.controlplane.commit.FencedCommitCoordinator;
import org.apache.amoro.server.controlplane.commit.FencedTableTransaction;
import org.apache.amoro.server.controlplane.envelope.ControlPhase;
import org.apache.amoro.server.controlplane.envelope.TableControlEnvelope;
import org.apache.amoro.server.controlplane.optimizing.ManagedOptimizingProcess;
import org.apache.amoro.server.controlplane.optimizing.ManagedOptimizingProcess.ExecutionReconcileOutcome;
import org.apache.amoro.server.controlplane.optimizing.ManagedReadyProcessRing;
import org.apache.amoro.server.controlplane.optimizing.OptimizingGroupCoordinator;
import org.apache.amoro.server.controlplane.optimizing.OptimizingRecoveryCoordinator.ProcessRecovery;
import org.apache.amoro.server.controlplane.optimizing.OptimizingRecoveryCoordinator.RecoveryAnomaly;
import org.apache.amoro.server.controlplane.optimizing.OptimizingRecoveryCoordinator.RecoveryAnomaly.Reason;
import org.apache.amoro.server.controlplane.optimizing.OwnerReconciler;
import org.apache.amoro.server.controlplane.optimizing.PlanningAdmissionCoordinator;
import org.apache.amoro.server.controlplane.optimizing.PlanningMemoryBudget;
import org.apache.amoro.server.controlplane.persistence.ActionLaneEntry;
import org.apache.amoro.server.controlplane.persistence.ActionLaneStore;
import org.apache.amoro.server.controlplane.persistence.CommitReceiptStore;
import org.apache.amoro.server.controlplane.persistence.ProcessRecoveryEvidence;
import org.apache.amoro.server.controlplane.persistence.VersionPinStore;
import org.apache.amoro.server.controlplane.reconcile.LifecycleCheckpoint.ActionScheduleState;
import org.apache.amoro.server.controlplane.scheduler.AsyncExternalActionTracker;
import org.apache.amoro.server.controlplane.scheduler.BoundedAsyncStagePools;
import org.apache.amoro.server.controlplane.scheduler.LocalMaintenanceExecutor;
import org.apache.amoro.server.controlplane.scheduler.SingleFlightMailBoxScheduler.ReconcileResult;
import org.apache.amoro.server.controlplane.sharding.EpochShardCoordinator;
import org.apache.amoro.server.optimizing.OptimizingStatus;
import org.apache.amoro.server.optimizing.TaskRuntime;
import org.apache.amoro.server.persistence.NestedSqlSession;
import org.apache.amoro.server.persistence.TableRuntimeMeta;
import org.apache.amoro.server.persistence.TableRuntimeState;
import org.apache.amoro.server.persistence.mapper.OptimizingProcessMapper;
import org.apache.amoro.server.persistence.mapper.TableProcessMapper;
import org.apache.amoro.server.persistence.mapper.TableRuntimeMapper;
import org.apache.amoro.server.table.DefaultTableRuntime;
import org.apache.amoro.server.table.DefaultTableRuntimeStore;
import org.apache.amoro.table.StateKey;
import org.apache.iceberg.ContentFile;
import org.apache.iceberg.DataFile;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;

import java.lang.reflect.Field;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Supplier;
import java.util.stream.Collectors;

class TestTransitionsAndRecoveryHardening {
  private static final long EPOCH = 7L;
  private static final long COLD = TimeUnit.SECONDS.toNanos(45);
  private static final AtomicLong IDS = new AtomicLong(823000);
  private static final TableVersionStamp VERSION = TableVersionStamp.singleDomain(41L, 100L);
  private static final ActionDescriptor SYNC =
      action("sync", CapabilityTag.CPU_GENERAL, ActionUrgency.NORMAL_MAINTENANCE);
  private static final ActionDescriptor GPU =
      action("gpu", CapabilityTag.GPU_VECTOR, ActionUrgency.REWRITE);

  private final ControlPlaneDerbyFixture db = new ControlPlaneDerbyFixture();
  private final long pid = IDS.addAndGet(10);
  private final ServerTableIdentifier identifier = db.createTable("lane-2a-" + pid, EPOCH);
  private final long id = identifier.getId();
  private final TableControlEnvelope envelope = new TableControlEnvelope(id, (byte) 1);
  private final FormatLifecyclePlugin plugin = mock(FormatLifecyclePlugin.class);
  private final OptimizingGroupCoordinator group = mock(OptimizingGroupCoordinator.class);
  private final VersionPinStore pins = new VersionPinStore();
  private final ActionLaneStore lanes = new ActionLaneStore();
  private final CommitReceiptStore receipts = new CommitReceiptStore();
  private final FencedCommitCoordinator commits =
      spy(new FencedCommitCoordinator(receipts, pins, lanes));
  private final AsyncExternalActionTracker external = mock(AsyncExternalActionTracker.class);
  private final ExecuteEngine engine = mock(ExecuteEngine.class);
  private final TableTransitions transitions =
      new TableTransitions(
          pins,
          lanes,
          receipts,
          commits,
          null,
          external,
          mock(BoundedAsyncStagePools.class),
          name -> "available".equals(name) ? engine : null,
          () -> pid,
          COLD);
  private final ProcessRecovery recovery = transitions.processRecovery();
  private TableLifecycleController controller;
  private DefaultTableRuntime runtime;

  @BeforeEach
  void setUp() {
    envelope.setShardEpoch(EPOCH);
    envelope.setGroupName("group");
    AmoroTable<?> target = db.table(identifier);
    TableRuntimeMeta meta = db.read(TableRuntimeMapper.class, mapper -> mapper.selectRuntime(id));
    List<StateKey<?>> states = new ArrayList<>(DefaultTableRuntime.REQUIRED_STATES);
    states.add(DefaultTableRuntime.DEFAULT_PENDING_INPUT_KEY);
    DefaultTableRuntimeStore store =
        new DefaultTableRuntimeStore(identifier, meta, states, Collections.emptyList());
    runtime = new DefaultTableRuntime(store, () -> target);
    store.setTableRuntime(runtime);
    runtime.enableManagedLifecycle();
    when(plugin.conflictPolicy(any())).thenCallRealMethod();
    when(plugin.supportedActionClasses(any()))
        .thenReturn(Collections.singleton(TableActionClass.SYNC_METADATA));
    when(plugin.isActionEnabled(any(), any())).thenReturn(true);
    when(group.onlineCores()).thenReturn(1L);
    transitions.enableUnifiedMaintenance(null, new LifecycleMetrics(), new Configurations());
    controller =
        new TableLifecycleController(
            envelope,
            runtime,
            plugin,
            () -> target,
            () -> EPOCH,
            () -> false,
            ignored -> {},
            transitions);
    controller.checkpoint = LifecycleCheckpoint.initial(envelope);
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void publishedPlanSurvivesFailedAfterCommitAdmission(boolean inFlight) {
    controller.bindOptimizingGroup(group, null, () -> true);
    when(group.hasPlanningGrant(id)).thenReturn(true);
    when(plugin.evaluateAll(any())).thenReturn(Collections.singletonList(evaluate(SYNC)));
    when(plugin.plan(any()))
        .thenReturn(
            TableActionPlan.optimizerTasks(
                SYNC,
                VERSION,
                pid,
                false,
                Collections.singletonList(task()),
                Collections.emptyMap(),
                Collections.emptyMap(),
                0));
    when(group.planGranted(eq(envelope), any(), any(), any()))
        .thenAnswer(
            call -> {
              Supplier<PlanningAdmissionCoordinator.PlannedWork> planner = call.getArgument(3);
              PlanningAdmissionCoordinator.PlannedWork work = planner.get();
              return new FencedTableTransaction()
                  .execute(
                      id,
                      EPOCH,
                      identifier.getIdentifier(),
                      session -> work.publish(session, () -> true));
            });
    IllegalStateException failure = new IllegalStateException("admission failed after publication");
    doThrow(failure).when(group).admit(any(), any(), any(), anyBoolean());

    evaluateDue();
    assertEquals(ControlPhase.PLANNING, saved().getPhase());
    assertSame(failure, assertThrows(IllegalStateException.class, this::step));
    assertEquals(ControlPhase.EXECUTING, saved().getPhase());
    assertEquals(ControlPhase.EXECUTING, controller.checkpoint.getPhase());
    assertNull(group.process(pid));
    if (inFlight) {
      CommitReceipt receipt = receipts.loadOrGetReceipt(id);
      receipts.markInFlight(id, pid, EPOCH, receipt.getCommitToken(), 2L, EPOCH);
    }
    assertEquals(TransitionResult.UNCOMPLETED, step().transition());
    assertEquals(
        inFlight ? ControlPhase.RECONCILING_COMMIT : ControlPhase.DRAINING, saved().getPhase());
    verify(group, never()).reconcileExecutionOutcome(anyLong(), anyLong());
  }

  @Test
  void onlyDeferredCommitSchedulesActivePatrol() {
    controller.bindOptimizingGroup(group, null, () -> true);
    when(group.process(pid)).thenReturn(mock(ManagedOptimizingProcess.class));
    when(group.reconcileExecutionOutcome(eq(pid), anyLong()))
        .thenReturn(
            ExecutionReconcileOutcome.COMMIT_DEFERRED,
            ExecutionReconcileOutcome.WAITING_TASKS,
            ExecutionReconcileOutcome.PHASE_CHANGED);
    seed(ControlPhase.EXECUTING, ExecutionMode.OPTIMIZER_TASKS);
    assertEquals(TimeUnit.SECONDS.toNanos(1), step().nextDelayNanos());
    assertTrue(step().nextDelayNanos() < 0);
    assertEquals(TransitionResult.UNCOMPLETED, step().transition());
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void missingOptimizerRowStillSealsBeforeCancelingTasks(boolean inFlight) {
    seed(ControlPhase.DRAINING, ExecutionMode.OPTIMIZER_TASKS);
    protect("AMORO");
    bindReceipt(inFlight);
    addTask();
    assertNull(db.process(pid));
    step();
    verify(commits).sealOnDrain(id, pid, EPOCH, "token");
    if (inFlight) {
      assertEquals(ControlPhase.RECONCILING_COMMIT, saved().getPhase());
      assertTrue(receipts.loadOrGetReceipt(id).isInFlight());
      assertProtection(true);
      assertUnfinished(1);
    } else {
      assertEquals(ControlPhase.IDLE, saved().getPhase());
      assertFalse(receipts.loadOrGetReceipt(id).isBound());
      assertProtection(false);
      assertUnfinished(0);
    }
  }

  @Test
  void missingProcessWithoutInFlightEvidenceFinishesWithoutProbing() {
    seed(ControlPhase.RECONCILING_COMMIT, ExecutionMode.OPTIMIZER_TASKS);
    protect("AMORO");
    bindReceipt(false);
    step();
    assertEquals(ControlPhase.IDLE, saved().getPhase());
    assertProtection(false);
    assertFalse(receipts.loadOrGetReceipt(id).isBound());
    verify(plugin, never()).publicationProbe(any());
  }

  @ParameterizedTest
  @EnumSource(
      value = ExecutionMode.class,
      names = {"LOCAL_AMS_MAINTENANCE", "EXTERNAL_ASYNC_ENGINE"})
  void activeMissingRowSurvivesPatrolAndRestartUntilVerifiedClear(ExecutionMode mode) {
    seed(ControlPhase.EXECUTING, mode);
    protect(mode == ExecutionMode.LOCAL_AMS_MAINTENANCE ? "LOCAL_AMS" : "remote");
    assertEquals(COLD, step().nextDelayNanos());
    transitions.restore(controller);
    assertEquals(ControlPhase.DRAINING, saved().getPhase());
    assertTrue(saved().isLegacyRecoveryBarrierActive());
    assertEquals(pid, saved().getProcessId());
    assertProtection(true);
    assertEquals(Collections.singletonMap(pid, Reason.MISSING_PROCESS_ROW), anomalies());
    assertThrows(IllegalArgumentException.class, () -> clear(null));
    assertThrows(IllegalArgumentException.class, () -> clear(" \t\u2003\u3000"));
    db.transaction(() -> assertThrows(IllegalStateException.class, () -> clear("nested")));
    assertThrows(
        RuntimeStateConflictException.class,
        () -> recovery.forceClearRecoveryAnomaly(id, EPOCH - 1, pid, "stale epoch"));
    assertProtection(true);
    assertTrue(clear("confirmed worker exit"));
    assertFalse(clear("already clear"));
    assertProtection(false);
    assertEquals(ControlPhase.IDLE, saved().getPhase());
    assertFalse(saved().isLegacyRecoveryBarrierActive());
    assertTrue(anomalies().isEmpty());
    step();
    assertEquals(0, controller.checkpoint.getProcessId());
  }

  @Test
  void orphanPinAloneProtectsActiveMaintenanceButNotAnInterruptedPlan() {
    seed(ControlPhase.EXECUTING, ExecutionMode.LOCAL_AMS_MAINTENANCE);
    pin();
    transitions.restore(controller);
    assertTrue(saved().isLegacyRecoveryBarrierActive());
    assertEquals(pid, pins.loadOrGetActivePins(id).get(0).getProcessId());
    assertTrue(clear("worker stopped"));
    transitions.restore(controller);
    LifecycleCheckpoint planning = controller.checkpoint.planning(pid, SYNC, VERSION, false);
    db.write(
        TableRuntimeMapper.class,
        mapper ->
            mapper.setStateValueIfVersion(
                id, TableTransitions.STATE_KEY, controller.checkpoint.version, planning.encode()));
    protect("LOCAL_AMS");
    transitions.restore(controller);
    assertProtection(false);
    assertEquals(ControlPhase.IDLE, saved().getPhase());
  }

  @Test
  void operatorCannotOverrideInFlightEvenWithStaleReceiptCache() {
    seed(ControlPhase.DRAINING, ExecutionMode.OPTIMIZER_TASKS);
    protect("AMORO");
    bindReceipt(false);
    new CommitReceiptStore().markInFlight(id, pid, EPOCH, "token", 2L, EPOCH);
    assertThrows(IllegalStateException.class, () -> clear("operator override"));
    assertTrue(receipts.loadOrGetReceipt(id).isInFlight());
    assertProtection(true);
    assertEquals(ControlPhase.DRAINING, saved().getPhase());
  }

  @Test
  void trackerRejectionKeepsLaneAndUsesColdPatrol() {
    seed(ControlPhase.EXECUTING, ExecutionMode.EXTERNAL_ASYNC_ENGINE);
    protect("available");
    row(pid, "sync", "available", "SYNC_METADATA");
    assertEquals(COLD, step().nextDelayNanos());
    verify(external).adoptRecovered(eq(id), eq(pid), any(), any(), eq(engine), any(), any());
    assertProtection(true);
    when(external.isTracked(id, pid)).thenReturn(true);
    assertEquals(TimeUnit.SECONDS.toNanos(1), step().nextDelayNanos());
  }

  @Test
  void ambiguousLocalRowRemainsQuarantinedWithoutWorkerTakeover() {
    seed(ControlPhase.EXECUTING, ExecutionMode.LOCAL_AMS_MAINTENANCE);
    protect("LOCAL_AMS");
    row(pid, "ambiguous", "LOCAL_AMS", null);
    transitions.restore(controller);
    assertEquals(Collections.singletonMap(pid, Reason.UNRESOLVED_LEGACY_ROW), anomalies());
    assertEquals(COLD, step().nextDelayNanos());
    assertProtection(true);
  }

  @Test
  void missingOwnerWithNoProtectionCanReturnToIdle() {
    seed(ControlPhase.EXECUTING, ExecutionMode.EXTERNAL_ASYNC_ENGINE);
    transitions.restore(controller);
    assertEquals(ControlPhase.IDLE, saved().getPhase());
    assertFalse(saved().isLegacyRecoveryBarrierActive());
    assertTrue(anomalies().isEmpty());
  }

  @Test
  void missingCheckpointAndMaintenanceLaneStillQuarantine() {
    protect("LOCAL_AMS");
    assertEquals(Collections.singletonMap(pid, Reason.MISSING_PROCESS_ROW), anomalies());
    transitions.restore(controller);
    assertEquals(ControlPhase.DRAINING, saved().getPhase());
    assertTrue(saved().isLegacyRecoveryBarrierActive());
    assertProtection(true);
  }

  @Test
  void reportsEachBlockingRowAndRemovesOnlyTheSelectedPid() {
    seed(ControlPhase.EXECUTING, ExecutionMode.EXTERNAL_ASYNC_ENGINE);
    protect("unavailable");
    row(pid, "sync", "unavailable", "SYNC_METADATA");
    row(pid + 1, "ambiguous", "", null);
    db.createRunningProcess(id, pid + 2);
    transitions.restore(controller);
    assertEquals(COLD, step().nextDelayNanos());
    Map<Long, Reason> expected = new HashMap<>();
    expected.put(pid, Reason.ENGINE_UNAVAILABLE);
    expected.put(pid + 1, Reason.UNRESOLVED_LEGACY_ROW);
    expected.put(pid + 2, Reason.ORPHANED_OPTIMIZER_ROW);
    assertEquals(expected, anomalies());
    assertFalse(recovery.forceClearRecoveryAnomaly(id, EPOCH, pid + 3, "unknown pid"));
    assertTrue(clear("engine verified stopped"));
    assertEquals(ProcessStatus.CLOSED, db.process(pid).getStatus());
    assertEquals(
        "Recovery anomaly force-cleared by operator: engine verified stopped",
        db.process(pid).getFailMessage());
    assertProtection(false);
    assertEquals(ControlPhase.IDLE, saved().getPhase());
    assertTrue(saved().isLegacyRecoveryBarrierActive());
    assertEquals(ProcessStatus.RUNNING, db.process(pid + 1).getStatus());
    assertTrue(recovery.forceClearRecoveryAnomaly(id, EPOCH, pid + 1, "verified legacy"));
    transitions.restore(controller);
    assertEquals(COLD, step().nextDelayNanos());
    assertTrue(saved().isLegacyRecoveryBarrierActive());
    assertEquals(0, saved().getProcessId());
    assertEquals(Collections.singletonMap(pid + 2, Reason.ORPHANED_OPTIMIZER_ROW), anomalies());
    assertTrue(recovery.forceClearRecoveryAnomaly(id, EPOCH, pid + 2, "optimizer gone"));
    assertFalse(saved().isLegacyRecoveryBarrierActive());
    assertTrue(anomalies().isEmpty());
  }

  @Test
  void nonCursorLocalRowIsDiscoverableAndCannotClearTheCurrentOwner() {
    seed(ControlPhase.EXECUTING, ExecutionMode.EXTERNAL_ASYNC_ENGINE);
    row(pid, "sync", "available", "SYNC_METADATA");
    when(external.isTracked(id, pid)).thenReturn(true);
    row(pid + 1, "sync", "LOCAL_AMS", "SYNC_METADATA");
    transitions.restore(controller);
    assertTrue(saved().isLegacyRecoveryBarrierActive());
    assertEquals(Collections.singletonMap(pid + 1, Reason.ORPHANED_LOCAL_ROW), anomalies());
    assertTrue(recovery.forceClearRecoveryAnomaly(id, EPOCH, pid + 1, "local worker exited"));
    assertEquals(pid, saved().getProcessId());
    assertEquals(ProcessStatus.RUNNING, db.process(pid).getStatus());
    assertTrue(anomalies().isEmpty());
  }

  @Test
  void liveLocalWorkerCannotBeClearedEvenAfterCancellation() {
    LocalMaintenanceExecutor local = mock(LocalMaintenanceExecutor.class);
    transitions.enableUnifiedMaintenance(local, new LifecycleMetrics(), new Configurations());
    when(local.isTracked(id, pid)).thenAnswer(call -> FencedTableTransaction.hasRuntimeLock());
    save(
        cursor(ControlPhase.DRAINING, ExecutionMode.LOCAL_AMS_MAINTENANCE)
            .withCancelRequested(true));
    row(pid, "sync", "LOCAL_AMS", "SYNC_METADATA");
    protect("LOCAL_AMS");
    assertClearRejected();
    verify(local).isTracked(id, pid);
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void trackedRemoteRequiresCancellationOfThisProcess(boolean siblingCanceled) {
    if (siblingCanceled) {
      save(
          LifecycleCheckpoint.initial(envelope)
              .recovered(
                  ControlPhase.DRAINING,
                  pid + 1,
                  SYNC,
                  VERSION,
                  ExecutionMode.EXTERNAL_ASYNC_ENGINE)
              .withCancelRequested(true));
    } else {
      seed(ControlPhase.EXECUTING, ExecutionMode.EXTERNAL_ASYNC_ENGINE);
    }
    row(pid, "sync", "available", "SYNC_METADATA");
    protect("available");
    when(external.isTracked(id, pid)).thenAnswer(call -> FencedTableTransaction.hasRuntimeLock());
    assertClearRejected();
    verify(external).isTracked(id, pid);
  }

  private void assertClearRejected() {
    long processVersion = db.process(pid).getStateVersion();
    long cursorVersion = state(TableTransitions.STATE_KEY).getStateVersion();
    assertThrows(IllegalStateException.class, () -> clear("worker still running"));
    assertEquals(processVersion, db.process(pid).getStateVersion());
    assertEquals(ProcessStatus.RUNNING, db.process(pid).getStatus());
    assertEquals(cursorVersion, state(TableTransitions.STATE_KEY).getStateVersion());
    assertProtection(true);
    verify(external, never()).retireProcess(id, pid);
  }

  @ParameterizedTest
  @EnumSource(
      value = ProcessStatus.class,
      names = {"RUNNING", "CANCELING"})
  void trackedRemoteRetiresOnlyAfterCommittedCancellation(ProcessStatus status) {
    save(
        cursor(ControlPhase.DRAINING, ExecutionMode.EXTERNAL_ASYNC_ENGINE)
            .withCancelRequested(status == ProcessStatus.RUNNING));
    row(pid, "sync", "available", "SYNC_METADATA", status);
    protect("available");
    setStatus(OptimizingStatus.PENDING);
    when(external.isTracked(id, pid)).thenReturn(true);
    when(external.retireProcess(id, pid))
        .thenAnswer(
            call -> {
              assertFalse(NestedSqlSession.hasActiveSession());
              assertEquals(ProcessStatus.CLOSED, db.process(pid).getStatus());
              assertEquals(ControlPhase.IDLE, saved().getPhase());
              assertProtection(false);
              return true;
            });
    assertTrue(clear("remote termination verified"));
    verify(external).retireProcess(id, pid);
    assertEquals(OptimizingStatus.PENDING.getCode(), statusCode());
  }

  @Test
  void failedOverrideDoesNotRetireTrackedRemote() {
    seed(ControlPhase.DRAINING, ExecutionMode.EXTERNAL_ASYNC_ENGINE);
    row(pid, "sync", "available", "SYNC_METADATA", ProcessStatus.CANCELING);
    protect("available");
    when(external.isTracked(id, pid)).thenReturn(true);
    assertReleaseFailure();
    verify(external, never()).retireProcess(id, pid);
    assertEquals(ProcessStatus.CANCELING, db.process(pid).getStatus());
    assertProtection(true);
  }

  @Test
  void foreignLocalOwnerIsReportedUntilCleared() {
    save(
        cursor(ControlPhase.EXECUTING, ExecutionMode.LOCAL_AMS_MAINTENANCE)
            .withLocalExecution("other", "old", 1L, 0, false));
    new FencedTableTransaction()
        .execute(
            id,
            EPOCH,
            session -> new EpochShardCoordinator().bindLocalWorker(session, id, pid, EPOCH));
    row(pid, "sync", "LOCAL_AMS", "SYNC_METADATA");
    assertEquals(Collections.singletonMap(pid, Reason.FOREIGN_LOCAL_HANDOFF), anomalies());
    assertTrue(
        recovery.inspectRecoveryAnomalies(id, TableFormat.ICEBERG, "other", "old").isEmpty());
    assertTrue(clear("verified handoff"));
    assertNull(state(EpochShardCoordinator.LOCAL_WORKER_KEY));
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void clearingOptimizerCursorOrLastOwnerRestoresIdleStatus(boolean withCursor) {
    db.createRunningProcess(id, pid);
    if (withCursor) {
      ActionDescriptor rewrite =
          ActionDescriptor.builder(TableActionClass.REWRITE_DATA, "MAJOR", ActionUrgency.REWRITE)
              .build();
      save(
          LifecycleCheckpoint.initial(envelope)
              .recovered(
                  ControlPhase.DRAINING, pid, rewrite, VERSION, ExecutionMode.OPTIMIZER_TASKS));
    } else {
      bindOptimizerOwner();
    }
    setStatus(OptimizingStatus.COMMITTING);
    bindReceipt(false);
    addTask();
    long other = db.createTable("foreign-" + pid, EPOCH).getId();
    assertFalse(recovery.forceClearRecoveryAnomaly(other, EPOCH, pid, "wrong table"));
    assertUnfinished(1);
    assertTrue(clear("verified stopped"));
    assertEquals("0", state("process_id").getStateValue());
    assertEquals(OptimizingStatus.IDLE.getCode(), statusCode());
    assertUnfinished(0);
    assertFalse(receipts.loadOrGetReceipt(id).isBound());
    assertEquals(ProcessStatus.CLOSED, db.process(pid).getStatus());
  }

  @Test
  void clearingLegacyOwnerWithRemainingBlockerPreservesOptimizingStatus() {
    db.createRunningProcess(id, pid);
    db.createRunningProcess(id, pid + 1);
    bindOptimizerOwner();
    setStatus(OptimizingStatus.MAJOR_OPTIMIZING);
    assertTrue(clear("verified stopped"));
    assertEquals("0", state("process_id").getStateValue());
    assertEquals(OptimizingStatus.MAJOR_OPTIMIZING.getCode(), statusCode());
    assertEquals(ProcessStatus.RUNNING, db.process(pid + 1).getStatus());
  }

  private void bindOptimizerOwner() {
    long version = state("process_id").getStateVersion();
    db.write(
        TableRuntimeMapper.class,
        mapper ->
            assertEquals(
                1, mapper.setStateValueIfVersion(id, "process_id", version, Long.toString(pid))));
  }

  @Test
  void failureDuringReleaseRollsBackTheWholeOverride() {
    db.createRunningProcess(id, pid);
    seed(ControlPhase.DRAINING, ExecutionMode.OPTIMIZER_TASKS);
    protect("AMORO");
    bindReceipt(false);
    addTask();
    assertReleaseFailure();
    assertEquals(ProcessStatus.RUNNING, db.process(pid).getStatus());
    assertEquals(ControlPhase.DRAINING, saved().getPhase());
    assertEquals(pid, new CommitReceiptStore().loadOrGetReceipt(id).getProcessId());
    assertProtection(true);
    assertUnfinished(1);
  }

  private void assertReleaseFailure() {
    ActionLaneStore failing = spy(lanes);
    IllegalStateException error = new IllegalStateException("release failed");
    doThrow(error).when(failing).removeLane(id, pid, EPOCH);
    ProcessRecovery attempt =
        new ProcessRecovery(pins, failing, receipts, external, name -> null, Configurations::new);
    assertSame(
        error,
        assertThrows(
            IllegalStateException.class,
            () -> attempt.forceClearRecoveryAnomaly(id, EPOCH, pid, "stopped")));
  }

  @Test
  void admissionStopPreservesDueEvaluationAndNoDispatcherSettlesCold() {
    when(plugin.evaluateAll(any())).thenReturn(Collections.singletonList(evaluate(SYNC)));
    controller.evaluateAfterMs = 0L;
    step();
    assertEquals(ControlPhase.EVALUATING, controller.checkpoint.getPhase());
    transitions.setAdmissionStopped(() -> true);
    step();
    assertEquals(ControlPhase.IDLE, controller.checkpoint.getPhase());
    assertTrue(controller.evaluateAfterMs <= System.currentTimeMillis());
    verify(plugin, never()).evaluateAll(any());
    transitions.setAdmissionStopped(() -> false);
    step();
    assertEquals(ControlPhase.EVALUATING, controller.checkpoint.getPhase());
    assertEquals(COLD, step().nextDelayNanos());
    assertEquals(ControlPhase.IDLE, saved().getPhase());
    assertEquals(COLD, step().nextDelayNanos());
    verify(plugin).evaluateAll(any());
  }

  @Test
  void admissionStopDuringPluginEvaluationAlsoRestoresDueTime() {
    AtomicBoolean stopped = new AtomicBoolean();
    transitions.setAdmissionStopped(stopped::get);
    when(plugin.evaluateAll(any()))
        .thenAnswer(
            call -> {
              stopped.set(true);
              return Collections.singletonList(evaluate(SYNC));
            });
    evaluateDue();
    assertEquals(ControlPhase.IDLE, controller.checkpoint.getPhase());
    assertTrue(controller.evaluateAfterMs <= System.currentTimeMillis());
    assertProtection(false);
  }

  @Test
  void ungrantedDemandRotatesToDifferentCapabilityAndHonorsItsGrant() {
    controller.bindOptimizingGroup(group, null, () -> true);
    when(plugin.evaluateAll(any())).thenReturn(Arrays.asList(evaluate(SYNC), evaluate(GPU)));
    evaluateDue();
    assertEquals(GPU, saved().getAction());
    verify(group)
        .registerPendingCapabilities(
            eq(envelope),
            eq(runtime),
            eq(
                new LinkedHashSet<>(
                    Arrays.asList(CapabilityTag.GPU_VECTOR, CapabilityTag.CPU_GENERAL))),
            eq(GPU.getUrgency().weight()),
            any(),
            any());
    evaluateDue();
    assertEquals(SYNC, saved().getAction());
    verify(group)
        .registerPendingCapabilities(
            eq(envelope),
            eq(runtime),
            eq(
                new LinkedHashSet<>(
                    Arrays.asList(CapabilityTag.CPU_GENERAL, CapabilityTag.GPU_VECTOR))),
            eq(SYNC.getUrgency().weight()),
            any(),
            any());
    assertProtection(false);
    when(group.hasPlanningGrant(id)).thenReturn(true);
    evaluateDue();
    assertEquals(ControlPhase.PLANNING, saved().getPhase());
    assertEquals(SYNC, saved().getAction());
  }

  @Test
  @SuppressWarnings("unchecked")
  void multiCapabilityPendingGrantsAndPlansMatchingCpuActionOnFirstPoll() throws Exception {
    ManagedReadyProcessRing ready = new ManagedReadyProcessRing();
    PlanningAdmissionCoordinator planning =
        new PlanningAdmissionCoordinator(new PlanningMemoryBudget(128 * 1024), ready);
    OptimizingGroupCoordinator realGroup =
        spy(
            new OptimizingGroupCoordinator(
                "group",
                new OptimizingGroupCoordinator.Config(1, 1, 0, 0, false, null),
                planning,
                ready,
                new OwnerReconciler(receipts, System::currentTimeMillis),
                null,
                null,
                commits,
                null));
    AtomicBoolean woken = new AtomicBoolean();
    AmoroTable<?> target = db.table(identifier);
    TableLifecycleController realController =
        new TableLifecycleController(
            envelope,
            runtime,
            plugin,
            () -> target,
            () -> EPOCH,
            () -> false,
            ignored -> woken.set(true),
            transitions);
    realController.checkpoint = LifecycleCheckpoint.initial(envelope);
    realController.bindOptimizingGroup(realGroup, null, () -> true);
    when(plugin.evaluateAll(any())).thenReturn(Arrays.asList(evaluate(GPU), evaluate(SYNC)));
    when(plugin.plan(any()))
        .thenAnswer(
            invocation -> {
              ActionPlanContext ctx = invocation.getArgument(0);
              return TableActionPlan.optimizerTasks(
                  SYNC,
                  VERSION,
                  ctx.getProcessId(),
                  false,
                  Collections.singletonList(task()),
                  Collections.emptyMap(),
                  Collections.emptyMap(),
                  0);
            });
    try {
      realController.evaluateAfterMs = 0L;
      assertEquals(TransitionResult.UNCOMPLETED, transitions.step(realController).transition());
      assertEquals(ControlPhase.EVALUATING, realController.checkpoint.getPhase());
      transitions.step(realController);
      assertEquals(GPU, saved().getAction());

      ArgumentCaptor<Set<CapabilityTag>> capsCaptor = ArgumentCaptor.forClass(Set.class);
      verify(realGroup)
          .registerPendingCapabilities(
              eq(envelope),
              eq(runtime),
              capsCaptor.capture(),
              eq(GPU.getUrgency().weight()),
              any(),
              any());
      assertEquals(
          Arrays.asList(CapabilityTag.GPU_VECTOR, CapabilityTag.CPU_GENERAL),
          new ArrayList<>(capsCaptor.getValue()));

      assertNull(
          realGroup.pollTask(Collections.singleton(CapabilityTag.CPU_GENERAL), "cpu-worker", 1, 0));
      assertTrue(woken.get());
      assertEquals(CapabilityTag.CPU_GENERAL, realGroup.grantedCapability(id));
      assertTrue(realGroup.hasPlanningGrant(id));

      assertEquals(TransitionResult.UNCOMPLETED, transitions.step(realController).transition());
      assertEquals(ControlPhase.EVALUATING, realController.checkpoint.getPhase());
      assertEquals(TransitionResult.UNCOMPLETED, transitions.step(realController).transition());
      assertEquals(ControlPhase.PLANNING, saved().getPhase());
      assertEquals(SYNC, saved().getAction());
      assertEquals(TransitionResult.UNCOMPLETED, transitions.step(realController).transition());
      assertEquals(ControlPhase.EXECUTING, saved().getPhase());
      assertEquals(SYNC, saved().getAction());
      verify(plugin).plan(argThat(ctx -> SYNC.equals(ctx.getDescriptor())));

      OptimizingTask polled =
          realGroup.pollTask(Collections.singleton(CapabilityTag.CPU_GENERAL), "cpu-worker", 1, 0);
      assertNotNull(polled);
      assertEquals(pid, polled.getTaskId().getProcessId());
    } finally {
      realGroup.close();
    }
  }

  @Test
  void starvationWinsOverUrgencyAndRotationDoesNotSkipSameCapabilitySibling() {
    controller.bindOptimizingGroup(group, null, () -> true);
    ActionDescriptor other = action("second", CapabilityTag.GPU_VECTOR, ActionUrgency.INDEX);
    when(plugin.evaluateAll(any()))
        .thenReturn(Arrays.asList(evaluate(GPU), evaluate(other), evaluate(SYNC)));
    controller.checkpoint =
        controller.checkpoint.withActionSchedule(
            LifecycleCheckpoint.actionKey(SYNC), ActionScheduleState.of(1L, 1L, 0, 0, 0));
    for (ActionDescriptor expected : Arrays.asList(SYNC, GPU, other, SYNC)) {
      evaluateDue();
      assertEquals(expected, saved().getAction());
    }
  }

  @Test
  void unbindDropsStartupRecoveryAndForgetRemovesOnlyTheDetachedTable() throws Exception {
    controller.bindOptimizingGroup(
        group,
        () -> {
          throw new AssertionError("retired recovery supplier invoked");
        },
        () -> true);
    transitions.unbindOptimizingGroup(controller);
    assertNull(controller.group);
    controller.checkpoint = null;
    assertEquals(0L, controller.recoverAtStartup());
    verify(group).withdrawPending(envelope);

    row(pid, "sync", "unavailable", "SYNC_METADATA");
    seed(ControlPhase.EXECUTING, ExecutionMode.EXTERNAL_ASYNC_ENGINE);
    transitions.restore(controller);
    Field field = TableTransitions.class.getDeclaredField("admittedProcessIds");
    field.setAccessible(true);
    Set<?> admitted = (Set<?>) field.get(transitions);
    transitions.forgetAdmittedTable(id + 1);
    assertTrue(admitted.contains(pid));
    transitions.forgetAdmittedTable(id);
    transitions.forgetAdmittedTable(id);
    assertFalse(admitted.contains(pid));
  }

  @Test
  void legacyBarrierExternalCancelKeepsCheckpointCancelRequestedFalse() throws Exception {
    long pidA = pid;
    long pidB = pid + 1;
    row(pidA, "job-A", "sync", "available", "SYNC_METADATA", ProcessStatus.RUNNING);
    row(pidB, "job-B", "sync", "available", "SYNC_METADATA", ProcessStatus.RUNNING);
    when(engine.tryCancelTableProcess(any(), eq("job-A"))).thenReturn(ProcessStatus.CANCELING);
    when(engine.getStatusInfo("job-A")).thenReturn(ProcessStatusInfo.of(ProcessStatus.RUNNING));
    when(engine.getStatusInfo("job-B")).thenReturn(ProcessStatusInfo.of(ProcessStatus.RUNNING));

    BoundedAsyncStagePools pools = new BoundedAsyncStagePools(1, 1, 2, 32, 1, 16);
    AsyncExternalActionTracker tracker =
        new AsyncExternalActionTracker(pools, 20, 1_000, System::nanoTime, new long[] {5, 10, 15});
    try {
      TableTransitions realTransitions =
          new TableTransitions(
              pins,
              lanes,
              receipts,
              commits,
              null,
              tracker,
              pools,
              name -> "available".equals(name) ? engine : null,
              () -> pid + 2,
              COLD);
      realTransitions.enableUnifiedMaintenance(null, new LifecycleMetrics(), new Configurations());
      AmoroTable<?> target = db.table(identifier);
      TableLifecycleController realController =
          new TableLifecycleController(
              envelope,
              runtime,
              plugin,
              () -> target,
              () -> EPOCH,
              () -> false,
              ignored -> {},
              realTransitions);
      assertEquals(0L, realController.recoverAtStartup());
      assertTrue(saved().isLegacyRecoveryBarrierActive());
      assertEquals(pidA, saved().getProcessId());
      assertFalse(saved().isCancelRequested());
      assertTrue(tracker.isTracked(id, pidA));
      assertTrue(tracker.isTracked(id, pidB));

      UnifiedProcessCancelService cancelService =
          UnifiedProcessCancelService.builder()
              .shardOwnershipVerifier(tableId -> true)
              .actionLaneStore(lanes)
              .versionPinStore(pins)
              .remoteProcessCanceller(tracker::cancelProcess)
              .tableMailboxWaker(ignored -> {})
              .build();
      cancelService.cancel(id, pidA);

      long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
      while (System.nanoTime() < deadline) {
        if (db.process(pidA).getStatus() == ProcessStatus.CANCELING
            && ProcessRecoveryEvidence.CANCELING.equals(saved().getRemoteSubmitState())) {
          break;
        }
        Thread.sleep(10L);
      }

      verify(engine).tryCancelTableProcess(any(), eq("job-A"));
      verify(engine, never()).tryCancelTableProcess(any(), eq("job-B"));
      LifecycleCheckpoint barrier = saved();
      assertTrue(barrier.isLegacyRecoveryBarrierActive());
      assertEquals(ProcessRecoveryEvidence.CANCELING, barrier.getRemoteSubmitState());
      assertFalse(barrier.isCancelRequested());
      assertEquals(ProcessStatus.CANCELING, db.process(pidA).getStatus());
      assertEquals(ProcessStatus.RUNNING, db.process(pidB).getStatus());
    } finally {
      tracker.close();
      pools.close();
    }
  }

  private static ActionDescriptor action(
      String name, CapabilityTag capability, ActionUrgency urgency) {
    return ActionDescriptor.builder(TableActionClass.SYNC_METADATA, name, urgency)
        .requiredCapability(capability)
        .build();
  }

  private static TableActionEvaluation evaluate(ActionDescriptor action) {
    return TableActionEvaluation.necessaryWithRequirement(
        action,
        VERSION,
        VERSION,
        ExecutionRequirement.optimizerTasks(action.getRequiredCapability()));
  }

  private void evaluateDue() {
    controller.evaluateAfterMs = 0L;
    assertEquals(TransitionResult.UNCOMPLETED, step().transition());
    assertEquals(ControlPhase.EVALUATING, controller.checkpoint.getPhase());
    step();
  }

  private ReconcileResult step() {
    return transitions.step(controller);
  }

  private LifecycleCheckpoint cursor(ControlPhase phase, ExecutionMode mode) {
    return LifecycleCheckpoint.initial(envelope).recovered(phase, pid, SYNC, VERSION, mode);
  }

  private void seed(ControlPhase phase, ExecutionMode mode) {
    save(cursor(phase, mode));
  }

  private void save(LifecycleCheckpoint value) {
    db.write(
        TableRuntimeMapper.class,
        mapper -> mapper.saveState(id, TableTransitions.STATE_KEY, value.encode()));
    controller.checkpoint = saved();
    envelope.projectManagedNonOptimizingProcess(
        envelope.getSpecGeneration(),
        EPOCH,
        value.getProcessId(),
        value.getPhase(),
        value.getMode());
  }

  private TableRuntimeState state(String key) {
    return db.read(TableRuntimeMapper.class, mapper -> mapper.getCurrentState(id, key));
  }

  private LifecycleCheckpoint saved() {
    return LifecycleCheckpoint.decode(state(TableTransitions.STATE_KEY));
  }

  private int statusCode() {
    return db.read(TableRuntimeMapper.class, mapper -> mapper.selectRuntime(id)).getStatusCode();
  }

  private void setStatus(OptimizingStatus status) {
    db.write(
        TableRuntimeMapper.class,
        mapper -> {
          TableRuntimeMeta meta = mapper.selectRuntime(id);
          meta.setStatusCode(status.getCode());
          assertEquals(1, mapper.updateRuntimeIfVersion(meta, EPOCH, meta.getStateVersion()));
        });
    assertEquals(status.getCode(), statusCode());
  }

  private void row(long processId, String type, String engine, String actionClass) {
    row(processId, type, engine, actionClass, ProcessStatus.RUNNING);
  }

  private void row(
      long processId, String type, String engine, String actionClass, ProcessStatus status) {
    row(processId, "job", type, engine, actionClass, status);
  }

  private void row(
      long processId,
      String externalId,
      String type,
      String engine,
      String actionClass,
      ProcessStatus status) {
    db.write(
        TableProcessMapper.class,
        mapper ->
            mapper.insertProcessWithActionClass(
                id,
                processId,
                externalId,
                status,
                type,
                "executing",
                engine,
                0,
                1L,
                Collections.emptyMap(),
                Collections.emptyMap(),
                actionClass));
  }

  private void pin() {
    pins.addPin(id, VersionPin.of(pid, SYNC.getActionClass(), 41L, 100L, 1L), EPOCH);
  }

  private void protect(String engine) {
    lanes.registerLane(
        id,
        new ActionLaneEntry(
            pid, SYNC.getActionClass(), SYNC.getActionName(), SYNC.getUrgency(), engine, null, 1L),
        EPOCH);
    pin();
  }

  private void assertProtection(boolean held) {
    assertEquals(held ? 1 : 0, new VersionPinStore().loadOrGetActivePins(id).size());
    assertEquals(held ? 1 : 0, new ActionLaneStore().loadOrGetActiveLanes(id).size());
  }

  private void bindReceipt(boolean inFlight) {
    receipts.bindEmpty(id, CommitReceipt.empty(pid, EPOCH, "token", 1L), EPOCH);
    if (inFlight) {
      receipts.markInFlight(id, pid, EPOCH, "token", 2L, EPOCH);
    }
  }

  private RewriteStageTask task() {
    RewriteFilesInput input =
        new RewriteFilesInput(
            new DataFile[0], new DataFile[0], new ContentFile<?>[0], new ContentFile<?>[0], null);
    return new RewriteStageTask(id, "", input, new HashMap<>());
  }

  private void addTask() {
    TaskRuntime<RewriteStageTask> task = new TaskRuntime<>(new OptimizingTaskId(pid, 1), task());
    db.write(
        OptimizingProcessMapper.class,
        mapper -> mapper.insertTaskRuntimes(Collections.singletonList(task)));
  }

  private void assertUnfinished(int expected) {
    int actual =
        db.read(OptimizingProcessMapper.class, mapper -> mapper.countUnfinishedTasks(id, pid));
    assertEquals(expected, actual);
  }

  private boolean clear(String reason) {
    return recovery.forceClearRecoveryAnomaly(id, EPOCH, pid, reason);
  }

  private Map<Long, Reason> anomalies() {
    return recovery.inspectRecoveryAnomalies(id, TableFormat.ICEBERG, "node", "incarnation")
        .stream()
        .collect(Collectors.toMap(RecoveryAnomaly::getProcessId, RecoveryAnomaly::getReason));
  }
}
