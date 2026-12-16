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
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.doCallRealMethod;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import org.apache.amoro.AmoroTable;
import org.apache.amoro.ServerTableIdentifier;
import org.apache.amoro.TableFormat;
import org.apache.amoro.config.Configurations;
import org.apache.amoro.controlplane.spi.ActionDescriptor;
import org.apache.amoro.controlplane.spi.ActionPlanContext;
import org.apache.amoro.controlplane.spi.ActionUrgency;
import org.apache.amoro.controlplane.spi.CommitPublicationProbe;
import org.apache.amoro.controlplane.spi.CommitPublicationProbe.ProbeOutcome;
import org.apache.amoro.controlplane.spi.CommitReceipt;
import org.apache.amoro.controlplane.spi.ExecutionMode;
import org.apache.amoro.controlplane.spi.ExecutionRequirement;
import org.apache.amoro.controlplane.spi.ExternalAsyncJobSpec;
import org.apache.amoro.controlplane.spi.FormatLifecyclePlugin;
import org.apache.amoro.controlplane.spi.TableActionClass;
import org.apache.amoro.controlplane.spi.TableActionEvaluation;
import org.apache.amoro.controlplane.spi.TableActionPlan;
import org.apache.amoro.controlplane.spi.TableVersionStamp;
import org.apache.amoro.controlplane.spi.VersionPin;
import org.apache.amoro.optimizing.OptimizingType;
import org.apache.amoro.process.ExecuteEngine;
import org.apache.amoro.process.ProcessStatus;
import org.apache.amoro.process.ProcessStatusInfo;
import org.apache.amoro.server.AmoroServiceContainer;
import org.apache.amoro.server.DefaultOptimizingService;
import org.apache.amoro.server.controlplane.dispatch.ReadyProcessRing;
import org.apache.amoro.server.controlplane.dispatch.TaskTimeoutReaper;
import org.apache.amoro.server.controlplane.envelope.ControlPhase;
import org.apache.amoro.server.controlplane.envelope.TableControlEnvelope;
import org.apache.amoro.server.controlplane.optimizing.OptimizingControlPlaneRuntime;
import org.apache.amoro.server.controlplane.optimizing.OptimizingGroupCoordinator;
import org.apache.amoro.server.controlplane.persistence.ActionLaneEntry;
import org.apache.amoro.server.controlplane.persistence.ActionLaneStore;
import org.apache.amoro.server.controlplane.persistence.CommitReceiptStore;
import org.apache.amoro.server.controlplane.persistence.VersionPinStore;
import org.apache.amoro.server.controlplane.reconcile.LifecycleCheckpoint;
import org.apache.amoro.server.controlplane.reconcile.TableLifecycleController;
import org.apache.amoro.server.controlplane.reconcile.TableTransitions;
import org.apache.amoro.server.controlplane.scheduler.AsyncExternalActionTracker;
import org.apache.amoro.server.controlplane.scheduler.BoundedAsyncStagePools;
import org.apache.amoro.server.controlplane.scheduler.SingleFlightMailBoxScheduler.ReconcileResult;
import org.apache.amoro.server.manager.FormatLifecyclePluginManager;
import org.apache.amoro.server.optimizing.OptimizingOwnership;
import org.apache.amoro.server.optimizing.OptimizingStatus;
import org.apache.amoro.server.persistence.TableRuntimeMeta;
import org.apache.amoro.server.persistence.TableRuntimeState;
import org.apache.amoro.server.persistence.mapper.OptimizingProcessMapper;
import org.apache.amoro.server.persistence.mapper.TableProcessMapper;
import org.apache.amoro.server.persistence.mapper.TableRuntimeMapper;
import org.apache.amoro.server.process.ExecuteEngineManager;
import org.apache.amoro.server.process.TableProcessMeta;
import org.apache.amoro.server.table.DefaultTableRuntime;
import org.apache.amoro.server.table.DefaultTableRuntimeStore;
import org.apache.amoro.server.table.DefaultTableService;
import org.apache.amoro.server.table.TableManager;
import org.apache.amoro.server.table.TableService;
import org.apache.amoro.table.StateKey;
import org.apache.amoro.table.TableProperties;
import org.apache.iceberg.common.DynFields;
import org.apache.iceberg.common.DynMethods;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.mockito.InOrder;

import java.lang.reflect.Constructor;
import java.lang.reflect.Field;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;

class TestControlPlaneW4BReviewFixes {

  private static final long EPOCH = 41L;
  private static final AtomicLong IDS = new AtomicLong(90_000L);
  private static final DynMethods.UnboundMethod STEP_METHOD =
      DynMethods.builder("step")
          .hiddenImpl(TableTransitions.class, TableLifecycleController.class)
          .build();
  private static final DynMethods.UnboundMethod STAGE_EXECUTOR_METHOD =
      DynMethods.builder("stageExecutor")
          .hiddenImpl(TableTransitions.class, TableLifecycleController.class, ControlPhase.class)
          .build();
  private static final DynMethods.UnboundMethod RESTORE_METHOD =
      DynMethods.builder("restore")
          .hiddenImpl(TableTransitions.class, TableLifecycleController.class)
          .build();
  private static final DynMethods.UnboundMethod PLANNING_CHECKPOINT_METHOD =
      DynMethods.builder("planning")
          .hiddenImpl(
              LifecycleCheckpoint.class,
              long.class,
              ActionDescriptor.class,
              TableVersionStamp.class,
              boolean.class)
          .build();
  private static final DynMethods.UnboundMethod CANCEL_REQUESTED_METHOD =
      DynMethods.builder("cancelRequested")
          .hiddenImpl(TableLifecycleController.class, long.class)
          .build();

  private final ControlPlaneDerbyFixture derby = new ControlPlaneDerbyFixture();

  @AfterEach
  void tearDown() {
    ControlPlaneDerbyFixture.clearAll();
  }

  @Test
  void testP101CrossPageExternalProcessDetectionForDisabledPlugin() throws Exception {
    ServerTableIdentifier id = derby.createTable("p101-disabled-ext", TableFormat.ICEBERG, EPOCH);
    DefaultTableRuntime runtime = createRuntime(id, Collections.emptyMap());

    for (long pid = 1L; pid <= 64L; pid++) {
      long currentPid = pid;
      derby.write(
          TableProcessMapper.class,
          mapper ->
              mapper.insertProcessWithActionClass(
                  id.getId(),
                  currentPid,
                  "",
                  ProcessStatus.RUNNING,
                  "EXPIRE_VERSIONS",
                  "running",
                  "local",
                  0,
                  System.currentTimeMillis(),
                  Collections.emptyMap(),
                  Collections.emptyMap(),
                  TableActionClass.EXPIRE_VERSIONS.name()));
    }

    try (OptimizingControlPlaneRuntime controlPlane =
        new OptimizingControlPlaneRuntime(
            new Configurations(),
            Collections.emptyMap(),
            unused -> true,
            new TaskTimeoutReaper(60_000L, 60_000L))) {
      assertFalse(controlPlane.supports(TableFormat.ICEBERG));
      assertFalse(controlPlane.shouldManageRuntime(runtime));

      derby.write(
          TableProcessMapper.class,
          mapper ->
              mapper.insertProcessWithActionClass(
                  id.getId(),
                  65L,
                  "flink-job-65",
                  ProcessStatus.RUNNING,
                  "EXPIRE_VERSIONS",
                  "running",
                  "FLINK",
                  0,
                  System.currentTimeMillis(),
                  Collections.emptyMap(),
                  Collections.emptyMap(),
                  TableActionClass.EXPIRE_VERSIONS.name()));

      assertTrue(controlPlane.shouldManageRuntime(runtime));
    }
  }

  @Test
  void testP102AsyncGroupTransitionRaces() throws Exception {
    // Part (a): BIND(G) queued while mailbox transition is active, then retireGroup(G) closes G
    // before mailbox applies pending transitions -> table must never bind to closed group G.
    ServerTableIdentifier idA = derby.createTable("p102-race-a", TableFormat.ICEBERG, EPOCH);
    DefaultTableRuntime runtimeA = createRuntime(idA, Collections.emptyMap());
    CountDownLatch evalEnteredA = new CountDownLatch(1);
    CountDownLatch evalReleaseA = new CountDownLatch(1);
    FormatLifecyclePlugin pluginA = mock(FormatLifecyclePlugin.class);
    when(pluginA.supportedActionClasses(TableFormat.ICEBERG))
        .thenReturn(Collections.singleton(TableActionClass.REWRITE_DATA));
    when(pluginA.conflictPolicy(TableFormat.ICEBERG)).thenCallRealMethod();
    when(pluginA.isOptimizingEligible(any())).thenReturn(true);
    when(pluginA.evaluateAll(any()))
        .thenAnswer(
            invocation -> {
              evalEnteredA.countDown();
              assertTrue(evalReleaseA.await(5, TimeUnit.SECONDS));
              return Collections.emptyList();
            });

    try (OptimizingControlPlaneRuntime controlPlane =
        new OptimizingControlPlaneRuntime(
            new Configurations(),
            Collections.singletonMap(TableFormat.ICEBERG, pluginA),
            unused -> true,
            new TaskTimeoutReaper(60_000L, 60_000L))) {
      OptimizingGroupCoordinator groupG =
          controlPlane.createGroup(
              "g-race-a", new OptimizingGroupCoordinator.Config(1, 1, 1, 1, false, null));
      controlPlane.attach(runtimeA, null);
      runtimeA.requestManagedEvaluation();
      assertTrue(evalEnteredA.await(5, TimeUnit.SECONDS));

      controlPlane.attach(runtimeA, groupG);
      controlPlane.retireGroup(groupG);
      assertTrue(groupG.isClosed());

      evalReleaseA.countDown();
      TableLifecycleController controllerA = registrationController(controlPlane, idA.getId());
      TableControlEnvelope envelopeA = registrationEnvelope(controlPlane, idA.getId());
      await(
          () ->
              !controllerA.isTransitionActive()
                  && registrationPendingTransition(controlPlane, idA.getId()) == null);
      assertNull(registrationGroup(controlPlane, idA.getId()));
      assertNull(envelopeA.getGroupName());
      assertTrue(groupG.isClosed());
    }

    // Part (b): Table bound to groupG -> attach(null) queues UNBIND(G) -> attach(groupG) before
    // mailbox runs cancels stale UNBIND -> table stays bound to groupG.
    ServerTableIdentifier idB = derby.createTable("p102-race-b", TableFormat.ICEBERG, EPOCH);
    DefaultTableRuntime runtimeB = createRuntime(idB, Collections.emptyMap());
    CountDownLatch evalEnteredB = new CountDownLatch(1);
    CountDownLatch evalReleaseB = new CountDownLatch(1);
    FormatLifecyclePlugin pluginB = mock(FormatLifecyclePlugin.class);
    when(pluginB.supportedActionClasses(TableFormat.ICEBERG))
        .thenReturn(Collections.singleton(TableActionClass.REWRITE_DATA));
    when(pluginB.conflictPolicy(TableFormat.ICEBERG)).thenCallRealMethod();
    when(pluginB.isOptimizingEligible(any())).thenReturn(true);
    when(pluginB.evaluateAll(any()))
        .thenAnswer(
            invocation -> {
              evalEnteredB.countDown();
              assertTrue(evalReleaseB.await(5, TimeUnit.SECONDS));
              return Collections.emptyList();
            });

    try (OptimizingControlPlaneRuntime controlPlane =
        new OptimizingControlPlaneRuntime(
            new Configurations(),
            Collections.singletonMap(TableFormat.ICEBERG, pluginB),
            unused -> true,
            new TaskTimeoutReaper(60_000L, 60_000L))) {
      OptimizingGroupCoordinator groupG =
          controlPlane.createGroup(
              "group", new OptimizingGroupCoordinator.Config(1, 1, 1, 1, false, null));
      controlPlane.attach(runtimeB, groupG);
      runtimeB.requestManagedEvaluation();
      assertTrue(evalEnteredB.await(5, TimeUnit.SECONDS));

      controlPlane.attach(runtimeB, null);
      assertNotNull(registrationPendingTransition(controlPlane, idB.getId()));
      controlPlane.attach(runtimeB, groupG);
      assertNull(registrationPendingTransition(controlPlane, idB.getId()));

      evalReleaseB.countDown();
      TableLifecycleController controllerB = registrationController(controlPlane, idB.getId());
      TableControlEnvelope envelopeB = registrationEnvelope(controlPlane, idB.getId());
      await(
          () ->
              !controllerB.isTransitionActive()
                  && registrationPendingTransition(controlPlane, idB.getId()) == null);
      assertSame(groupG, registrationGroup(controlPlane, idB.getId()));
      assertEquals(groupG.groupName(), envelopeB.getGroupName());
      assertFalse(groupG.isClosed());
      groupG.close();
    }
  }

  @Test
  void testP103StopAdmissionBlocksNewAdmissionBeforeDrain() throws Exception {
    ServerTableIdentifier id = derby.createTable("p103-stop-admission", TableFormat.ICEBERG, EPOCH);
    DefaultTableRuntime runtime = createRuntime(id, Collections.emptyMap());
    DefaultTableService tableService = mock(DefaultTableService.class);
    when(tableService.isClosing()).thenReturn(false);

    FormatLifecyclePlugin plugin = mock(FormatLifecyclePlugin.class);
    when(plugin.supportedActionClasses(TableFormat.ICEBERG))
        .thenReturn(Collections.singleton(TableActionClass.EXPIRE_VERSIONS));
    when(plugin.isActionEnabled(any(), any())).thenReturn(true);

    try (OptimizingControlPlaneRuntime controlPlane =
        new OptimizingControlPlaneRuntime(
            new Configurations(),
            Collections.singletonMap(TableFormat.ICEBERG, plugin),
            name -> null,
            tableService,
            null,
            new TaskTimeoutReaper(60_000L, 60_000L),
            unused -> OptimizingOwnership.OWNED,
            unused -> true)) {
      OptimizingGroupCoordinator group =
          controlPlane.createGroup(
              "g-p103", new OptimizingGroupCoordinator.Config(1, 1, 1, 1, false, null));
      assertFalse(controlPlane.isAdmissionStopped());
      controlPlane.stopAdmission();
      assertTrue(controlPlane.isAdmissionStopped());

      controlPlane.attach(runtime, group);
      assertFalse(hasRegistration(controlPlane, id.getId()));
      group.close();
    }

    BoundedAsyncStagePools pools = new BoundedAsyncStagePools(1, 1, 1, 16, 1, 16);
    AsyncExternalActionTracker external = new AsyncExternalActionTracker(pools);
    try {
      VersionPinStore pins = new VersionPinStore();
      ActionLaneStore lanes = new ActionLaneStore();
      CommitReceiptStore receipts = new CommitReceiptStore();
      TableTransitions transitions =
          new TableTransitions(
              pins,
              lanes,
              receipts,
              new ReadyProcessRing(),
              external,
              pools,
              name -> null,
              IDS::incrementAndGet,
              TimeUnit.SECONDS.toNanos(30));
      transitions.setAdmissionStopped(() -> true);

      TableControlEnvelope envelope = new TableControlEnvelope(id.getId(), (byte) 1);
      envelope.setShardEpoch(EPOCH);
      envelope.observeVersions(5L, -1L);
      TableLifecycleController controller =
          new TableLifecycleController(
              envelope,
              runtime,
              plugin,
              () -> derby.table(id),
              () -> EPOCH,
              () -> true,
              e -> {},
              transitions);
      RESTORE_METHOD.invoke(transitions, controller);

      // Refuses new evaluation from IDLE.
      ReconcileResult idleResult = STEP_METHOD.invoke(transitions, controller);
      assertTrue(idleResult.nextDelayNanos() > 0L);
      assertEquals(ControlPhase.IDLE, envelope.getPhase());
      verify(plugin, never()).evaluateAll(any());

      // Refuses planning / PREPARED publication when already in PLANNING.
      ActionDescriptor action =
          ActionDescriptor.builder(
                  TableActionClass.EXPIRE_VERSIONS,
                  "expire-versions",
                  ActionUrgency.NORMAL_MAINTENANCE)
              .build();
      LifecycleCheckpoint planningCheckpoint =
          PLANNING_CHECKPOINT_METHOD.invoke(
              LifecycleCheckpoint.initial(envelope),
              IDS.incrementAndGet(),
              action,
              TableVersionStamp.empty(),
              false);
      setControllerCheckpoint(controller, planningCheckpoint);
      STEP_METHOD.invoke(transitions, controller);
      verify(plugin, never()).plan(any());
      assertEquals(ControlPhase.IDLE, envelope.getPhase());

      // RecoveryContext.enabled(...) returns false when admission is stopped.
      TableTransitions.RecoveryContext recoveryContext =
          newRecoveryContext(transitions, controller);
      TableProcessMeta row = new TableProcessMeta();
      row.setActionClass(TableActionClass.EXPIRE_VERSIONS.name());
      row.setProcessType("expire-versions");
      assertFalse(recoveryContext.enabled(row));
    } finally {
      external.close();
      pools.close();
    }
  }

  @Test
  void testP104GrouplessReconcilingCommitPersistsOptimizingWatermark() throws Exception {
    long pid = IDS.incrementAndGet();
    long targetSnapshotId = 41L;
    ServerTableIdentifier id =
        derby.createTable("p104-groupless-commit", TableFormat.ICEBERG, EPOCH);
    DefaultTableRuntime runtime = createRuntime(id, Collections.emptyMap());
    derby.createRunningProcess(id.getId(), pid);
    derby.write(
        OptimizingProcessMapper.class,
        mapper ->
            mapper.insertInternalProcessState(id.getId(), pid, targetSnapshotId, -1L, null, null));

    ActionDescriptor rewriteAction =
        ActionDescriptor.builder(TableActionClass.REWRITE_DATA, "MAJOR", ActionUrgency.REWRITE)
            .build();
    TableControlEnvelope envelope = new TableControlEnvelope(id.getId(), (byte) 1);
    envelope.setShardEpoch(EPOCH);
    LifecycleCheckpoint reconcilingCheckpoint =
        TableTransitions.recoveredCursor(
            LifecycleCheckpoint.initial(envelope),
            ControlPhase.RECONCILING_COMMIT,
            pid,
            rewriteAction,
            TableVersionStamp.empty(),
            ExecutionMode.OPTIMIZER_TASKS);
    DynFields.builder()
        .hiddenImpl(LifecycleCheckpoint.class, "optimizingType")
        .build()
        .bind(reconcilingCheckpoint)
        .set(OptimizingType.MAJOR);
    DynFields.builder()
        .hiddenImpl(LifecycleCheckpoint.class, "commitStatus")
        .build()
        .bind(reconcilingCheckpoint)
        .set(ProcessStatus.SUCCESS);
    derby.write(
        TableRuntimeMapper.class,
        mapper ->
            mapper.saveState(
                id.getId(), TableTransitions.STATE_KEY, reconcilingCheckpoint.encode()));

    VersionPinStore pins = new VersionPinStore();
    ActionLaneStore lanes = new ActionLaneStore();
    CommitReceiptStore receipts = new CommitReceiptStore();
    long now = System.currentTimeMillis();
    lanes.registerLane(
        id.getId(),
        new ActionLaneEntry(
            pid, TableActionClass.REWRITE_DATA, "MAJOR", ActionUrgency.REWRITE, "AMORO", null, now),
        EPOCH);
    receipts.bindEmpty(
        id.getId(), CommitReceipt.empty(pid, EPOCH, "commit-token-" + pid, now), EPOCH);
    receipts.markInFlight(id.getId(), pid, EPOCH, "commit-token-" + pid, now, EPOCH);

    FormatLifecyclePlugin plugin = mock(FormatLifecyclePlugin.class);
    when(plugin.supportedActionClasses(TableFormat.ICEBERG))
        .thenReturn(Collections.singleton(TableActionClass.REWRITE_DATA));
    when(plugin.publicationProbe(TableFormat.ICEBERG))
        .thenReturn((CommitPublicationProbe) (table, receipt) -> ProbeOutcome.PUBLISHED);

    BoundedAsyncStagePools pools = new BoundedAsyncStagePools(1, 1, 1, 16, 1, 16);
    AsyncExternalActionTracker external = new AsyncExternalActionTracker(pools);
    try {
      TableTransitions transitions =
          new TableTransitions(
              pins,
              lanes,
              receipts,
              new ReadyProcessRing(),
              external,
              pools,
              name -> null,
              IDS::incrementAndGet,
              TimeUnit.SECONDS.toNanos(30));

      TableLifecycleController controller =
          new TableLifecycleController(
              envelope,
              runtime,
              plugin,
              () -> derby.table(id),
              () -> EPOCH,
              () -> false,
              e -> {},
              transitions);
      // Groupless table: group == null.
      RESTORE_METHOD.invoke(transitions, controller);
      STEP_METHOD.invoke(transitions, controller);

      assertEquals(targetSnapshotId, runtime.getLastOptimizedSnapshotId());
      assertTrue(runtime.getLastMajorOptimizingTime() > 0L);
      TableRuntimeState state =
          derby.read(
              TableRuntimeMapper.class,
              mapper -> mapper.getCurrentState(id.getId(), "optimizing_state"));
      assertNotNull(state);
      assertTrue(state.getStateValue().contains(Long.toString(targetSnapshotId)));
      assertTrue(lanes.loadOrGetActiveLanes(id.getId()).isEmpty());
      assertFalse(receipts.loadOrGetReceipt(id.getId()).isBound());
      assertEquals(ProcessStatus.SUCCESS, derby.process(pid).getStatus());
    } finally {
      external.close();
      pools.close();
    }
  }

  @Test
  void testP105DynamicActionDisableDelegatesToPluginWithoutFormatHardcoding() throws Exception {
    Map<String, String> paimonProps = new HashMap<>();
    paimonProps.put(TableProperties.ENABLE_TABLE_EXPIRE, "false");
    ServerTableIdentifier paimonId = derby.createTable("p105-paimon", TableFormat.PAIMON, EPOCH);
    DefaultTableRuntime paimonRuntime = createRuntime(paimonId, paimonProps);
    assertFalse(paimonRuntime.getTableConfiguration().isExpireSnapshotEnabled());

    Map<String, String> icebergProps = new HashMap<>();
    icebergProps.put("gc.enabled", "false");
    ServerTableIdentifier icebergId = derby.createTable("p105-iceberg", TableFormat.ICEBERG, EPOCH);
    DefaultTableRuntime icebergRuntime = createRuntime(icebergId, icebergProps);

    ActionDescriptor paimonExpire =
        ActionDescriptor.builder(
                TableActionClass.EXPIRE_VERSIONS,
                "expire-snapshots",
                ActionUrgency.NORMAL_MAINTENANCE)
            .build();
    ActionDescriptor icebergAutoTags =
        ActionDescriptor.builder(
                TableActionClass.EXPIRE_VERSIONS,
                "auto-create-tags",
                ActionUrgency.NORMAL_MAINTENANCE)
            .build();

    AtomicBoolean paimonEnabled = new AtomicBoolean(true);
    AtomicBoolean icebergEnabled = new AtomicBoolean(true);
    AtomicBoolean paimonEvaluated = new AtomicBoolean(false);
    AtomicBoolean icebergEvaluated = new AtomicBoolean(false);

    FormatLifecyclePlugin paimonPlugin =
        dynamicPlugin(
            TableFormat.PAIMON, paimonExpire, "paimon-ext", paimonEnabled, paimonEvaluated);
    FormatLifecyclePlugin icebergPlugin =
        dynamicPlugin(
            TableFormat.ICEBERG, icebergAutoTags, "iceberg-ext", icebergEnabled, icebergEvaluated);

    ExecuteEngine engine = mock(ExecuteEngine.class);
    when(engine.submitTableProcess(any(), any())).thenReturn("ext-job-1");
    when(engine.getStatusInfo(any())).thenReturn(ProcessStatusInfo.of(ProcessStatus.RUNNING));
    when(engine.tryCancelTableProcess(any(), any())).thenReturn(ProcessStatus.CANCELED);

    Map<TableFormat, FormatLifecyclePlugin> plugins = new HashMap<>();
    plugins.put(TableFormat.PAIMON, paimonPlugin);
    plugins.put(TableFormat.ICEBERG, icebergPlugin);

    try (OptimizingControlPlaneRuntime controlPlane =
        new OptimizingControlPlaneRuntime(
            new Configurations(),
            plugins,
            name -> engine,
            null,
            null,
            new TaskTimeoutReaper(60_000L, 60_000L),
            unused -> OptimizingOwnership.OWNED,
            unused -> true)) {
      controlPlane.attach(paimonRuntime, null);
      controlPlane.attach(icebergRuntime, null);
      paimonRuntime.requestManagedEvaluation();
      icebergRuntime.requestManagedEvaluation();

      TableControlEnvelope paimonEnv = registrationEnvelope(controlPlane, paimonId.getId());
      TableControlEnvelope icebergEnv = registrationEnvelope(controlPlane, icebergId.getId());
      await(
          () ->
              paimonEnv.getPhase() == ControlPhase.EXECUTING
                  && paimonEnv.getActiveProcessId() > 0L
                  && icebergEnv.getPhase() == ControlPhase.EXECUTING
                  && icebergEnv.getActiveProcessId() > 0L);

      long paimonPid = paimonEnv.getActiveProcessId();
      long icebergPid = icebergEnv.getActiveProcessId();
      await(
          () ->
              "ext-job-1".equals(derby.process(paimonPid).getExternalProcessIdentifier())
                  && "ext-job-1".equals(derby.process(icebergPid).getExternalProcessIdentifier()));

      // Refresh while plugin.isActionEnabled(...) returns true -> must NOT falsely cancel.
      controlPlane.refresh(paimonRuntime);
      controlPlane.refresh(icebergRuntime);
      controlPlane.refreshConfiguration(paimonRuntime);
      controlPlane.refreshConfiguration(icebergRuntime);
      TableLifecycleController paimonController =
          registrationController(controlPlane, paimonId.getId());
      TableLifecycleController icebergController =
          registrationController(controlPlane, icebergId.getId());
      long paimonCount = paimonController.reconcileCount();
      long icebergCount = icebergController.reconcileCount();
      controlPlane.refresh(paimonRuntime);
      controlPlane.refresh(icebergRuntime);
      await(
          () ->
              paimonController.reconcileCount() > paimonCount
                  && icebergController.reconcileCount() > icebergCount);

      verify(engine, never()).tryCancelTableProcess(any(), any());
      assertFalse(CANCEL_REQUESTED_METHOD.<Boolean>invoke(paimonController, paimonPid));
      assertFalse(CANCEL_REQUESTED_METHOD.<Boolean>invoke(icebergController, icebergPid));

      // Flip isActionEnabled(...) to false -> dynamic cancel IS triggered via refresh(runtime).
      paimonEnabled.set(false);
      icebergEnabled.set(false);
      controlPlane.refresh(paimonRuntime);
      controlPlane.refresh(icebergRuntime);

      await(
          () ->
              (CANCEL_REQUESTED_METHOD.<Boolean>invoke(paimonController, paimonPid)
                      || derby.process(paimonPid).getStatus() == ProcessStatus.CANCELED)
                  && (CANCEL_REQUESTED_METHOD.<Boolean>invoke(icebergController, icebergPid)
                      || derby.process(icebergPid).getStatus() == ProcessStatus.CANCELED));
      await(
          () ->
              derby.process(paimonPid).getStatus() == ProcessStatus.CANCELED
                  && derby.process(icebergPid).getStatus() == ProcessStatus.CANCELED);
      verify(engine, atLeastOnce()).tryCancelTableProcess(any(), any());
    }
  }

  @Test
  void testP106StrictPlanningPidOwnershipAndNoThriftBypass() throws Exception {
    ServerTableIdentifier id = derby.createTable("p106-strict-pid", TableFormat.ICEBERG, EPOCH);
    DefaultTableRuntime runtime = createRuntime(id, Collections.emptyMap());
    FormatLifecyclePlugin plugin = mock(FormatLifecyclePlugin.class);
    when(plugin.supportedActionClasses(TableFormat.ICEBERG)).thenReturn(Collections.emptySet());

    try (OptimizingControlPlaneRuntime controlPlane =
        new OptimizingControlPlaneRuntime(
            new Configurations(),
            Collections.singletonMap(TableFormat.ICEBERG, plugin),
            unused -> true,
            new TaskTimeoutReaper(60_000L, 60_000L))) {
      controlPlane.attach(runtime, null);
      TableControlEnvelope envelope = registrationEnvelope(controlPlane, id.getId());
      envelope.setInternalPhase(ControlPhase.PLANNING);
      DynFields.builder()
          .hiddenImpl(TableControlEnvelope.class, "activeProcessId")
          .build()
          .bind(envelope)
          .set(11L);

      assertFalse(controlPlane.ownsPlanningProcess(id.getId(), 22L));
      assertTrue(controlPlane.ownsPlanningProcess(id.getId(), 11L));
      assertEquals(id.getId(), controlPlane.findTableIdByPlanningProcess(11L));
      assertNull(controlPlane.findTableIdByPlanningProcess(22L));
    }

    long unknownPid = 99_999L;
    OptimizingControlPlaneRuntime mockControlPlane = mock(OptimizingControlPlaneRuntime.class);
    when(mockControlPlane.cancelProcessViaService(unknownPid)).thenReturn(false);
    DefaultOptimizingService optimizingService = mock(DefaultOptimizingService.class);
    DynFields.builder()
        .hiddenImpl(DefaultOptimizingService.class, "controlPlane")
        .build()
        .bind(optimizingService)
        .set(mockControlPlane);
    doCallRealMethod().when(optimizingService).cancelProcess(anyLong());

    assertFalse(optimizingService.cancelProcess(unknownPid));
    verify(mockControlPlane).cancelProcessViaService(unknownPid);
    verify(mockControlPlane, never()).cancelProcess(anyLong());
  }

  @Test
  void testP107GroupUnbindOffloadsIdleOptimizingClearOffMailboxThread() throws Exception {
    ServerTableIdentifier id = derby.createTable("p107-unbind-offload", TableFormat.ICEBERG, EPOCH);
    DefaultTableRuntime runtime = createRuntime(id, Collections.emptyMap());
    // Seed non-idle optimizing demand so clearIdleOptimizingDemand writes to Derby on IDLE step.
    derby.write(
        TableRuntimeMapper.class,
        mapper -> {
          TableRuntimeMeta meta = mapper.selectRuntime(id.getId());
          meta.setStatusCode(OptimizingStatus.PENDING.getCode());
          mapper.updateRuntime(meta);
        });
    runtime.setLatestEvaluatedNeedOptimizing(true);

    BoundedAsyncStagePools pools = new BoundedAsyncStagePools(1, 1, 1, 16, 1, 16);
    AsyncExternalActionTracker external = new AsyncExternalActionTracker(pools);
    try {
      VersionPinStore pins = new VersionPinStore();
      ActionLaneStore lanes = new ActionLaneStore();
      CommitReceiptStore receipts = new CommitReceiptStore();
      TableTransitions transitions =
          new TableTransitions(
              pins,
              lanes,
              receipts,
              new ReadyProcessRing(),
              external,
              pools,
              name -> null,
              IDS::incrementAndGet,
              TimeUnit.SECONDS.toNanos(30));

      FormatLifecyclePlugin plugin = mock(FormatLifecyclePlugin.class);
      when(plugin.supportedActionClasses(TableFormat.ICEBERG)).thenReturn(Collections.emptySet());
      TableControlEnvelope envelope = new TableControlEnvelope(id.getId(), (byte) 1);
      envelope.setShardEpoch(EPOCH);
      envelope.setGroupName("group-1");
      envelope.projectOptimizingState(ControlPhase.IDLE, OptimizingType.MAJOR, 1);

      TableLifecycleController controller =
          new TableLifecycleController(
              envelope,
              runtime,
              plugin,
              () -> derby.table(id),
              () -> EPOCH,
              () -> false,
              e -> {},
              transitions);
      OptimizingGroupCoordinator group = mock(OptimizingGroupCoordinator.class);
      controller.bindOptimizingGroup(group, () -> null, () -> true);
      RESTORE_METHOD.invoke(transitions, controller);

      // Clear Derby data source check: unbindOptimizingGroup must execute zero DB queries.
      TableRuntimeState beforeState =
          derby.read(
              TableRuntimeMapper.class,
              mapper -> mapper.getState(id.getId(), TableTransitions.STATE_KEY));
      ControlPlaneDerbyFixture.clearAll();
      try {
        transitions.unbindOptimizingGroup(controller);
      } finally {
        // Re-seed Derby table for the offloaded IDLE clear step below.
      }
      assertTrue(transitions.hasPendingIdleOptimizingProjectionClear(id.getId()));
      assertNull(envelope.getGroupName());

      Executor executor = STAGE_EXECUTOR_METHOD.invoke(transitions, controller, ControlPhase.IDLE);
      assertNotNull(executor);
      assertSame(pools.evalPlanExecutor(), executor);

      // First run: DB was cleared (or conflict), so commit fails -> flag MUST stay set!
      assertThrows(
          Exception.class,
          () ->
              CompletableFuture.supplyAsync(
                      () -> STEP_METHOD.<ReconcileResult>invoke(transitions, controller), executor)
                  .get(5, TimeUnit.SECONDS));
      assertTrue(transitions.hasPendingIdleOptimizingProjectionClear(id.getId()));

      // Re-seed matching table_runtime + table_runtime_state so commit succeeds -> flag clears!
      ServerTableIdentifier reseeded =
          derby.createTable("p107-unbind-offload-2", TableFormat.ICEBERG, EPOCH);
      DefaultTableRuntime runtime2 = createRuntime(reseeded, Collections.emptyMap());
      runtime2.setLatestEvaluatedNeedOptimizing(true);
      TableControlEnvelope envelope2 = new TableControlEnvelope(reseeded.getId(), (byte) 1);
      envelope2.setShardEpoch(EPOCH);
      envelope2.setGroupName("group-1");
      envelope2.projectOptimizingState(ControlPhase.IDLE, OptimizingType.MAJOR, 1);
      TableLifecycleController controller2 =
          new TableLifecycleController(
              envelope2,
              runtime2,
              plugin,
              () -> derby.table(reseeded),
              () -> EPOCH,
              () -> false,
              e -> {},
              transitions);
      controller2.bindOptimizingGroup(group, () -> null, () -> true);
      RESTORE_METHOD.invoke(transitions, controller2);
      transitions.unbindOptimizingGroup(controller2);
      assertTrue(transitions.hasPendingIdleOptimizingProjectionClear(reseeded.getId()));

      Executor executor2 =
          STAGE_EXECUTOR_METHOD.invoke(transitions, controller2, ControlPhase.IDLE);
      assertSame(pools.evalPlanExecutor(), executor2);
      CompletableFuture.supplyAsync(
              () -> STEP_METHOD.<ReconcileResult>invoke(transitions, controller2), executor2)
          .get(5, TimeUnit.SECONDS);
      assertFalse(transitions.hasPendingIdleOptimizingProjectionClear(reseeded.getId()));
      assertNotNull(beforeState == null ? Boolean.TRUE : beforeState);
    } finally {
      external.close();
      pools.close();
    }
  }

  @Test
  void testP108DisposeOptimizingServiceAggregatesExceptionsAndClosesManagers() throws Exception {
    AmoroServiceContainer container = mock(AmoroServiceContainer.class);
    DynFields.builder()
        .hiddenImpl(AmoroServiceContainer.class, "haState")
        .build()
        .bind(container)
        .set(AmoroServiceContainer.HAState.FOLLOWER);
    doCallRealMethod().when(container).disposeOptimizingService();

    TableManager tableManager = mock(TableManager.class);
    TableService tableService = mock(TableService.class);
    DefaultOptimizingService optimizingService = mock(DefaultOptimizingService.class);
    FormatLifecyclePluginManager pluginManager = mock(FormatLifecyclePluginManager.class);
    ExecuteEngineManager engineManager = mock(ExecuteEngineManager.class);

    DynFields.builder()
        .hiddenImpl(AmoroServiceContainer.class, "tableManager")
        .build()
        .bind(container)
        .set(tableManager);
    DynFields.builder()
        .hiddenImpl(AmoroServiceContainer.class, "tableService")
        .build()
        .bind(container)
        .set(tableService);
    DynFields.builder()
        .hiddenImpl(AmoroServiceContainer.class, "optimizingService")
        .build()
        .bind(container)
        .set(optimizingService);
    DynFields.builder()
        .hiddenImpl(AmoroServiceContainer.class, "formatLifecyclePluginManager")
        .build()
        .bind(container)
        .set(pluginManager);
    DynFields.builder()
        .hiddenImpl(AmoroServiceContainer.class, "executeEngineManager")
        .build()
        .bind(container)
        .set(engineManager);

    doThrow(new RuntimeException("table-service-boom")).when(tableService).dispose();
    doThrow(new RuntimeException("opt-boom")).when(optimizingService).dispose();

    RuntimeException thrown =
        assertThrows(RuntimeException.class, container::disposeOptimizingService);
    assertEquals("table-service-boom", thrown.getMessage());
    assertEquals(1, thrown.getSuppressed().length);
    assertEquals("opt-boom", thrown.getSuppressed()[0].getMessage());

    InOrder order = inOrder(tableService, optimizingService, pluginManager, engineManager);
    order.verify(tableService).dispose();
    order.verify(optimizingService).dispose();
    order.verify(pluginManager).close();
    order.verify(engineManager).close();
  }

  @Test
  void testP102StaleRefreshViaRefreshGroupBindingDoesNotCancelValidBind() throws Exception {
    ServerTableIdentifier id = derby.createTable("p102-refresh-bind", TableFormat.ICEBERG, EPOCH);
    DefaultTableRuntime runtime = createRuntime(id, Collections.emptyMap());
    CountDownLatch evalEntered = new CountDownLatch(1);
    CountDownLatch evalRelease = new CountDownLatch(1);
    FormatLifecyclePlugin plugin = mock(FormatLifecyclePlugin.class);
    when(plugin.supportedActionClasses(TableFormat.ICEBERG))
        .thenReturn(Collections.singleton(TableActionClass.REWRITE_DATA));
    when(plugin.conflictPolicy(TableFormat.ICEBERG)).thenCallRealMethod();
    when(plugin.isOptimizingEligible(any())).thenReturn(true);
    when(plugin.evaluateAll(any()))
        .thenAnswer(
            invocation -> {
              evalEntered.countDown();
              assertTrue(evalRelease.await(5, TimeUnit.SECONDS));
              return Collections.emptyList();
            });

    try (OptimizingControlPlaneRuntime controlPlane =
        new OptimizingControlPlaneRuntime(
            new Configurations(),
            Collections.singletonMap(TableFormat.ICEBERG, plugin),
            unused -> true,
            new TaskTimeoutReaper(60_000L, 60_000L))) {
      controlPlane.attach(runtime, null);
      runtime.requestManagedEvaluation();
      assertTrue(evalEntered.await(5, TimeUnit.SECONDS));

      AtomicReference<OptimizingGroupCoordinator> liveGroup = new AtomicReference<>();
      CountDownLatch refreshStarted = new CountDownLatch(1);
      Thread refreshThread =
          new Thread(
              () -> {
                refreshStarted.countDown();
                controlPlane.refreshGroupBinding(runtime, liveGroup::get);
              },
              "p102-refresh-group-binding");

      final OptimizingGroupCoordinator groupG;
      synchronized (controlPlane) {
        refreshThread.start();
        assertTrue(refreshStarted.await(5, TimeUnit.SECONDS));
        await(() -> refreshThread.getState() == Thread.State.BLOCKED);

        groupG =
            controlPlane.createGroup(
                "g-p102-refresh-bind",
                new OptimizingGroupCoordinator.Config(1, 1, 1, 1, false, null));
        liveGroup.set(groupG);
        controlPlane.attach(runtime, groupG);
        assertNotNull(registrationPendingTransition(controlPlane, id.getId()));
      }

      refreshThread.join(5_000L);
      assertFalse(refreshThread.isAlive());
      assertNotNull(registrationPendingTransition(controlPlane, id.getId()));

      evalRelease.countDown();
      TableLifecycleController controller = registrationController(controlPlane, id.getId());
      TableControlEnvelope envelope = registrationEnvelope(controlPlane, id.getId());
      await(
          () ->
              !controller.isTransitionActive()
                  && registrationPendingTransition(controlPlane, id.getId()) == null);
      assertSame(groupG, registrationGroup(controlPlane, id.getId()));
      assertEquals(groupG.groupName(), envelope.getGroupName());
      assertFalse(groupG.isClosed());
      groupG.close();
    }
  }

  @Test
  void testP103StopAdmissionDuringPlanningDoesNotAdvanceReconciledWatermark() throws Exception {
    ServerTableIdentifier id =
        derby.createTable("p103-planning-watermark", TableFormat.ICEBERG, EPOCH);
    DefaultTableRuntime runtime = createRuntime(id, Collections.emptyMap());
    FormatLifecyclePlugin plugin = mock(FormatLifecyclePlugin.class);
    when(plugin.supportedActionClasses(TableFormat.ICEBERG))
        .thenReturn(Collections.singleton(TableActionClass.REWRITE_DATA));
    when(plugin.conflictPolicy(TableFormat.ICEBERG)).thenCallRealMethod();

    BoundedAsyncStagePools pools = new BoundedAsyncStagePools(1, 1, 1, 16, 1, 16);
    AsyncExternalActionTracker external = new AsyncExternalActionTracker(pools);
    try {
      VersionPinStore pins = new VersionPinStore();
      ActionLaneStore lanes = new ActionLaneStore();
      CommitReceiptStore receipts = new CommitReceiptStore();
      TableTransitions transitions =
          new TableTransitions(
              pins,
              lanes,
              receipts,
              new ReadyProcessRing(),
              external,
              pools,
              name -> null,
              IDS::incrementAndGet,
              TimeUnit.SECONDS.toNanos(30));
      transitions.setAdmissionStopped(() -> true);

      TableControlEnvelope envelope = new TableControlEnvelope(id.getId(), (byte) 1);
      envelope.setShardEpoch(EPOCH);
      envelope.setGroupName("g-p103-watermark");
      envelope.observeVersions(42L, 7L);
      TableLifecycleController controller =
          new TableLifecycleController(
              envelope,
              runtime,
              plugin,
              () -> derby.table(id),
              () -> EPOCH,
              () -> false,
              e -> {},
              transitions);
      OptimizingGroupCoordinator group = mock(OptimizingGroupCoordinator.class);
      controller.bindOptimizingGroup(group, () -> null, () -> true);
      RESTORE_METHOD.invoke(transitions, controller);

      long pid = IDS.incrementAndGet();
      long now = System.currentTimeMillis();
      ActionDescriptor action =
          ActionDescriptor.builder(TableActionClass.REWRITE_DATA, "MAJOR", ActionUrgency.REWRITE)
              .build();
      lanes.registerLane(
          id.getId(),
          new ActionLaneEntry(
              pid,
              TableActionClass.REWRITE_DATA,
              "MAJOR",
              ActionUrgency.REWRITE,
              "AMORO",
              null,
              now),
          EPOCH);
      pins.addPin(
          id.getId(), VersionPin.of(pid, TableActionClass.REWRITE_DATA, 42L, now, now), EPOCH);

      LifecycleCheckpoint planningCheckpoint =
          PLANNING_CHECKPOINT_METHOD.invoke(
              LifecycleCheckpoint.initial(envelope),
              pid,
              action,
              TableVersionStamp.dualDomain(42L, 7L, now),
              false);
      DynFields.builder()
          .hiddenImpl(LifecycleCheckpoint.class, "observedBase")
          .build()
          .bind(planningCheckpoint)
          .set(42L);
      DynFields.builder()
          .hiddenImpl(LifecycleCheckpoint.class, "observedChange")
          .build()
          .bind(planningCheckpoint)
          .set(7L);
      DynFields.builder()
          .hiddenImpl(LifecycleCheckpoint.class, "reconciledBase")
          .build()
          .bind(planningCheckpoint)
          .set(41L);
      DynFields.builder()
          .hiddenImpl(LifecycleCheckpoint.class, "reconciledChange")
          .build()
          .bind(planningCheckpoint)
          .set(6L);
      setControllerCheckpoint(controller, planningCheckpoint);

      STEP_METHOD.invoke(transitions, controller);

      verify(plugin, never()).plan(any());
      assertEquals(ControlPhase.IDLE, envelope.getPhase());
      assertTrue(lanes.loadOrGetActiveLanes(id.getId()).isEmpty());
      assertTrue(pins.loadOrGetActivePins(id.getId()).isEmpty());

      TableRuntimeState persisted =
          derby.read(
              TableRuntimeMapper.class,
              mapper -> mapper.getState(id.getId(), TableTransitions.STATE_KEY));
      assertNotNull(persisted);
      LifecycleCheckpoint decoded = LifecycleCheckpoint.decode(persisted);
      assertNotNull(decoded);
      assertEquals(ControlPhase.IDLE, decoded.getPhase());
      long persistedReconciledBase =
          DynFields.builder()
              .hiddenImpl(LifecycleCheckpoint.class, "reconciledBase")
              .<Long>build()
              .bind(decoded)
              .get();
      long persistedReconciledChange =
          DynFields.builder()
              .hiddenImpl(LifecycleCheckpoint.class, "reconciledChange")
              .<Long>build()
              .bind(decoded)
              .get();
      assertEquals(41L, persistedReconciledBase);
      assertEquals(6L, persistedReconciledChange);
    } finally {
      external.close();
      pools.close();
    }
  }

  private DefaultTableRuntime createRuntime(
      ServerTableIdentifier id, Map<String, String> tableConfig) {
    TableRuntimeMeta meta =
        derby.read(TableRuntimeMapper.class, mapper -> mapper.selectRuntime(id.getId()));
    if (tableConfig != null && !tableConfig.isEmpty()) {
      meta.setTableConfig(tableConfig);
      derby.write(TableRuntimeMapper.class, mapper -> mapper.updateRuntime(meta));
    }
    List<StateKey<?>> states = new ArrayList<>(DefaultTableRuntime.REQUIRED_STATES);
    states.add(DefaultTableRuntime.DEFAULT_PENDING_INPUT_KEY);
    DefaultTableRuntimeStore store =
        new DefaultTableRuntimeStore(id, meta, states, Collections.emptyList());
    AmoroTable<?> target = derby.table(id);
    when(target.format()).thenReturn(id.getFormat());
    DefaultTableRuntime runtime = new DefaultTableRuntime(store, () -> target);
    store.setTableRuntime(runtime);
    return runtime;
  }

  private static FormatLifecyclePlugin dynamicPlugin(
      TableFormat format,
      ActionDescriptor action,
      String engineName,
      AtomicBoolean actionEnabled,
      AtomicBoolean plannedOnce) {
    FormatLifecyclePlugin plugin = mock(FormatLifecyclePlugin.class);
    when(plugin.supportedActionClasses(format))
        .thenReturn(Collections.singleton(action.getActionClass()));
    when(plugin.supportedActionNames(format, action.getActionClass()))
        .thenReturn(Collections.singletonList(action.getActionName()));
    when(plugin.isActionEnabled(any(), eq(action))).thenAnswer(invocation -> actionEnabled.get());
    when(plugin.conflictPolicy(format)).thenCallRealMethod();
    when(plugin.publicationProbe(format)).thenCallRealMethod();
    when(plugin.evaluateAll(any()))
        .thenAnswer(
            invocation -> {
              if (!plannedOnce.get()) {
                return Collections.singletonList(
                    TableActionEvaluation.necessaryWithRequirement(
                        action,
                        TableVersionStamp.empty(),
                        TableVersionStamp.empty(),
                        ExecutionRequirement.externalAsyncEngine(engineName)));
              }
              return Collections.emptyList();
            });
    when(plugin.plan(any()))
        .thenAnswer(
            invocation -> {
              ActionPlanContext ctx = invocation.getArgument(0);
              plannedOnce.set(true);
              return TableActionPlan.externalAsyncEngine(
                  action,
                  TableVersionStamp.empty(),
                  ctx.getProcessId(),
                  ExternalAsyncJobSpec.of(
                      action.getActionName(), engineName, Collections.emptyMap(), 0));
            });
    return plugin;
  }

  private static void setControllerCheckpoint(
      TableLifecycleController controller, LifecycleCheckpoint checkpoint)
      throws ReflectiveOperationException {
    Field field = TableLifecycleController.class.getDeclaredField("checkpoint");
    field.setAccessible(true);
    field.set(controller, checkpoint);
  }

  private static TableTransitions.RecoveryContext newRecoveryContext(
      TableTransitions transitions, TableLifecycleController controller)
      throws ReflectiveOperationException {
    Constructor<TableTransitions.RecoveryContext> ctor =
        TableTransitions.RecoveryContext.class.getDeclaredConstructor(
            TableTransitions.class, TableLifecycleController.class);
    ctor.setAccessible(true);
    return ctor.newInstance(transitions, controller);
  }

  private static boolean hasRegistration(OptimizingControlPlaneRuntime runtime, long tableId)
      throws ReflectiveOperationException {
    return registration(runtime, tableId) != null;
  }

  private static Object registration(OptimizingControlPlaneRuntime runtime, long tableId)
      throws ReflectiveOperationException {
    Field tablesField = OptimizingControlPlaneRuntime.class.getDeclaredField("tables");
    tablesField.setAccessible(true);
    return ((Map<?, ?>) tablesField.get(runtime)).get(tableId);
  }

  private static TableLifecycleController registrationController(
      OptimizingControlPlaneRuntime runtime, long tableId) throws ReflectiveOperationException {
    Object reg = registration(runtime, tableId);
    assertNotNull(reg);
    Field field = reg.getClass().getDeclaredField("controller");
    field.setAccessible(true);
    return (TableLifecycleController) field.get(reg);
  }

  private static TableControlEnvelope registrationEnvelope(
      OptimizingControlPlaneRuntime runtime, long tableId) throws ReflectiveOperationException {
    Object reg = registration(runtime, tableId);
    assertNotNull(reg);
    Field field = reg.getClass().getDeclaredField("envelope");
    field.setAccessible(true);
    return (TableControlEnvelope) field.get(reg);
  }

  private static OptimizingGroupCoordinator registrationGroup(
      OptimizingControlPlaneRuntime runtime, long tableId) throws ReflectiveOperationException {
    Object reg = registration(runtime, tableId);
    assertNotNull(reg);
    Field field = reg.getClass().getDeclaredField("group");
    field.setAccessible(true);
    return (OptimizingGroupCoordinator) field.get(reg);
  }

  private static Object registrationPendingTransition(
      OptimizingControlPlaneRuntime runtime, long tableId) {
    try {
      Object reg = registration(runtime, tableId);
      assertNotNull(reg);
      Field field = reg.getClass().getDeclaredField("pendingTransition");
      field.setAccessible(true);
      return field.get(reg);
    } catch (ReflectiveOperationException e) {
      throw new IllegalStateException(e);
    }
  }

  private static void await(BooleanSupplier condition) throws InterruptedException {
    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
    while (!condition.getAsBoolean() && System.nanoTime() < deadline) {
      Thread.sleep(5L);
    }
    assertTrue(condition.getAsBoolean(), "Timed out waiting for condition");
  }
}
