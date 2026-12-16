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
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import org.apache.amoro.Action;
import org.apache.amoro.AmoroTable;
import org.apache.amoro.ServerTableIdentifier;
import org.apache.amoro.TableFormat;
import org.apache.amoro.TableRuntime;
import org.apache.amoro.api.BlockableOperation;
import org.apache.amoro.api.OptimizingTask;
import org.apache.amoro.api.OptimizingTaskId;
import org.apache.amoro.api.OptimizingTaskResult;
import org.apache.amoro.config.Configurations;
import org.apache.amoro.controlplane.ControlFailure;
import org.apache.amoro.controlplane.Either;
import org.apache.amoro.controlplane.TerminalState;
import org.apache.amoro.controlplane.TransitionResult;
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
import org.apache.amoro.exception.PersistenceException;
import org.apache.amoro.optimizing.FormatTableAnalysis;
import org.apache.amoro.optimizing.OptimizingType;
import org.apache.amoro.optimizing.RewriteFilesInput;
import org.apache.amoro.optimizing.RewriteFilesOutput;
import org.apache.amoro.optimizing.RewriteStageTask;
import org.apache.amoro.optimizing.TableOptimizingCommitter;
import org.apache.amoro.optimizing.TableOptimizingCommitter.CommitMode;
import org.apache.amoro.optimizing.TaskProperties;
import org.apache.amoro.process.ExecuteEngine;
import org.apache.amoro.process.ProcessStatus;
import org.apache.amoro.process.ProcessStatusInfo;
import org.apache.amoro.process.TableProcess;
import org.apache.amoro.server.controlplane.ControlPlaneDerbyFixture;
import org.apache.amoro.server.controlplane.commit.FencedCommitCoordinator;
import org.apache.amoro.server.controlplane.commit.FencedCommitCoordinator.CommitOutcome;
import org.apache.amoro.server.controlplane.commit.FencedTableTransaction;
import org.apache.amoro.server.controlplane.dispatch.ReadyProcessRing;
import org.apache.amoro.server.controlplane.dispatch.TaskTimeoutReaper;
import org.apache.amoro.server.controlplane.envelope.ControlPhase;
import org.apache.amoro.server.controlplane.envelope.TableControlEnvelope;
import org.apache.amoro.server.controlplane.optimizing.ManagedOptimizingProcess;
import org.apache.amoro.server.controlplane.optimizing.ManagedOptimizingProcess.CommitReadiness;
import org.apache.amoro.server.controlplane.optimizing.ManagedProcessFinalizer;
import org.apache.amoro.server.controlplane.optimizing.ManagedReadyProcessRing;
import org.apache.amoro.server.controlplane.optimizing.ManagedTask;
import org.apache.amoro.server.controlplane.optimizing.OptimizingGroupCoordinator;
import org.apache.amoro.server.controlplane.optimizing.OptimizingRecoveryCoordinator;
import org.apache.amoro.server.controlplane.optimizing.OwnerReconciler;
import org.apache.amoro.server.controlplane.optimizing.PlanningAdmissionCoordinator;
import org.apache.amoro.server.controlplane.optimizing.PlanningMemoryBudget;
import org.apache.amoro.server.controlplane.optimizing.TaskCompletion;
import org.apache.amoro.server.controlplane.persistence.ActionLaneEntry;
import org.apache.amoro.server.controlplane.persistence.ActionLaneStore;
import org.apache.amoro.server.controlplane.persistence.CommitReceiptStore;
import org.apache.amoro.server.controlplane.persistence.VersionPinStore;
import org.apache.amoro.server.controlplane.scheduler.AsyncExternalActionTracker;
import org.apache.amoro.server.controlplane.scheduler.BoundedAsyncStagePools;
import org.apache.amoro.server.controlplane.scheduler.LocalMaintenanceExecutor;
import org.apache.amoro.server.controlplane.scheduler.SingleFlightMailBoxScheduler;
import org.apache.amoro.server.controlplane.scheduler.SingleFlightMailBoxScheduler.ReconcileResult;
import org.apache.amoro.server.controlplane.sharding.OwnerLivenessProbe;
import org.apache.amoro.server.optimizing.OptimizingOwnership;
import org.apache.amoro.server.optimizing.OptimizingStatus;
import org.apache.amoro.server.optimizing.TaskRuntime;
import org.apache.amoro.server.persistence.NestedSqlSession;
import org.apache.amoro.server.persistence.OptimizingPayloadException;
import org.apache.amoro.server.persistence.OptimizingPayloadException.FailureReason;
import org.apache.amoro.server.persistence.SqlSessionFactoryProvider;
import org.apache.amoro.server.persistence.TableRuntimeMeta;
import org.apache.amoro.server.persistence.TableRuntimeState;
import org.apache.amoro.server.persistence.TaskFilesPersistence;
import org.apache.amoro.server.persistence.mapper.OptimizingProcessMapper;
import org.apache.amoro.server.persistence.mapper.TableBlockerMapper;
import org.apache.amoro.server.persistence.mapper.TableProcessMapper;
import org.apache.amoro.server.persistence.mapper.TableRuntimeMapper;
import org.apache.amoro.server.process.TableProcessMeta;
import org.apache.amoro.server.table.DefaultTableRuntime;
import org.apache.amoro.server.table.DefaultTableRuntimeStore;
import org.apache.amoro.server.table.DefaultTableService;
import org.apache.amoro.server.table.blocker.TableBlocker;
import org.apache.amoro.table.FormatPendingInput;
import org.apache.amoro.table.StateKey;
import org.apache.amoro.table.TableCleanupState;
import org.apache.amoro.table.health.TableAnalysisKey;
import org.apache.amoro.table.health.TableHealthComponent;
import org.apache.amoro.table.health.TableHealthDetails;
import org.apache.amoro.table.health.TableHealthStructure;
import org.apache.amoro.utils.SerializationUtil;
import org.apache.commons.lang3.exception.ExceptionUtils;
import org.apache.ibatis.executor.statement.StatementHandler;
import org.apache.ibatis.mapping.MappedStatement;
import org.apache.ibatis.plugin.Interceptor;
import org.apache.ibatis.plugin.Intercepts;
import org.apache.ibatis.plugin.Invocation;
import org.apache.ibatis.plugin.Signature;
import org.apache.ibatis.session.SqlSession;
import org.apache.iceberg.ContentFile;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DeleteFile;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.Logger;
import org.apache.logging.log4j.core.appender.AbstractAppender;
import org.apache.logging.log4j.core.config.Property;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.sql.PreparedStatement;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import java.util.function.LongPredicate;

class TestTableLifecycleController {
  private static final long EPOCH = 11;
  private static final long RECONCILE_TIMEOUT_MILLIS = TimeUnit.SECONDS.toMillis(30);
  private static final AtomicLong IDS = new AtomicLong(17_000);
  private static final TableVersionStamp VERSION = TableVersionStamp.singleDomain(41, 100);
  private static final ActionDescriptor ACTION =
      ActionDescriptor.builder(TableActionClass.REWRITE_DATA, "MAJOR", ActionUrgency.REWRITE)
          .build();

  private final ControlPlaneDerbyFixture derby = new ControlPlaneDerbyFixture();
  private final VersionPinStore pins = new VersionPinStore();
  private final ActionLaneStore lanes = new ActionLaneStore();
  private final CommitReceiptStore receipts = new CommitReceiptStore();
  private final FencedCommitCoordinator commits =
      new FencedCommitCoordinator(receipts, pins, lanes, RECONCILE_TIMEOUT_MILLIS);
  private final ReadyProcessRing ring = new ReadyProcessRing();
  private final BoundedAsyncStagePools pools = new BoundedAsyncStagePools(1, 1, 1, 32, 1, 16);
  private final AsyncExternalActionTracker external =
      new AsyncExternalActionTracker(pools, 25, 1000, System::nanoTime, new long[] {5, 10, 15});
  private final ExecuteEngine engine = mock(ExecuteEngine.class);
  private final AtomicReference<TableLifecycleController> binding = new AtomicReference<>();
  private final List<ControlPhase> visited = new CopyOnWriteArrayList<>();
  private final AtomicBoolean maintenanceDue = new AtomicBoolean();
  private final AtomicLong localEpoch = new AtomicLong(EPOCH);
  private final AtomicInteger nativeCommits = new AtomicInteger();

  private final AtomicReference<Throwable> tableLoadFailure = new AtomicReference<>();
  private final AtomicReference<Throwable> lastFailure = new AtomicReference<>();

  private ServerTableIdentifier id;
  private TableControlEnvelope envelope;
  private TableTransitions transitions;
  private TableLifecycleController controller;
  private TableRuntime runtime;
  private SingleFlightMailBoxScheduler scheduler;
  private FormatLifecyclePlugin plugin;
  private long processId;
  private OptimizingGroupCoordinator pullGroup;

  @BeforeEach
  void setUp() {
    processId = IDS.getAndAdd(10);
    AtomicLong nextProcessId = new AtomicLong(processId);
    id = derby.createTable("lifecycle-" + processId, EPOCH);
    AmoroTable<?> target = derby.table(id);
    runtime = mock(TableRuntime.class);
    when(runtime.getTableIdentifier()).thenReturn(id);
    when(runtime.getFormat()).thenReturn(TableFormat.ICEBERG);
    envelope = new TableControlEnvelope(id.getId(), (byte) 1);
    envelope.setShardEpoch(EPOCH);
    envelope.setGroupName("group");
    plugin = mock(FormatLifecyclePlugin.class);
    when(plugin.supportedActionClasses(TableFormat.ICEBERG))
        .thenReturn(Collections.singleton(TableActionClass.REWRITE_DATA));
    when(plugin.conflictPolicy(TableFormat.ICEBERG)).thenCallRealMethod();
    when(plugin.publicationProbe(TableFormat.ICEBERG)).thenCallRealMethod();
    when(plugin.isActionEnabled(any(), any())).thenCallRealMethod();
    when(plugin.evaluateAll(any()))
        .thenReturn(
            Collections.singletonList(TableActionEvaluation.necessary(ACTION, VERSION, VERSION)));
    when(plugin.plan(any()))
        .thenAnswer(
            invocation -> {
              assertEquals(ControlPhase.PLANNING, envelope.getPhase());
              assertEquals(1, new VersionPinStore().loadOrGetActivePins(id.getId()).size());
              assertEquals(41, envelope.getMinPinnedVersionId());
              assertFalse(NestedSqlSession.hasActiveSession());
              return optimizerPlan(invocation.getArgument(0));
            });
    when(plugin.createCommitter(any()))
        .thenReturn(
            Optional.of(
                (TableOptimizingCommitter)
                    () -> {
                      assertFalse(NestedSqlSession.hasActiveSession());
                      assertEquals(
                          CommitReceipt.State.IN_FLIGHT,
                          new CommitReceiptStore().loadOrGetReceipt(id.getId()).getState());
                      nativeCommits.incrementAndGet();
                    }));
    transitions =
        new TableTransitions(
            pins,
            lanes,
            receipts,
            commits,
            ring,
            external,
            pools,
            name -> engine,
            nextProcessId::getAndIncrement,
            TimeUnit.SECONDS.toNanos(45));
    scheduler =
        new SingleFlightMailBoxScheduler(
            1,
            scheduled -> {
              visited.add(scheduled.getPhase());
              try {
                Either<ControlFailure, ReconcileResult> outcome =
                    binding.get().reconcile(scheduled);
                if (outcome.isLeft() && outcome.getLeft().getCause() != null) {
                  lastFailure.set(outcome.getLeft().getCause());
                }
                return outcome;
              } catch (RuntimeException | Error failure) {
                lastFailure.set(failure);
                throw failure;
              }
            });
    controller =
        new TableLifecycleController(
            envelope,
            runtime,
            plugin,
            () -> {
              Throwable failure = tableLoadFailure.get();
              if (failure instanceof Error) {
                throw (Error) failure;
              }
              if (failure instanceof RuntimeException) {
                throw (RuntimeException) failure;
              }
              return target;
            },
            localEpoch::get,
            () -> maintenanceDue.getAndSet(false),
            e -> scheduler.wakeUp(e, 0),
            transitions);
    binding.set(controller);
  }

  @AfterEach
  void close() {
    scheduler.close();
    if (pullGroup != null) {
      pullGroup.close();
    }
    external.close();
    pools.close();
  }

  @Test
  void parksWithoutRetainingWorkAndPublishesPinsOnlyWhenPulled() throws Exception {
    AtomicLong cores = new AtomicLong();
    PlanningMemoryBudget budget = bindPullGroup(cores);
    AtomicInteger planCalls = new AtomicInteger();
    doAnswer(
            invocation -> {
              ActionPlanContext context = invocation.getArgument(0);
              planCalls.incrementAndGet();
              assertEquals(6.0, context.getAvailableCores());
              assertTrue(context.getExpectedPinnedVersion().isEmpty());
              assertNull(context.getReusableAnalysis());
              assertTrue(new VersionPinStore().loadOrGetActivePins(id.getId()).isEmpty());
              assertNull(derby.process(processId));
              return optimizerPlan(context, VERSION);
            })
        .when(plugin)
        .plan(any());
    FormatTableAnalysis analysis = mock(FormatTableAnalysis.class);
    when(analysis.estimatedRetainedBytes()).thenReturn(1L << 20);
    FormatPendingInput input = mock(FormatPendingInput.class);
    when(input.getTotalFileCount()).thenReturn(2);
    when(input.getTotalFileSize()).thenReturn(2048L);
    when(analysis.pendingInput()).thenReturn(input);
    when(plugin.evaluateAll(any()))
        .thenReturn(
            Collections.singletonList(
                TableActionEvaluation.necessary(ACTION, VERSION, VERSION, analysis)));

    start();
    await(() -> envelope.getProjectedStatus() == OptimizingStatus.PENDING);
    assertEquals(0, pullGroup.onlineCores());
    assertEquals(1, pullGroup.availableCores());
    assertNull(pollPullGroup(0));
    assertEquals(0L, TableTransitions.persistedProcessId(savedState()));
    assertTrue(lanes.loadOrGetActiveLanes(id.getId()).isEmpty());
    long version = savedState().getStateVersion();
    long checks = controller.reconcileCount();
    IdleWriteSpy writes = IdleWriteSpy.register();
    writes.resetAndEnable();
    try {
      scheduler.wakeUp(envelope, 0);
      await(() -> controller.reconcileCount() > checks && !controller.isTransitionActive());
      assertEquals(0, writes.executorUpdateCount());
      assertEquals(0, writes.statementUpdateCount());
      assertEquals(version, savedState().getStateVersion());
    } finally {
      writes.disable();
    }
    assertEquals(0, planCalls.get());
    assertEquals(0, budget.getUsedBytes());
    assertNull(derby.process(processId));
    assertNull(
        derby.read(
            OptimizingProcessMapper.class,
            mapper -> mapper.selectOptimizeTaskMeta(id.getId(), processId, 1)));
    assertTrue(pins.loadOrGetActivePins(id.getId()).isEmpty());

    cores.set(6);
    pullGroup.coresChanged();
    assertEquals(OptimizingStatus.PENDING, envelope.getProjectedStatus());
    assertEquals(0, planCalls.get());
    OptimizingTask task = pollPullGroup(TimeUnit.SECONDS.toNanos(5));
    assertNotNull(task);
    assertEquals(processId, task.getTaskId().getProcessId());
    assertEquals(1, planCalls.get());
    assertEquals(ControlPhase.EXECUTING, envelope.getPhase());
    assertEquals(41L, envelope.getMinPinnedVersionId());
    assertEquals(1, new VersionPinStore().loadOrGetActivePins(id.getId()).size());
    assertEquals(0, budget.getAnalysisBytes(id.getId()));
    assertTrue(controller.requestCancel(id.getId(), processId));
    await(
        () ->
            envelope.getProjectedStatus() == OptimizingStatus.IDLE
                && envelope.getActiveProcessId() == 0);
    assertReleased();
    assertEquals(0, budget.getUsedBytes());
  }

  @Test
  void offloadedIdleHandsUnsettledRequestToEvaluation() throws Exception {
    bindPullGroup(new AtomicLong(1));
    assertEquals(0L, controller.recoverAtStartup());
    envelope.observeVersions(41, -1);

    CountDownLatch checkingDrop = new CountDownLatch(1);
    CountDownLatch resume = new CountDownLatch(1);
    LongPredicate dropping = mock(LongPredicate.class);
    when(dropping.test(id.getId()))
        .thenAnswer(
            invocation -> {
              checkingDrop.countDown();
              assertTrue(resume.await(5, TimeUnit.SECONDS));
              return false;
            });
    transitions.enableUnifiedMaintenance(
        null, new LifecycleMetrics(), new Configurations(), dropping);

    long requestVersion = controller.beginEvaluationRequest();
    try {
      assertSame(ReconcileResult.asyncPending(), controller.reconcile().getRight());
      assertTrue(checkingDrop.await(5, TimeUnit.SECONDS));
      assertEquals(ControlPhase.IDLE, envelope.getPhase());
      assertSame(ReconcileResult.asyncPending(), controller.reconcile().getRight());
      assertFalse(controller.awaitEvaluationRequest(requestVersion, 0L));
    } finally {
      resume.countDown();
    }
    await(() -> !controller.isTransitionActive());
    assertEquals(0L, controller.reconcile().getRight().nextDelayNanos());
    assertEquals(ControlPhase.EVALUATING, envelope.getPhase());
    assertEquals(requestVersion, controller.checkpoint.evaluationRequestVersion);
    assertTrue(controller.hasUnsettledEvaluationRequest());
  }

  @Test
  void offloadedEvaluationKeepsRequestOpenUntilPendingRegistrationCompletes() throws Exception {
    bindPullGroup(new AtomicLong(1));
    assertEquals(0L, controller.recoverAtStartup());
    envelope.observeVersions(41, -1);
    long requestVersion = controller.beginEvaluationRequest();
    assertEquals(0L, controller.reconcile().getRight().nextDelayNanos());
    assertEquals(ControlPhase.EVALUATING, envelope.getPhase());
    assertTrue(controller.hasUnsettledEvaluationRequest());

    // Pause project() after it publishes IDLE but before the group registers the demand.
    CountDownLatch registering = new CountDownLatch(1);
    CountDownLatch resume = new CountDownLatch(1);
    OptimizingGroupCoordinator group = spy(pullGroup);
    doAnswer(
            invocation -> {
              registering.countDown();
              assertTrue(resume.await(5, TimeUnit.SECONDS));
              return invocation.callRealMethod();
            })
        .when(group)
        .registerPending(
            eq(envelope), any(DefaultTableRuntime.class), any(), anyInt(), any(), any());
    controller.bindOptimizingGroup(group, null, () -> true);

    try {
      assertSame(ReconcileResult.asyncPending(), controller.reconcile().getRight());
      assertTrue(registering.await(5, TimeUnit.SECONDS));
      assertEquals(ControlPhase.IDLE, envelope.getPhase());
      assertTrue(controller.isTransitionActive());
      assertSame(ReconcileResult.asyncPending(), controller.reconcile().getRight());
      assertTrue(controller.hasUnsettledEvaluationRequest());
      assertFalse(controller.awaitEvaluationRequest(requestVersion, 0L));
    } finally {
      resume.countDown();
    }
    await(() -> !controller.isTransitionActive());
    assertTrue(controller.reconcile().isRight());
    assertFalse(controller.hasUnsettledEvaluationRequest());
    assertTrue(controller.awaitEvaluationRequest(requestVersion, 0L));
  }

  @Test
  void tableGrantOverridesAsyncIdleDelay() throws Exception {
    bindPullGroup(new AtomicLong(1));
    transitions.enableUnifiedMaintenance(null, new LifecycleMetrics(), new Configurations());
    controller.checkpoint =
        LifecycleCheckpoint.initial(envelope)
            .planning(0, ACTION, TableVersionStamp.empty(), false)
            .at(ControlPhase.IDLE);

    // Drive the mailbox manually so the grant and the idle completion share one wake-up.
    assertSame(ReconcileResult.asyncPending(), controller.reconcile().getRight());
    await(() -> !controller.isTransitionActive());
    assertNull(pollPullGroup(0));
    assertTrue(pullGroup.hasPlanningGrant(id.getId()));
    assertEquals(0L, controller.reconcile().getRight().nextDelayNanos());
  }

  private void seedExecutingCheckpoint() {
    controller.checkpoint =
        LifecycleCheckpoint.initial(envelope)
            .planning(processId, ACTION, VERSION, false)
            .executing(
                processId, VERSION, ExecutionMode.OPTIMIZER_TASKS, true, OptimizingType.MAJOR);
    envelope.setActiveProcessId(processId);
    envelope.setInternalPhase(ControlPhase.EXECUTING, ExecutionMode.OPTIMIZER_TASKS);
  }

  @ParameterizedTest
  @ValueSource(strings = {"UNKNOWN", "NOT_OWNED"})
  void retirementPreservesAsyncOwnershipDelay(String ownership) throws Exception {
    bindPullGroup(new AtomicLong(1));
    seedExecutingCheckpoint();
    Thread mailbox = Thread.currentThread();
    controller.bindMailboxThreadPredicate(() -> Thread.currentThread() == mailbox);
    controller.bindOwnership(() -> OptimizingOwnership.valueOf(ownership));
    controller.retire();
    assertSame(ReconcileResult.asyncPending(), controller.reconcile().getRight());
    await(() -> !controller.isTransitionActive());
    assertEquals(TimeUnit.SECONDS.toNanos(1), controller.reconcile().getRight().nextDelayNanos());
  }

  @Test
  void missingProcessResumesAsyncExecution() throws Exception {
    bindPullGroup(new AtomicLong(1));
    seedExecutingCheckpoint();
    assertSame(ReconcileResult.asyncPending(), controller.reconcile().getRight());
    await(() -> !controller.isTransitionActive());
    assertEquals(0L, controller.reconcile().getRight().nextDelayNanos());
  }

  @Test
  void asyncExecutionRechecksProgressAndDeferredFinalTaskBeforeParking() throws Exception {
    PlanningMemoryBudget budget = bindPullGroup(new AtomicLong(1));
    seedExecutingCheckpoint();
    derby.createRunningProcess(id.getId(), processId);
    RewriteFilesInput input =
        new RewriteFilesInput(
            new DataFile[0], new DataFile[0], new ContentFile<?>[0], new ContentFile<?>[0], null);
    TaskRuntime<RewriteStageTask> task =
        new TaskRuntime<>(
            new OptimizingTaskId(processId, 1),
            new RewriteStageTask(id.getId(), "", input, new HashMap<>()));
    derby.write(
        OptimizingProcessMapper.class,
        mapper -> mapper.insertTaskRuntimes(Collections.singletonList(task)));
    AtomicReference<CommitReadiness> readiness = new AtomicReference<>(CommitReadiness.DEFER);
    ManagedOptimizingProcess process =
        new ManagedOptimizingProcess(
            envelope,
            processId,
            OptimizingType.MAJOR,
            CapabilityTag.CPU_GENERAL,
            false,
            false,
            pullGroup.quota(),
            budget,
            Collections.singletonList(new ManagedTask(task, 0, 0, 0)),
            ignored ->
                TaskCompletion.success(
                    new RewriteFilesOutput(
                        new DataFile[0], new DeleteFile[0], Collections.emptyMap()),
                    null),
            readiness::get);
    assertTrue(pullGroup.admit(process, null, () -> {}));
    OptimizingTask dispatched = pollPullGroup(0);
    assertNotNull(dispatched);

    // Drive consumption separately from the stage so task and stage share a single wake.
    finishAsyncStep();
    assertTrue(process.ackLegacy(dispatched.getTaskId(), "optimizer", 0));
    assertFalse(process.isCommitDeferred());
    assertEquals(0L, controller.reconcile().getRight().nextDelayNanos());
    finishAsyncStep();
    assertTrue(controller.reconcile().getRight().nextDelayNanos() < 0L);

    finishAsyncStep();
    OptimizingTaskResult completed =
        new OptimizingTaskResult(dispatched.getTaskId(), 0)
            .setSummary(dispatched.getProperties())
            .setTaskOutput(new byte[] {1});
    assertTrue(process.complete("optimizer", completed, System.currentTimeMillis(), 0));
    assertEquals(ControlPhase.EXECUTING, envelope.getPhase());
    assertTrue(process.isCommitDeferred());
    assertEquals(0L, controller.reconcile().getRight().nextDelayNanos());

    // Even an unchanged deferred version cannot park without a retry deadline.
    finishAsyncStep();
    long nextDelay = controller.reconcile().getRight().nextDelayNanos();
    assertTrue(nextDelay >= 0L && nextDelay <= TimeUnit.SECONDS.toNanos(1));
    readiness.set(CommitReadiness.READY);
    finishAsyncStep();
    assertEquals(ControlPhase.COMMITTING, envelope.getPhase());
  }

  private void finishAsyncStep() throws InterruptedException {
    assertSame(ReconcileResult.asyncPending(), controller.reconcile().getRight());
    await(() -> !controller.isTransitionActive());
  }

  @Test
  void taskCompletionBeforeAsyncExecutionResultIsConsumedWakesCommit() throws Exception {
    bindPullGroup(new AtomicLong(1));
    seedExecutingCheckpoint();

    controller.reconcile();
    await(() -> !controller.isTransitionActive());
    // The last task publishes COMMITTING after the execution check decided to park.
    envelope.setInternalPhase(ControlPhase.COMMITTING);
    assertEquals(0L, controller.reconcile().getRight().nextDelayNanos());
  }

  @Test
  void retireBeforeAsyncExecutionResultIsConsumedWakesDrain() throws Exception {
    bindPullGroup(new AtomicLong(1));
    seedExecutingCheckpoint();

    controller.reconcile();
    await(() -> !controller.isTransitionActive());
    // Retiring while an async EXECUTING step is completing must wake immediately to drain.
    controller.retire();
    assertEquals(0L, controller.reconcile().getRight().nextDelayNanos());
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void blockerOrLastOptimizerDisconnectDuringPlanningReleasesTheGrant(boolean blocked)
      throws Exception {
    AtomicLong cores = new AtomicLong(1);
    PlanningMemoryBudget budget = bindPullGroup(cores);
    AtomicInteger plans = new AtomicInteger();
    doAnswer(
            invocation -> {
              plans.incrementAndGet();
              if (blocked) {
                envelope.setDispatchBlocked(true);
              } else {
                cores.set(0);
                pullGroup.coresChanged();
              }
              return optimizerPlan(invocation.getArgument(0), VERSION);
            })
        .when(plugin)
        .plan(any());

    start();
    await(() -> envelope.getProjectedStatus() == OptimizingStatus.PENDING);
    assertNull(pollPullGroup(TimeUnit.SECONDS.toNanos(1)));
    assertEquals(1, plans.get());
    assertEquals(OptimizingStatus.PENDING, envelope.getProjectedStatus());
    assertFalse(pullGroup.hasPlanningGrant(id.getId()));
    assertTrue(lanes.loadOrGetActiveLanes(id.getId()).isEmpty());
    assertNull(derby.process(processId));
    assertTrue(pins.loadOrGetActivePins(id.getId()).isEmpty());
    assertEquals(0L, budget.getUsedBytes());
  }

  @Test
  void interruptedPlanningAtStartupReturnsToUnpinnedPendingWithNoOptimizers() throws Exception {
    AtomicLong cores = new AtomicLong();
    PlanningMemoryBudget budget = bindPullGroup(cores);
    envelope.observeVersions(41, -1);
    LifecycleCheckpoint saved =
        LifecycleCheckpoint.initial(envelope)
            .evaluating(envelope)
            .planning(processId, ACTION, VERSION, false);
    derby.write(
        TableRuntimeMapper.class,
        mapper -> {
          mapper.saveState(id.getId(), TableTransitions.STATE_KEY, saved.encode());
          TableRuntimeMeta meta = mapper.selectRuntime(id.getId());
          org.apache.amoro.table.TableSummary summary = meta.getTableSummary();
          summary.setPendingFileCount(7);
          summary.setPendingFileSize(8192L);
          meta.setStatusCode(OptimizingStatus.PLANNING.getCode());
          mapper.updateRuntime(meta);
        });
    pins.addPin(
        id.getId(),
        VersionPin.of(processId, ACTION.getActionClass(), "default", 41, 100, 100),
        EPOCH);
    doAnswer(
            invocation -> {
              throw new AssertionError("Recovered planning must wait for poll");
            })
        .when(plugin)
        .plan(any());

    assertEquals(0, controller.recoverAtStartup());
    start();
    await(() -> controller.reconcileCount() > 0);
    assertEquals(ControlPhase.IDLE, TableTransitions.persistedPhase(savedState()));
    assertEquals(0L, TableTransitions.persistedProcessId(savedState()));
    assertEquals(0L, envelope.getActiveProcessId());
    assertEquals(OptimizingStatus.PENDING, envelope.getProjectedStatus());
    org.apache.amoro.table.TableSummary summary =
        derby
            .read(TableRuntimeMapper.class, mapper -> mapper.selectRuntime(id.getId()))
            .getTableSummary();
    assertEquals(7, summary.getPendingFileCount());
    assertEquals(8192L, summary.getPendingFileSize());
    assertTrue(new VersionPinStore().loadOrGetActivePins(id.getId()).isEmpty());
    assertNull(derby.process(processId));
    assertNull(pollPullGroup(0));
    assertEquals(0, budget.getUsedBytes());
  }

  private PlanningMemoryBudget bindPullGroup(AtomicLong cores) {
    AmoroTable<?> target = derby.table(id);
    DefaultTableRuntime runtime = mock(DefaultTableRuntime.class);
    when(runtime.getTableIdentifier()).thenReturn(id);
    when(runtime.getFormat()).thenReturn(TableFormat.ICEBERG);
    org.apache.amoro.config.OptimizingConfig config =
        mock(org.apache.amoro.config.OptimizingConfig.class);
    when(runtime.getOptimizingConfig()).thenReturn(config);
    TableRuntimeMeta meta =
        derby.read(TableRuntimeMapper.class, mapper -> mapper.selectRuntime(id.getId()));
    when(runtime.getTableConfig()).thenReturn(meta.getTableConfig());
    when(runtime.getMaxInputSizePerThread()).thenReturn(1L << 20);
    FencedCommitCoordinator commits = new FencedCommitCoordinator(receipts, pins, lanes);
    ManagedReadyProcessRing ready = new ManagedReadyProcessRing();
    PlanningMemoryBudget budget = new PlanningMemoryBudget(16L << 20);
    ManagedProcessFinalizer finalizer = new ManagedProcessFinalizer(commits, receipts, pins, lanes);
    OptimizingRecoveryCoordinator recovery =
        new OptimizingRecoveryCoordinator(
            ready, budget, receipts, finalizer, System::currentTimeMillis);
    pullGroup =
        new OptimizingGroupCoordinator(
            "group",
            new OptimizingGroupCoordinator.Config(1, 1, 0, 0, false, null, cores::get),
            new PlanningAdmissionCoordinator(budget, ready),
            ready,
            new OwnerReconciler(receipts, System::currentTimeMillis),
            recovery,
            new TaskTimeoutReaper(0, 0),
            commits,
            finalizer);
    controller =
        new TableLifecycleController(
            envelope,
            runtime,
            plugin,
            () -> target,
            localEpoch::get,
            () -> false,
            e -> scheduler.wakeUp(e, 0),
            transitions);
    controller.bindOptimizingGroup(
        pullGroup,
        () ->
            pullGroup.recover(
                envelope, plugin, false, CapabilityTag.CPU_GENERAL, runtime, null, null, scheduler),
        () -> true);
    binding.set(controller);
    return budget;
  }

  private OptimizingTask pollPullGroup(long waitNanos) throws InterruptedException {
    return pullGroup.pollTask(null, "optimizer", 0, waitNanos);
  }

  @Test
  void followsSevenStateKernelThroughDurableTaskDispatchAndCommit() throws Exception {
    start();
    await(() -> ring.readyTaskCount() == 1);
    assertEquals(ControlPhase.EXECUTING, envelope.getPhase());
    assertThrows(
        PersistenceException.class,
        () ->
            ring.pollTask(
                "group",
                null,
                "optimizer",
                0,
                (entry, task, token, thread) -> {
                  derby.transaction(
                      () -> {
                        derby.write(
                            OptimizingProcessMapper.class,
                            mapper ->
                                assertEquals(
                                    1,
                                    mapper.scheduleTaskIfPlanned(
                                        entry.getProcessId(),
                                        task.getTaskId().getTaskId(),
                                        token,
                                        thread,
                                        System.currentTimeMillis(),
                                        task.getProperties())));
                        throw new IllegalStateException("injected rollback after schedule CAS");
                      });
                  return true;
                }));
    assertEquals(1, ring.readyTaskCount());
    assertEquals(TaskRuntime.Status.PLANNED, durableTaskStatus());
    TaskRuntime<?> task = ring.pollTask("group", null, "optimizer", 0, transitions::scheduleTask);
    assertNotNull(task);
    assertEquals(TaskRuntime.Status.SCHEDULED, task.getStatus());
    assertEquals("1", task.getProperties().get(TaskProperties.TASK_ATTEMPT_ID));
    assertEquals(TaskRuntime.Status.SCHEDULED, durableTaskStatus());
    assertEquals(0, ring.readyTaskCount());
    task.setStatus(TaskRuntime.Status.SUCCESS);
    derby.write(OptimizingProcessMapper.class, mapper -> mapper.updateTaskRuntime(task));
    scheduler.wakeUp(envelope, 0);

    await(() -> envelope.getPhase() == ControlPhase.IDLE);
    assertTrue(
        visited.containsAll(
            Arrays.asList(
                ControlPhase.IDLE,
                ControlPhase.EVALUATING,
                ControlPhase.PLANNING,
                ControlPhase.EXECUTING,
                ControlPhase.COMMITTING)));
    assertEquals(ProcessStatus.SUCCESS, derby.process(processId).getStatus());
    assertEquals(1, nativeCommits.get());
    assertReleased();
    long storedVersion = savedState().getStateVersion();
    long checks = controller.zeroWriteIdleChecks();
    scheduler.wakeUp(envelope, 0);
    await(() -> controller.zeroWriteIdleChecks() > checks);
    assertEquals(storedVersion, savedState().getStateVersion());
  }

  @Test
  void requestCancelDrainsScheduledWorkAndRetiresReceipt() throws Exception {
    start();
    await(() -> ring.readyTaskCount() == 1);
    assertNotNull(ring.pollTask("group", null, "optimizer", 0, transitions::scheduleTask));
    assertFalse(controller.requestCancel(id.getId(), processId + 1));
    assertTrue(controller.requestCancel(id.getId(), processId));

    await(() -> envelope.getPhase() == ControlPhase.IDLE);
    assertTrue(visited.contains(ControlPhase.DRAINING));
    assertEquals(ProcessStatus.CANCELED, derby.process(processId).getStatus());
    assertEquals(TaskRuntime.Status.CANCELED, durableTaskStatus());
    assertEquals(0, nativeCommits.get());
    assertReleased();
    assertThrows(
        IllegalStateException.class,
        () -> receipts.bindEmpty(id.getId(), CommitReceipt.empty(processId, EPOCH, 1), EPOCH));
  }

  @Test
  void backsOffAnIndeterminateCommitAndConvergesWithoutRepublishing() throws Exception {
    AtomicInteger probes = new AtomicInteger();
    when(plugin.createCommitter(any()))
        .thenReturn(
            Optional.of(
                () -> {
                  nativeCommits.incrementAndGet();
                  throw new NoSuchMethodError("commit response lost");
                }));
    when(plugin.publicationProbe(TableFormat.ICEBERG))
        .thenReturn(
            (target, receipt) -> {
              assertFalse(NestedSqlSession.hasActiveSession());
              assertEquals(CommitReceipt.State.IN_FLIGHT, receipt.getState());
              assertEquals(ProcessStatus.RUNNING, derby.process(processId).getStatus());
              if (probes.incrementAndGet() == 1) {
                throw new AssertionError("probe plugin failed");
              }
              return ProbeOutcome.PUBLISHED;
            });
    start();
    await(() -> ring.readyTaskCount() == 1);
    TaskRuntime<?> task = ring.pollTask("group", null, "optimizer", 0, transitions::scheduleTask);
    assertNotNull(task);
    task.setStatus(TaskRuntime.Status.SUCCESS);
    derby.write(OptimizingProcessMapper.class, mapper -> mapper.updateTaskRuntime(task));
    scheduler.wakeUp(envelope, 0);

    await(() -> envelope.getPhase() == ControlPhase.IDLE);
    assertTrue(visited.contains(ControlPhase.RECONCILING_COMMIT));
    assertEquals(1, controller.commitProbeResolutions());
    assertEquals(2, probes.get());
    assertEquals(1, nativeCommits.get());
    assertEquals(1, scheduler.liveWorkerCount());
    assertEquals(ProcessStatus.SUCCESS, derby.process(processId).getStatus());
    assertReleased();
  }

  @Test
  void asyncCommitProbeKeepsFibonacciBackoffAndWarnsOnFourthFailure() throws Exception {
    seedInFlight(System.currentTimeMillis());
    AtomicInteger probes = new AtomicInteger();
    when(plugin.publicationProbe(TableFormat.ICEBERG))
        .thenReturn(
            (target, receipt) ->
                probes.incrementAndGet() == 5
                    ? ProbeOutcome.PUBLISHED
                    : ProbeOutcome.INDETERMINATE);
    AtomicLong now = new AtomicLong(1L);
    long[] backoff = {3, 3, 5, 8};
    scheduler.close();
    scheduler =
        new SingleFlightMailBoxScheduler(
            1,
            controller::reconcile,
            now::get,
            Arrays.stream(backoff).map(TimeUnit.SECONDS::toNanos).toArray());

    Logger backend = (Logger) LogManager.getLogger(SingleFlightMailBoxScheduler.class);
    List<String> warnings = new CopyOnWriteArrayList<>();
    AbstractAppender appender =
        new AbstractAppender("async-probe-backoff", null, null, false, Property.EMPTY_ARRAY) {
          @Override
          public void append(LogEvent event) {
            if (event.getLevel() == Level.WARN
                && event.getMessage().getFormattedMessage().contains("table " + id.getId() + " ")) {
              warnings.add(event.getMessage().getFormattedMessage());
            }
          }
        };
    appender.start();
    backend.addAppender(appender);
    try {
      assertTrue(scheduler.registerAndWake(envelope));
      for (int i = 0; i < backoff.length; i++) {
        int attempt = i + 1;
        await(
            () ->
                envelope.mailboxState() == TableControlEnvelope.QUEUED
                    && envelope.getConsecutiveFailures() == attempt
                    && envelope.getNextDesiredNanos() > now.get());
        assertEquals(attempt, probes.get());
        assertFalse(envelope.isQueuedUrgent());
        long deadline = envelope.getNextDesiredNanos();
        long minimum = TimeUnit.SECONDS.toNanos(backoff[i]);
        assertTrue(deadline - now.get() >= minimum);
        assertTrue(deadline - now.get() <= minimum + TimeUnit.MILLISECONDS.toNanos(250));
        assertEquals(attempt == 4 ? 1 : 0, warnings.size());
        now.set(deadline);
        scheduler.signalTimeAdvanced();
      }
      await(
          () -> envelope.getPhase() == ControlPhase.IDLE && envelope.getConsecutiveFailures() == 0);
      assertTrue(warnings.get(0).contains("attempt=4"));
      assertTrue(warnings.get(0).contains("commit-uncertain"));
      assertEquals(5, probes.get());
      assertEquals(0, nativeCommits.get());
      assertEquals(ProcessStatus.SUCCESS, derby.process(processId).getStatus());
      assertReleased();
    } finally {
      backend.removeAppender(appender);
      appender.stop();
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void expiredInFlightCommitWaitsForProofEvenIfTableCannotBeLoaded(boolean unloadable)
      throws Exception {
    seedInFlight(System.currentTimeMillis() - RECONCILE_TIMEOUT_MILLIS);
    if (unloadable) {
      tableLoadFailure.set(new IllegalStateException("catalog unavailable"));
    }
    AtomicReference<ProbeOutcome> outcome = new AtomicReference<>(ProbeOutcome.INDETERMINATE);
    when(plugin.publicationProbe(TableFormat.ICEBERG))
        .thenReturn((target, receipt) -> outcome.get());
    assertTrue(scheduler.registerAndWake(envelope));
    await(() -> envelope.getConsecutiveFailures() > 0);
    assertEquals(0, controller.commitProbeResolutions());
    assertEquals(ProcessStatus.RUNNING, derby.process(processId).getStatus());
    assertTrue(receipts.loadOrGetReceipt(id.getId()).isInFlight());

    tableLoadFailure.set(null);
    outcome.set(ProbeOutcome.PUBLISHED);
    assertTrue(scheduler.wakeUp(envelope, 0));
    await(
        () -> controller.commitProbeResolutions() == 1 && envelope.getPhase() == ControlPhase.IDLE);
    assertEquals(ProcessStatus.SUCCESS, derby.process(processId).getStatus());
    assertEquals(0, nativeCommits.get());
    assertReleased();
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void nonFatalPreparationErrorFailsImmediatelyWithoutCreatingAnInFlightReceipt(boolean tableLoad)
      throws Exception {
    if (tableLoad) {
      tableLoadFailure.set(new NoSuchMethodError("table loader ABI"));
    } else {
      when(plugin.createCommitter(any())).thenThrow(new AssertionError("committer invariant"));
    }
    seedCommitPreparation(true);
    assertTrue(scheduler.registerAndWake(envelope));
    await(
        () ->
            derby.process(processId).getStatus() == ProcessStatus.FAILED
                && envelope.getPhase() == ControlPhase.IDLE);
    assertTrue(
        derby
            .process(processId)
            .getFailMessage()
            .contains(tableLoad ? "table loader ABI" : "committer invariant"));
    assertFalse(visited.contains(ControlPhase.RECONCILING_COMMIT));
    assertEquals(0, nativeCommits.get());
    assertEquals(0, scheduler.totalTransientFailures());
    assertReleased();
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void cancelRechecksPublicationBeforeReleasingTheTable(boolean published) throws Exception {
    seedInFlight(System.currentTimeMillis());
    AtomicReference<ProbeOutcome> outcome = new AtomicReference<>(ProbeOutcome.INDETERMINATE);
    when(plugin.publicationProbe(TableFormat.ICEBERG))
        .thenReturn((target, receipt) -> outcome.get());
    assertTrue(scheduler.registerAndWake(envelope));
    await(() -> envelope.getConsecutiveFailures() > 0);
    long failures = scheduler.totalTransientFailures();
    assertTrue(controller.requestCancel(id.getId(), processId));
    await(
        () -> {
          TableRuntimeState state = savedState();
          return state != null
              && TableTransitions.persistedCancellation(state)
              && scheduler.totalTransientFailures() > failures;
        });
    assertEquals(ProcessStatus.RUNNING, derby.process(processId).getStatus());
    assertTrue(receipts.loadOrGetReceipt(id.getId()).isInFlight());
    outcome.set(published ? ProbeOutcome.PUBLISHED : ProbeOutcome.NOT_PUBLISHED);
    assertTrue(scheduler.wakeUp(envelope, 0));
    await(() -> envelope.getPhase() == ControlPhase.IDLE);
    assertEquals(
        published ? ProcessStatus.SUCCESS : ProcessStatus.CLOSED,
        derby.process(processId).getStatus());
    if (!published) {
      assertEquals("Commit publication ruled out", derby.process(processId).getFailMessage());
    }
    assertReleased();
  }

  @Test
  void retirementLeavesUnknownPublicationInFlight() throws Exception {
    seedInFlight(System.currentTimeMillis());
    AtomicBoolean published = new AtomicBoolean();
    AtomicInteger probes = new AtomicInteger();
    when(plugin.publicationProbe(TableFormat.ICEBERG))
        .thenReturn(
            (target, receipt) -> {
              probes.incrementAndGet();
              return published.get() ? ProbeOutcome.PUBLISHED : ProbeOutcome.INDETERMINATE;
            });
    controller.retire();
    assertTrue(scheduler.registerAndWake(envelope));
    await(() -> envelope.getConsecutiveFailures() > 0);
    assertTrue(probes.get() >= 1);
    assertEquals(ProcessStatus.RUNNING, derby.process(processId).getStatus());
    assertEquals(CommitReceipt.State.IN_FLIGHT, receipts.loadOrGetReceipt(id.getId()).getState());
    published.set(true);
    assertTrue(scheduler.wakeUp(envelope, 0));
    await(() -> envelope.getPhase() == ControlPhase.IDLE);
    assertEquals(ProcessStatus.SUCCESS, derby.process(processId).getStatus());
    assertReleased();
  }

  @Test
  void anEmptyReceiptInReconciliationReturnsToNormalCommit() throws Exception {
    seedCommitPreparation(true);
    long version = savedState().getStateVersion();
    derby.write(
        TableRuntimeMapper.class,
        mapper ->
            mapper.setStateValueIfVersion(
                id.getId(),
                TableTransitions.STATE_KEY,
                version,
                commitCheckpoint(ControlPhase.RECONCILING_COMMIT).encode()));
    assertTrue(scheduler.registerAndWake(envelope));
    await(
        () ->
            envelope.getPhase() == ControlPhase.IDLE
                && derby.process(processId).getStatus() == ProcessStatus.SUCCESS);
    assertTrue(visited.contains(ControlPhase.COMMITTING));
    assertEquals(1, nativeCommits.get());
    assertReleased();
  }

  @Test
  void mailboxContentionKeepsAnEmptyReceiptInCommitting() throws Exception {
    seedCommitPreparation(true);
    CountDownLatch entered = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    IllegalStateException lookupFailure = new IllegalStateException("Concurrent lookup failed");
    AmoroTable<?> other = mock(AmoroTable.class);
    when(other.id())
        .thenAnswer(
            invocation -> {
              entered.countDown();
              assertTrue(release.await(10, TimeUnit.SECONDS));
              throw lookupFailure;
            });
    ExecutorService otherPublisher = Executors.newSingleThreadExecutor();
    try {
      Future<CommitOutcome> running =
          otherPublisher.submit(
              () ->
                  commits.commit(
                      id.getId(),
                      processId,
                      EPOCH,
                      CommitReceipt.defaultCommitToken(processId),
                      other,
                      () -> false,
                      () -> {
                        throw new AssertionError("Lookup must fail before publication");
                      },
                      CommitPublicationProbe.unsupported()));
      assertTrue(entered.await(10, TimeUnit.SECONDS));
      assertTrue(scheduler.registerAndWake(envelope));
      await(() -> envelope.getConsecutiveFailures() > 0);
      assertEquals(ControlPhase.COMMITTING, envelope.getPhase());
      assertEquals(CommitReceipt.State.EMPTY, receipts.loadOrGetReceipt(id.getId()).getState());

      release.countDown();
      assertSame(
          lookupFailure,
          assertThrows(ExecutionException.class, () -> running.get(10, TimeUnit.SECONDS))
              .getCause());
      assertTrue(scheduler.wakeUp(envelope, 0));
      await(
          () ->
              envelope.getPhase() == ControlPhase.IDLE
                  && derby.process(processId).getStatus() == ProcessStatus.SUCCESS);
      assertFalse(visited.contains(ControlPhase.RECONCILING_COMMIT));
      assertEquals(1, nativeCommits.get());
      assertReleased();
    } finally {
      release.countDown();
      otherPublisher.shutdownNow();
    }
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        "append-full",
        "pk-major",
        "published",
        "pk-full",
        "iceberg",
        "missing-task",
        "wrong-token"
      })
  void restartProbesBeforeReplayingOnlyIntactPaimonWork(String scenario) throws Exception {
    boolean paimon = !"iceberg".equals(scenario);
    boolean published = "published".equals(scenario);
    boolean replayed = "append-full".equals(scenario) || "pk-major".equals(scenario);
    String nativeToken = "persisted-commit-user-and-identifier";
    TableFormat format = paimon ? TableFormat.PAIMON : TableFormat.ICEBERG;
    when(runtime.getFormat()).thenReturn(format);
    when(plugin.supportsRecoveryCommitReplay()).thenReturn(paimon);
    when(plugin.supportsReplanOnRecovery(any(), eq(OptimizingType.FULL)))
        .thenReturn("pk-full".equals(scenario));
    when(plugin.recoveryCommitToken(any()))
        .thenReturn(
            Optional.of("wrong-token".equals(scenario) ? "unrelated-identity" : nativeToken));
    seedCommitPreparation(true);
    LifecycleCheckpoint checkpoint = commitCheckpoint(ControlPhase.COMMITTING);
    checkpoint.optimizingType =
        "append-full".equals(scenario) || "pk-full".equals(scenario)
            ? OptimizingType.FULL
            : OptimizingType.MAJOR;
    long version = savedState().getStateVersion();
    derby.write(
        TableRuntimeMapper.class,
        mapper ->
            mapper.setStateValueIfVersion(
                id.getId(), TableTransitions.STATE_KEY, version, checkpoint.encode()));
    receipts.bindRecoveryIdentity(
        id.getId(),
        CommitReceipt.empty(processId, EPOCH, nativeToken, System.currentTimeMillis()),
        EPOCH);
    receipts.markInFlight(
        id.getId(), processId, EPOCH, nativeToken, System.currentTimeMillis(), EPOCH);
    if (!"missing-task".equals(scenario)) {
      persistSuccessfulTask();
    }
    List<String> calls = new CopyOnWriteArrayList<>();
    AtomicReference<ProbeOutcome> outcome =
        new AtomicReference<>(published ? ProbeOutcome.PUBLISHED : ProbeOutcome.INDETERMINATE);
    when(plugin.publicationProbe(format))
        .thenReturn(
            (target, receipt) -> {
              assertEquals(nativeToken, receipt.getCommitToken());
              calls.add("probe");
              return outcome.get();
            });
    TableOptimizingCommitter committer = mock(TableOptimizingCommitter.class);
    doAnswer(
            invocation -> {
              assertEquals(Collections.singletonList("probe"), calls);
              calls.add("replay");
              return null;
            })
        .when(committer)
        .commit(CommitMode.RECOVERY_REPLAY);
    when(plugin.createCommitter(any()))
        .thenAnswer(
            invocation -> {
              org.apache.amoro.controlplane.spi.ActionCommitContext context =
                  invocation.getArgument(0);
              assertEquals(nativeToken, context.getCommitToken());
              assertEquals(EPOCH, context.getShardEpoch());
              assertEquals(1, context.getSuccessTasks().size());
              return Optional.of(committer);
            });

    assertTrue(scheduler.registerAndWake(envelope));
    if (published || replayed) {
      await(
          () ->
              envelope.getPhase() == ControlPhase.IDLE
                  && derby.process(processId).getStatus() == ProcessStatus.SUCCESS);
      assertEquals(
          replayed ? Arrays.asList("probe", "replay") : Collections.singletonList("probe"), calls);
    } else {
      await(() -> envelope.getConsecutiveFailures() > 0);
      assertEquals(ProcessStatus.RUNNING, derby.process(processId).getStatus());
      assertTrue(controller.requestCancel(id.getId(), processId));
      await(() -> TableTransitions.persistedCancellation(savedState()));
      assertTrue(receipts.loadOrGetReceipt(id.getId()).isInFlight());
      outcome.set(ProbeOutcome.NOT_PUBLISHED);
      assertTrue(scheduler.wakeUp(envelope, 0));
      await(() -> envelope.getPhase() == ControlPhase.IDLE);
      assertEquals(ProcessStatus.CLOSED, derby.process(processId).getStatus());
    }
    if (replayed) {
      verify(committer).commit(CommitMode.RECOVERY_REPLAY);
    } else {
      verify(plugin, never()).createCommitter(any());
    }
    verify(committer, never()).commit();
    assertReleased();
  }

  private void persistSuccessfulTask() {
    RewriteFilesInput input =
        new RewriteFilesInput(
            new DataFile[0], new DataFile[0], new ContentFile<?>[0], new ContentFile<?>[0], null);
    RewriteStageTask descriptor = new RewriteStageTask(id.getId(), "", input, new HashMap<>());
    RewriteFilesOutput output =
        new RewriteFilesOutput(new DataFile[0], new DeleteFile[0], Collections.emptyMap());
    descriptor.setOutputBytes(SerializationUtil.simpleSerialize(output).array());
    TaskRuntime<RewriteStageTask> task =
        new TaskRuntime<>(new OptimizingTaskId(processId, 1), descriptor);
    task.setStatus(TaskRuntime.Status.SUCCESS);
    derby.write(
        OptimizingProcessMapper.class,
        mapper -> mapper.insertTaskRuntimes(Collections.singletonList(task)));
    TaskFilesPersistence.persistTaskInputs(processId, Collections.singletonList(task));
  }

  @ParameterizedTest
  @ValueSource(strings = {"missing-state", "corrupt-payload", "committer-builder"})
  void deterministicPreparationFailureSettlesBeforeNativeCommit(String fault) throws Exception {
    seedCommitPreparation(!"missing-state".equals(fault));
    if ("corrupt-payload".equals(fault)) {
      derby.write(
          OptimizingProcessMapper.class,
          mapper -> mapper.updateEncodedProcessInputFiles(processId, new byte[] {1, 2, 3}));
    }
    if ("committer-builder".equals(fault)) {
      when(plugin.createCommitter(any())).thenThrow(new IllegalStateException("schema drift"));
    }
    assertTrue(scheduler.registerAndWake(envelope));
    await(
        () ->
            envelope.getPhase() == ControlPhase.IDLE
                && derby.process(processId).getStatus() == ProcessStatus.FAILED);
    String failMessage = derby.process(processId).getFailMessage();
    switch (fault) {
      case "missing-state":
        assertEquals("Missing optimizing process state for process " + processId, failMessage);
        verify(plugin, never()).createCommitter(any());
        break;
      case "corrupt-payload":
        assertTrue(failMessage.contains("OptimizingPayloadException"));
        assertTrue(failMessage.contains("rewrite_input"));
        verify(plugin, never()).createCommitter(any());
        break;
      case "committer-builder":
        assertTrue(failMessage.contains("java.lang.IllegalStateException: schema drift"));
        break;
      default:
        throw new AssertionError(fault);
    }
    assertEquals(0, nativeCommits.get());
    assertReleased();
  }

  @ParameterizedTest
  @ValueSource(strings = {"rewrite_input", "rewrite_output"})
  void corruptPersistedPayloadSettlesBeforeNativeCommit(String field) throws Exception {
    seedCommitPreparation(true);
    OptimizingPayloadException decodeFailure;
    if ("rewrite_input".equals(field)) {
      derby.write(
          OptimizingProcessMapper.class,
          mapper ->
              mapper.updateEncodedProcessInputFiles(
                  processId, new byte[] {0x1f, (byte) 0x8b, 0x08, 1, 2}));
      decodeFailure =
          assertThrows(
              OptimizingPayloadException.class,
              () -> TaskFilesPersistence.loadTaskInputs(processId));
      assertEquals(FailureReason.CORRUPT_GZIP, decodeFailure.getReason());
    } else {
      TaskRuntime<RewriteStageTask> task =
          new TaskRuntime<>(
              new OptimizingTaskId(processId, 1),
              new RewriteStageTask(id.getId(), "", null, Collections.emptyMap()));
      task.setStatus(TaskRuntime.Status.SUCCESS);
      derby.write(
          OptimizingProcessMapper.class,
          mapper -> mapper.insertTaskRuntimes(Collections.singletonList(task)));
      try (SqlSession session = SqlSessionFactoryProvider.getInstance().get().openSession(true);
          PreparedStatement statement =
              session
                  .getConnection()
                  .prepareStatement(
                      "UPDATE task_runtime SET rewrite_output = ? WHERE process_id = ? AND task_id = ?")) {
        statement.setBytes(1, new byte[] {(byte) 0xac, (byte) 0xed, 0, 5});
        statement.setLong(2, processId);
        statement.setInt(3, 1);
        assertEquals(1, statement.executeUpdate());
      }
      PersistenceException failure =
          assertThrows(
              PersistenceException.class,
              () ->
                  derby.read(
                      OptimizingProcessMapper.class,
                      mapper -> mapper.selectTaskRuntimes(id.getId(), processId)));
      assertTrue(failure.getCause() instanceof org.apache.ibatis.exceptions.PersistenceException);
      decodeFailure =
          ExceptionUtils.getThrowableList(failure).stream()
              .filter(OptimizingPayloadException.class::isInstance)
              .map(OptimizingPayloadException.class::cast)
              .findFirst()
              .orElseThrow(AssertionError::new);
      assertEquals(FailureReason.DESERIALIZATION_FAILED, decodeFailure.getReason());
    }
    assertTrue(ExceptionUtils.getRootCause(decodeFailure) instanceof IOException);

    assertTrue(scheduler.registerAndWake(envelope));
    await(
        () ->
            envelope.getConsecutiveFailures() > 0
                || (envelope.getPhase() == ControlPhase.IDLE
                    && derby.process(processId).getStatus() == ProcessStatus.FAILED));
    assertEquals(0, envelope.getConsecutiveFailures());
    String message = derby.process(processId).getFailMessage();
    assertTrue(message.contains(decodeFailure.getMessage()));
    assertTrue(message.contains("java.io.EOFException"));
    verify(plugin, never()).createCommitter(any());
    assertEquals(0, nativeCommits.get());
    assertReleased();
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void transientPreparationFailureKeepsTheUnstartedReceipt(boolean unloadable) throws Exception {
    seedCommitPreparation(true);
    AtomicBoolean first = new AtomicBoolean(true);
    if (unloadable) {
      tableLoadFailure.set(new IllegalStateException("transient catalog load failure"));
    } else {
      when(plugin.createCommitter(any()))
          .thenAnswer(
              invocation -> {
                if (first.getAndSet(false)) {
                  throw new IllegalStateException(
                      "transient committer build failure",
                      new IOException("catalog response unavailable"));
                }
                return Optional.of((TableOptimizingCommitter) nativeCommits::incrementAndGet);
              });
    }
    assertTrue(scheduler.registerAndWake(envelope));
    await(
        () ->
            envelope.getPhase() == ControlPhase.COMMITTING
                && envelope.mailboxState() == TableControlEnvelope.QUEUED
                && envelope.getConsecutiveFailures() == 1);
    assertEquals(ProcessStatus.RUNNING, derby.process(processId).getStatus());
    assertEquals(CommitReceipt.State.EMPTY, receipts.loadOrGetReceipt(id.getId()).getState());
    assertEquals(0, nativeCommits.get());

    tableLoadFailure.set(null);
    assertTrue(scheduler.wakeUp(envelope, 0));
    await(
        () ->
            envelope.getPhase() == ControlPhase.IDLE
                && derby.process(processId).getStatus() == ProcessStatus.SUCCESS);
    assertEquals(1, nativeCommits.get());
    assertReleased();
  }

  private void seedCommitPreparation(boolean hasProcessState) {
    long tableId = id.getId();
    seedActiveProcess();
    LifecycleCheckpoint saved = commitCheckpoint(ControlPhase.COMMITTING);
    derby.write(
        TableRuntimeMapper.class,
        mapper -> mapper.saveState(tableId, TableTransitions.STATE_KEY, saved.encode()));
    receipts.bindEmpty(tableId, CommitReceipt.empty(processId, EPOCH, 1L), EPOCH);
    if (hasProcessState) {
      derby.write(
          OptimizingProcessMapper.class,
          mapper -> mapper.insertInternalProcessState(tableId, processId, 41, -1, null, null));
    }
  }

  private LifecycleCheckpoint commitCheckpoint(ControlPhase phase) {
    return LifecycleCheckpoint.initial(envelope)
        .recovered(phase, processId, ACTION, VERSION, ExecutionMode.OPTIMIZER_TASKS);
  }

  private void seedInFlight(long updatedAt) {
    seedActiveProcess();
    receipts.markInFlight(
        id.getId(),
        processId,
        EPOCH,
        CommitReceipt.defaultCommitToken(processId),
        updatedAt,
        EPOCH);
  }

  private void seedActiveProcess() {
    long tableId = id.getId();
    derby.createRunningProcess(tableId, processId);
    pins.addPin(
        tableId, VersionPin.of(processId, TableActionClass.REWRITE_DATA, 41, 100, 1), EPOCH);
    lanes.registerLane(
        tableId,
        new ActionLaneEntry(
            processId,
            TableActionClass.REWRITE_DATA,
            "MAJOR",
            ActionUrgency.REWRITE,
            "AMORO",
            null,
            1),
        EPOCH);
  }

  private static final ActionDescriptor CLEAN =
      ActionDescriptor.builder(
              TableActionClass.RECLAIM_STORAGE, "clean-orphans", ActionUrgency.NORMAL_MAINTENANCE)
          .build();

  private void seedRemote(long pid, String job, ProcessStatus status, int retry) {
    derby.write(
        TableProcessMapper.class,
        mapper ->
            mapper.insertProcess(
                id.getId(),
                pid,
                job,
                status,
                CLEAN.getActionName(),
                "running",
                "engine",
                retry,
                System.currentTimeMillis(),
                Collections.emptyMap(),
                Collections.singletonMap("clean-orphans-trigger-time", "123456")));
  }

  @Test
  void productionDefaultSkipsMaintenanceEvenWhenDue() {
    when(plugin.supportedActionClasses(TableFormat.ICEBERG))
        .thenReturn(Collections.singleton(CLEAN.getActionClass()));
    maintenanceDue.set(true);
    transitions.restore(controller);
    transitions.step(controller);
    transitions.step(controller);
    verify(plugin, never()).evaluateAll(any());
    verify(plugin, never()).plan(any());
    verify(engine, never()).submitTableProcess(any(), any());
    assertReleased();
  }

  @Test
  void productionDefaultDoesNotAdoptLegacyMaintenance() {
    seedRemote(processId, "legacy", ProcessStatus.RUNNING, 2);
    assertFalse(transitions.isUnifiedMaintenanceEnabled());
    assertEquals(0, controller.recoverAtStartup());
    assertEquals(0, external.trackedCount());
    assertNull(savedState());
    assertEquals(0, derby.process(processId).getStateVersion());
  }

  @Test
  void legacyBarrierTracksDisabledActionsAndHonorsEachCancelIndependently() throws Exception {
    seedRemote(processId, "canceling", ProcessStatus.CANCELING, 2);
    seedRemote(processId + 1, "running", ProcessStatus.RUNNING, 1);
    AtomicBoolean done = new AtomicBoolean();
    when(engine.tryCancelTableProcess(any(), eq("canceling"))).thenReturn(ProcessStatus.CANCELING);
    when(engine.getStatusInfo("canceling"))
        .thenAnswer(
            call ->
                ProcessStatusInfo.of(done.get() ? ProcessStatus.CANCELED : ProcessStatus.RUNNING));
    when(engine.getStatusInfo("running"))
        .thenAnswer(
            call ->
                ProcessStatusInfo.of(done.get() ? ProcessStatus.SUCCESS : ProcessStatus.RUNNING));
    transitions.enableUnifiedMaintenance(null, new LifecycleMetrics(), new Configurations());
    assertEquals(0, controller.recoverAtStartup());
    assertTrue(LifecycleCheckpoint.decode(savedState()).isLegacyRecoveryBarrierActive());
    assertEquals(2, external.trackedCount());
    assertEquals(ProcessStatus.CANCELING, derby.process(processId).getStatus());
    assertEquals(ProcessStatus.RUNNING, derby.process(processId + 1).getStatus());
    done.set(true);
    await(() -> external.trackedCount() == 0);
    assertEquals(ProcessStatus.CANCELED, derby.process(processId).getStatus());
    assertEquals(ProcessStatus.SUCCESS, derby.process(processId + 1).getStatus());
    assertFalse(LifecycleCheckpoint.decode(savedState()).isLegacyRecoveryBarrierActive());
    TableRuntimeState cleanup =
        derby.read(
            TableRuntimeMapper.class,
            mapper -> mapper.getState(id.getId(), TableCleanupState.KEY.getKey()));
    assertEquals(
        123456L,
        TableCleanupState.KEY.deserialize(cleanup.getStateValue()).getLastOrphanFilesCleanTime());
    verify(plugin, never()).recoverExternalAction(any(), any());
    verify(engine, never()).submitTableProcess(any(), any());
    verify(engine).tryCancelTableProcess(any(), eq("canceling"));
    verify(engine, never()).tryCancelTableProcess(any(), eq("running"));
  }

  @Test
  void recoversPreparedFinalRetryWithPersistedIntentAndRetryNumber() throws Exception {
    seedRemote(processId, null, ProcessStatus.PENDING, 2);
    String key = "amoro-" + id.getId() + "-" + processId + "-r2";
    LifecycleCheckpoint prepared =
        LifecycleCheckpoint.initial(envelope)
            .recovered(
                ControlPhase.EXECUTING,
                processId,
                CLEAN,
                TableVersionStamp.empty(),
                ExecutionMode.EXTERNAL_ASYNC_ENGINE)
            .withRemoteSubmission(key, "PREPARED", 0L);
    derby.write(
        TableRuntimeMapper.class,
        mapper -> mapper.saveState(id.getId(), TableTransitions.STATE_KEY, prepared.encode()));
    when(plugin.supportedActionClasses(TableFormat.ICEBERG))
        .thenReturn(Collections.singleton(CLEAN.getActionClass()));
    when(engine.submitTableProcess(any(), eq(key))).thenReturn("last-retry");
    when(engine.getStatusInfo("last-retry")).thenReturn(ProcessStatusInfo.of(ProcessStatus.FAILED));
    Configurations config =
        Configurations.fromMap(
            Collections.singletonMap("lifecycle.remote-maintenance.max-retry-count", "2"));
    transitions.enableUnifiedMaintenance(null, new LifecycleMetrics(), config);
    assertEquals(0, controller.recoverAtStartup());
    await(() -> derby.process(processId).getStatus() == ProcessStatus.FAILED);
    verify(engine).submitTableProcess(any(), eq(key));
    assertEquals(2, derby.process(processId).getRetryNumber());
    assertEquals(
        TableProcessMeta.FAILED_TERMINAL_STAGE, derby.process(processId).getProcessStage());
  }

  @Test
  void discardedPlanningReleasesOnlyItsOwnPins() {
    long idValue = id.getId();
    LifecycleCheckpoint planning =
        LifecycleCheckpoint.initial(envelope).planning(processId, CLEAN, VERSION, false);
    derby.write(
        TableRuntimeMapper.class,
        mapper -> mapper.saveState(idValue, TableTransitions.STATE_KEY, planning.encode()));
    lanes.registerLane(
        idValue,
        ActionArbiter.planningLaneEntry(processId, CLEAN, ExecutionRequirement.localMaintenance(1)),
        EPOCH);
    pins.addPin(idValue, VersionPin.of(processId, CLEAN.getActionClass(), 41, 100, 1), EPOCH);
    pins.addPin(idValue, VersionPin.of(processId + 1, CLEAN.getActionClass(), 42, 100, 1), EPOCH);
    transitions.enableUnifiedMaintenance(null, new LifecycleMetrics(), new Configurations());
    assertEquals(0, controller.recoverAtStartup());
    assertEquals(ControlPhase.IDLE, TableTransitions.persistedPhase(savedState()));
    assertTrue(lanes.loadOrGetActiveLanes(idValue).isEmpty());
    assertEquals(1, pins.loadOrGetActivePins(idValue).size());
    assertEquals(processId + 1, pins.loadOrGetActivePins(idValue).get(0).getProcessId());
  }

  @Test
  void onlyReleasesPinsForVerifiedTerminalOwners() {
    seedRemote(processId, "running", ProcessStatus.RUNNING, 0);
    seedRemote(processId + 1, "done", ProcessStatus.SUCCESS, 0);
    seedRemote(processId + 2, "failed", ProcessStatus.FAILED, 1);
    when(engine.getStatusInfo("running")).thenReturn(ProcessStatusInfo.of(ProcessStatus.RUNNING));
    for (long pid = processId; pid <= processId + 2; pid++) {
      pins.addPin(id.getId(), VersionPin.of(pid, CLEAN.getActionClass(), 41, 100, 1), EPOCH);
    }
    transitions.enableUnifiedMaintenance(null, new LifecycleMetrics(), new Configurations());
    assertEquals(0, controller.recoverAtStartup());
    List<VersionPin> active = pins.loadOrGetActivePins(id.getId());
    assertEquals(1, active.size());
    assertEquals(processId, active.get(0).getProcessId());
  }

  private LocalMaintenanceExecutor enableLocalMaintenance(LifecycleMetrics metrics) {
    DefaultTableService tables = mock(DefaultTableService.class);
    when(tables.localOwnerNodeKey()).thenReturn("local-node");
    when(tables.localOwnerIncarnationId()).thenReturn("incarnation");
    when(tables.ownerLivenessProbe()).thenReturn(mock(OwnerLivenessProbe.class));
    LocalMaintenanceExecutor executor =
        new LocalMaintenanceExecutor(
            pools, metrics, lanes, pins, TableTransitions.localCheckpointTransitions(), tables);
    transitions.enableUnifiedMaintenance(executor, metrics, new Configurations());
    return executor;
  }

  @Test
  void saturatedLocalExecutorLeavesNoPlanningLaneOrPin() {
    bindPullGroup(new AtomicLong());
    LifecycleMetrics metrics = new LifecycleMetrics();
    LocalMaintenanceExecutor executor = enableLocalMaintenance(metrics);
    when(plugin.supportedActionClasses(TableFormat.ICEBERG))
        .thenReturn(Collections.singleton(CLEAN.getActionClass()));
    when(plugin.evaluateAll(any()))
        .thenReturn(
            Collections.singletonList(
                TableActionEvaluation.necessaryWithRequirement(
                    CLEAN, VERSION, VERSION, ExecutionRequirement.localMaintenance(1))));
    envelope.observeVersions(41, -1);
    transitions.restore(controller);
    transitions.step(controller);
    List<LocalMaintenanceExecutor.Reservation> held = new ArrayList<>();
    try {
      LocalMaintenanceExecutor.Reservation slot;
      while ((slot = executor.tryReserve()) != null) {
        held.add(slot);
      }
      long rejected = metrics.getLocalMaintenanceRejectedTotal();
      transitions.step(controller);
      assertEquals(rejected + 1, metrics.getLocalMaintenanceRejectedTotal());
      verify(plugin, never()).plan(any());
      assertNull(derby.process(processId));
      assertReleased();
    } finally {
      held.forEach(LocalMaintenanceExecutor.Reservation::close);
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"local", "LOCAL_AMS"})
  void checkpointlessLocalLaneWaitsForSafeReleaseEvidence(String localEngine) {
    bindPullGroup(new AtomicLong());
    LifecycleMetrics metrics = new LifecycleMetrics();
    LocalMaintenanceExecutor executor = enableLocalMaintenance(metrics);
    lanes.registerLane(
        id.getId(),
        new ActionLaneEntry(
            processId,
            CLEAN.getActionClass(),
            CLEAN.getActionName(),
            CLEAN.getUrgency(),
            localEngine,
            null,
            1L),
        EPOCH);
    derby.write(
        TableProcessMapper.class,
        mapper ->
            mapper.insertProcess(
                id.getId(),
                processId,
                null,
                ProcessStatus.RUNNING,
                CLEAN.getActionName(),
                "running",
                localEngine,
                0,
                1L,
                Collections.emptyMap(),
                Collections.emptyMap()));
    assertEquals(0L, controller.recoverAtStartup());
    transitions.step(controller);
    assertEquals(ExecutionMode.LOCAL_AMS_MAINTENANCE, envelope.getActiveExecutionMode());
    assertEquals(ControlPhase.DRAINING, TableTransitions.persistedPhase(savedState()));
    assertEquals(1, lanes.loadOrGetActiveLanes(id.getId()).size());
    assertEquals(0, external.trackedCount());
    assertEquals(1L, metrics.getLocalHandoffWaitTables());
    executor.detachTable(id.getId());
  }

  @Test
  void optimizerTasksForMaintenanceNeverProjectAnOptimizingTypeOrStatus() throws Exception {
    transitions.enableUnifiedMaintenance(null, new LifecycleMetrics(), new Configurations());
    when(plugin.supportedActionClasses(TableFormat.ICEBERG))
        .thenReturn(Collections.singleton(CLEAN.getActionClass()));
    when(plugin.evaluateAll(any()))
        .thenReturn(
            Collections.singletonList(
                TableActionEvaluation.necessaryWithRequirement(
                    CLEAN,
                    VERSION,
                    VERSION,
                    ExecutionRequirement.optimizerTasks(CLEAN.getRequiredCapability()))));
    envelope.projectOptimizingState(ControlPhase.IDLE, null, 1);
    envelope.updateDispatchPriority(12345L, 0.25);
    envelope.updatePlanningSummary(7, 700L, 10L);
    start();
    await(() -> ring.readyTaskCount() == 1);
    assertEquals(ExecutionMode.OPTIMIZER_TASKS, envelope.getActiveExecutionMode());
    assertNull(LifecycleCheckpoint.decode(savedState()).optimizingType);
    assertEquals(CLEAN.getActionName(), derby.process(processId).getProcessType());
    assertEquals(OptimizingStatus.PENDING, envelope.getProjectedStatus());
    completeReadyTask(processId);
    await(() -> envelope.getPhase() == ControlPhase.IDLE);
    assertEquals(ProcessStatus.SUCCESS, derby.process(processId).getStatus());
    assertEquals(OptimizingStatus.PENDING, envelope.getProjectedStatus());
    assertEquals(7, envelope.getPendingFileCount());
    assertEquals(700L, envelope.getPendingBytes());
    assertEquals(12345L, envelope.getLastOptimizingTimeMs());
    assertReleased();
  }

  @Test
  void localPublicationMigratesPidAndPreservesOptimizingProjection() throws Exception {
    bindPullGroup(new AtomicLong());
    DefaultTableService tables = mock(DefaultTableService.class);
    when(tables.localOwnerNodeKey()).thenReturn("local-node");
    when(tables.localOwnerIncarnationId()).thenReturn("incarnation");
    OwnerLivenessProbe liveness = mock(OwnerLivenessProbe.class);
    when(liveness.currentLocalLeaseExpiryMs()).thenReturn(5000L);
    when(tables.ownerLivenessProbe()).thenReturn(liveness);
    DefaultTableService.LocalWorker worker = mock(DefaultTableService.LocalWorker.class);
    when(worker.canStart()).thenReturn(true);
    long published = processId + 1;
    when(tables.registerLocalWorker(any(), eq(id.getId()), eq(published), eq(EPOCH), any()))
        .thenReturn(worker);
    LifecycleMetrics metrics = new LifecycleMetrics();
    LocalMaintenanceExecutor executor =
        new LocalMaintenanceExecutor(
            pools, metrics, lanes, pins, TableTransitions.localCheckpointTransitions(), tables);
    transitions.enableUnifiedMaintenance(executor, metrics, new Configurations());
    ExecutionRequirement requirement = ExecutionRequirement.localMaintenance(1);
    when(plugin.supportedActionClasses(TableFormat.ICEBERG))
        .thenReturn(Collections.singleton(CLEAN.getActionClass()));
    when(plugin.evaluateAll(any()))
        .thenReturn(
            Collections.singletonList(
                TableActionEvaluation.necessaryWithRequirement(
                    CLEAN, VERSION, VERSION, requirement)));
    CountDownLatch running = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    doAnswer(
            call -> {
              ActionPlanContext context = call.getArgument(0);
              assertEquals(requirement, context.getAdmittedRequirement());
              return TableActionPlan.localMaintenance(
                  CLEAN,
                  VERSION,
                  published,
                  LocalMaintenanceSpec.custom(
                      task -> {
                        running.countDown();
                        release.await(5, TimeUnit.SECONDS);
                        return Collections.emptyMap();
                      }));
            })
        .when(plugin)
        .plan(any());
    envelope.projectOptimizingState(ControlPhase.IDLE, null, 1);
    envelope.updateDispatchPriority(12345L, 0.25);
    envelope.updatePlanningSummary(9, 8192L, 10L);
    try {
      start();
      assertTrue(running.await(5, TimeUnit.SECONDS), () -> String.valueOf(lastFailure.get()));
      LifecycleCheckpoint active = LifecycleCheckpoint.decode(savedState());
      assertEquals("local-node", active.getLocalOwnerNodeKey());
      assertEquals("incarnation", active.getLocalOwnerIncarnationId());
      assertEquals(5000L, active.getLocalLeaseObservedExpiryMs());
      assertTrue(active.getLocalStartedAtMs() > 0);
      assertEquals("LOCAL_AMS", derby.process(published).getExecutionEngine());
      assertEquals(published, lanes.loadOrGetActiveLanes(id.getId()).get(0).getProcessId());
      assertEquals(published, pins.loadOrGetActivePins(id.getId()).get(0).getProcessId());
      assertEquals(ExecutionMode.LOCAL_AMS_MAINTENANCE, envelope.getActiveExecutionMode());
      assertEquals(OptimizingStatus.PENDING, envelope.getProjectedStatus());
    } finally {
      release.countDown();
    }
    await(() -> envelope.getPhase() == ControlPhase.IDLE);
    assertEquals(ProcessStatus.SUCCESS, derby.process(published).getStatus());
    assertEquals(OptimizingStatus.PENDING, envelope.getProjectedStatus());
    assertEquals(9, envelope.getPendingFileCount());
    assertEquals(8192L, envelope.getPendingBytes());
    assertEquals(12345L, envelope.getLastOptimizingTimeMs());
    assertReleased();
  }

  @Test
  void rejectsEngineDriftAndReturnsTheOnlyAvailableTimerSlot() {
    transitions.enableUnifiedMaintenance(null, new LifecycleMetrics(), new Configurations());
    when(plugin.supportedActionClasses(TableFormat.ICEBERG))
        .thenReturn(Collections.singleton(CLEAN.getActionClass()));
    when(plugin.evaluateAll(any()))
        .thenReturn(
            Collections.singletonList(
                TableActionEvaluation.necessaryWithRequirement(
                    CLEAN, VERSION, VERSION, ExecutionRequirement.externalAsyncEngine("engine"))));
    doReturn(
            TableActionPlan.externalAsyncEngine(
                CLEAN,
                VERSION,
                processId,
                ExternalAsyncJobSpec.of(
                    CLEAN.getActionName(), "changed", Collections.emptyMap(), 0)))
        .when(plugin)
        .plan(any());
    envelope.observeVersions(41, -1);
    transitions.restore(controller);
    transitions.step(controller);
    List<BoundedAsyncStagePools.TimerSlot> timers = new ArrayList<>();
    try {
      for (int i = 0; i < 15; i++) {
        timers.add(pools.reserveTimerSlot());
      }
      transitions.step(controller);
      timers.add(pools.reserveTimerSlot());
      verify(plugin).plan(any());
      assertEquals(ControlPhase.EVALUATING, TableTransitions.persistedPhase(savedState()));
      assertNull(derby.process(processId));
      assertEquals(0, external.trackedCount());
      assertReleased();
    } finally {
      timers.forEach(BoundedAsyncStagePools.TimerSlot::close);
    }
  }

  @Test
  void skipsBackedOffMaintenanceWithoutResettingFirstDue() {
    transitions.enableUnifiedMaintenance(null, new LifecycleMetrics(), new Configurations());
    when(plugin.supportedActionClasses(TableFormat.ICEBERG))
        .thenReturn(Collections.singleton(CLEAN.getActionClass()));
    when(plugin.supportedActionNames(TableFormat.ICEBERG, CLEAN.getActionClass()))
        .thenReturn(Collections.singletonList(CLEAN.getActionName()));
    String key = LifecycleCheckpoint.actionKey(CLEAN);
    long now = System.currentTimeMillis();
    LifecycleCheckpoint saved =
        LifecycleCheckpoint.initial(envelope)
            .withActionSchedule(
                key,
                LifecycleCheckpoint.ActionScheduleState.of(
                    now - 1000L, now - 2000L, now + 60000L, 1, 0L));
    derby.write(
        TableRuntimeMapper.class,
        mapper -> mapper.saveState(id.getId(), TableTransitions.STATE_KEY, saved.encode()));
    envelope.observeVersions(41, -1);
    transitions.restore(controller);
    transitions.step(controller);
    transitions.step(controller);
    verify(plugin, never()).evaluateAll(any());
    assertEquals(
        saved.getActionSchedules(), LifecycleCheckpoint.decode(savedState()).getActionSchedules());
    assertReleased();
  }

  @Test
  void externalActionsPersistTheirEngineIdentifierAndReleasePinsOnCompletion() throws Exception {
    when(plugin.supportedActionClasses(TableFormat.ICEBERG))
        .thenReturn(Collections.singleton(CLEAN.getActionClass()));
    envelope.projectOptimizingState(ControlPhase.IDLE, null, 1);
    envelope.updateDispatchPriority(12345L, 0.25);
    envelope.updatePlanningSummary(4, 4096L, 1L);
    transitions.enableUnifiedMaintenance(null, new LifecycleMetrics(), new Configurations());
    String intent = "amoro-" + id.getId() + "-" + processId + "-r0";
    when(plugin.evaluateAll(any()))
        .thenReturn(
            Collections.singletonList(
                TableActionEvaluation.necessaryWithRequirement(
                    CLEAN, VERSION, VERSION, ExecutionRequirement.externalAsyncEngine("engine"))));
    when(engine.submitTableProcess(any(TableProcess.class), eq(intent)))
        .thenAnswer(
            invocation -> {
              TableProcessMeta dispatching = derby.process(processId);
              assertNull(dispatching.getExternalProcessIdentifier());
              assertEquals("frozen", dispatching.getProcessParameters().get("sql"));
              assertEquals(
                  "234567",
                  dispatching
                      .getProcessParameters()
                      .get(AsyncExternalActionTracker.CLEANUP_TIMESTAMP_OVERRIDE_PARAM));
              assertEquals(intent, LifecycleCheckpoint.decode(savedState()).getSubmitIntentKey());
              assertEquals(1, new VersionPinStore().loadOrGetActivePins(id.getId()).size());
              assertFalse(NestedSqlSession.hasActiveSession());
              return "engine-id";
            });
    when(engine.getStatusInfo("engine-id")).thenReturn(ProcessStatusInfo.of(ProcessStatus.SUCCESS));
    doReturn(
            TableActionPlan.externalAsyncEngine(
                CLEAN,
                VERSION,
                processId,
                ExternalAsyncJobSpec.of(
                    CLEAN.getActionName(),
                    "engine",
                    Collections.singletonMap("sql", "frozen"),
                    0,
                    CleanupTimestampField.LAST_ORPHAN_FILES_CLEAN_TIME,
                    234567L)))
        .when(plugin)
        .plan(any());

    start();
    await(
        () ->
            nativeCommits.get() == 0
                && envelope.getPhase() == ControlPhase.IDLE
                && derby.process(processId) != null);
    assertEquals(ProcessStatus.SUCCESS, derby.process(processId).getStatus());
    verify(engine).submitTableProcess(any(TableProcess.class), eq(intent));
    assertEquals("engine-id", derby.process(processId).getExternalProcessIdentifier());
    TableRuntimeState cleanup =
        derby.read(
            TableRuntimeMapper.class,
            mapper -> mapper.getState(id.getId(), TableCleanupState.KEY.getKey()));
    assertEquals(
        234567L,
        TableCleanupState.KEY.deserialize(cleanup.getStateValue()).getLastOrphanFilesCleanTime());
    assertEquals(OptimizingStatus.PENDING, envelope.getProjectedStatus());
    assertEquals(4, envelope.getPendingFileCount());
    assertEquals(4096L, envelope.getPendingBytes());
    assertEquals(12345L, envelope.getLastOptimizingTimeMs());
    assertReleased();
  }

  @Test
  void persistsAnExactPinWhenTheObservedVersionHasUnknownRetentionOrder() throws Exception {
    when(plugin.evaluateAll(any()))
        .thenAnswer(
            invocation -> {
              ActionEvalContext context = invocation.getArgument(0);
              TableVersionStamp observed = context.getObservedVersion();
              assertEquals(TableVersionStamp.UNKNOWN_ORDER, observed.getRetentionOrderMillis());
              return Collections.singletonList(
                  TableActionEvaluation.necessary(ACTION, observed, observed));
            });

    start();
    await(() -> ring.readyTaskCount() == 1);
    List<VersionPin> activePins = new VersionPinStore().loadOrGetActivePins(id.getId());
    assertEquals(1, activePins.size());
    assertEquals(41, activePins.get(0).getPinnedVersionId());
    assertEquals(0, activePins.get(0).getRetentionOrderMillis());
    completeReadyTask(processId);
    await(() -> envelope.getPhase() == ControlPhase.IDLE);
    assertEquals(ProcessStatus.SUCCESS, derby.process(processId).getStatus());
    assertEquals(41, envelope.getLastReconciledVersionId());
    assertReleased();
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void executesIndexOnTheSameVersionAfterRewriteCompletesOrHasAnEmptyPlan(boolean emptyRewrite)
      throws Exception {
    ActionDescriptor index =
        ActionDescriptor.builder(TableActionClass.BUILD_INDEX, "BUILD_INDEX", ActionUrgency.INDEX)
            .build();
    when(plugin.supportedActionClasses(TableFormat.ICEBERG))
        .thenReturn(EnumSet.of(TableActionClass.REWRITE_DATA, TableActionClass.BUILD_INDEX));
    when(plugin.conflictPolicy(TableFormat.ICEBERG))
        .thenReturn(ActionConflictPolicy.lanceVectorIndexSafe());
    when(plugin.evaluateAll(any()))
        .thenAnswer(
            invocation -> {
              ActionEvalContext context = invocation.getArgument(0);
              ActionDescriptor action =
                  context.getActionClass() == TableActionClass.REWRITE_DATA ? ACTION : index;
              return Collections.singletonList(
                  TableActionEvaluation.necessary(action, VERSION, VERSION));
            });
    doAnswer(
            invocation -> {
              ActionPlanContext context = invocation.getArgument(0);
              if (emptyRewrite && context.getDescriptor().equals(ACTION)) {
                return TableActionPlan.empty(
                    ACTION,
                    ExecutionMode.OPTIMIZER_TASKS,
                    context.getExpectedPinnedVersion(),
                    context.getProcessId());
              }
              return optimizerPlan(context);
            })
        .when(plugin)
        .plan(any());

    start();
    if (!emptyRewrite) {
      await(() -> ring.readyTaskCount() == 1);
      completeReadyTask(processId);
    }
    long indexProcess = processId + 1;
    await(() -> ring.readyTaskCount() == 1);
    assertEquals(-1, envelope.getLastReconciledVersionId());
    assertEquals(TableActionClass.BUILD_INDEX.name(), derby.process(indexProcess).getActionClass());
    completeReadyTask(indexProcess);
    await(() -> envelope.getPhase() == ControlPhase.IDLE);
    assertEquals(ProcessStatus.SUCCESS, derby.process(indexProcess).getStatus());
    assertEquals(41, envelope.getObservedVersionId());
    assertEquals(41, envelope.getLastReconciledVersionId());
    assertEquals(emptyRewrite ? 1 : 2, nativeCommits.get());
    assertReleased();
  }

  @Test
  void runsUnpinnedMetadataSyncAndRetriesBlockedRewriteOnAnAlreadyReconciledVersion()
      throws Exception {
    ActionDescriptor sync =
        ActionDescriptor.builder(
                TableActionClass.SYNC_METADATA, "SYNC_METADATA", ActionUrgency.NORMAL_MAINTENANCE)
            .build();
    TableProcess job = mock(TableProcess.class);
    when(job.getAction()).thenReturn(Action.register(sync.getActionName()));
    transitions.enableUnifiedMaintenance(null, new LifecycleMetrics(), new Configurations());
    String intent = "amoro-" + id.getId() + "-" + processId + "-r0";
    when(engine.submitTableProcess(any(TableProcess.class), eq(intent)))
        .thenReturn("metadata-sync");
    when(engine.getStatusInfo("metadata-sync"))
        .thenReturn(ProcessStatusInfo.of(ProcessStatus.SUCCESS));
    when(plugin.supportedActionClasses(TableFormat.ICEBERG))
        .thenReturn(EnumSet.of(TableActionClass.REWRITE_DATA, TableActionClass.SYNC_METADATA));
    when(plugin.evaluateAll(any()))
        .thenAnswer(
            invocation -> {
              ActionEvalContext context = invocation.getArgument(0);
              return Collections.singletonList(
                  context.getActionClass() == TableActionClass.REWRITE_DATA
                      ? TableActionEvaluation.necessary(ACTION, VERSION, VERSION)
                      : TableActionEvaluation.necessaryWithRequirement(
                          sync,
                          VERSION,
                          TableVersionStamp.empty(),
                          ExecutionRequirement.externalAsyncEngine("engine")));
            });
    doAnswer(
            invocation -> {
              ActionPlanContext context = invocation.getArgument(0);
              if (context.getDescriptor().equals(sync)) {
                assertEquals(ControlPhase.PLANNING, envelope.getPhase());
                assertTrue(context.getExpectedPinnedVersion().isEmpty());
                assertTrue(new VersionPinStore().loadOrGetActivePins(id.getId()).isEmpty());
                return TableActionPlan.externalAsyncEngine(
                    sync,
                    TableVersionStamp.empty(),
                    context.getProcessId(),
                    ExternalAsyncJobSpec.of(
                        sync.getActionName(), "engine", Collections.emptyMap(), 0, job));
              }
              return optimizerPlan(context);
            })
        .when(plugin)
        .plan(any());
    long now = System.currentTimeMillis();
    TableBlocker blocker =
        TableBlocker.buildTableBlocker(
            id.getIdentifier().buildTableIdentifier(),
            Collections.singletonList(BlockableOperation.OPTIMIZE),
            Collections.emptyMap(),
            now,
            TimeUnit.MINUTES.toMillis(1),
            -1);
    derby.write(TableBlockerMapper.class, mapper -> mapper.insert(blocker));
    assertTrue(blocker.getBlockerId() > 0);
    envelope.reconcileVersions(41, -1);
    maintenanceDue.set(true);

    start();
    await(
        () -> {
          TableProcessMeta metadata = derby.process(processId);
          return metadata != null && metadata.getStatus() == ProcessStatus.SUCCESS;
        });
    verify(engine).submitTableProcess(any(TableProcess.class), eq(intent));
    assertEquals(TableActionClass.SYNC_METADATA.name(), derby.process(processId).getActionClass());
    assertTrue(visited.contains(ControlPhase.EXECUTING));
    await(() -> envelope.getPhase() == ControlPhase.EVALUATING);
    assertNull(derby.process(processId + 1));
    assertNull(
        derby.read(
            TableRuntimeMapper.class,
            mapper -> mapper.getState(id.getId(), VersionPinStore.STATE_KEY)));
    LifecycleCheckpoint waiting = LifecycleCheckpoint.decode(savedState());
    assertTrue(waiting.pendingSiblings);
    assertTrue(waiting.isResolved(sync));

    derby.write(TableBlockerMapper.class, mapper -> mapper.deleteBlocker(blocker.getBlockerId()));
    await(() -> ring.readyTaskCount() == 1);
    completeReadyTask(processId + 1);
    await(() -> envelope.getPhase() == ControlPhase.IDLE);
    assertEquals(ProcessStatus.SUCCESS, derby.process(processId + 1).getStatus());
    assertEquals(41, envelope.getObservedVersionId());
    assertEquals(41, envelope.getLastReconciledVersionId());
    assertEquals(1, nativeCommits.get());
    assertReleased();
  }

  @Test
  void reconstructsInFlightCommitFromControlRowsWhenCursorIsMissing() throws Exception {
    seedInFlight(1L);
    assertNull(savedState());
    when(plugin.publicationProbe(TableFormat.ICEBERG))
        .thenReturn((target, receipt) -> ProbeOutcome.PUBLISHED);

    assertTrue(scheduler.register(envelope));
    assertTrue(scheduler.wakeUp(envelope, 0));
    await(
        () -> controller.commitProbeResolutions() == 1 && envelope.getPhase() == ControlPhase.IDLE);
    assertEquals(ProcessStatus.SUCCESS, derby.process(processId).getStatus());
    assertEquals(0, nativeCommits.get());
    assertReleased();
  }

  @Test
  void cancelsPlanningThroughTheDurableCheckpointWhilePlannerIsRunning() throws Exception {
    java.util.concurrent.CountDownLatch entered = new java.util.concurrent.CountDownLatch(1);
    java.util.concurrent.CountDownLatch resume = new java.util.concurrent.CountDownLatch(1);
    doAnswer(
            invocation -> {
              entered.countDown();
              assertTrue(resume.await(5, TimeUnit.SECONDS));
              return optimizerPlan(invocation.getArgument(0));
            })
        .when(plugin)
        .plan(any());
    try {
      start();
      assertTrue(entered.await(5, TimeUnit.SECONDS));
      assertTrue(controller.cancelUnmanagedProcess(processId));
      assertTrue(TableTransitions.persistedCancellation(savedState()));
      resume.countDown();
      await(() -> envelope.getPhase() == ControlPhase.IDLE);
      assertNull(derby.process(processId));
      assertTrue(pins.loadOrGetActivePins(id.getId()).isEmpty());
      assertEquals(0, ring.readyTaskCount());
    } finally {
      resume.countDown();
    }
  }

  @Test
  void recoveryReplayPersistsNativeIdentityBeforePublication() throws Exception {
    long tableId = id.getId();
    derby.createRunningProcess(tableId, processId);
    LifecycleCheckpoint saved =
        LifecycleCheckpoint.initial(envelope)
            .recovered(
                ControlPhase.COMMITTING, processId, ACTION, VERSION, ExecutionMode.OPTIMIZER_TASKS);
    saved.recoveryReplay = true;
    derby.write(
        TableRuntimeMapper.class,
        mapper -> mapper.saveState(tableId, TableTransitions.STATE_KEY, saved.encode()));
    derby.write(
        OptimizingProcessMapper.class,
        mapper -> mapper.insertInternalProcessState(tableId, processId, 41, -1, null, null));
    String nativeToken = "native-user-and-identifier";
    when(plugin.recoveryCommitToken(any())).thenReturn(Optional.of(nativeToken));
    when(plugin.createCommitter(any()))
        .thenReturn(
            Optional.of(
                () -> {
                  CommitReceipt receipt = new CommitReceiptStore().loadOrGetReceipt(tableId);
                  assertEquals(nativeToken, receipt.getCommitToken());
                  assertEquals(CommitReceipt.State.IN_FLIGHT, receipt.getState());
                  nativeCommits.incrementAndGet();
                  throw new IllegalStateException("Publication acknowledgement unavailable");
                }));
    when(plugin.publicationProbe(TableFormat.ICEBERG))
        .thenReturn(
            (table, receipt) -> {
              assertEquals(nativeToken, receipt.getCommitToken());
              return ProbeOutcome.PUBLISHED;
            });
    scheduler.registerAndWake(envelope);
    await(() -> controller.commitProbeResolutions() == 1);
    assertEquals(ProcessStatus.SUCCESS, derby.process(processId).getStatus());
    assertEquals(1, nativeCommits.get());
    assertFalse(receipts.loadOrGetReceipt(tableId).isBound());
  }

  @Test
  void legacyExecutingTakeoverPersistsNativeTokenBeforeCommitWithoutRecoveryReplay()
      throws Exception {
    long tableId = id.getId();
    derby.createRunningProcess(tableId, processId);
    LifecycleCheckpoint saved =
        LifecycleCheckpoint.initial(envelope)
            .recovered(
                ControlPhase.COMMITTING, processId, ACTION, VERSION, ExecutionMode.OPTIMIZER_TASKS);
    saved.recoveryReplay = false;
    derby.write(
        TableRuntimeMapper.class,
        mapper -> mapper.saveState(tableId, TableTransitions.STATE_KEY, saved.encode()));
    derby.write(
        OptimizingProcessMapper.class,
        mapper -> mapper.insertInternalProcessState(tableId, processId, 41, -1, null, null));
    String nativeToken = "paimon-native-executing-takeover-token";
    when(plugin.recoveryCommitToken(any())).thenReturn(Optional.of(nativeToken));
    when(plugin.createCommitter(any()))
        .thenReturn(
            Optional.of(
                () -> {
                  CommitReceipt receipt = new CommitReceiptStore().loadOrGetReceipt(tableId);
                  assertEquals(nativeToken, receipt.getCommitToken());
                  assertEquals(CommitReceipt.State.IN_FLIGHT, receipt.getState());
                  nativeCommits.incrementAndGet();
                }));
    scheduler.registerAndWake(envelope);
    await(
        () ->
            nativeCommits.get() == 1
                && derby.process(processId).getStatus() == ProcessStatus.SUCCESS);
    assertFalse(receipts.loadOrGetReceipt(tableId).isBound());
  }

  @Test
  void missingProcessRowStillProbesClearsReceiptAndClearsLegacyOwner() throws Exception {
    long missing = processId + 2;
    derby.write(
        TableRuntimeMapper.class,
        mapper -> mapper.saveState(id.getId(), "process_id", Long.toString(missing)));
    receipts.markInFlight(id.getId(), missing, EPOCH, "missing-process-native-token", 1, EPOCH);
    when(plugin.publicationProbe(TableFormat.ICEBERG))
        .thenReturn(
            (table, receipt) -> {
              assertEquals("missing-process-native-token", receipt.getCommitToken());
              return ProbeOutcome.PUBLISHED;
            });
    scheduler.registerAndWake(envelope);
    await(() -> controller.commitProbeResolutions() == 1);
    await(() -> !new CommitReceiptStore().loadOrGetReceipt(id.getId()).isBound());
    assertEquals(0, nativeCommits.get());
    assertEquals(0, envelope.getActiveProcessId());
    TableRuntimeState ownerState =
        derby.read(
            TableRuntimeMapper.class, mapper -> mapper.getCurrentState(id.getId(), "process_id"));
    assertEquals(
        0L,
        ownerState == null || ownerState.getStateValue() == null
            ? 0L
            : Long.parseLong(ownerState.getStateValue()));
  }

  @Test
  void unknownOwnershipBacksOffAndKeepsTheMailbox() {
    AtomicReference<org.apache.amoro.server.optimizing.OptimizingOwnership> ownership =
        new AtomicReference<>(org.apache.amoro.server.optimizing.OptimizingOwnership.UNKNOWN);
    controller.bindOwnership(ownership::get);
    assertTrue(controller.recoverAtStartup() > 0);
    assertTrue(controller.reconcile().isLeft());
    assertFalse(envelope.isDetached());
    ownership.set(org.apache.amoro.server.optimizing.OptimizingOwnership.OWNED);
    assertEquals(0, controller.recoverAtStartup());
    assertTrue(controller.reconcile().isRight());
  }

  @Test
  void rejectsMigratedShardBeforeAnyMutationAndDoesNoColdIdleWrites() {
    assertEquals(TransitionResult.COMPLETED, controller.invoke());
    assertEquals(1, controller.zeroWriteIdleChecks());
    assertNull(savedState());

    localEpoch.incrementAndGet();
    envelope.observeVersions(41, -1);
    assertSame(TerminalState.INSTANCE, assertThrows(TerminalState.class, controller::invoke));
    assertNull(savedState());
    assertTrue(pins.loadOrGetActivePins(id.getId()).isEmpty());
    assertNull(derby.process(processId));
  }

  @Test
  void managedIdleEvaluationNoOpExecutesZeroDatabaseWritesAndReconcilesNewSnapshots()
      throws Exception {
    IdleWriteSpy writeSpy = IdleWriteSpy.register();
    ServerTableIdentifier managedId =
        derby.createTable("managed-idle-zero-write", TableFormat.PAIMON, EPOCH);
    TableRuntimeMeta meta =
        derby.read(TableRuntimeMapper.class, mapper -> mapper.selectRuntime(managedId.getId()));
    List<StateKey<?>> requiredStates = new ArrayList<>(DefaultTableRuntime.REQUIRED_STATES);
    requiredStates.add(DefaultTableRuntime.DEFAULT_PENDING_INPUT_KEY);
    DefaultTableRuntimeStore runtimeStore =
        new DefaultTableRuntimeStore(managedId, meta, requiredStates, Collections.emptyList());

    AtomicLong currentSnapshot = new AtomicLong(41L);
    @SuppressWarnings("unchecked")
    AmoroTable<Object> managedTarget = mock(AmoroTable.class);
    when(managedTarget.id()).thenReturn(managedId.getIdentifier());
    when(managedTarget.format()).thenReturn(TableFormat.PAIMON);
    when(managedTarget.properties())
        .thenReturn(Collections.singletonMap("self-optimizing.group", "group"));
    when(managedTarget.currentAnalysisKey(any()))
        .thenAnswer(invocation -> Optional.of(idleAnalysisKey(managedId, currentSnapshot.get())));

    DefaultTableRuntime managedRuntime = new DefaultTableRuntime(runtimeStore, () -> managedTarget);
    runtimeStore.setTableRuntime(managedRuntime);
    managedRuntime.enableManagedLifecycle();
    managedRuntime.refresh(managedTarget);

    TableControlEnvelope managedEnvelope = new TableControlEnvelope(managedId.getId(), (byte) 1);
    managedEnvelope.setShardEpoch(EPOCH);
    managedEnvelope.setGroupName("group");
    managedEnvelope.observeVersions(41L, -1L);
    managedEnvelope.bindRuntimeProjection(runtimeStore::publishControlProjection);
    managedEnvelope.bindRuntimeProcessProjection(managedRuntime::publishManagedProcessId);

    FencedCommitCoordinator commits = new FencedCommitCoordinator(receipts, pins, lanes);
    ManagedReadyProcessRing managedReady = new ManagedReadyProcessRing();
    PlanningMemoryBudget budget = new PlanningMemoryBudget(16L * 1024L * 1024L);
    PlanningAdmissionCoordinator planning = new PlanningAdmissionCoordinator(budget, managedReady);
    OwnerReconciler owners = new OwnerReconciler(receipts, System::currentTimeMillis);
    ManagedProcessFinalizer finalizer = new ManagedProcessFinalizer(commits, receipts, pins, lanes);
    OptimizingRecoveryCoordinator recovery =
        new OptimizingRecoveryCoordinator(
            managedReady, budget, receipts, finalizer, System::currentTimeMillis);
    OptimizingGroupCoordinator managedGroup =
        new OptimizingGroupCoordinator(
            "group",
            new OptimizingGroupCoordinator.Config(2, 1, 3, 0, false, null),
            planning,
            managedReady,
            owners,
            recovery,
            new TaskTimeoutReaper(60_000L, 60_000L),
            commits,
            finalizer);

    AtomicInteger evalAllCalls = new AtomicInteger();
    AtomicLong evaluatedAtMillis = new AtomicLong(1_000L);
    AtomicBoolean managedDue = new AtomicBoolean();
    FormatLifecyclePlugin managedPlugin = mock(FormatLifecyclePlugin.class);
    when(managedPlugin.supportedActionClasses(TableFormat.PAIMON))
        .thenReturn(Collections.singleton(TableActionClass.REWRITE_DATA));
    when(managedPlugin.conflictPolicy(TableFormat.PAIMON)).thenCallRealMethod();
    when(managedPlugin.isActionEnabled(any(), any())).thenCallRealMethod();
    when(managedPlugin.evaluateAll(any()))
        .thenAnswer(
            invocation -> {
              evalAllCalls.incrementAndGet();
              long snap = currentSnapshot.get();
              FormatTableAnalysis reusable =
                  idleAnalysis(
                      managedId,
                      idleAnalysisKey(managedId, snap),
                      snap,
                      evaluatedAtMillis.incrementAndGet(),
                      "0");
              return Collections.singletonList(
                  TableActionEvaluation.notNecessary(
                      TableVersionStamp.singleDomain(snap, 100L), 10L, reusable));
            });

    TableTransitions managedTransitions =
        new TableTransitions(
            pins,
            lanes,
            receipts,
            commits,
            external,
            pools,
            name -> engine,
            TimeUnit.MINUTES.toNanos(1));
    AtomicReference<TableLifecycleController> managedBinding = new AtomicReference<>();
    AtomicReference<Throwable> managedFailure = new AtomicReference<>();
    try (SingleFlightMailBoxScheduler managedScheduler =
        new SingleFlightMailBoxScheduler(
            1,
            scheduled -> {
              try {
                Either<ControlFailure, ReconcileResult> outcome =
                    managedBinding.get().reconcile(scheduled);
                if (outcome.isLeft() && outcome.getLeft().getCause() != null) {
                  managedFailure.set(outcome.getLeft().getCause());
                }
                return outcome;
              } catch (Throwable failure) {
                managedFailure.set(failure);
                throw failure;
              }
            },
            System::nanoTime,
            new long[] {TimeUnit.MILLISECONDS.toNanos(10)})) {
      TableLifecycleController managedController =
          new TableLifecycleController(
              managedEnvelope,
              managedRuntime,
              managedPlugin,
              () -> managedTarget,
              localEpoch::get,
              () -> managedDue.getAndSet(false),
              e -> managedScheduler.wakeUp(e, 0),
              managedTransitions);
      managedController.bindOptimizingGroup(managedGroup, null, () -> true);
      managedBinding.set(managedController);
      managedRuntime.bindManagedEvaluation(
          () -> {
            managedDue.set(true);
            managedController.beginEvaluationRequest();
            managedScheduler.wakeUp(managedEnvelope, 0);
          },
          timeoutMillis -> {
            managedDue.set(true);
            long targetVersion = managedController.beginEvaluationRequest();
            managedScheduler.wakeUp(managedEnvelope, 0);
            return managedController.awaitEvaluationRequest(targetVersion, timeoutMillis);
          });

      // Step 1: First evaluation of snapshot 41 persists summary + reconciledBase=41 once.
      managedScheduler.registerAndWake(managedEnvelope);
      awaitCondition(
          managedEnvelope,
          managedFailure,
          () ->
              managedEnvelope.getLastReconciledVersionId() == 41L
                  && managedEnvelope.getPhase() == ControlPhase.IDLE);

      long runtimeVersionAt41 =
          derby
              .read(TableRuntimeMapper.class, m -> m.selectRuntime(managedId.getId()))
              .getStateVersion();
      TableRuntimeState lifecycleStateAt41 =
          derby.read(
              TableRuntimeMapper.class,
              m -> m.getState(managedId.getId(), TableTransitions.STATE_KEY));
      assertNotNull(lifecycleStateAt41);
      long lifecycleVersionAt41 = lifecycleStateAt41.getStateVersion();

      // Step 2: 50 repeated idle evaluations (25 via requestManagedEvaluation + 25 timer due) must
      // perform ZERO DB writes and keep both table_runtime and table_lifecycle versions unchanged.
      writeSpy.resetAndEnable();
      evalAllCalls.set(0);
      try {
        for (int i = 0; i < 25; i++) {
          assertTrue(managedRuntime.requestManagedEvaluationAndAwait(5_000L));
          awaitCondition(
              managedEnvelope,
              managedFailure,
              () -> managedEnvelope.getPhase() == ControlPhase.IDLE);
        }
        int afterRequests = evalAllCalls.get();
        assertTrue(afterRequests >= 25, "Expected >= 25 evaluation passes, got " + afterRequests);
        for (int i = 0; i < 25; i++) {
          int before = evalAllCalls.get();
          managedDue.set(true);
          managedScheduler.wakeUp(managedEnvelope, 0);
          awaitCondition(
              managedEnvelope,
              managedFailure,
              () -> evalAllCalls.get() > before && managedEnvelope.getPhase() == ControlPhase.IDLE);
        }
        // Also let nextCheckDelayMillis (10 ms) auto-trigger evaluateAfterMs without manual
        // wakeups.
        int autoTimerTarget = evalAllCalls.get() + 5;
        awaitCondition(
            managedEnvelope,
            managedFailure,
            () ->
                evalAllCalls.get() >= autoTimerTarget
                    && managedEnvelope.getPhase() == ControlPhase.IDLE);
        assertTrue(evalAllCalls.get() >= 55);
        assertEquals(0, writeSpy.executorUpdateCount());
        assertEquals(0, writeSpy.statementUpdateCount());
        assertTrue(
            managedRuntime
                    .getRuntimeHealthSnapshot()
                    .get()
                    .getHealthDetails()
                    .getStructure()
                    .getEvaluatedAtMillis()
                >= 1_055L);
      } finally {
        writeSpy.disable();
      }
      assertEquals(
          runtimeVersionAt41,
          derby
              .read(TableRuntimeMapper.class, m -> m.selectRuntime(managedId.getId()))
              .getStateVersion());
      assertEquals(
          lifecycleVersionAt41,
          derby
              .read(
                  TableRuntimeMapper.class,
                  m -> m.getState(managedId.getId(), TableTransitions.STATE_KEY))
              .getStateVersion());

      // Step 3: A genuinely new snapshot (42) returning notNecessary persists reconciledBase=42
      // once, then 25 subsequent idle timer re-evaluations on snapshot 42 with brand-new
      // TableHealthDetails/TableHealthStructure instances and advancing evaluatedAtMillis perform
      // ZERO DB writes and leave table_runtime.state_version unchanged.
      writeSpy.resetAndEnable();
      evalAllCalls.set(0);
      try {
        currentSnapshot.set(42L);
        managedRuntime.refresh(managedTarget);
        managedEnvelope.observeVersions(42L, -1L);
        assertTrue(managedRuntime.requestManagedEvaluationAndAwait(5_000L));
        awaitCondition(
            managedEnvelope,
            managedFailure,
            () ->
                managedEnvelope.getLastReconciledVersionId() == 42L
                    && managedEnvelope.getPhase() == ControlPhase.IDLE);
        assertEquals(
            lifecycleVersionAt41 + 1L,
            derby
                .read(
                    TableRuntimeMapper.class,
                    m -> m.getState(managedId.getId(), TableTransitions.STATE_KEY))
                .getStateVersion());
        long runtimeVersionAt42 =
            derby
                .read(TableRuntimeMapper.class, m -> m.selectRuntime(managedId.getId()))
                .getStateVersion();
        long lifecycleVersionAt42 = lifecycleVersionAt41 + 1L;
        assertEquals(runtimeVersionAt41 + 1L, runtimeVersionAt42);
        long evaluatedAt42 =
            managedRuntime
                .getRuntimeHealthSnapshot()
                .get()
                .getHealthDetails()
                .getStructure()
                .getEvaluatedAtMillis();

        writeSpy.resetAndEnable();
        evalAllCalls.set(0);
        for (int i = 0; i < 25; i++) {
          assertTrue(managedRuntime.requestManagedEvaluationAndAwait(5_000L));
          awaitCondition(
              managedEnvelope,
              managedFailure,
              () -> managedEnvelope.getPhase() == ControlPhase.IDLE);
        }
        assertTrue(evalAllCalls.get() >= 25);
        assertEquals(0, writeSpy.executorUpdateCount());
        assertEquals(0, writeSpy.statementUpdateCount());
        assertTrue(
            managedRuntime
                    .getRuntimeHealthSnapshot()
                    .get()
                    .getHealthDetails()
                    .getStructure()
                    .getEvaluatedAtMillis()
                > evaluatedAt42);
        assertEquals(
            runtimeVersionAt42,
            derby
                .read(TableRuntimeMapper.class, m -> m.selectRuntime(managedId.getId()))
                .getStateVersion());
        assertEquals(
            lifecycleVersionAt42,
            derby
                .read(
                    TableRuntimeMapper.class,
                    m -> m.getState(managedId.getId(), TableTransitions.STATE_KEY))
                .getStateVersion());

        // Step 4: A semantic change inside TableHealthStructure (affectedUnits) DOES persist once,
        // while subsequent no-op updates differing only in evaluatedAtMillis execute ZERO writes.
        FormatTableAnalysis semanticChange =
            idleAnalysis(
                managedId,
                idleAnalysisKey(managedId, 42L),
                42L,
                evaluatedAtMillis.incrementAndGet(),
                "1");
        assertTrue(managedRuntime.updateTableSummaryIfCurrent(semanticChange));
        assertTrue(writeSpy.executorUpdateCount() >= 1);
        assertEquals(
            runtimeVersionAt42 + 1L,
            derby
                .read(TableRuntimeMapper.class, m -> m.selectRuntime(managedId.getId()))
                .getStateVersion());

        writeSpy.resetAndEnable();
        FormatTableAnalysis repeatSemantic =
            idleAnalysis(
                managedId,
                idleAnalysisKey(managedId, 42L),
                42L,
                evaluatedAtMillis.incrementAndGet(),
                "1");
        assertTrue(managedRuntime.updateTableSummaryIfCurrent(repeatSemantic));
        assertEquals(0, writeSpy.executorUpdateCount());
        assertEquals(0, writeSpy.statementUpdateCount());
        assertEquals(
            runtimeVersionAt42 + 1L,
            derby
                .read(TableRuntimeMapper.class, m -> m.selectRuntime(managedId.getId()))
                .getStateVersion());
      } finally {
        writeSpy.disable();
      }
    } finally {
      managedGroup.close();
    }
  }

  @Test
  void updatesStatusCodeUpdateTimeOnlyWhenProjectedStatusChanges() {
    ServerTableIdentifier statusId =
        derby.createTable("status-update-time-projection", TableFormat.PAIMON, EPOCH);
    long olderTime = 1_234_567L;
    TableRuntimeMeta initial =
        derby.read(TableRuntimeMapper.class, mapper -> mapper.selectRuntime(statusId.getId()));
    initial.setStatusCode(OptimizingStatus.PENDING.getCode());
    initial.setStatusCodeUpdateTime(olderTime);
    derby.write(
        TableRuntimeMapper.class,
        mapper ->
            assertEquals(
                1, mapper.updateRuntimeIfVersion(initial, EPOCH, initial.getStateVersion())));

    TableRuntimeMeta seeded =
        derby.read(TableRuntimeMapper.class, mapper -> mapper.selectRuntime(statusId.getId()));
    assertEquals(olderTime, seeded.getStatusCodeUpdateTime());

    List<StateKey<?>> requiredStates = new ArrayList<>(DefaultTableRuntime.REQUIRED_STATES);
    requiredStates.add(DefaultTableRuntime.DEFAULT_PENDING_INPUT_KEY);
    DefaultTableRuntimeStore runtimeStore =
        new DefaultTableRuntimeStore(statusId, seeded, requiredStates, Collections.emptyList());

    TableControlEnvelope statusEnvelope = new TableControlEnvelope(statusId.getId(), (byte) 1);
    statusEnvelope.setShardEpoch(EPOCH);
    statusEnvelope.setGroupName("group");
    statusEnvelope.bindRuntimeProjection(runtimeStore::publishControlProjection);

    statusEnvelope.updatePlanningSummary(7, 4096L, System.currentTimeMillis());
    FencedTableTransaction tx = new FencedTableTransaction();
    tx.execute(
        statusId.getId(),
        EPOCH,
        session -> {
          TableTransitions.projectManagedIdle(
              session, statusId.getId(), 0L, EPOCH, 1, statusEnvelope);
          return null;
        });

    TableRuntimeMeta afterSummaryOnly =
        derby.read(TableRuntimeMapper.class, mapper -> mapper.selectRuntime(statusId.getId()));
    assertEquals(OptimizingStatus.PENDING.getCode(), afterSummaryOnly.getStatusCode());
    assertEquals(7, afterSummaryOnly.getTableSummary().getPendingFileCount());
    assertEquals(4096L, afterSummaryOnly.getTableSummary().getPendingFileSize());
    assertEquals(olderTime, afterSummaryOnly.getStatusCodeUpdateTime());
    assertEquals(olderTime, runtimeStore.getStatusCodeUpdateTime());

    ManagedOptimizingProcess managedProcess = mock(ManagedOptimizingProcess.class);
    when(managedProcess.getEnvelope()).thenReturn(statusEnvelope);
    when(managedProcess.getProcessId()).thenReturn(processId);
    when(managedProcess.getShardEpoch()).thenReturn(EPOCH);
    when(managedProcess.getSpecGeneration()).thenReturn(statusEnvelope.getSpecGeneration());
    when(managedProcess.getActionClass()).thenReturn(TableActionClass.REWRITE_DATA);
    when(managedProcess.getOptimizingType()).thenReturn(OptimizingType.MINOR);
    when(managedProcess.getCapabilityTag()).thenReturn(CapabilityTag.CPU_GENERAL);

    tx.execute(
        statusId.getId(),
        EPOCH,
        session -> {
          TableTransitions.writeManagedPhase(
              session, managedProcess, ControlPhase.COMMITTING, false, null);
          return null;
        });

    TableRuntimeMeta afterCommitStatus =
        derby.read(TableRuntimeMapper.class, mapper -> mapper.selectRuntime(statusId.getId()));
    assertEquals(OptimizingStatus.COMMITTING.getCode(), afterCommitStatus.getStatusCode());
    assertTrue(afterCommitStatus.getStatusCodeUpdateTime() > olderTime);
    assertEquals(
        afterCommitStatus.getStatusCodeUpdateTime(), runtimeStore.getStatusCodeUpdateTime());
  }

  private static TableAnalysisKey idleAnalysisKey(ServerTableIdentifier id, long snapshotId) {
    return new TableAnalysisKey(
        String.valueOf(id.getId()),
        TableFormat.PAIMON,
        snapshotId,
        TableAnalysisKey.NO_CHANGE_SNAPSHOT,
        1L,
        "fp",
        "test-health-v1",
        TableAnalysisKey.NO_BASELINE,
        TableAnalysisKey.NO_BASELINE_TIME);
  }

  private static FormatTableAnalysis idleAnalysis(
      ServerTableIdentifier id,
      TableAnalysisKey key,
      long fileCount,
      long evaluatedAtMillis,
      String affectedUnits) {
    FormatPendingInput input =
        new FormatPendingInput() {
          @Override
          public long getDataFileSize() {
            return fileCount * 1024L;
          }

          @Override
          public int getDataFileCount() {
            return (int) fileCount;
          }

          @Override
          public int getHealthScore() {
            return 100;
          }

          @Override
          public int getTotalFileCount() {
            return (int) fileCount;
          }

          @Override
          public long getTotalFileSize() {
            return fileCount * 1024L;
          }
        };
    TableHealthStructure structure =
        new TableHealthStructure(
            "APPEND",
            "COMPLETE",
            evaluatedAtMillis,
            9_000L,
            Long.toString(fileCount),
            affectedUnits,
            "0",
            Collections.singletonList(
                new TableHealthStructure.Band(
                    "SIZE_0",
                    "0",
                    "1024",
                    Long.toString(fileCount),
                    Long.toString(fileCount * 1024L),
                    null)),
            Collections.emptyList());
    TableHealthDetails details =
        new TableHealthDetails(
                key.getFormulaVersion(),
                key.getSnapshotId(),
                null,
                key.getSchemaId(),
                key.getScoringConfigFingerprint(),
                key.encoded(),
                Collections.singletonList(
                    new TableHealthComponent(
                        "SMALL_FILE",
                        100,
                        100,
                        "MIN",
                        Collections.singletonMap("files", Long.toString(fileCount)))),
                Collections.singletonMap("tableId", String.valueOf(id.getId())),
                Collections.emptyList())
            .withStructure(structure);
    return new FormatTableAnalysis() {
      @Override
      public TableAnalysisKey key() {
        return key;
      }

      @Override
      public FormatPendingInput pendingInput() {
        return input;
      }

      @Override
      public TableHealthDetails healthDetails() {
        return details;
      }
    };
  }

  @Intercepts({
    @Signature(
        type = org.apache.ibatis.executor.Executor.class,
        method = "update",
        args = {MappedStatement.class, Object.class}),
    @Signature(
        type = StatementHandler.class,
        method = "update",
        args = {Statement.class})
  })
  public static final class IdleWriteSpy implements Interceptor {
    private static final IdleWriteSpy INSTANCE = new IdleWriteSpy();
    private final AtomicBoolean active = new AtomicBoolean();
    private final AtomicInteger executorUpdates = new AtomicInteger();
    private final AtomicInteger statementUpdates = new AtomicInteger();

    static IdleWriteSpy register() {
      org.apache.ibatis.session.Configuration config =
          SqlSessionFactoryProvider.getInstance().get().getConfiguration();
      synchronized (IdleWriteSpy.class) {
        if (config.getInterceptors().stream().noneMatch(i -> i instanceof IdleWriteSpy)) {
          config.addInterceptor(INSTANCE);
        }
      }
      return INSTANCE;
    }

    void resetAndEnable() {
      executorUpdates.set(0);
      statementUpdates.set(0);
      active.set(true);
    }

    void disable() {
      active.set(false);
    }

    int executorUpdateCount() {
      return executorUpdates.get();
    }

    int statementUpdateCount() {
      return statementUpdates.get();
    }

    @Override
    public Object intercept(Invocation invocation) throws Throwable {
      if (active.get()) {
        if (invocation.getTarget() instanceof StatementHandler) {
          statementUpdates.incrementAndGet();
        } else {
          executorUpdates.incrementAndGet();
        }
      }
      return invocation.proceed();
    }
  }

  private void start() {
    envelope.observeVersions(41, -1);
    assertTrue(scheduler.register(envelope));
    assertTrue(scheduler.wakeUp(envelope, 0));
  }

  private TableActionPlan optimizerPlan(ActionPlanContext context) {
    return optimizerPlan(context, context.getExpectedPinnedVersion());
  }

  private TableActionPlan optimizerPlan(ActionPlanContext context, TableVersionStamp version) {
    RewriteFilesInput input =
        new RewriteFilesInput(
            new DataFile[0], new DataFile[0], new ContentFile<?>[0], new ContentFile<?>[0], null);
    RewriteStageTask task = new RewriteStageTask(id.getId(), "", input, new HashMap<>());
    return TableActionPlan.optimizerTasks(
        context.getDescriptor(),
        version,
        context.getProcessId(),
        true,
        Collections.singletonList(task),
        Collections.emptyMap(),
        Collections.emptyMap(),
        0);
  }

  private void completeReadyTask(long expectedProcessId) {
    TaskRuntime<?> task = ring.pollTask("group", null, "optimizer", 0, transitions::scheduleTask);
    assertNotNull(task);
    assertEquals(expectedProcessId, task.getProcessId());
    task.setStatus(TaskRuntime.Status.SUCCESS);
    derby.write(OptimizingProcessMapper.class, mapper -> mapper.updateTaskRuntime(task));
    scheduler.wakeUp(envelope, 0);
  }

  private void assertReleased() {
    assertEquals(0, envelope.getActiveProcessId());
    assertEquals(Long.MAX_VALUE, envelope.getMinPinnedVersionId());
    assertTrue(pins.loadOrGetActivePins(id.getId()).isEmpty());
    assertTrue(lanes.loadOrGetActiveLanes(id.getId()).isEmpty());
    assertFalse(receipts.loadOrGetReceipt(id.getId()).isBound());
    assertEquals(0, ring.readyProcessCount());
  }

  private TaskRuntime.Status durableTaskStatus() {
    return derby
        .read(
            OptimizingProcessMapper.class,
            mapper -> mapper.selectOptimizeTaskMeta(id.getId(), processId, 1))
        .getStatus();
  }

  private TableRuntimeState savedState() {
    return derby.read(
        TableRuntimeMapper.class,
        mapper -> mapper.getState(id.getId(), TableTransitions.STATE_KEY));
  }

  private void await(BooleanSupplier condition) throws InterruptedException {
    awaitCondition(envelope, lastFailure, condition);
  }

  private void awaitCondition(
      TableControlEnvelope targetEnvelope,
      AtomicReference<Throwable> failureRef,
      BooleanSupplier condition)
      throws InterruptedException {
    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
    while (!condition.getAsBoolean() && System.nanoTime() < deadline) {
      Thread.sleep(5);
    }
    if (!condition.getAsBoolean()) {
      throw new AssertionError(
          "Lifecycle transition timed out: "
              + targetEnvelope.diagnosticSnapshot()
              + ", visited="
              + visited,
          failureRef.get());
    }
  }
}
