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
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import org.apache.amoro.Action;
import org.apache.amoro.AmoroTable;
import org.apache.amoro.ServerTableIdentifier;
import org.apache.amoro.TableFormat;
import org.apache.amoro.TableRuntime;
import org.apache.amoro.api.BlockableOperation;
import org.apache.amoro.controlplane.ControlFailure;
import org.apache.amoro.controlplane.Either;
import org.apache.amoro.controlplane.TerminalState;
import org.apache.amoro.controlplane.TransitionResult;
import org.apache.amoro.controlplane.spi.ActionConflictPolicy;
import org.apache.amoro.controlplane.spi.ActionDescriptor;
import org.apache.amoro.controlplane.spi.ActionEvalContext;
import org.apache.amoro.controlplane.spi.ActionPlanContext;
import org.apache.amoro.controlplane.spi.ActionUrgency;
import org.apache.amoro.controlplane.spi.CommitPublicationProbe.ProbeOutcome;
import org.apache.amoro.controlplane.spi.CommitReceipt;
import org.apache.amoro.controlplane.spi.ExecutionMode;
import org.apache.amoro.controlplane.spi.ExternalAsyncJobSpec;
import org.apache.amoro.controlplane.spi.FormatLifecyclePlugin;
import org.apache.amoro.controlplane.spi.TableActionClass;
import org.apache.amoro.controlplane.spi.TableActionEvaluation;
import org.apache.amoro.controlplane.spi.TableActionPlan;
import org.apache.amoro.controlplane.spi.TableVersionStamp;
import org.apache.amoro.controlplane.spi.VersionPin;
import org.apache.amoro.exception.PersistenceException;
import org.apache.amoro.optimizing.RewriteFilesInput;
import org.apache.amoro.optimizing.RewriteStageTask;
import org.apache.amoro.optimizing.TableOptimizingCommitter;
import org.apache.amoro.optimizing.TaskProperties;
import org.apache.amoro.process.ExecuteEngine;
import org.apache.amoro.process.ProcessStatus;
import org.apache.amoro.process.ProcessStatusInfo;
import org.apache.amoro.process.TableProcess;
import org.apache.amoro.server.controlplane.ControlPlaneDerbyFixture;
import org.apache.amoro.server.controlplane.dispatch.ReadyProcessRing;
import org.apache.amoro.server.controlplane.envelope.ControlPhase;
import org.apache.amoro.server.controlplane.envelope.TableControlEnvelope;
import org.apache.amoro.server.controlplane.persistence.ActionLaneEntry;
import org.apache.amoro.server.controlplane.persistence.ActionLaneStore;
import org.apache.amoro.server.controlplane.persistence.CommitReceiptStore;
import org.apache.amoro.server.controlplane.persistence.VersionPinStore;
import org.apache.amoro.server.controlplane.scheduler.AsyncExternalActionTracker;
import org.apache.amoro.server.controlplane.scheduler.BoundedAsyncStagePools;
import org.apache.amoro.server.controlplane.scheduler.SingleFlightMailBoxScheduler;
import org.apache.amoro.server.controlplane.scheduler.SingleFlightMailBoxScheduler.ReconcileResult;
import org.apache.amoro.server.optimizing.TaskRuntime;
import org.apache.amoro.server.persistence.NestedSqlSession;
import org.apache.amoro.server.persistence.TableRuntimeState;
import org.apache.amoro.server.persistence.mapper.OptimizingProcessMapper;
import org.apache.amoro.server.persistence.mapper.TableBlockerMapper;
import org.apache.amoro.server.persistence.mapper.TableRuntimeMapper;
import org.apache.amoro.server.process.TableProcessMeta;
import org.apache.amoro.server.table.blocker.TableBlocker;
import org.apache.iceberg.ContentFile;
import org.apache.iceberg.DataFile;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.Arrays;
import java.util.Collections;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;

class TestTableLifecycleController {
  private static final long EPOCH = 11;
  private static final AtomicLong IDS = new AtomicLong(17_000);
  private static final TableVersionStamp VERSION = TableVersionStamp.singleDomain(41, 100);
  private static final ActionDescriptor ACTION =
      ActionDescriptor.builder(TableActionClass.REWRITE_DATA, "MAJOR", ActionUrgency.REWRITE)
          .build();

  private final ControlPlaneDerbyFixture derby = new ControlPlaneDerbyFixture();
  private final VersionPinStore pins = new VersionPinStore();
  private final ActionLaneStore lanes = new ActionLaneStore();
  private final CommitReceiptStore receipts = new CommitReceiptStore();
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

  private final AtomicReference<Throwable> lastFailure = new AtomicReference<>();

  private ServerTableIdentifier id;
  private TableControlEnvelope envelope;
  private TableTransitions transitions;
  private TableLifecycleController controller;
  private SingleFlightMailBoxScheduler scheduler;
  private FormatLifecyclePlugin plugin;
  private long processId;

  @BeforeEach
  void setUp() {
    processId = IDS.getAndAdd(10);
    AtomicLong nextProcessId = new AtomicLong(processId);
    id = derby.createTable("lifecycle-" + processId, EPOCH);
    AmoroTable<?> target = derby.table(id);
    TableRuntime runtime = mock(TableRuntime.class);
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
            () -> target,
            localEpoch::get,
            () -> maintenanceDue.getAndSet(false),
            e -> scheduler.wakeUp(e, 0),
            transitions);
    binding.set(controller);
  }

  @AfterEach
  void close() {
    scheduler.close();
    external.close();
    pools.close();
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
                  throw new IllegalStateException("commit response lost");
                }));
    when(plugin.publicationProbe(TableFormat.ICEBERG))
        .thenReturn(
            (target, receipt) -> {
              assertFalse(NestedSqlSession.hasActiveSession());
              return probes.incrementAndGet() == 1
                  ? ProbeOutcome.INDETERMINATE
                  : ProbeOutcome.PUBLISHED;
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
    assertEquals(ProcessStatus.SUCCESS, derby.process(processId).getStatus());
    assertReleased();
  }

  @Test
  void externalActionsPersistTheirEngineIdentifierAndReleasePinsOnCompletion() throws Exception {
    TableProcess job = mock(TableProcess.class);
    when(job.getAction()).thenReturn(Action.register(ACTION.getActionName()));
    when(engine.submitTableProcess(job))
        .thenAnswer(
            invocation -> {
              assertNotNull(derby.process(processId));
              assertEquals(1, new VersionPinStore().loadOrGetActivePins(id.getId()).size());
              assertFalse(NestedSqlSession.hasActiveSession());
              return "engine-id";
            });
    when(engine.getStatusInfo("engine-id")).thenReturn(ProcessStatusInfo.of(ProcessStatus.SUCCESS));
    doReturn(
            TableActionPlan.externalAsyncEngine(
                ACTION,
                VERSION,
                processId,
                ExternalAsyncJobSpec.of(
                    ACTION.getActionName(), "engine", Collections.emptyMap(), 0, job)))
        .when(plugin)
        .plan(any());

    start();
    await(
        () ->
            nativeCommits.get() == 0
                && envelope.getPhase() == ControlPhase.IDLE
                && derby.process(processId) != null);
    assertEquals(ProcessStatus.SUCCESS, derby.process(processId).getStatus());
    assertEquals("engine-id", derby.process(processId).getExternalProcessIdentifier());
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
    when(engine.submitTableProcess(job)).thenReturn("metadata-sync");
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
                      : TableActionEvaluation.necessary(sync, VERSION, TableVersionStamp.empty()));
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
    receipts.markInFlight(
        tableId, processId, EPOCH, CommitReceipt.defaultCommitToken(processId), 1, EPOCH);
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

  private void start() {
    envelope.observeVersions(41, -1);
    assertTrue(scheduler.register(envelope));
    assertTrue(scheduler.wakeUp(envelope, 0));
  }

  private TableActionPlan optimizerPlan(ActionPlanContext context) {
    RewriteFilesInput input =
        new RewriteFilesInput(
            new DataFile[0], new DataFile[0], new ContentFile<?>[0], new ContentFile<?>[0], null);
    RewriteStageTask task = new RewriteStageTask(id.getId(), "", input, new HashMap<>());
    return TableActionPlan.optimizerTasks(
        context.getDescriptor(),
        context.getExpectedPinnedVersion(),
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
    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
    while (!condition.getAsBoolean() && System.nanoTime() < deadline) {
      Thread.sleep(5);
    }
    if (!condition.getAsBoolean()) {
      throw new AssertionError(
          "Lifecycle transition timed out: "
              + envelope.diagnosticSnapshot()
              + ", visited="
              + visited,
          lastFailure.get());
    }
  }
}
