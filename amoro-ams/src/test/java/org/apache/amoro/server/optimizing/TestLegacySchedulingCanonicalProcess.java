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

package org.apache.amoro.server.optimizing;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyDouble;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.when;

import org.apache.amoro.AmoroTable;
import org.apache.amoro.ServerTableIdentifier;
import org.apache.amoro.TableFormat;
import org.apache.amoro.TableSnapshot;
import org.apache.amoro.api.OptimizingTask;
import org.apache.amoro.api.OptimizingTaskId;
import org.apache.amoro.api.OptimizingTaskResult;
import org.apache.amoro.config.Configurations;
import org.apache.amoro.controlplane.spi.CapabilityTag;
import org.apache.amoro.controlplane.spi.FormatLifecyclePlugin;
import org.apache.amoro.controlplane.spi.LegacyProcessFactoryBridge;
import org.apache.amoro.exception.PersistenceException;
import org.apache.amoro.optimizing.OptimizingPlanResult;
import org.apache.amoro.optimizing.OptimizingType;
import org.apache.amoro.optimizing.RewriteFilesInput;
import org.apache.amoro.optimizing.RewriteFilesOutput;
import org.apache.amoro.optimizing.RewriteStageTask;
import org.apache.amoro.optimizing.TableOptimizingCommitter;
import org.apache.amoro.optimizing.TableOptimizingPlanner;
import org.apache.amoro.optimizing.TableRuntimeOptimizingState;
import org.apache.amoro.optimizing.TaskProperties;
import org.apache.amoro.process.ProcessFactory;
import org.apache.amoro.process.ProcessStatus;
import org.apache.amoro.server.controlplane.commit.FencedCommitCoordinator;
import org.apache.amoro.server.controlplane.dispatch.TaskTimeoutReaper;
import org.apache.amoro.server.controlplane.envelope.TableControlEnvelope;
import org.apache.amoro.server.controlplane.optimizing.ManagedOptimizingProcess;
import org.apache.amoro.server.controlplane.optimizing.ManagedProcessFinalizer;
import org.apache.amoro.server.controlplane.optimizing.ManagedReadyProcessRing;
import org.apache.amoro.server.controlplane.optimizing.OptimizingControlPlaneRuntime;
import org.apache.amoro.server.controlplane.optimizing.OptimizingGroupCoordinator;
import org.apache.amoro.server.controlplane.optimizing.OptimizingRecoveryCoordinator;
import org.apache.amoro.server.controlplane.optimizing.PlanningAdmissionCoordinator;
import org.apache.amoro.server.controlplane.optimizing.PlanningMemoryBudget;
import org.apache.amoro.server.controlplane.optimizing.QuotaLedger;
import org.apache.amoro.server.controlplane.persistence.ActionLaneStore;
import org.apache.amoro.server.controlplane.persistence.CommitReceiptStore;
import org.apache.amoro.server.controlplane.persistence.VersionPinStore;
import org.apache.amoro.server.controlplane.reconcile.TableTransitions;
import org.apache.amoro.server.controlplane.scheduler.SingleFlightMailBoxScheduler;
import org.apache.amoro.server.persistence.NestedSqlSession;
import org.apache.amoro.server.persistence.OptimizingPayloadCodec;
import org.apache.amoro.server.persistence.OptimizingPayloadException;
import org.apache.amoro.server.persistence.PersistentBase;
import org.apache.amoro.server.persistence.SqlSessionFactoryProvider;
import org.apache.amoro.server.persistence.TableRuntimeMeta;
import org.apache.amoro.server.persistence.TaskFilesPersistence;
import org.apache.amoro.server.persistence.mapper.OptimizingProcessMapper;
import org.apache.amoro.server.persistence.mapper.TableMetaMapper;
import org.apache.amoro.server.persistence.mapper.TableProcessMapper;
import org.apache.amoro.server.persistence.mapper.TableRuntimeMapper;
import org.apache.amoro.server.process.ProcessFactoryRouter;
import org.apache.amoro.server.process.TableProcessMeta;
import org.apache.amoro.server.table.DefaultTableRuntime;
import org.apache.amoro.server.table.DefaultTableRuntimeFactory;
import org.apache.amoro.server.table.DefaultTableRuntimeStore;
import org.apache.amoro.server.table.DerbyPersistence;
import org.apache.amoro.table.TableProperties;
import org.apache.amoro.table.TableRuntimeFactory;
import org.apache.amoro.utils.SerializationUtil;
import org.apache.ibatis.session.SqlSession;
import org.apache.iceberg.ContentFile;
import org.apache.iceberg.DataFile;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.Logger;
import org.apache.logging.log4j.core.appender.AbstractAppender;
import org.apache.logging.log4j.core.config.Property;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.mockito.stubbing.Answer;

import java.lang.reflect.Constructor;
import java.sql.PreparedStatement;
import java.sql.Types;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import java.util.stream.Collectors;

/**
 * Real production control plane, runtime, descriptor, and Derby persistence tests; only the format
 * SPI is stubbed.
 */
class TestLegacySchedulingCanonicalProcess extends PersistentBase {
  private static final String GROUP = "canonical-process";
  private static final String TOKEN = "canonical-process-optimizer";

  private final Database database = new Database();
  private final ExecutorService configExecutor = Executors.newFixedThreadPool(2);
  private final AtomicInteger commits = new AtomicInteger();
  private final AtomicLong processIds = new AtomicLong(100L);
  private final List<String> committedPartitions = new CopyOnWriteArrayList<>();
  private final AtomicBoolean owned = new AtomicBoolean(true);
  private final AtomicReference<Answer<Object>> completionWrite = new AtomicReference<>();
  private OptimizingControlPlaneRuntime controlPlane;
  private OptimizingGroupCoordinator group;
  private ProcessFactory factory;
  private FormatLifecyclePlugin plugin;
  private TableOptimizingPlanner planner;
  private AmoroTable<?> stubTable;

  @AfterEach
  void cleanup() throws Exception {
    configExecutor.shutdownNow();
    assertTrue(configExecutor.awaitTermination(10, TimeUnit.SECONDS));
    if (controlPlane != null) {
      controlPlane.close();
    }
    database.clear();
  }

  @Test
  void idleRecoveryOwnershipChangeDoesNotCreateSpuriousRetry() {
    DefaultTableRuntime runtime = createRuntimeAndControlPlane(1, false);
    runtime.completeEmptyProcess();
    assertEquals(OptimizingStatus.IDLE, runtime.getOptimizingStatus());
    assertEquals(0L, runtime.getProcessId());
    assertNull(runtime.getOptimizingProcess());

    AtomicInteger ownershipReads = new AtomicInteger();
    OptimizingControlPlaneRuntime recoveryPlane =
        new OptimizingControlPlaneRuntime(
            new Configurations(),
            new ProcessFactoryRouter(Collections.singletonList(factory)),
            ignored -> ownershipReads.incrementAndGet() == 1,
            new TaskTimeoutReaper(60_000L, 60_000L));
    OptimizingGroupCoordinator recoveryGroup =
        recoveryPlane.createGroup(
            GROUP, new OptimizingGroupCoordinator.Config(1, 1, 1, 1, false, null));
    try {
      recoveryPlane.attachAndRecover(runtime, recoveryGroup);
      assertTrue(ownershipReads.get() >= 2);
      assertEquals(OptimizingStatus.IDLE, runtime.getOptimizingStatus());
      assertEquals(0L, runtime.getProcessId());
      assertNull(runtime.getOptimizingProcess());
      assertNull(pollOnce(recoveryGroup, GROUP));
    } finally {
      recoveryPlane.close();
    }
  }

  @Test
  void recoveryRetainsItsRetryWhileOwnershipIsUnknown() throws Exception {
    DefaultTableRuntime runtime = createRuntimeAndControlPlane(1, false);
    runtime.completeEmptyProcess();

    TableControlEnvelope envelope =
        new TableControlEnvelope(runtime.getTableIdentifier().getId(), (byte) 1);
    envelope.setShardEpoch(1L);
    envelope.setGroupName(GROUP);
    CommitReceiptStore receipts = new CommitReceiptStore();
    VersionPinStore pins = new VersionPinStore();
    ActionLaneStore lanes = new ActionLaneStore();
    ManagedProcessFinalizer finalizer =
        new ManagedProcessFinalizer(
            new FencedCommitCoordinator(receipts, pins, lanes), receipts, pins, lanes);
    ManagedReadyProcessRing ring = new ManagedReadyProcessRing();
    ring.configure(GROUP, 1, null);
    AtomicLong clock = new AtomicLong(1000L);
    AtomicInteger reads = new AtomicInteger();
    OptimizingRecoveryCoordinator recovery =
        newRecoveryCoordinator(
            ring,
            new PlanningMemoryBudget(1024 * 1024),
            receipts,
            finalizer,
            clock,
            (tid, pid) -> {
              if (reads.get() == 0) {
                throw new PersistenceException("transient ownership/DB ambiguity");
              }
              return Collections.emptyList();
            });
    SingleFlightMailBoxScheduler scheduler = mock(SingleFlightMailBoxScheduler.class);
    // Transient failure on an active process produces RETRY backoff rather than closing it.
    long pid = 555L;
    doAs(
        TableProcessMapper.class,
        pm ->
            pm.insertProcess(
                runtime.getTableIdentifier().getId(),
                pid,
                "",
                ProcessStatus.RUNNING,
                "MINOR",
                "executing",
                "AMORO",
                0,
                1000L,
                Collections.emptyMap(),
                Collections.emptyMap()));
    assertTrue(runtime.tryAcquireProcessOwner(pid));
    OptimizingRecoveryCoordinator.Result first =
        recovery.recover(
            envelope,
            plugin,
            new QuotaLedger(),
            false,
            CapabilityTag.CPU_GENERAL,
            runtime,
            null,
            task -> 0L,
            scheduler);
    assertEquals(OptimizingRecoveryCoordinator.Route.RETRY, first.route);
    assertTrue(first.retryAfterMs > 0);
  }

  @Test
  void startupRecoveryFailureRemovesTheTableRegistration() throws Exception {
    DefaultTableRuntime runtime = createRuntimeAndControlPlane(1, false);
    IllegalStateException failure = new IllegalStateException("startup ownership read failed");
    AtomicBoolean failOnce = new AtomicBoolean(true);
    try (OptimizingControlPlaneRuntime plane =
        new OptimizingControlPlaneRuntime(
            new Configurations(),
            new ProcessFactoryRouter(Collections.singletonList(factory)),
            ignored -> {
              if (failOnce.getAndSet(false)) {
                throw failure;
              }
              return true;
            },
            new TaskTimeoutReaper(60_000L, 60_000L))) {
      OptimizingGroupCoordinator recoveryGroup =
          plane.createGroup(GROUP, new OptimizingGroupCoordinator.Config(1, 1, 1, 1, false, null));
      assertSame(
          failure,
          assertThrows(
              IllegalStateException.class, () -> plane.attachAndRecover(runtime, recoveryGroup)));
      assertEquals(0L, recoveryGroup.tableCount(OptimizingStatus.IDLE));
      assertFalse(plane.planning().isPlanning(runtime.getTableIdentifier().getId()));

      plane.attachAndRecover(runtime, recoveryGroup);
      assertNotNull(pollUntilTask(recoveryGroup, GROUP));
    }
  }

  @Test
  void derbyScheduleFailureLeavesTaskPlannedAndPollable() throws Exception {
    DefaultTableRuntime runtime = createRuntimeAndControlPlane(1, true);
    // Drive planning and the first dispatch with a 51-char token (> VARCHAR(50)).
    // SQL scheduling fails after the process is admitted.
    String oversizedToken = String.join("", Collections.nCopies(51, "x"));
    assertThrows(
        org.apache.ibatis.exceptions.PersistenceException.class,
        () ->
            group.pollTask(
                Collections.singleton(CapabilityTag.CPU_GENERAL),
                oversizedToken,
                9,
                TimeUnit.SECONDS.toNanos(10)));
    await(() -> runtime.getProcessId() > 0L && group.process(runtime.getProcessId()) != null);
    long processId = runtime.getProcessId();
    assertEquals(TaskRuntime.Status.PLANNED, persistedTask(processId).getStatus());

    OptimizingTask retry =
        group.pollTask(Collections.singleton(CapabilityTag.CPU_GENERAL), TOKEN, 1, 0L);
    assertNotNull(retry);
    assertEquals(processId, retry.getTaskId().getProcessId());
    assertEquals(TaskRuntime.Status.SCHEDULED, persistedTask(processId).getStatus());
    assertTrue(ack(group, TOKEN, 1, retry.getTaskId(), attemptId(retry)));
    completeSuccessfully(group, retry);
    await(
        () ->
            runtime.getProcessId() == 0L && runtime.getOptimizingStatus() == OptimizingStatus.IDLE);
    assertEquals(ProcessStatus.SUCCESS, persistedProcess(processId).getStatus());
  }

  @Test
  void processCompletionRetryDoesNotPublishTwice() throws Exception {
    DefaultTableRuntime runtime = createRuntimeAndControlPlane(1, true);
    OptimizingTask task = pollUntilTask(group, GROUP);
    long processId = task.getTaskId().getProcessId();
    assertTrue(ack(group, TOKEN, 1, task.getTaskId(), attemptId(task)));

    AtomicInteger persistCalls = new AtomicInteger();
    AtomicBoolean failOnce = new AtomicBoolean(true);
    completionWrite.set(
        invocation -> {
          persistCalls.incrementAndGet();
          if (failOnce.compareAndSet(true, false)) {
            throw new PersistenceException("injected process completion failure");
          }
          return invocation.callRealMethod();
        });

    completeSuccessfully(group, task);
    await(() -> persistCalls.get() == 1 && commits.get() == 1);
    controlPlane.refresh(runtime);
    await(
        () ->
            persistCalls.get() >= 2
                && runtime.getProcessId() == 0L
                && runtime.getOptimizingStatus() == OptimizingStatus.IDLE);
    assertEquals(ProcessStatus.SUCCESS, persistedProcess(processId).getStatus());
    assertEquals(1, commits.get());
  }

  @Test
  void configRecoveryMustNotReplaceTheProcessPublishedAfterItsInitialNullRead() throws Exception {
    DefaultTableRuntime runtime = createRuntimeAndControlPlane(1, true);
    OptimizingTask task = pollUntilTask(group, GROUP);
    long processId = task.getTaskId().getProcessId();
    OptimizingProcess published = runtime.getOptimizingProcess();
    assertNotNull(published);
    assertTrue(ack(group, TOKEN, 1, task.getTaskId(), attemptId(task)));
    assertEquals(TaskRuntime.Status.ACKED, persistedTask(processId).getStatus());

    Future<?> configRefresh =
        configExecutor.submit(
            () -> {
              controlPlane.refreshConfiguration(runtime);
              controlPlane.attachAndRecover(runtime, group);
            });
    configRefresh.get(10, TimeUnit.SECONDS);
    assertSame(published, runtime.getOptimizingProcess());

    completeSuccessfully(group, task);
    await(
        () ->
            runtime.getProcessId() == 0L && runtime.getOptimizingStatus() == OptimizingStatus.IDLE);

    assertAll(
        () -> assertEquals(1, commits.get()),
        () -> assertEquals(ProcessStatus.SUCCESS, persistedProcess(processId).getStatus()),
        () -> assertEquals(TaskRuntime.Status.SUCCESS, persistedTask(processId).getStatus()));
  }

  @Test
  void configReconciliationMustNotDetachAProcessBeforeItsPlanningTransactionCommits()
      throws Exception {
    DefaultTableRuntime runtime = createRuntimeAndControlPlane(1, false);
    CountDownLatch enteredPlan = new CountDownLatch(1);
    CountDownLatch releasePlan = new CountDownLatch(1);
    when(planner.plan())
        .thenAnswer(
            ignored -> {
              enteredPlan.countDown();
              assertTrue(releasePlan.await(10, TimeUnit.SECONDS));
              long pid = processIds.incrementAndGet();
              return new OptimizingPlanResult<>(
                  pid,
                  OptimizingType.MINOR,
                  System.currentTimeMillis(),
                  10L,
                  -1L,
                  Collections.singletonList(
                      new RewriteStageTask(
                          runtime.getTableIdentifier().getId(),
                          "p=0",
                          new RewriteFilesInput(
                              new DataFile[0],
                              new DataFile[0],
                              new ContentFile<?>[0],
                              new ContentFile<?>[0],
                              null),
                          new HashMap<>())),
                  Collections.emptyMap(),
                  Collections.emptyMap());
            });

    controlPlane.attach(runtime, group);
    runtime.requestManagedEvaluation();
    Future<OptimizingTask> firstPoll = configExecutor.submit(() -> pollUntilTask(group, GROUP));
    assertTrue(enteredPlan.await(10, TimeUnit.SECONDS));
    Future<?> configRefresh =
        configExecutor.submit(
            () -> {
              controlPlane.refreshConfiguration(runtime);
              controlPlane.attachAndRecover(runtime, group);
            });
    releasePlan.countDown();
    configRefresh.get(10, TimeUnit.SECONDS);

    OptimizingTask task = firstPoll.get(10, TimeUnit.SECONDS);
    long processId = task.getTaskId().getProcessId();
    OptimizingProcess published = runtime.getOptimizingProcess();
    assertNotNull(published);
    assertTrue(ack(group, TOKEN, 1, task.getTaskId(), attemptId(task)));
    completeSuccessfully(group, task);
    await(
        () ->
            runtime.getProcessId() == 0L && runtime.getOptimizingStatus() == OptimizingStatus.IDLE);

    assertAll(
        () -> assertEquals(1, commits.get()),
        () -> assertEquals(ProcessStatus.SUCCESS, persistedProcess(processId).getStatus()),
        () -> assertEquals(TaskRuntime.Status.SUCCESS, persistedTask(processId).getStatus()));
  }

  @Test
  void rolledBackPlanningMustDetachItsUnpublishedProcessAndAllowARealRetry() throws Exception {
    DefaultTableRuntime runtime = createRuntimeAndControlPlane(1, false);
    long tableId = runtime.getTableIdentifier().getId();
    TableControlEnvelope envelope = new TableControlEnvelope(tableId, (byte) 1);
    envelope.setShardEpoch(runtime.shardEpoch());
    envelope.setGroupName(GROUP);
    PlanningMemoryBudget budget = new PlanningMemoryBudget(1024 * 1024);
    ManagedReadyProcessRing ring = new ManagedReadyProcessRing();
    ring.configure(GROUP, 1, null);
    PlanningAdmissionCoordinator admission = new PlanningAdmissionCoordinator(budget, ring);
    admission.configure(GROUP, 1);

    AtomicLong failedPid = new AtomicLong();
    RuntimeException injectedFailure =
        new IllegalStateException("outer planning transaction failed");
    RuntimeException thrown =
        assertThrows(
            IllegalStateException.class,
            () ->
                admission.plan(
                    envelope,
                    () -> true,
                    () -> true,
                    () -> {
                      long pid = processIds.incrementAndGet();
                      failedPid.set(pid);
                      return new PlanningAdmissionCoordinator.PlannedWork(
                          16L,
                          runtime.getTableIdentifier().getIdentifier(),
                          (session, fence) -> {
                            getMapper(session, TableProcessMapper.class)
                                .insertProcess(
                                    tableId,
                                    pid,
                                    "",
                                    ProcessStatus.RUNNING,
                                    "MINOR",
                                    "executing",
                                    "AMORO",
                                    0,
                                    System.currentTimeMillis(),
                                    Collections.emptyMap(),
                                    Collections.emptyMap());
                            throw injectedFailure;
                          });
                    }));
    assertSame(injectedFailure, thrown);
    assertAll(
        () -> assertEquals(0L, runtime.getProcessId()),
        () -> assertNull(runtime.getOptimizingProcess()),
        () -> assertNull(ring.get(failedPid.get())),
        () -> assertEquals(1, admission.availableSlots(GROUP)),
        () -> assertNull(getAs(TableProcessMapper.class, m -> m.getProcessMeta(failedPid.get()))),
        () ->
            assertTrue(
                getAs(
                        OptimizingProcessMapper.class,
                        m -> m.selectOptimizeTaskMetas(Collections.singletonList(failedPid.get())))
                    .isEmpty()));

    controlPlane.attach(runtime, group);
    runtime.requestManagedEvaluation();
    OptimizingTask retry = pollUntilTask(group, GROUP);
    assertNotEquals(failedPid.get(), retry.getTaskId().getProcessId());
    assertTrue(ack(group, TOKEN, 1, retry.getTaskId(), attemptId(retry)));
    completeSuccessfully(group, retry);
    await(
        () ->
            runtime.getProcessId() == 0L && runtime.getOptimizingStatus() == OptimizingStatus.IDLE);
    assertEquals(1, commits.get());
    assertEquals(
        ProcessStatus.SUCCESS, persistedProcess(retry.getTaskId().getProcessId()).getStatus());
  }

  @Test
  void aRejectedProcessMustNotBeOfferedAgainBeforeARealRecovery() throws Exception {
    DefaultTableRuntime runtime = createRuntimeAndControlPlane(1, false);
    AtomicBoolean eligibilityFlipsToFalseAfterPublish = new AtomicBoolean(false);
    AtomicInteger eligibilityCalls = new AtomicInteger();
    when(factory.isOptimizingEligible(runtime))
        .thenAnswer(
            ignored -> {
              if (eligibilityFlipsToFalseAfterPublish.get()) {
                return false;
              }
              eligibilityCalls.incrementAndGet();
              return true;
            });

    AtomicReference<OptimizingProcess> rejectedRef = new AtomicReference<>();
    doAnswer(
            invocation -> {
              OptimizingProcess view = invocation.getArgument(0);
              if (view != null && eligibilityFlipsToFalseAfterPublish.compareAndSet(false, false)) {
                // On initial publish, revoke eligibility before group.admit() offers tasks.
                if (rejectedRef.compareAndSet(null, view)) {
                  eligibilityFlipsToFalseAfterPublish.set(true);
                }
              }
              return invocation.callRealMethod();
            })
        .when(runtime)
        .publishManagedProcess(any());

    controlPlane.attach(runtime, group);
    assertTrue(runtime.requestManagedEvaluationAndAwait(10_000L));
    assertNull(group.pollTask(null, TOKEN, 1, TimeUnit.SECONDS.toNanos(1)));
    await(
        () -> rejectedRef.get() != null && runtime.getOptimizingStatus() == OptimizingStatus.IDLE);

    long rejectedPid = rejectedRef.get().getProcessId();
    assertNull(pollOnce(group, GROUP));
    assertEquals(0L, runtime.getProcessId());
    assertEquals(ProcessStatus.CLOSED, persistedProcess(rejectedPid).getStatus());
    assertNull(group.process(rejectedPid));

    // Re-enable eligibility and verify fresh recovery/replan succeeds cleanly without old
    // candidate.
    eligibilityFlipsToFalseAfterPublish.set(false);
    runtime.requestManagedEvaluation();
    OptimizingTask recoveredTask = pollUntilTask(group, GROUP);
    assertNotEquals(rejectedPid, recoveredTask.getTaskId().getProcessId());
    assertTrue(ack(group, TOKEN, 1, recoveredTask.getTaskId(), attemptId(recoveredTask)));
    completeSuccessfully(group, recoveredTask);
    await(
        () ->
            runtime.getProcessId() == 0L && runtime.getOptimizingStatus() == OptimizingStatus.IDLE);
    assertEquals(1, commits.get());
    assertEquals(
        ProcessStatus.SUCCESS,
        persistedProcess(recoveredTask.getTaskId().getProcessId()).getStatus());
  }

  @Test
  void genuinelyFailedOnlyPartialCommitStillRejectsAnEmptySuccessfulTaskSet() throws Exception {
    DefaultTableRuntime runtime = createRuntimeAndControlPlane(1, true);
    OptimizingTask task = pollUntilTask(group, GROUP);
    long processId = task.getTaskId().getProcessId();
    assertTrue(ack(group, TOKEN, 1, task.getTaskId(), attemptId(task)));
    runtime
        .store()
        .begin()
        .updateTableConfig(
            config -> {
              config.put(TableProperties.SELF_OPTIMIZING_ALLOW_PARTIAL_COMMIT, "true");
              config.put(TableProperties.SELF_OPTIMIZING_EXECUTE_RETRY_NUMBER, "0");
            })
        .commit();

    assertTrue(
        group.completeTask(
            TOKEN,
            new OptimizingTaskResult(task.getTaskId(), 1)
                .setErrorMessage("deliberate optimizer failure")));
    await(
        () ->
            runtime.getProcessId() == 0L && runtime.getOptimizingStatus() == OptimizingStatus.IDLE);
    assertEquals(ProcessStatus.FAILED, persistedProcess(processId).getStatus());
    assertEquals(TaskRuntime.Status.FAILED, persistedTask(processId).getStatus());
    assertEquals(0, commits.get());
  }

  @Test
  void losingConcurrentRecoveryCannotResetTheWinnersCompletedRetry() throws Exception {
    DefaultTableRuntime runtime = createRuntimeAndControlPlane(1, true);
    OptimizingTask assigned = pollUntilTask(group, GROUP);
    long processId = assigned.getTaskId().getProcessId();
    assertTrue(ack(group, TOKEN, 1, assigned.getTaskId(), attemptId(assigned)));
    assertTrue(
        group.completeTask(
            TOKEN,
            new OptimizingTaskResult(assigned.getTaskId(), 1)
                .setErrorMessage("failure persisted before process recovery")));
    controlPlane.detach(runtime);
    controlPlane.close();
    assertNull(runtime.getOptimizingProcess());

    assertEquals(TaskRuntime.Status.PLANNED, persistedTask(processId).getStatus());
    assertEquals(ProcessStatus.RUNNING, persistedProcess(processId).getStatus());

    controlPlane =
        new OptimizingControlPlaneRuntime(
            new Configurations(),
            new ProcessFactoryRouter(Collections.singletonList(factory)),
            ignored -> owned.get(),
            new TaskTimeoutReaper(60_000L, 60_000L));
    group =
        controlPlane.createGroup(
            GROUP, new OptimizingGroupCoordinator.Config(1, 1, 1, 1, false, null));

    CountDownLatch winnerPublished = new CountDownLatch(1);
    CountDownLatch releaseLoser = new CountDownLatch(1);
    Future<?> winnerFuture =
        configExecutor.submit(
            () -> {
              controlPlane.attachAndRecover(runtime, group);
              winnerPublished.countDown();
            });
    winnerFuture.get(10, TimeUnit.SECONDS);
    assertTrue(winnerPublished.await(10, TimeUnit.SECONDS));

    OptimizingTask retried = pollUntilTask(group, GROUP);
    assertEquals(assigned.getTaskId(), retried.getTaskId());
    assertEquals("2", retried.getProperties().get(TaskProperties.TASK_ATTEMPT_ID));
    assertTrue(ack(group, TOKEN, 1, retried.getTaskId(), attemptId(retried)));
    OptimizingProcess winnerProcess = runtime.getOptimizingProcess();

    // Competing attachAndRecover while canonical process is live must NOT reset SUCCESS/ACKED task.
    Future<?> loserFuture =
        configExecutor.submit(
            () -> {
              try {
                releaseLoser.await(10, TimeUnit.SECONDS);
              } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
              }
              controlPlane.attachAndRecover(runtime, group);
            });
    completeSuccessfully(group, retried);
    releaseLoser.countDown();
    loserFuture.get(10, TimeUnit.SECONDS);
    await(
        () ->
            runtime.getProcessId() == 0L && runtime.getOptimizingStatus() == OptimizingStatus.IDLE);

    assertNotNull(winnerProcess);
    assertEquals(1, commits.get());
    assertEquals(Collections.singletonList("p=0"), committedPartitions);
    assertEquals(ProcessStatus.SUCCESS, persistedProcess(processId).getStatus());
    assertEquals(TaskRuntime.Status.SUCCESS, persistedTask(processId).getStatus());
  }

  @Test
  void aDifferentQueueMustWaitForDetachBeforeRecoveringTheSameProcessId() throws Exception {
    DefaultTableRuntime runtime = createRuntimeAndControlPlane(1, true);
    OptimizingTask task = pollUntilTask(group, GROUP);
    long processId = task.getTaskId().getProcessId();
    assertTrue(ack(group, TOKEN, 1, task.getTaskId(), attemptId(task)));
    OptimizingProcess original = runtime.getOptimizingProcess();

    AtomicBoolean nextOwns = new AtomicBoolean(false);
    OptimizingControlPlaneRuntime nextControlPlane =
        new OptimizingControlPlaneRuntime(
            new Configurations(),
            new ProcessFactoryRouter(Collections.singletonList(factory)),
            ignored -> nextOwns.get(),
            new TaskTimeoutReaper(60_000L, 60_000L));
    OptimizingGroupCoordinator nextGroup =
        nextControlPlane.createGroup(
            GROUP, new OptimizingGroupCoordinator.Config(1, 1, 1, 1, false, null));
    try {
      // Before ownership handoff, standby control plane ignores attachAndRecover.
      nextControlPlane.attachAndRecover(runtime, nextGroup);
      assertSame(original, runtime.getOptimizingProcess());
      assertNull(nextGroup.process(processId));
      assertEquals(TaskRuntime.Status.ACKED, persistedTask(processId).getStatus());

      controlPlane.detach(runtime);
      assertNull(runtime.getOptimizingProcess());
      assertEquals(ProcessStatus.RUNNING, persistedProcess(processId).getStatus());

      nextOwns.set(true);
      nextControlPlane.attachAndRecover(runtime, nextGroup);
      await(() -> nextGroup.process(processId) != null);
      ManagedOptimizingProcess transferred = nextGroup.process(processId);
      assertNotNull(transferred);
      assertNotSame(original, runtime.getOptimizingProcess());
      assertEquals(processId, transferred.getProcessId());
      assertEquals(1, transferred.taskRuntimes().size());
      assertEquals(TaskRuntime.Status.ACKED, transferred.taskRuntimes().get(0).getStatus());

      completeSuccessfully(nextGroup, task);
      await(
          () ->
              runtime.getProcessId() == 0L
                  && runtime.getOptimizingStatus() == OptimizingStatus.IDLE);
      assertEquals(1, commits.get());
      assertEquals(ProcessStatus.SUCCESS, persistedProcess(processId).getStatus());
      assertEquals(TaskRuntime.Status.SUCCESS, persistedTask(processId).getStatus());
    } finally {
      nextControlPlane.close();
    }
  }

  @ParameterizedTest
  @CsvSource({"false,false", "false,true", "true,false"})
  void lateMaterializationFailureMustNotClosePublishedCanonical(
      boolean competingControlPlane, boolean winnerAlreadyCompleted) throws Exception {
    DefaultTableRuntime runtime = createRuntimeAndControlPlane(1, true);
    OptimizingTask assigned = pollUntilTask(group, GROUP);
    long processId = assigned.getTaskId().getProcessId();
    assertTrue(ack(group, TOKEN, 1, assigned.getTaskId(), attemptId(assigned)));
    controlPlane.detach(runtime);
    controlPlane.close();
    assertNull(runtime.getOptimizingProcess());

    // Winner recovers canonical ManagedOptimizingProcess.
    controlPlane =
        new OptimizingControlPlaneRuntime(
            new Configurations(),
            new ProcessFactoryRouter(Collections.singletonList(factory)),
            ignored -> owned.get(),
            new TaskTimeoutReaper(60_000L, 60_000L));
    group =
        controlPlane.createGroup(
            GROUP, new OptimizingGroupCoordinator.Config(1, 1, 1, 1, false, null));

    CommitReceiptStore sharedReceipts = new CommitReceiptStore();
    VersionPinStore pins = new VersionPinStore();
    ActionLaneStore lanes = new ActionLaneStore();
    ManagedProcessFinalizer finalizer =
        new ManagedProcessFinalizer(
            new FencedCommitCoordinator(sharedReceipts, pins, lanes), sharedReceipts, pins, lanes);
    ManagedReadyProcessRing ring = new ManagedReadyProcessRing();
    ring.configure(GROUP, 1, null);
    AtomicLong clock = new AtomicLong(System.currentTimeMillis());

    CountDownLatch loserLoaded = new CountDownLatch(1);
    CountDownLatch releaseLoser = new CountDownLatch(1);
    OptimizingRecoveryCoordinator failingRecovery =
        newRecoveryCoordinator(
            ring,
            new PlanningMemoryBudget(1024 * 1024),
            sharedReceipts,
            finalizer,
            clock,
            (tid, pid) -> {
              loserLoaded.countDown();
              try {
                assertTrue(releaseLoser.await(10, TimeUnit.SECONDS));
              } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                throw new AssertionError(interrupted);
              }
              throw new OptimizingPayloadException(
                  OptimizingPayloadException.FailureReason.DESERIALIZATION_FAILED,
                  "late recovery payload validation failure");
            });

    TableControlEnvelope staleEnvelope =
        new TableControlEnvelope(runtime.getTableIdentifier().getId(), (byte) 1);
    staleEnvelope.setShardEpoch(runtime.shardEpoch());
    staleEnvelope.setGroupName(GROUP);
    SingleFlightMailBoxScheduler dummyScheduler = mock(SingleFlightMailBoxScheduler.class);

    Future<OptimizingRecoveryCoordinator.Result> losingRecovery =
        configExecutor.submit(
            () ->
                failingRecovery.recover(
                    staleEnvelope,
                    plugin,
                    new QuotaLedger(),
                    false,
                    CapabilityTag.CPU_GENERAL,
                    runtime,
                    null,
                    t -> 0L,
                    dummyScheduler));
    try {
      assertTrue(loserLoaded.await(10, TimeUnit.SECONDS));
      controlPlane.attachAndRecover(runtime, group);
      await(() -> group.process(processId) != null);
      OptimizingProcess canonical = runtime.getOptimizingProcess();
      assertNotNull(canonical);
      if (winnerAlreadyCompleted) {
        completeSuccessfully(group, assigned);
        await(
            () ->
                runtime.getProcessId() == 0L
                    && runtime.getOptimizingStatus() == OptimizingStatus.IDLE);
      }

      releaseLoser.countDown();
      if (competingControlPlane || winnerAlreadyCompleted) {
        // Loser with corrupted exception retries or sees canonical already owns / completed DB!
        OptimizingRecoveryCoordinator.Result loserResult = losingRecovery.get(10, TimeUnit.SECONDS);
        assertNotNull(loserResult);
      } else {
        // Without a competing runtime, winner still holds the running process untouched.
        assertEquals(ProcessStatus.RUNNING, persistedProcess(processId).getStatus());
      }
      if (!winnerAlreadyCompleted) {
        assertSame(canonical, runtime.getOptimizingProcess());
        assertEquals(ProcessStatus.RUNNING, persistedProcess(processId).getStatus());
        completeSuccessfully(group, assigned);
        await(
            () ->
                runtime.getProcessId() == 0L
                    && runtime.getOptimizingStatus() == OptimizingStatus.IDLE);
      }
      assertEquals(1, commits.get());
      assertEquals(ProcessStatus.SUCCESS, persistedProcess(processId).getStatus());
      assertEquals(TaskRuntime.Status.SUCCESS, persistedTask(processId).getStatus());
    } finally {
      releaseLoser.countDown();
    }
  }

  @Test
  void failedCorruptPayloadCloseCannotExposeAMetadataOnlyProcessToAConcurrentFollower()
      throws Exception {
    DefaultTableRuntime runtime = createRuntimeAndControlPlane(1, true);
    OptimizingTask assigned = pollUntilTask(group, GROUP);
    long processId = assigned.getTaskId().getProcessId();
    assertTrue(ack(group, TOKEN, 1, assigned.getTaskId(), attemptId(assigned)));
    controlPlane.detach(runtime);
    controlPlane.close();

    corruptPersistedInput(processId);
    assertThrows(
        OptimizingPayloadException.class, () -> TaskFilesPersistence.loadTaskInputs(processId));

    controlPlane =
        new OptimizingControlPlaneRuntime(
            new Configurations(),
            new ProcessFactoryRouter(Collections.singletonList(factory)),
            ignored -> owned.get(),
            new TaskTimeoutReaper(60_000L, 60_000L));
    group =
        controlPlane.createGroup(
            GROUP, new OptimizingGroupCoordinator.Config(1, 1, 1, 1, false, null));
    controlPlane.attachAndRecover(runtime, group);
    // Corrupt input drains cleanly to CLOSED with CANCELED task and then automatically or on
    // trigger
    // replans when ready. Here wait until the corrupted process closes and frees owner.
    await(
        () ->
            persistedProcess(processId).getStatus() == ProcessStatus.CLOSED
                && runtime.getProcessId() != processId);

    TableProcessMeta closedMeta = persistedProcess(processId);
    assertEquals(ProcessStatus.CLOSED, closedMeta.getStatus());
    assertTrue(closedMeta.getFailMessage().contains("Persisted task input is unreadable"));
    assertEquals(TaskRuntime.Status.CANCELED, persistedTask(processId).getStatus());
    assertEquals(0, commits.get());

    // Now verify replanning creates a fresh process that executes and commits cleanly.
    runtime.setLastPlanTime(0L);
    runtime.requestManagedEvaluation();
    OptimizingTask replanned = pollUntilTask(group, GROUP);
    assertNotEquals(processId, replanned.getTaskId().getProcessId());
    assertTrue(ack(group, TOKEN, 1, replanned.getTaskId(), attemptId(replanned)));
    completeSuccessfully(group, replanned);
    await(
        () ->
            runtime.getProcessId() == 0L && runtime.getOptimizingStatus() == OptimizingStatus.IDLE);
    assertEquals(
        ProcessStatus.SUCCESS, persistedProcess(replanned.getTaskId().getProcessId()).getStatus());
    assertEquals(1, commits.get());
  }

  @ParameterizedTest
  @CsvSource({
    "missing,Persisted optimizing payload is unreadable",
    "corrupt,Persisted optimizing payload is unreadable",
    "wrong-type,Persisted optimizing payload is unreadable"
  })
  void ordinaryRecoveryRejectsUnusableSuccessOutput(String output, String expectedMessage)
      throws Exception {
    DefaultTableRuntime runtime = createRuntimeAndControlPlane(2, true);
    OptimizingTask successful = pollUntilTask(group, GROUP);
    long processId = successful.getTaskId().getProcessId();
    assertTrue(ack(group, TOKEN, 1, successful.getTaskId(), attemptId(successful)));
    completeSuccessfully(group, successful);
    assertEquals(
        TaskRuntime.Status.SUCCESS,
        persistedTask(processId, successful.getTaskId().getTaskId()).getStatus());
    controlPlane.detach(runtime);
    controlPlane.close();

    try (SqlSession session = SqlSessionFactoryProvider.getInstance().get().openSession(true);
        PreparedStatement statement =
            session
                .getConnection()
                .prepareStatement(
                    "UPDATE task_runtime SET rewrite_output = ? WHERE process_id = ? AND task_id = ?")) {
      if ("missing".equals(output)) {
        statement.setNull(1, Types.BLOB);
      } else {
        statement.setBytes(
            1,
            "corrupt".equals(output)
                ? new byte[] {1, 2, 3}
                : OptimizingPayloadCodec.encode("invalid output class"));
      }
      statement.setLong(2, processId);
      statement.setInt(3, successful.getTaskId().getTaskId());
      assertEquals(1, statement.executeUpdate());
    }

    controlPlane =
        new OptimizingControlPlaneRuntime(
            new Configurations(),
            new ProcessFactoryRouter(Collections.singletonList(factory)),
            ignored -> owned.get(),
            new TaskTimeoutReaper(60_000L, 60_000L));
    group =
        controlPlane.createGroup(
            GROUP, new OptimizingGroupCoordinator.Config(1, 1, 1, 1, false, null));
    controlPlane.attachAndRecover(runtime, group);
    await(
        () ->
            persistedProcess(processId).getStatus() == ProcessStatus.CLOSED
                && runtime.getProcessId() != processId);

    TableProcessMeta closed = persistedProcess(processId);
    assertEquals(ProcessStatus.CLOSED, closed.getStatus());
    assertTrue(closed.getFailMessage().contains(expectedMessage), closed.getFailMessage());
    assertEquals(0, commits.get());
  }

  @Test
  void partialCommitPublishesOnlyTheSuccessfulTaskAndRetainsTheFailedTaskState() throws Exception {
    DefaultTableRuntime runtime = createRuntimeAndControlPlane(2, false);
    runtime
        .store()
        .begin()
        .updateTableConfig(
            config -> {
              config.put(TableProperties.SELF_OPTIMIZING_ALLOW_PARTIAL_COMMIT, "true");
              config.put(TableProperties.SELF_OPTIMIZING_EXECUTE_RETRY_NUMBER, "0");
            })
        .commit();
    controlPlane.attach(runtime, group);
    runtime.requestManagedEvaluation();
    OptimizingTask successful = pollUntilTask(group, GROUP);
    long processId = successful.getTaskId().getProcessId();
    assertTrue(ack(group, TOKEN, 1, successful.getTaskId(), attemptId(successful)));
    completeSuccessfully(group, successful);
    assertEquals(
        TaskRuntime.Status.SUCCESS,
        persistedTask(processId, successful.getTaskId().getTaskId()).getStatus());

    OptimizingTask failed = pollUntilTask(group, GROUP);
    assertTrue(ack(group, TOKEN, 1, failed.getTaskId(), attemptId(failed)));
    assertTrue(
        group.completeTask(
            TOKEN,
            new OptimizingTaskResult(failed.getTaskId(), 1)
                .setErrorMessage("only the second task failed")));
    await(
        () ->
            runtime.getProcessId() == 0L && runtime.getOptimizingStatus() == OptimizingStatus.IDLE);

    assertEquals(1, commits.get());
    assertEquals(Collections.singletonList("p=0"), committedPartitions);
    assertEquals(ProcessStatus.FAILED, persistedProcess(processId).getStatus());
    assertEquals(
        TaskRuntime.Status.SUCCESS,
        persistedTask(processId, successful.getTaskId().getTaskId()).getStatus());
    assertEquals(
        TaskRuntime.Status.FAILED,
        persistedTask(processId, failed.getTaskId().getTaskId()).getStatus());
  }

  @ParameterizedTest
  @org.junit.jupiter.params.provider.ValueSource(booleans = {false, true})
  void taskFailureCompletesProcessOnlyAfterTaskCommit(boolean rollbackOuterTransaction)
      throws Exception {
    DefaultTableRuntime runtime = createRuntimeAndControlPlane(1, true);
    OptimizingTask task = pollUntilTask(group, GROUP);
    long processId = task.getTaskId().getProcessId();
    assertTrue(ack(group, TOKEN, 1, task.getTaskId(), attemptId(task)));
    runtime
        .store()
        .begin()
        .updateTableConfig(
            config -> {
              config.put(TableProperties.SELF_OPTIMIZING_ALLOW_PARTIAL_COMMIT, "false");
              config.put(TableProperties.SELF_OPTIMIZING_EXECUTE_RETRY_NUMBER, "0");
            })
        .commit();

    Logger backend = (Logger) LogManager.getLogger(TableTransitions.class);
    Level previousLevel = backend.getLevel();
    List<String> events = new CopyOnWriteArrayList<>();
    AtomicBoolean observedOuterTransaction = new AtomicBoolean();
    AbstractAppender capture =
        new AbstractAppender("nested-completion-timing", null, null, false, Property.EMPTY_ARRAY) {
          @Override
          public void append(LogEvent event) {
            String message = event.getMessage().getFormattedMessage();
            if (message.contains("stage=persist_completion")
                && message.contains("processId=" + processId + " ")) {
              events.add(message);
              observedOuterTransaction.set(NestedSqlSession.hasActiveSession());
            }
          }
        };
    capture.start();
    backend.addAppender(capture);
    backend.setLevel(Level.INFO);
    try {
      Runnable complete =
          () ->
              group.completeTask(
                  TOKEN,
                  new OptimizingTaskResult(task.getTaskId(), 1)
                      .setErrorMessage("task exhausted retries"));
      if (rollbackOuterTransaction) {
        assertThrows(
            PersistenceException.class,
            () ->
                doAsTransaction(
                    complete,
                    () -> {
                      throw new IllegalStateException("outer transaction failed after callback");
                    }));
      } else {
        complete.run();
        await(
            () ->
                !events.isEmpty()
                    && runtime.getProcessId() == 0L
                    && runtime.getOptimizingStatus() == OptimizingStatus.IDLE);
      }
      assertFalse(observedOuterTransaction.get());
      if (rollbackOuterTransaction) {
        assertTrue(events.isEmpty());
        assertEquals(TaskRuntime.Status.ACKED, persistedTask(processId).getStatus());
        assertEquals(ProcessStatus.RUNNING, persistedProcess(processId).getStatus());
      } else {
        assertEquals(1, events.size());
        assertTrue(events.get(0).contains("outcome=FAILED"));
        assertTrue(events.get(0).contains("committing_end_to_end_ms=unavailable"));
        assertEquals(ProcessStatus.FAILED, persistedProcess(processId).getStatus());
        assertEquals(TaskRuntime.Status.FAILED, persistedTask(processId).getStatus());
      }
      assertEquals(0, commits.get());
    } finally {
      backend.removeAppender(capture);
      backend.setLevel(previousLevel);
      capture.stop();
    }
  }

  private void corruptPersistedInput(long processId) throws Exception {
    try (SqlSession session = SqlSessionFactoryProvider.getInstance().get().openSession(true);
        PreparedStatement statement =
            session
                .getConnection()
                .prepareStatement(
                    "UPDATE optimizing_process_state SET rewrite_input = ? WHERE process_id = ?")) {
      statement.setBytes(1, new byte[] {0x1f, (byte) 0x8b, 0x00});
      statement.setLong(2, processId);
      assertEquals(1, statement.executeUpdate());
    }
  }

  private DefaultTableRuntime createRuntimeAndControlPlane(
      int taskCount, boolean attachImmediately) {
    ServerTableIdentifier identifier =
        ServerTableIdentifier.of("canonical", "db", "table", TableFormat.ICEBERG);
    doAs(TableMetaMapper.class, mapper -> mapper.insertTable(identifier));
    Map<String, String> options = new HashMap<>();
    options.put(TableProperties.ENABLE_SELF_OPTIMIZING, "true");
    options.put(TableProperties.SELF_OPTIMIZING_GROUP, GROUP);
    options.put(TableProperties.SELF_OPTIMIZING_MIN_PLAN_INTERVAL, "0");
    TableRuntimeMeta meta = new TableRuntimeMeta();
    meta.setTableId(identifier.getId());
    meta.setGroupName(GROUP);
    meta.setStatusCode(OptimizingStatus.PENDING.getCode());
    meta.setTableConfig(options);
    doAs(TableRuntimeMapper.class, mapper -> mapper.insertRuntime(meta));

    stubTable = mock(AmoroTable.class);
    when(stubTable.id()).thenReturn(identifier.getIdentifier());
    when(stubTable.format()).thenReturn(TableFormat.ICEBERG);
    when(stubTable.properties()).thenReturn(options);
    TableSnapshot snapshot = mock(TableSnapshot.class);
    when(snapshot.id()).thenReturn("10");
    when(snapshot.commitTime()).thenReturn(1L);
    when(stubTable.currentSnapshot()).thenReturn(snapshot);
    when(stubTable.refreshOptimizingState(any()))
        .thenAnswer(
            invocation -> {
              TableRuntimeOptimizingState state = invocation.getArgument(0);
              state.setCurrentSnapshotId(10L);
              return true;
            });
    DefaultTableRuntimeFactory runtimeFactory = new DefaultTableRuntimeFactory();
    runtimeFactory.withTableLoader(ignored -> stubTable);
    TableRuntimeFactory.TableRuntimeCreator creator =
        runtimeFactory.accept(identifier, options).get();
    DefaultTableRuntimeStore store =
        new DefaultTableRuntimeStore(
            identifier, meta, creator.requiredStateKeys(), Collections.emptyList());
    DefaultTableRuntime runtime = spy((DefaultTableRuntime) creator.create(store));
    doAnswer(
            invocation -> {
              Answer<Object> write = completionWrite.get();
              return write == null ? invocation.callRealMethod() : write.answer(invocation);
            })
        .when(runtime)
        .persistManagedCompletion(
            any(), anyLong(), any(), anyLong(), anyLong(), anyLong(), anyBoolean(), anyLong());
    store.setTableRuntime(runtime);
    runtime.refresh(stubTable);

    AtomicLong currentPid = new AtomicLong();
    planner = mock(TableOptimizingPlanner.class);
    when(planner.getProcessId())
        .thenAnswer(
            ignored -> {
              long next = processIds.incrementAndGet();
              currentPid.set(next);
              return next;
            });
    when(planner.isNecessary()).thenReturn(true);
    when(planner.plan())
        .thenAnswer(
            ignored -> {
              List<RewriteStageTask> descriptors = new ArrayList<>();
              for (int task = 0; task < taskCount; task++) {
                descriptors.add(
                    new RewriteStageTask(
                        identifier.getId(),
                        "p=" + task,
                        new RewriteFilesInput(
                            new DataFile[0],
                            new DataFile[0],
                            new ContentFile<?>[0],
                            new ContentFile<?>[0],
                            null),
                        new HashMap<>()));
              }
              return new OptimizingPlanResult<>(
                  currentPid.get() > 0 ? currentPid.get() : processIds.incrementAndGet(),
                  OptimizingType.MINOR,
                  System.currentTimeMillis(),
                  10L,
                  -1L,
                  descriptors,
                  Collections.emptyMap(),
                  Collections.emptyMap());
            });
    factory = mock(ProcessFactory.class);
    when(factory.supportedFormats()).thenReturn(Collections.singleton(TableFormat.ICEBERG));
    when(factory.isOptimizingEligible(any())).thenReturn(true);
    when(factory.createPlanner(any(), any(), anyDouble(), anyLong(), any())).thenReturn(planner);
    when(factory.createPlanner(any(), any(), anyDouble(), anyLong())).thenReturn(planner);
    when(factory.createCommitter(any(), anyLong(), anyLong(), any(), any(), any()))
        .thenAnswer(
            invocation -> {
              Collection<?> successful = invocation.getArgument(3);
              List<String> partitions =
                  successful.stream()
                      .map(task -> ((RewriteStageTask) task).getPartition())
                      .collect(Collectors.toList());
              return (TableOptimizingCommitter)
                  () -> {
                    commits.incrementAndGet();
                    committedPartitions.addAll(partitions);
                  };
            });
    plugin = new LegacyProcessFactoryBridge(factory);
    controlPlane =
        new OptimizingControlPlaneRuntime(
            new Configurations(),
            new ProcessFactoryRouter(Collections.singletonList(factory)),
            ignored -> owned.get(),
            new TaskTimeoutReaper(60_000L, 60_000L));
    group =
        controlPlane.createGroup(
            GROUP, new OptimizingGroupCoordinator.Config(1, 1, 1, 1, false, null));
    if (attachImmediately) {
      controlPlane.attach(runtime, group);
      runtime.requestManagedEvaluation();
    }
    return runtime;
  }

  private void completeSuccessfully(OptimizingGroupCoordinator targetGroup, OptimizingTask task) {
    assertTrue(
        targetGroup.completeTask(
            TOKEN,
            new OptimizingTaskResult(task.getTaskId(), 1)
                .setTaskOutput(
                    SerializationUtil.simpleSerialize(new RewriteFilesOutput(null, null, null)))));
  }

  private static boolean ack(
      OptimizingGroupCoordinator targetGroup,
      String token,
      int threadId,
      OptimizingTaskId taskId,
      long attemptId) {
    ManagedOptimizingProcess process = targetGroup.process(taskId.getProcessId());
    return process != null && process.ack(taskId, token, threadId, attemptId);
  }

  private OptimizingTask pollUntilTask(OptimizingGroupCoordinator targetGroup, String groupName)
      throws InterruptedException {
    long deadline = System.currentTimeMillis() + TimeUnit.SECONDS.toMillis(30);
    while (System.currentTimeMillis() < deadline) {
      OptimizingTask task = pollOnce(targetGroup, groupName);
      if (task != null) {
        return task;
      }
      Thread.sleep(20);
    }
    throw new AssertionError("Timed out waiting for task");
  }

  private static OptimizingTask pollOnce(OptimizingGroupCoordinator targetGroup, String groupName) {
    try {
      return targetGroup.pollTask(Collections.singleton(CapabilityTag.CPU_GENERAL), TOKEN, 1, 0L);
    } catch (InterruptedException interrupted) {
      Thread.currentThread().interrupt();
      throw new RuntimeException(interrupted);
    }
  }

  private static long attemptId(OptimizingTask task) {
    return Long.parseLong(task.getProperties().getOrDefault(TaskProperties.TASK_ATTEMPT_ID, "1"));
  }

  private static void await(BooleanSupplier condition) throws InterruptedException {
    long deadline = System.currentTimeMillis() + TimeUnit.SECONDS.toMillis(30);
    while (System.currentTimeMillis() < deadline) {
      if (condition.getAsBoolean()) {
        return;
      }
      Thread.sleep(20);
    }
    assertTrue(condition.getAsBoolean(), "Condition did not converge within 30s");
  }

  private TableProcessMeta persistedProcess(long processId) {
    return getAs(TableProcessMapper.class, mapper -> mapper.getProcessMeta(processId));
  }

  private OptimizingTaskMeta persistedTask(long processId) {
    return getAs(
            OptimizingProcessMapper.class,
            mapper -> mapper.selectOptimizeTaskMetas(Collections.singletonList(processId)))
        .get(0);
  }

  private OptimizingTaskMeta persistedTask(long processId, int taskId) {
    return getAs(
        OptimizingProcessMapper.class,
        mapper ->
            mapper.selectOptimizeTaskMetas(Collections.singletonList(processId)).stream()
                .filter(meta -> meta.getTaskId() == taskId)
                .findFirst()
                .orElseThrow(() -> new AssertionError("Missing task " + taskId)));
  }

  private static OptimizingRecoveryCoordinator newRecoveryCoordinator(
      ManagedReadyProcessRing ring,
      PlanningMemoryBudget budget,
      CommitReceiptStore receipts,
      ManagedProcessFinalizer finalizer,
      AtomicLong clock,
      RecoveryTaskLoader loader)
      throws Exception {
    Class<?> loaderClass =
        Class.forName(
            "org.apache.amoro.server.controlplane.optimizing.OptimizingRecoveryCoordinator$TaskLoader");
    Object proxy =
        java.lang.reflect.Proxy.newProxyInstance(
            OptimizingRecoveryCoordinator.class.getClassLoader(),
            new Class<?>[] {loaderClass},
            (ignored, method, args) -> loader.load((Long) args[0], (Long) args[1]));
    Constructor<OptimizingRecoveryCoordinator> ctor =
        OptimizingRecoveryCoordinator.class.getDeclaredConstructor(
            ManagedReadyProcessRing.class,
            PlanningMemoryBudget.class,
            CommitReceiptStore.class,
            ManagedProcessFinalizer.class,
            java.util.function.LongSupplier.class,
            loaderClass);
    ctor.setAccessible(true);
    return ctor.newInstance(
        ring, budget, receipts, finalizer, (java.util.function.LongSupplier) clock::get, proxy);
  }

  @FunctionalInterface
  private interface RecoveryTaskLoader {
    List<TaskRuntime<?>> load(long tableId, long pid);
  }

  private static class Database extends DerbyPersistence {
    private void clear() {
      super.after();
    }
  }
}
