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

package org.apache.amoro.server.controlplane.optimizing;

import static org.apache.amoro.server.controlplane.optimizing.OptimizingDerbyFixture.EPOCH;
import static org.apache.amoro.server.controlplane.optimizing.OptimizingDerbyFixture.NOW;
import static org.apache.amoro.server.controlplane.optimizing.OptimizingDerbyFixture.THREAD;
import static org.apache.amoro.server.controlplane.optimizing.OptimizingDerbyFixture.TOKEN;
import static org.apache.amoro.server.controlplane.optimizing.OptimizingDerbyFixture.attempt;
import static org.apache.amoro.server.controlplane.optimizing.OptimizingDerbyFixture.success;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import org.apache.amoro.TableRuntime;
import org.apache.amoro.api.BlockableOperation;
import org.apache.amoro.api.OptimizingTask;
import org.apache.amoro.controlplane.spi.ActionConflictPolicy;
import org.apache.amoro.controlplane.spi.ActionDescriptor;
import org.apache.amoro.controlplane.spi.ActionPlanContext;
import org.apache.amoro.controlplane.spi.ActionUrgency;
import org.apache.amoro.controlplane.spi.CapabilityTag;
import org.apache.amoro.controlplane.spi.CommitPublicationProbe;
import org.apache.amoro.controlplane.spi.CommitReceipt;
import org.apache.amoro.controlplane.spi.FormatLifecyclePlugin;
import org.apache.amoro.controlplane.spi.TableActionClass;
import org.apache.amoro.controlplane.spi.TableActionEvaluation;
import org.apache.amoro.controlplane.spi.TableActionPlan;
import org.apache.amoro.controlplane.spi.TableVersionStamp;
import org.apache.amoro.optimizing.OptimizingType;
import org.apache.amoro.process.ProcessStatus;
import org.apache.amoro.server.controlplane.commit.FencedCommitCoordinator;
import org.apache.amoro.server.controlplane.commit.FencedCommitCoordinator.CommitOutcome;
import org.apache.amoro.server.controlplane.dispatch.ReadyProcessRing;
import org.apache.amoro.server.controlplane.dispatch.TaskTimeoutReaper;
import org.apache.amoro.server.controlplane.envelope.ControlPhase;
import org.apache.amoro.server.controlplane.persistence.ActionLaneStore;
import org.apache.amoro.server.controlplane.persistence.CommitReceiptStore;
import org.apache.amoro.server.controlplane.persistence.VersionPinStore;
import org.apache.amoro.server.controlplane.reconcile.TableLifecycleController;
import org.apache.amoro.server.controlplane.reconcile.TableTransitions;
import org.apache.amoro.server.controlplane.scheduler.AsyncExternalActionTracker;
import org.apache.amoro.server.controlplane.scheduler.BoundedAsyncStagePools;
import org.apache.amoro.server.controlplane.scheduler.SingleFlightMailBoxScheduler;
import org.apache.amoro.server.optimizing.OptimizingStatus;
import org.apache.amoro.server.optimizing.TaskRuntime.Status;
import org.apache.amoro.server.persistence.NestedSqlSession;
import org.apache.amoro.server.persistence.mapper.OptimizingProcessMapper;
import org.apache.amoro.server.persistence.mapper.TableBlockerMapper;
import org.apache.amoro.server.persistence.mapper.TableRuntimeMapper;
import org.apache.amoro.server.table.blocker.TableBlocker;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

class TestOptimizingUnificationChaosRegression {
  @Test
  void cancelOfInFlightAllSuccessCommitPreservesSuccessfulPublication() {
    OptimizingDerbyFixture fixture = new OptimizingDerbyFixture(1);
    ManagedOptimizingProcess process = fixture.activate(false, false);
    OptimizingTask task = process.poll(TOKEN, THREAD, NOW, 1);
    assertTrue(process.ackLegacy(task.getTaskId(), TOKEN, THREAD));
    assertTrue(process.complete(TOKEN, success(task), NOW + 1, 0));
    assertEquals(ControlPhase.COMMITTING, fixture.envelope.getPhase());
    CommitReceiptStore receipts = new CommitReceiptStore();
    FencedCommitCoordinator commits =
        new FencedCommitCoordinator(receipts, new VersionPinStore(), new ActionLaneStore());
    long id = fixture.id.getId();
    receipts.markInFlight(
        id, fixture.pid, EPOCH, CommitReceipt.defaultCommitToken(fixture.pid), NOW + 2, EPOCH);
    assertTrue(process.requestCancel());
    assertTrue(process.reconcileCancellation(NOW + 3, commits));
    assertEquals(ControlPhase.RECONCILING_COMMIT, fixture.envelope.getPhase());
    assertEquals(
        CommitOutcome.RECONCILED_PUBLISHED,
        commits.reconcileInFlightCommit(
            id,
            fixture.pid,
            EPOCH,
            fixture.derby.table(fixture.id),
            (table, receipt) -> CommitPublicationProbe.ProbeOutcome.PUBLISHED));
    assertEquals(ProcessStatus.SUCCESS, fixture.derby.process(fixture.pid).getStatus());
  }

  @Test
  void recoveryAndConcurrentTaskCompletionDoNotHoldTheEnvelopeAcrossJdbc() throws Exception {
    ExecutorService workers = Executors.newFixedThreadPool(2);
    try {
      for (int i = 0; i < 6; i++) {
        OptimizingDerbyFixture fixture = new OptimizingDerbyFixture(2);
        ManagedOptimizingProcess incumbent = fixture.activate(false, false);
        OptimizingTask task = incumbent.poll(TOKEN, THREAD, NOW, 2);
        assertTrue(incumbent.ackLegacy(task.getTaskId(), TOKEN, THREAD));
        fixture.derby.write(
            TableRuntimeMapper.class,
            mapper ->
                mapper.saveState(
                    fixture.id.getId(), OwnerReconciler.OWNER_KEY, Long.toString(fixture.pid)));
        CountDownLatch started = new CountDownLatch(1);
        CountDownLatch written = new CountDownLatch(1);
        CountDownLatch finish = new CountDownLatch(1);
        CommitReceiptStore receipts = new CommitReceiptStore();
        VersionPinStore pins = new VersionPinStore();
        ActionLaneStore lanes = new ActionLaneStore();
        FencedCommitCoordinator commits = new FencedCommitCoordinator(receipts, pins, lanes);
        ManagedReadyProcessRing ready = new ManagedReadyProcessRing();
        ready.configure(OptimizingDerbyFixture.GROUP, 2, null);
        OptimizingRecoveryCoordinator coordinator =
            new OptimizingRecoveryCoordinator(
                ready,
                new PlanningMemoryBudget(128),
                receipts,
                new ManagedProcessFinalizer(commits, receipts, pins, lanes),
                System::currentTimeMillis,
                (id, pid) -> {
                  started.countDown();
                  await(written);
                  return new ArrayList<>(fixture.tasks);
                });
        Future<OptimizingRecoveryCoordinator.Result> recovery =
            workers.submit(
                () ->
                    coordinator.recover(
                        fixture.envelope,
                        mock(FormatLifecyclePlugin.class),
                        new QuotaLedger(),
                        false,
                        CapabilityTag.CPU_GENERAL,
                        null,
                        bytes -> TaskCompletion.success("result", null),
                        row -> {
                          assertFalse(Thread.holdsLock(fixture.envelope));
                          return 8;
                        },
                        mock(SingleFlightMailBoxScheduler.class)));
        Future<?> completion =
            workers.submit(
                () -> {
                  await(started);
                  fixture.derby.transaction(
                      () -> {
                        assertTrue(incumbent.complete(TOKEN, success(task), NOW + 1, 0));
                        written.countDown();
                        await(finish);
                      });
                });
        try {
          await(written);
          finish.countDown();
          completion.get(5, TimeUnit.SECONDS);
          assertEquals(
              OptimizingRecoveryCoordinator.Route.RUNNING, recovery.get(5, TimeUnit.SECONDS).route);
          assertEquals(Arrays.asList(Status.SUCCESS, Status.PLANNED), fixture.statuses());
          assertNotNull(ready.get(fixture.pid));
        } finally {
          finish.countDown();
        }
      }
    } finally {
      workers.shutdownNow();
    }
  }

  @Test
  void blockerThatArrivesDuringPlanningDoesNotAdvanceTheWatermark() throws Exception {
    OptimizingDerbyFixture fixture = new OptimizingDerbyFixture(0);
    TableRuntime runtime = mock(TableRuntime.class);
    when(runtime.getTableIdentifier()).thenReturn(fixture.id);
    when(runtime.getFormat()).thenReturn(fixture.id.getFormat());
    FormatLifecyclePlugin plugin = mock(FormatLifecyclePlugin.class);
    ActionDescriptor action =
        ActionDescriptor.builder(TableActionClass.REWRITE_DATA, "MAJOR", ActionUrgency.REWRITE)
            .build();
    TableVersionStamp version = TableVersionStamp.singleDomain(41, 100);
    when(plugin.supportedActionClasses(fixture.id.getFormat()))
        .thenReturn(Collections.singleton(TableActionClass.REWRITE_DATA));
    when(plugin.conflictPolicy(fixture.id.getFormat()))
        .thenReturn(ActionConflictPolicy.defaultBaseline());
    when(plugin.evaluateAll(any()))
        .thenReturn(
            Collections.singletonList(TableActionEvaluation.necessary(action, version, version)));
    when(plugin.plan(any()))
        .thenAnswer(
            invocation -> {
              ActionPlanContext context = invocation.getArgument(0);
              TableBlocker blocker =
                  TableBlocker.buildTableBlocker(
                      fixture.id.getIdentifier().buildTableIdentifier(),
                      Collections.singletonList(BlockableOperation.OPTIMIZE),
                      Collections.emptyMap(),
                      System.currentTimeMillis(),
                      TimeUnit.MINUTES.toMillis(1),
                      -1);
              fixture.derby.write(TableBlockerMapper.class, mapper -> mapper.insert(blocker));
              return TableActionPlan.optimizerTasks(
                  action,
                  version,
                  context.getProcessId(),
                  true,
                  Collections.singletonList(
                      new OptimizingDerbyFixture.Descriptor(fixture.id.getId())),
                  null,
                  null,
                  0);
            });
    fixture.envelope.observeVersions(41, -1);
    long provisionalPid = 980_000_000L;
    LinkedBlockingQueue<ControlPhase> wakeups = new LinkedBlockingQueue<>();
    try (BoundedAsyncStagePools pools = new BoundedAsyncStagePools(1, 1, 1, 32, 1, 16)) {
      TableTransitions transitions =
          new TableTransitions(
              new VersionPinStore(),
              new ActionLaneStore(),
              new CommitReceiptStore(),
              new ReadyProcessRing(),
              new AsyncExternalActionTracker(
                  pools, 25, 1000, System::nanoTime, new long[] {5, 10, 15}),
              pools,
              name -> null,
              () -> provisionalPid,
              TimeUnit.SECONDS.toNanos(1));
      TableLifecycleController controller =
          new TableLifecycleController(
              fixture.envelope,
              runtime,
              plugin,
              () -> fixture.derby.table(fixture.id),
              () -> EPOCH,
              () -> false,
              envelope -> wakeups.add(envelope.getPhase()),
              transitions);
      assertTrue(controller.reconcile().isRight());
      assertTrue(controller.reconcile().isRight());
      assertEquals(ControlPhase.PLANNING, wakeups.poll(5, TimeUnit.SECONDS));
      assertTrue(controller.reconcile().isRight());
      assertTrue(controller.reconcile().isRight());
      assertEquals(ControlPhase.IDLE, wakeups.poll(5, TimeUnit.SECONDS));
      assertTrue(controller.reconcile().isRight());
      assertEquals(-1L, fixture.envelope.getLastReconciledVersionId());
      assertTrue(fixture.envelope.hasVersionChanged());
      assertNull(fixture.derby.process(provisionalPid));
    }
  }

  private static void await(CountDownLatch latch) {
    try {
      assertTrue(latch.await(5, TimeUnit.SECONDS));
    } catch (InterruptedException failure) {
      Thread.currentThread().interrupt();
      throw new AssertionError(failure);
    }
  }

  @Test
  void timeoutEvictionAndStaleResetHaveExactQuotaAndBoundedRetries() {
    OptimizingDerbyFixture fixture = new OptimizingDerbyFixture(1);
    ManagedOptimizingProcess process = fixture.activate(false, false);
    OptimizingTask first = process.poll(TOKEN, THREAD, NOW, 1);
    assertEquals(1, process.inFlightCount());
    TaskTimeoutReaper reaper = new TaskTimeoutReaper(100, 100);
    reaper.reap(process, NOW + 101, 2, ignored -> false);
    assertEquals(0, process.inFlightCount());
    OptimizingTask second = process.poll(TOKEN, THREAD, NOW + 200, 1);
    assertFalse(
        process.timeoutReset(first.getTaskId(), Status.SCHEDULED, attempt(first), NOW + 201, 2));
    assertEquals(1, process.inFlightCount());
    reaper.reap(process, NOW + 201, 2, ignored -> true);
    assertEquals(0, process.inFlightCount());
    OptimizingTask third = process.poll(TOKEN, THREAD, NOW + 300, 1);
    assertEquals(3, attempt(third));
    assertEquals(2, attempt(second));
    reaper.reap(process, NOW + 401, 2, ignored -> false);
    assertEquals(Collections.singletonList(Status.FAILED), fixture.statuses());
    assertEquals(ControlPhase.DRAINING, process.getPhase());
    assertEquals(0, process.inFlightCount());
    assertEquals(0, fixture.budget.getUsedBytes());
    assertNull(fixture.tasks.get(0).getTaskDescriptor().getInput());
  }

  @Test
  void outerRollbackAndStaleEpochPreserveRuntimeAndQuota() {
    OptimizingDerbyFixture fixture = new OptimizingDerbyFixture(1);
    ManagedOptimizingProcess process = fixture.activate(false, false);
    OptimizingTask task = process.poll(TOKEN, THREAD, NOW, 1);
    assertTrue(process.ack(task.getTaskId(), TOKEN, THREAD, attempt(task)));
    assertThrows(
        RuntimeException.class,
        () ->
            fixture.derby.transaction(
                () -> {
                  assertTrue(process.complete(TOKEN, success(task), NOW + 1, 0));
                  assertEquals(1, process.inFlightCount());
                  throw new IllegalStateException("transaction fault");
                }));
    assertEquals(Collections.singletonList(Status.ACKED), fixture.statuses());
    assertEquals(1, process.inFlightCount());
    assertEquals(8, fixture.budget.getUsedBytes());
    assertEquals(ControlPhase.EXECUTING, process.getPhase());
    fixture.derby.write(
        TableRuntimeMapper.class,
        mapper ->
            assertEquals(1, mapper.updateShardEpochIfMatch(fixture.id.getId(), EPOCH, EPOCH + 1)));
    assertThrows(
        RuntimeException.class,
        () -> fixture.derby.transaction(() -> process.complete(TOKEN, success(task), NOW + 2, 0)));
    assertEquals(Collections.singletonList(Status.ACKED), fixture.statuses());
    assertEquals(1, process.inFlightCount());
  }

  @Test
  void commitSqlRollbackPreservesManagedHandleAndRestartUsesPublicationProbe() {
    OptimizingDerbyFixture fixture = new OptimizingDerbyFixture(1);
    ManagedOptimizingProcess process = fixture.activate(false, false);
    OptimizingTask task = process.poll(TOKEN, THREAD, NOW, 1);
    assertTrue(process.ack(task.getTaskId(), TOKEN, THREAD, attempt(task)));
    assertTrue(process.complete(TOKEN, success(task), NOW + 1, 0));
    AtomicBoolean failOnce = new AtomicBoolean(true);
    VersionPinStore pins =
        new VersionPinStore() {
          @Override
          public void removePin(long tableId, long pid, Long epoch) {
            if (failOnce.getAndSet(false)) {
              throw new IllegalStateException("fault after process finalization SQL");
            }
            super.removePin(tableId, pid, epoch);
          }
        };
    CommitReceiptStore receipts = new CommitReceiptStore();
    FencedCommitCoordinator commits =
        new FencedCommitCoordinator(receipts, pins, new ActionLaneStore());
    long tableId = fixture.id.getId();
    AtomicBoolean published = new AtomicBoolean();
    assertThrows(
        IllegalStateException.class,
        () ->
            commits.commit(
                tableId,
                fixture.pid,
                EPOCH,
                CommitReceipt.defaultCommitToken(fixture.pid),
                fixture.derby.table(fixture.id),
                () -> false,
                () -> published.set(true),
                CommitPublicationProbe.unsupported()));
    assertTrue(published.get());
    assertEquals(ProcessStatus.RUNNING, fixture.derby.process(fixture.pid).getStatus());
    assertEquals(CommitReceipt.State.IN_FLIGHT, receipts.loadOrGetReceipt(tableId).getState());
    assertEquals(ControlPhase.COMMITTING, process.getPhase());
    assertEquals(0, process.inFlightCount());
    FencedCommitCoordinator restarted =
        new FencedCommitCoordinator(new CommitReceiptStore(), pins, new ActionLaneStore());
    assertEquals(
        CommitOutcome.RECONCILED_PUBLISHED,
        restarted.reconcileInFlightCommit(
            tableId,
            fixture.pid,
            EPOCH,
            fixture.derby.table(fixture.id),
            (table, receipt) -> CommitPublicationProbe.ProbeOutcome.PUBLISHED));
    assertEquals(ProcessStatus.SUCCESS, fixture.derby.process(fixture.pid).getStatus());
  }

  @Test
  void executionRetryIsAtomicAndExplicitZeroAttemptIsStale() {
    OptimizingDerbyFixture fixture = new OptimizingDerbyFixture(1);
    ManagedOptimizingProcess process = fixture.activate(false, false);
    OptimizingTask first = process.poll(TOKEN, THREAD, NOW, 1);
    assertTrue(process.ack(first.getTaskId(), TOKEN, THREAD, attempt(first)));
    assertTrue(
        process.complete(TOKEN, success(first).setErrorMessage("execution failed"), NOW + 1, 1));
    assertEquals(Collections.singletonList(Status.PLANNED), fixture.statuses());
    assertEquals(0, process.inFlightCount());
    assertEquals(8, fixture.budget.getUsedBytes());
    OptimizingTask retry = process.poll(TOKEN, THREAD, NOW + 2, 1);
    assertTrue(process.ack(retry.getTaskId(), TOKEN, THREAD, attempt(retry)));
    assertFalse(
        process.complete(
            TOKEN,
            success(retry).setSummary(Collections.singletonMap("task-attempt-id", "0")),
            NOW + 3,
            1));
    assertEquals(Collections.singletonList(Status.ACKED), fixture.statuses());
    assertTrue(process.complete(TOKEN, success(retry).setErrorMessage("retry failed"), NOW + 4, 1));
    assertEquals(Collections.singletonList(Status.FAILED), fixture.statuses());
    assertEquals(0, fixture.budget.getUsedBytes());
  }

  @Test
  void partialCancelPersistsIntentCancelsSiblingsAndPublishesClosed() {
    OptimizingDerbyFixture fixture = new OptimizingDerbyFixture(3);
    ManagedOptimizingProcess process = fixture.activate(true, false);
    OptimizingTask first = process.poll(TOKEN, THREAD, NOW, 3);
    assertTrue(process.ack(first.getTaskId(), TOKEN, THREAD, attempt(first)));
    assertTrue(process.complete(TOKEN, success(first), NOW + 1, 0));
    process.poll(TOKEN, THREAD, NOW + 2, 3);
    assertTrue(process.requestCancel());
    assertTrue(
        TableTransitions.persistedCancellation(
            fixture.derby.read(
                TableRuntimeMapper.class,
                mapper -> mapper.getState(fixture.id.getId(), TableTransitions.STATE_KEY))));
    assertTrue(process.reconcileCancellation(NOW + 3, null));
    assertEquals(
        Arrays.asList(Status.SUCCESS, Status.CANCELED, Status.CANCELED), fixture.statuses());
    assertEquals(0, fixture.budget.getUsedBytes());
    assertEquals(0, process.inFlightCount());
    assertEquals(ControlPhase.COMMITTING, process.getPhase());
    CommitReceiptStore receipts = new CommitReceiptStore();
    FencedCommitCoordinator commits =
        new FencedCommitCoordinator(receipts, new VersionPinStore(), new ActionLaneStore());
    assertEquals(
        CommitOutcome.COMMITTED,
        commits.commit(
            fixture.id.getId(),
            fixture.pid,
            EPOCH,
            CommitReceipt.defaultCommitToken(fixture.pid),
            fixture.derby.table(fixture.id),
            () -> false,
            () -> assertFalse(NestedSqlSession.hasActiveSession()),
            CommitPublicationProbe.unsupported()));
    assertEquals(ProcessStatus.CLOSED, fixture.derby.process(fixture.pid).getStatus());
    assertEquals(
        CommitReceipt.State.COMMITTED, receipts.loadOrGetReceipt(fixture.id.getId()).getState());
  }

  @Test
  void replanCancellationSealsPublicationInsteadOfCommittingSuccesses() {
    OptimizingDerbyFixture fixture = new OptimizingDerbyFixture(2);
    ManagedOptimizingProcess process = fixture.activate(true, true);
    assertTrue(process.requestCancel());
    assertTrue(process.reconcileCancellation(NOW + 3, null));
    assertEquals(ControlPhase.DRAINING, process.getPhase());
    assertEquals(
        2,
        fixture
            .derby
            .read(
                OptimizingProcessMapper.class,
                mapper ->
                    mapper
                        .selectOptimizeTaskMetasWithoutFailReasonByProcess(
                            fixture.id.getId(), fixture.pid)
                        .size())
            .intValue());
    CommitReceiptStore receipts = new CommitReceiptStore();
    FencedCommitCoordinator commits =
        new FencedCommitCoordinator(receipts, new VersionPinStore(), new ActionLaneStore());
    assertEquals(
        CommitOutcome.SEALED_ABORTED,
        commits.commit(
            fixture.id.getId(),
            fixture.pid,
            EPOCH,
            CommitReceipt.defaultCommitToken(fixture.pid),
            fixture.derby.table(fixture.id),
            () -> false,
            () -> {
              throw new AssertionError("unexpected publication");
            },
            CommitPublicationProbe.unsupported()));
    assertEquals(
        CommitReceipt.State.SEALED, receipts.loadOrGetReceipt(fixture.id.getId()).getState());
  }

  @Test
  void projectsEveryReachableLifecycleStatus() {
    assertEquals(
        OptimizingStatus.IDLE, OptimizingStatusProjector.project(ControlPhase.IDLE, null, 0));
    assertEquals(
        OptimizingStatus.PENDING, OptimizingStatusProjector.project(ControlPhase.IDLE, null, 1));
    assertEquals(
        OptimizingStatus.IDLE, OptimizingStatusProjector.project(ControlPhase.EVALUATING, null, 0));
    assertEquals(
        OptimizingStatus.PENDING,
        OptimizingStatusProjector.project(ControlPhase.EVALUATING, null, 1));
    assertEquals(
        OptimizingStatus.PLANNING,
        OptimizingStatusProjector.project(ControlPhase.PLANNING, null, 2));
    for (ControlPhase phase : Arrays.asList(ControlPhase.EXECUTING, ControlPhase.DRAINING)) {
      assertEquals(
          OptimizingStatus.MINOR_OPTIMIZING,
          OptimizingStatusProjector.project(phase, OptimizingType.MINOR, 0));
      assertEquals(
          OptimizingStatus.MAJOR_OPTIMIZING,
          OptimizingStatusProjector.project(phase, OptimizingType.MAJOR, 0));
      assertEquals(
          OptimizingStatus.FULL_OPTIMIZING,
          OptimizingStatusProjector.project(phase, OptimizingType.FULL, 0));
    }
    assertEquals(
        OptimizingStatus.IDLE, OptimizingStatusProjector.project(ControlPhase.DRAINING, null, 0));
    assertEquals(
        OptimizingStatus.COMMITTING,
        OptimizingStatusProjector.project(ControlPhase.COMMITTING, OptimizingType.MAJOR, 0));
    assertEquals(
        OptimizingStatus.COMMITTING,
        OptimizingStatusProjector.project(
            ControlPhase.RECONCILING_COMMIT, OptimizingType.MAJOR, 0));
  }
}
