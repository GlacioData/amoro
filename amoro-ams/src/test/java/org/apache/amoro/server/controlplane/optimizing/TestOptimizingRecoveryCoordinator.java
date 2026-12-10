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
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import org.apache.amoro.api.OptimizingTask;
import org.apache.amoro.api.OptimizingTaskResult;
import org.apache.amoro.controlplane.spi.CapabilityTag;
import org.apache.amoro.controlplane.spi.CommitPublicationProbe;
import org.apache.amoro.controlplane.spi.CommitReceipt;
import org.apache.amoro.controlplane.spi.FormatLifecyclePlugin;
import org.apache.amoro.controlplane.spi.TableActionClass;
import org.apache.amoro.exception.PersistenceException;
import org.apache.amoro.optimizing.OptimizingType;
import org.apache.amoro.optimizing.TableOptimizingCommitter;
import org.apache.amoro.process.ProcessStatus;
import org.apache.amoro.server.controlplane.commit.FencedCommitCoordinator;
import org.apache.amoro.server.controlplane.commit.FencedCommitCoordinator.CommitOutcome;
import org.apache.amoro.server.controlplane.dispatch.TaskTimeoutReaper;
import org.apache.amoro.server.controlplane.envelope.ControlPhase;
import org.apache.amoro.server.controlplane.optimizing.OptimizingRecoveryCoordinator.Route;
import org.apache.amoro.server.controlplane.persistence.ActionLaneStore;
import org.apache.amoro.server.controlplane.persistence.CommitReceiptStore;
import org.apache.amoro.server.controlplane.persistence.VersionPinStore;
import org.apache.amoro.server.controlplane.reconcile.TableTransitions;
import org.apache.amoro.server.controlplane.scheduler.SingleFlightMailBoxScheduler;
import org.apache.amoro.server.optimizing.OptimizingStatus;
import org.apache.amoro.server.optimizing.TaskRuntime;
import org.apache.amoro.server.optimizing.TaskRuntime.Status;
import org.apache.amoro.server.persistence.NestedSqlSession;
import org.apache.amoro.server.persistence.OptimizingPayloadException;
import org.apache.amoro.server.persistence.TableRuntimeMeta;
import org.apache.amoro.server.persistence.mapper.OptimizingProcessMapper;
import org.apache.amoro.server.persistence.mapper.TableRuntimeMapper;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.sql.SQLTransientException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

class TestOptimizingRecoveryCoordinator {
  private final CommitReceiptStore receipts = new CommitReceiptStore();
  private final VersionPinStore pins = new VersionPinStore();
  private final ActionLaneStore lanes = new ActionLaneStore();
  private final FencedCommitCoordinator commits =
      new FencedCommitCoordinator(receipts, pins, lanes);
  private final ManagedProcessFinalizer finalizer =
      new ManagedProcessFinalizer(commits, receipts, pins, lanes);
  private final ManagedReadyProcessRing ring = new ManagedReadyProcessRing();
  private final AtomicLong clock = new AtomicLong(System.currentTimeMillis());
  private final SingleFlightMailBoxScheduler scheduler = mock(SingleFlightMailBoxScheduler.class);
  private final FormatLifecyclePlugin plugin = mock(FormatLifecyclePlugin.class);

  @BeforeEach
  void configureDispatch() {
    ring.configure(OptimizingDerbyFixture.GROUP, 10, null);
  }

  @Test
  void recoversExecutingWithZeroOnlineCoresUntilAnOptimizerReconnects() throws Exception {
    OptimizingDerbyFixture fixture = new OptimizingDerbyFixture(1);
    seedLegacyOwner(fixture, OptimizingStatus.MAJOR_OPTIMIZING);
    OptimizingRecoveryCoordinator recovery = loaderFor(fixture);
    OptimizingGroupCoordinator group = group(fixture, recovery);
    AtomicLong cores = new AtomicLong();
    group.configure(new OptimizingGroupCoordinator.Config(1, 1, 1, 1, false, null, cores::get));
    try {
      assertEquals(Route.RUNNING, recover(fixture, recovery).route);
      assertEquals(0, group.onlineCores());
      assertEquals(1, group.pendingTaskCount());
      assertEquals(ProcessStatus.RUNNING, fixture.derby.process(fixture.pid).getStatus());
      assertEquals(Collections.singletonList(Status.PLANNED), fixture.statuses());

      cores.set(1);
      group.coresChanged();
      OptimizingTask task = group.pollTask(null, TOKEN, THREAD, 0);
      assertNotNull(task);
      assertEquals(fixture.pid, task.getTaskId().getProcessId());
    } finally {
      group.close();
    }
  }

  @Test
  void recoveredCommitFinishesWithZeroOnlineCores() {
    OptimizingDerbyFixture fixture = new OptimizingDerbyFixture(1);
    seedLegacyOwner(fixture, OptimizingStatus.COMMITTING);
    persistStatus(fixture, 0, Status.SUCCESS);
    receipts.bindEmpty(
        fixture.id.getId(),
        CommitReceipt.empty(
            fixture.pid, EPOCH - 1, CommitReceipt.defaultCommitToken(fixture.pid), NOW),
        EPOCH);
    OptimizingRecoveryCoordinator recovery = loaderFor(fixture);
    OptimizingGroupCoordinator group = group(fixture, recovery);
    group.configure(new OptimizingGroupCoordinator.Config(1, 1, 1, 1, false, null, () -> 0));
    try {
      assertEquals(0, group.onlineCores());
      assertEquals(Route.COMMIT, recover(fixture, recovery).route);
      AtomicInteger publications = new AtomicInteger();
      assertEquals(
          CommitOutcome.COMMITTED,
          group.reconcile(
              fixture.pid,
              fixture.derby.table(fixture.id),
              publications::incrementAndGet,
              (table, receipt) -> CommitPublicationProbe.ProbeOutcome.INDETERMINATE,
              false));
      assertEquals(1, publications.get());
      assertEquals(ProcessStatus.SUCCESS, fixture.derby.process(fixture.pid).getStatus());
      assertFalse(receipts.loadOrGetReceipt(fixture.id.getId()).isBound());
    } finally {
      group.close();
    }
  }

  @Test
  void backfillsLegacyAttemptBeforeLiveAckAndComplete() {
    OptimizingDerbyFixture fixture = new OptimizingDerbyFixture(1);
    seedLegacyOwner(fixture, OptimizingStatus.MAJOR_OPTIMIZING);
    TaskRuntime<?> task = fixture.tasks.get(0);
    Map<String, String> properties = Collections.singletonMap("task-attempt-id", "5");
    task.projectScheduled(TOKEN, THREAD, NOW, properties);
    fixture.derby.write(
        OptimizingProcessMapper.class,
        mapper ->
            assertEquals(
                1, mapper.scheduleTaskIfPlanned(fixture.pid, 1, TOKEN, THREAD, NOW, properties)));
    assertEquals(
        Route.RUNNING, recover(fixture, (id, pid) -> new ArrayList<>(fixture.tasks)).route);
    assertEquals(
        5L,
        fixture
            .derby
            .read(
                OptimizingProcessMapper.class, mapper -> mapper.selectTaskAttemptId(fixture.pid, 1))
            .longValue());
    ManagedOptimizingProcess adopted = ring.get(fixture.pid);
    assertEquals(1, adopted.inFlightCount());
    assertFalse(adopted.ack(task.getTaskId(), TOKEN, THREAD, 4));
    assertTrue(adopted.ackLegacy(task.getTaskId(), TOKEN, THREAD));
    assertFalse(
        adopted.complete(
            TOKEN,
            new OptimizingTaskResult(task.getTaskId(), THREAD)
                .setSummary(Collections.singletonMap("task-attempt-id", "4"))
                .setTaskOutput(new byte[] {1}),
            NOW + 1,
            1));
    assertTrue(
        adopted.complete(
            TOKEN,
            new OptimizingTaskResult(task.getTaskId(), THREAD)
                .setSummary(properties)
                .setTaskOutput(new byte[] {1}),
            NOW + 2,
            1));
    assertEquals(Collections.singletonList(Status.SUCCESS), fixture.statuses());
    assertEquals(0, adopted.inFlightCount());
  }

  @Test
  void takesOverUnstartedReceiptWithOriginalToken() {
    OptimizingDerbyFixture fixture = new OptimizingDerbyFixture(1);
    seedLegacyOwner(fixture, OptimizingStatus.COMMITTING);
    persistStatus(fixture, 0, Status.SUCCESS);
    String token = "native-commit-identity";
    receipts.bindEmpty(
        fixture.id.getId(), CommitReceipt.empty(fixture.pid, EPOCH - 1, token, NOW), EPOCH);
    assertEquals(Route.COMMIT, recover(fixture, (id, pid) -> new ArrayList<>(fixture.tasks)).route);
    CommitReceipt adopted = receipts.loadOrGetReceipt(fixture.id.getId());
    assertEquals(EPOCH, adopted.getShardEpoch());
    assertEquals(token, adopted.getCommitToken());
    assertEquals(CommitReceipt.State.EMPTY, adopted.getState());
  }

  @Test
  void crossShardEmptyDefaultTokenTakeoverAdoptsWhileSameEpochIcebergReloadDrains() {
    OptimizingDerbyFixture takeover = new OptimizingDerbyFixture(1);
    seedLegacyOwner(takeover, OptimizingStatus.COMMITTING);
    persistStatus(takeover, 0, Status.SUCCESS);
    String defaultToken = CommitReceipt.defaultCommitToken(takeover.pid);
    receipts.bindEmpty(
        takeover.id.getId(),
        CommitReceipt.empty(takeover.pid, EPOCH - 1, defaultToken, NOW),
        EPOCH);
    assertEquals(Route.COMMIT, recover(takeover, loaderFor(takeover)).route);
    CommitReceipt adopted = receipts.loadOrGetReceipt(takeover.id.getId());
    assertEquals(EPOCH, adopted.getShardEpoch());
    assertEquals(defaultToken, adopted.getCommitToken());
    assertEquals(CommitReceipt.State.EMPTY, adopted.getState());

    OptimizingDerbyFixture sameEpoch = new OptimizingDerbyFixture(1);
    seedLegacyOwner(sameEpoch, OptimizingStatus.COMMITTING);
    persistStatus(sameEpoch, 0, Status.SUCCESS);
    receipts.bindEmpty(
        sameEpoch.id.getId(),
        CommitReceipt.empty(
            sameEpoch.pid, EPOCH, CommitReceipt.defaultCommitToken(sameEpoch.pid), NOW),
        EPOCH);
    assertEquals(Route.CLOSED, recover(sameEpoch, loaderFor(sameEpoch)).route);
    assertFalse(receipts.loadOrGetReceipt(sameEpoch.id.getId()).isBound());
  }

  @Test
  void recoveredExecutingWithAllSuccessfulTasksEntersCommitting() {
    OptimizingDerbyFixture fixture = new OptimizingDerbyFixture(2);
    seedLegacyOwner(fixture, OptimizingStatus.MAJOR_OPTIMIZING);
    persistStatus(fixture, 0, Status.SUCCESS);
    persistStatus(fixture, 1, Status.SUCCESS);
    assertEquals(Route.COMMIT, recover(fixture, (id, pid) -> new ArrayList<>(fixture.tasks)).route);
    assertEquals(ControlPhase.COMMITTING, fixture.envelope.getPhase());
    assertFalse(ring.get(fixture.pid).hasReadyTasks());
    assertEquals(ProcessStatus.SUCCESS, persistedOutcome(fixture));
  }

  @Test
  void recoveredFailureOnlyPermitsCommitWithSuccessfulResultsAndPartialPolicy() {
    OptimizingDerbyFixture partial = new OptimizingDerbyFixture(3);
    seedLegacyOwner(partial, OptimizingStatus.MAJOR_OPTIMIZING);
    persistStatus(partial, 0, Status.SUCCESS);
    persistStatus(partial, 1, Status.FAILED);
    assertEquals(Route.COMMIT, recover(partial, loaderFor(partial), true).route);
    assertEquals(Arrays.asList(Status.SUCCESS, Status.FAILED, Status.CANCELED), partial.statuses());
    assertEquals(ProcessStatus.FAILED, persistedOutcome(partial));
    assertFalse(ring.get(partial.pid).hasReadyTasks());

    for (boolean allowPartial : new boolean[] {false, true}) {
      OptimizingDerbyFixture drain = new OptimizingDerbyFixture(allowPartial ? 2 : 3);
      seedLegacyOwner(drain, OptimizingStatus.MAJOR_OPTIMIZING);
      persistStatus(drain, 0, Status.FAILED);
      if (!allowPartial) {
        persistStatus(drain, 2, Status.SUCCESS);
      }
      assertEquals(Route.CLOSED, recover(drain, loaderFor(drain), allowPartial).route);
      assertEquals(ProcessStatus.FAILED, drain.derby.process(drain.pid).getStatus());
      assertEquals(Status.CANCELED, drain.statuses().get(1));
      assertNull(ring.get(drain.pid));
    }
  }

  @Test
  void recoveredPersistedCancellationClosesOrQueuesPartialCommit() {
    for (boolean allowPartial : new boolean[] {false, true}) {
      OptimizingDerbyFixture fixture = new OptimizingDerbyFixture(2);
      ManagedOptimizingProcess process = fixture.activate(allowPartial, false);
      persistStatus(fixture, 0, Status.SUCCESS);
      assertTrue(process.requestCancel());
      process.detach();
      assertEquals(
          allowPartial ? Route.COMMIT : Route.CLOSED,
          recover(fixture, loaderFor(fixture), allowPartial).route);
      assertEquals(Arrays.asList(Status.SUCCESS, Status.CANCELED), fixture.statuses());
      assertEquals(
          ProcessStatus.CLOSED,
          allowPartial
              ? persistedOutcome(fixture)
              : fixture.derby.process(fixture.pid).getStatus());
    }
  }

  @Test
  void failedDrainingCheckpointRetainsFailedStatusOnRecovery() {
    OptimizingDerbyFixture fixture = new OptimizingDerbyFixture(1);
    ManagedOptimizingProcess process = fixture.activate(false, false);
    org.apache.amoro.api.OptimizingTask task = process.poll(TOKEN, THREAD, NOW, 1);
    assertTrue(process.ackLegacy(task.getTaskId(), TOKEN, THREAD));
    assertTrue(
        process.complete(
            TOKEN, OptimizingDerbyFixture.success(task).setErrorMessage("failed"), NOW + 1, 0));
    assertEquals(ControlPhase.DRAINING, fixture.envelope.getPhase());
    assertEquals(ProcessStatus.FAILED, persistedOutcome(fixture));
    assertEquals(
        Route.CLOSED,
        recover(
                fixture,
                (id, pid) -> {
                  throw new AssertionError("draining must not load tasks");
                })
            .route);
    assertEquals(ProcessStatus.FAILED, fixture.derby.process(fixture.pid).getStatus());
  }

  @Test
  void legacyCommittingUsesRecoveryReplayWithoutRerunningTasks() {
    OptimizingDerbyFixture fixture = new OptimizingDerbyFixture(1);
    seedLegacyOwner(fixture, OptimizingStatus.COMMITTING);
    fixture.tasks.get(0).setStatus(Status.SUCCESS);
    fixture.derby.write(
        OptimizingProcessMapper.class, mapper -> mapper.updateTaskRuntime(fixture.tasks.get(0)));
    when(plugin.supportsRecoveryCommitReplay()).thenReturn(true);
    OptimizingRecoveryCoordinator recovery =
        new OptimizingRecoveryCoordinator(
            ring,
            fixture.budget,
            receipts,
            finalizer,
            clock::get,
            (id, pid) -> new ArrayList<>(fixture.tasks));
    OptimizingGroupCoordinator group = group(fixture, recovery);
    assertEquals(Route.RECOVERY_REPLAY, recover(fixture, recovery).route);
    assertEquals(
        CommitReceipt.State.EMPTY, receipts.loadOrGetReceipt(fixture.id.getId()).getState());
    assertFalse(ring.get(fixture.pid).hasReadyTasks());
    AtomicInteger publications = new AtomicInteger();
    assertEquals(
        CommitOutcome.COMMITTED,
        group.reconcile(
            fixture.pid,
            fixture.derby.table(fixture.id),
            new TableOptimizingCommitter() {
              @Override
              public void commit() {
                throw new AssertionError("normal mode used for legacy recovery");
              }

              @Override
              public void commit(CommitMode mode) {
                assertEquals(CommitMode.RECOVERY_REPLAY, mode);
                publications.incrementAndGet();
              }
            },
            CommitPublicationProbe.unsupported(),
            false));
    assertEquals(1, publications.get());
    assertEquals(ProcessStatus.SUCCESS, fixture.derby.process(fixture.pid).getStatus());
  }

  @Test
  void recoveryReplaySurvivesARestartBeforePublicationStarts() {
    OptimizingDerbyFixture fixture = new OptimizingDerbyFixture(1);
    seedLegacyOwner(fixture, OptimizingStatus.COMMITTING);
    persistStatus(fixture, 0, Status.SUCCESS);
    when(plugin.supportsRecoveryCommitReplay()).thenReturn(true);
    when(plugin.supportsReplanOnRecovery(OptimizingType.MAJOR)).thenReturn(true);
    assertEquals(Route.RECOVERY_REPLAY, recover(fixture, loaderFor(fixture)).route);
    ManagedReadyProcessRing restartedRing = new ManagedReadyProcessRing();
    restartedRing.configure(OptimizingDerbyFixture.GROUP, 10, null);
    OptimizingRecoveryCoordinator restarted =
        new OptimizingRecoveryCoordinator(
            restartedRing,
            new PlanningMemoryBudget(128),
            receipts,
            finalizer,
            clock::get,
            (id, pid) -> new ArrayList<>(fixture.tasks));
    assertEquals(Route.RECOVERY_REPLAY, recover(fixture, restarted).route);
    assertEquals(ProcessStatus.RUNNING, fixture.derby.process(fixture.pid).getStatus());
  }

  @Test
  void probesAnInFlightReceiptWithoutHydratingTheProcess() {
    OptimizingDerbyFixture fixture = new OptimizingDerbyFixture(0);
    seedLegacyOwner(fixture, OptimizingStatus.COMMITTING);
    long tableId = fixture.id.getId();
    String token = CommitReceipt.defaultCommitToken(fixture.pid);
    receipts.markInFlight(tableId, fixture.pid, EPOCH, token, NOW, EPOCH);
    OptimizingRecoveryCoordinator recovery =
        new OptimizingRecoveryCoordinator(
            ring,
            fixture.budget,
            receipts,
            finalizer,
            clock::get,
            (id, pid) -> {
              throw new AssertionError("probe should not load tasks");
            });
    OptimizingRecoveryCoordinator.Result pending = recover(fixture, recovery);
    assertEquals(Route.PROBE, pending.route);
    assertEquals(fixture.pid, pending.processId);
    assertNull(ring.get(fixture.pid));
    OptimizingGroupCoordinator group = group(fixture, recovery);
    assertEquals(
        CommitOutcome.RECONCILED_PUBLISHED,
        group.reconcilePublication(
            fixture.envelope,
            pending.processId,
            pending.shardEpoch,
            fixture.derby.table(fixture.id),
            (table, receipt) -> {
              assertFalse(NestedSqlSession.hasActiveSession());
              assertEquals(token, receipt.getCommitToken());
              return CommitPublicationProbe.ProbeOutcome.PUBLISHED;
            }));
    assertEquals(ProcessStatus.SUCCESS, fixture.derby.process(fixture.pid).getStatus());
    assertEquals(0, owner(fixture));
    assertFalse(receipts.loadOrGetReceipt(tableId).isBound());
  }

  @ParameterizedTest
  @EnumSource(
      value = CommitOutcome.class,
      names = {"CONCURRENT_PUBLISH_RETRY", "RETRY_NORMAL_COMMIT"})
  void retryOutcomesKeepTheEmptyReceiptAndActiveProcess(CommitOutcome outcome) {
    OptimizingDerbyFixture fixture = new OptimizingDerbyFixture(0);
    seedLegacyOwner(fixture, OptimizingStatus.COMMITTING);
    CommitReceipt receipt =
        CommitReceipt.empty(fixture.pid, EPOCH, CommitReceipt.defaultCommitToken(fixture.pid), NOW);
    receipts.bindEmpty(fixture.id.getId(), receipt, EPOCH);
    AtomicBoolean settled = new AtomicBoolean();
    assertEquals(
        outcome,
        finalizer.settleOutcome(
            fixture.envelope,
            fixture.pid,
            EPOCH,
            outcome,
            ProcessStatus.FAILED,
            () -> settled.set(true)));
    receipts.evictCache(fixture.id.getId());
    assertEquals(receipt, receipts.loadOrGetReceipt(fixture.id.getId()));
    assertEquals(ProcessStatus.RUNNING, fixture.derby.process(fixture.pid).getStatus());
    assertEquals(fixture.pid, owner(fixture));
    assertFalse(settled.get());
  }

  @Test
  void unpublishedCanceledProcessClosesWithoutAnInMemoryRegistration() {
    OptimizingDerbyFixture fixture = new OptimizingDerbyFixture(1);
    ManagedOptimizingProcess process = fixture.activate(false, false);
    OptimizingTask task = process.poll(TOKEN, THREAD, NOW, 1);
    assertTrue(process.ackLegacy(task.getTaskId(), TOKEN, THREAD));
    assertTrue(process.complete(TOKEN, OptimizingDerbyFixture.success(task), NOW + 1, 0));
    String token = CommitReceipt.defaultCommitToken(fixture.pid);
    receipts.markInFlight(fixture.id.getId(), fixture.pid, EPOCH, token, NOW + 2, EPOCH);
    assertTrue(process.requestCancel());
    process.detach();

    OptimizingRecoveryCoordinator recovery = loaderFor(fixture);
    assertEquals(Route.PROBE, recover(fixture, recovery).route);
    assertNull(ring.get(fixture.pid));
    assertEquals(
        CommitOutcome.RECONCILED_NOT_PUBLISHED,
        group(fixture, recovery)
            .reconcilePublication(
                fixture.envelope,
                fixture.pid,
                EPOCH,
                fixture.derby.table(fixture.id),
                (table, receipt) -> CommitPublicationProbe.ProbeOutcome.NOT_PUBLISHED));
    assertEquals(ProcessStatus.CLOSED, fixture.derby.process(fixture.pid).getStatus());
  }

  @Test
  void groupDetachAfterEpochBumpEvictsTheProcessAndOldReplayGate() {
    OptimizingDerbyFixture fixture = new OptimizingDerbyFixture(1);
    seedLegacyOwner(fixture, OptimizingStatus.COMMITTING);
    persistStatus(fixture, 0, Status.SUCCESS);
    when(plugin.supportsRecoveryCommitReplay()).thenReturn(true);
    OptimizingRecoveryCoordinator recovery = loaderFor(fixture);
    OptimizingGroupCoordinator group = group(fixture, recovery);
    assertEquals(
        Route.RECOVERY_REPLAY,
        group.recover(
                fixture.envelope,
                plugin,
                false,
                CapabilityTag.CPU_GENERAL,
                null,
                bytes -> TaskCompletion.success("result", null),
                ignored -> 8,
                scheduler)
            .route);
    assertTrue(recovery.isReplay(fixture.id.getId(), fixture.pid, EPOCH));
    assertEquals(1, group.tableCount(OptimizingStatus.COMMITTING));
    fixture.envelope.setShardEpoch(EPOCH + 1);
    group.detach(fixture.envelope);
    assertEquals(0, group.tableCount(OptimizingStatus.COMMITTING));
    assertNull(ring.get(fixture.pid));
    assertFalse(recovery.isReplay(fixture.id.getId(), fixture.pid, EPOCH));
  }

  @Test
  void groupAdmissionPublishesMetricsBeforeTheFirstTaskPoll() {
    OptimizingDerbyFixture fixture = new OptimizingDerbyFixture(1);
    OptimizingGroupCoordinator group = group(fixture, loaderFor(fixture));
    assertTrue(group.admit(fixture.managed(false, false), null, () -> {}));
    assertEquals(1, group.tableCount(OptimizingStatus.MAJOR_OPTIMIZING));
  }

  @Test
  void replanTakeoverPersistsDrainBeforeAttemptingPayloadFreeSettlement() {
    OptimizingDerbyFixture fixture = new OptimizingDerbyFixture(1);
    seedLegacyOwner(fixture, OptimizingStatus.MAJOR_OPTIMIZING);
    when(plugin.supportsReplanOnRecovery(OptimizingType.MAJOR)).thenReturn(true);
    AtomicBoolean failOnce = new AtomicBoolean(true);
    VersionPinStore failingPins =
        new VersionPinStore() {
          @Override
          public void removePin(long tableId, long pid, Long epoch) {
            assertEquals(ControlPhase.DRAINING, fixture.envelope.getPhase());
            if (failOnce.getAndSet(false)) {
              throw new IllegalStateException("fault after sealing the recovered process");
            }
            super.removePin(tableId, pid, epoch);
          }
        };
    OptimizingRecoveryCoordinator recovery =
        new OptimizingRecoveryCoordinator(
            ring,
            fixture.budget,
            receipts,
            new ManagedProcessFinalizer(commits, receipts, failingPins, lanes),
            clock::get,
            (id, pid) -> {
              throw new AssertionError("replan should not load payloads");
            });
    OptimizingRecoveryCoordinator.Result retry = recover(fixture, recovery);
    assertEquals(Route.RETRY, retry.route);
    assertEquals(
        ControlPhase.DRAINING,
        TableTransitions.persistedPhase(
            fixture.derby.read(
                TableRuntimeMapper.class,
                mapper -> mapper.getState(fixture.id.getId(), TableTransitions.STATE_KEY))));
    assertEquals(ProcessStatus.RUNNING, fixture.derby.process(fixture.pid).getStatus());
    assertFalse(receipts.loadOrGetReceipt(fixture.id.getId()).isBound());
    clock.addAndGet(retry.retryAfterMs);
    assertEquals(Route.CLOSED, recover(fixture, recovery).route);
    assertEquals(ProcessStatus.CLOSED, fixture.derby.process(fixture.pid).getStatus());
    assertEquals(Collections.singletonList(Status.CANCELED), fixture.statuses());
    assertEquals(ControlPhase.IDLE, fixture.envelope.getPhase());
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void corruptedPayloadClosesWithNoFurtherPayloadReads(boolean badDescriptor) {
    OptimizingDerbyFixture fixture = new OptimizingDerbyFixture(2);
    seedLegacyOwner(fixture, OptimizingStatus.MAJOR_OPTIMIZING);
    AtomicInteger reads = new AtomicInteger();
    assertEquals(
        Route.CLOSED,
        recover(
                fixture,
                (id, pid) -> {
                  reads.incrementAndGet();
                  RuntimeException cause =
                      badDescriptor
                          ? new ClassCastException("descriptor type mismatch")
                          : new OptimizingPayloadException(
                              OptimizingPayloadException.FailureReason.CORRUPT_GZIP,
                              "broken payload");
                  throw new PersistenceException("load failed", cause);
                })
            .route);
    assertEquals(1, reads.get());
    assertEquals(ProcessStatus.CLOSED, fixture.derby.process(fixture.pid).getStatus());
    assertEquals(
        0,
        fixture
            .derby
            .read(
                OptimizingProcessMapper.class,
                mapper -> mapper.countUnfinishedTasks(fixture.id.getId(), fixture.pid))
            .intValue());
    assertEquals(0L, owner(fixture));
    assertNull(ring.get(fixture.pid));
  }

  @Test
  void onlyStaleOwnerWithoutUnfinishedTasksCanBeRecycled() {
    OptimizingDerbyFixture empty = new OptimizingDerbyFixture(0);
    OptimizingDerbyFixture busy = new OptimizingDerbyFixture(1);
    seedLegacyOwner(empty, OptimizingStatus.MAJOR_OPTIMIZING);
    seedLegacyOwner(busy, OptimizingStatus.MAJOR_OPTIMIZING);
    OwnerReconciler reconciler = new OwnerReconciler(receipts, clock::get);
    assertFalse(reconciler.normalize(empty.id.getId(), EPOCH));
    clock.addAndGet(TimeUnit.MINUTES.toMillis(15) + 1000);
    assertFalse(reconciler.normalize(busy.id.getId(), EPOCH));
    assertTrue(reconciler.normalize(empty.id.getId(), EPOCH));
    assertEquals(ProcessStatus.FAILED, empty.derby.process(empty.pid).getStatus());
    assertEquals(0, owner(empty));
    assertEquals(busy.pid, owner(busy));
  }

  @ParameterizedTest
  @ValueSource(strings = {"jdbc", "state", "unclassified"})
  void transientFailureBackoffDoublesAndCapsWithoutRepeatedReads(String reason) {
    OptimizingDerbyFixture fixture = new OptimizingDerbyFixture(1);
    seedLegacyOwner(fixture, OptimizingStatus.MAJOR_OPTIMIZING);
    AtomicInteger attempts = new AtomicInteger();
    OptimizingRecoveryCoordinator recovery =
        new OptimizingRecoveryCoordinator(
            ring,
            fixture.budget,
            receipts,
            finalizer,
            clock::get,
            (tid, pid) -> {
              attempts.incrementAndGet();
              if ("jdbc".equals(reason)) {
                throw new PersistenceException(
                    "temporary", new SQLTransientException("lock timeout"));
              }
              if ("state".equals(reason)) {
                throw new IllegalStateException("transient failure");
              }
              throw new IllegalArgumentException("unknown");
            });
    long[] delaySeconds = {30, 60, 120, 240, 300, 300};
    for (int index = 0; index < delaySeconds.length; index++) {
      OptimizingRecoveryCoordinator.Result retry = recover(fixture, recovery);
      assertEquals(Route.RETRY, retry.route);
      assertEquals(delaySeconds[index] * 1000, retry.retryAfterMs);
      assertEquals(retry.retryAfterMs, recover(fixture, recovery).retryAfterMs);
      assertEquals(index + 1, attempts.get());
      clock.addAndGet(retry.retryAfterMs);
    }
  }

  @Test
  void duplicateRecoveryDoesNotReleaseTheRunningAttemptOrBlockAnotherTable() throws Exception {
    OptimizingDerbyFixture blocked = new OptimizingDerbyFixture(1);
    OptimizingDerbyFixture independent = new OptimizingDerbyFixture(1);
    seedLegacyOwner(blocked, OptimizingStatus.MAJOR_OPTIMIZING);
    seedLegacyOwner(independent, OptimizingStatus.MAJOR_OPTIMIZING);
    CountDownLatch entered = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    AtomicInteger blockedReads = new AtomicInteger();
    OptimizingRecoveryCoordinator recovery =
        new OptimizingRecoveryCoordinator(
            ring,
            blocked.budget,
            receipts,
            finalizer,
            clock::get,
            (tid, pid) -> {
              if (pid == blocked.pid) {
                blockedReads.incrementAndGet();
                entered.countDown();
                try {
                  assertTrue(release.await(5, TimeUnit.SECONDS));
                } catch (InterruptedException e) {
                  Thread.currentThread().interrupt();
                  throw new AssertionError(e);
                }
                return new ArrayList<>(blocked.tasks);
              }
              return new ArrayList<>(independent.tasks);
            });
    ExecutorService worker = Executors.newSingleThreadExecutor();
    try {
      Future<OptimizingRecoveryCoordinator.Result> first =
          worker.submit(() -> recover(blocked, recovery));
      assertTrue(entered.await(5, TimeUnit.SECONDS));
      assertEquals(Route.RETRY, recover(blocked, recovery).route);
      assertEquals(Route.RETRY, recover(blocked, recovery).route);
      assertEquals(Route.RUNNING, recover(independent, recovery).route);
      assertEquals(1, blockedReads.get());
      release.countDown();
      assertEquals(Route.RUNNING, first.get(5, TimeUnit.SECONDS).route);
      assertEquals(Route.RUNNING, recover(blocked, recovery).route);
      assertEquals(1, blockedReads.get());
    } finally {
      release.countDown();
      worker.shutdownNow();
    }
  }

  @Test
  void recoveredVectorTaskPreservesItsCapabilityRequirement() throws Exception {
    OptimizingDerbyFixture fixture = new OptimizingDerbyFixture(1);
    ManagedOptimizingProcess beforeRestart =
        new ManagedOptimizingProcess(
            fixture.envelope,
            fixture.pid,
            TableActionClass.BUILD_INDEX,
            OptimizingType.MAJOR,
            CapabilityTag.GPU_VECTOR,
            false,
            false,
            fixture.quota,
            fixture.budget,
            Collections.singletonList(new ManagedTask(fixture.tasks.get(0), 0, 0, 0)),
            null);
    new FencedOptimizingTransaction()
        .execute(
            fixture.id.getId(),
            EPOCH,
            session -> {
              TableTransitions.writeManagedPhase(
                  session, beforeRestart, ControlPhase.EXECUTING, false, null);
              return null;
            });

    assertEquals(Route.RUNNING, recover(fixture, loaderFor(fixture)).route);
    assertEquals(TableActionClass.BUILD_INDEX, ring.get(fixture.pid).getActionClass());
    assertNull(
        ring.poll(
            OptimizingDerbyFixture.GROUP,
            Collections.singleton(CapabilityTag.CPU_GENERAL),
            false,
            "cpu",
            0,
            0));
    assertNotNull(
        ring.poll(
            OptimizingDerbyFixture.GROUP,
            Collections.singleton(CapabilityTag.GPU_VECTOR),
            false,
            "gpu",
            0,
            0));
  }

  private static ProcessStatus persistedOutcome(OptimizingDerbyFixture fixture) {
    return TableTransitions.persistedOutcome(
        fixture.derby.read(
            TableRuntimeMapper.class,
            mapper -> mapper.getState(fixture.id.getId(), TableTransitions.STATE_KEY)));
  }

  private static void persistStatus(OptimizingDerbyFixture fixture, int index, Status status) {
    fixture.tasks.get(index).setStatus(status);
    fixture.derby.write(
        OptimizingProcessMapper.class,
        mapper -> mapper.updateTaskRuntime(fixture.tasks.get(index)));
  }

  private OptimizingRecoveryCoordinator loaderFor(OptimizingDerbyFixture fixture) {
    return new OptimizingRecoveryCoordinator(
        ring,
        fixture.budget,
        receipts,
        finalizer,
        clock::get,
        (id, pid) -> new ArrayList<>(fixture.tasks));
  }

  private OptimizingGroupCoordinator group(
      OptimizingDerbyFixture fixture, OptimizingRecoveryCoordinator recovery) {
    return new OptimizingGroupCoordinator(
        OptimizingDerbyFixture.GROUP,
        new OptimizingGroupCoordinator.Config(1, 1, 1, 1, false, null),
        new PlanningAdmissionCoordinator(fixture.budget, ring),
        ring,
        new OwnerReconciler(receipts, clock::get),
        recovery,
        new TaskTimeoutReaper(0, 0),
        commits,
        finalizer);
  }

  private void seedLegacyOwner(OptimizingDerbyFixture fixture, OptimizingStatus status) {
    fixture.derby.write(
        TableRuntimeMapper.class,
        mapper -> {
          mapper.saveState(
              fixture.id.getId(), OwnerReconciler.OWNER_KEY, Long.toString(fixture.pid));
          TableRuntimeMeta meta = mapper.selectRuntime(fixture.id.getId());
          meta.setStatusCode(status.getCode());
          assertEquals(1, mapper.updateRuntime(meta));
        });
  }

  private long owner(OptimizingDerbyFixture fixture) {
    return fixture.derby.read(
        TableRuntimeMapper.class,
        mapper ->
            OwnerReconciler.ownerId(
                mapper.getState(fixture.id.getId(), OwnerReconciler.OWNER_KEY)));
  }

  private OptimizingRecoveryCoordinator.Result recover(
      OptimizingDerbyFixture fixture, OptimizingRecoveryCoordinator.TaskLoader loader) {
    return recover(
        fixture,
        new OptimizingRecoveryCoordinator(
            ring, fixture.budget, receipts, finalizer, clock::get, loader));
  }

  private OptimizingRecoveryCoordinator.Result recover(
      OptimizingDerbyFixture fixture, OptimizingRecoveryCoordinator recovery) {
    return recover(fixture, recovery, false);
  }

  private OptimizingRecoveryCoordinator.Result recover(
      OptimizingDerbyFixture fixture,
      OptimizingRecoveryCoordinator recovery,
      boolean allowPartial) {
    return recovery.recover(
        fixture.envelope,
        plugin,
        fixture.quota,
        allowPartial,
        CapabilityTag.CPU_GENERAL,
        null,
        bytes -> TaskCompletion.success("result", null),
        ignored -> 8,
        scheduler);
  }
}
