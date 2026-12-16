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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import org.apache.amoro.api.OptimizingTask;
import org.apache.amoro.config.OptimizingConfig;
import org.apache.amoro.controlplane.Either;
import org.apache.amoro.controlplane.spi.CapabilityTag;
import org.apache.amoro.controlplane.spi.TableActionClass;
import org.apache.amoro.optimizing.OptimizingType;
import org.apache.amoro.server.controlplane.envelope.ControlPhase;
import org.apache.amoro.server.controlplane.envelope.TableControlEnvelope;
import org.apache.amoro.server.controlplane.scheduler.SingleFlightMailBoxScheduler;
import org.apache.amoro.server.controlplane.scheduler.SingleFlightMailBoxScheduler.ReconcileResult;
import org.apache.amoro.server.optimizing.sorter.BalancedSorter;
import org.apache.amoro.server.optimizing.sorter.QuotaOccupySorter;
import org.apache.amoro.server.optimizing.sorter.SorterFactory;
import org.apache.amoro.server.table.DefaultTableRuntime;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.IntSupplier;

class TestPullPlanningAdmission {
  private static final String GROUP = OptimizingDerbyFixture.GROUP;

  private final ManagedReadyProcessRing ready = new ManagedReadyProcessRing();
  private final PlanningAdmissionCoordinator planning =
      new PlanningAdmissionCoordinator(new PlanningMemoryBudget(128), ready);
  private final AtomicLong onlineCores = new AtomicLong(1);
  private final BlockingQueue<Long> woken = new LinkedBlockingQueue<>();
  private final OptimizingGroupCoordinator group =
      new OptimizingGroupCoordinator(
          GROUP, config(1, null), planning, ready, null, null, null, null, null);

  @AfterEach
  void close() {
    group.close();
  }

  @Test
  void tableDemandWakesTheMailboxWithoutOwningALaneOrProjectingAPid() throws Exception {
    TableControlEnvelope envelope = idle(1);
    AtomicInteger projections = new AtomicInteger();
    envelope.bindRuntimeProcessProjection(ignored -> projections.incrementAndGet());
    try (SingleFlightMailBoxScheduler mailbox =
        new SingleFlightMailBoxScheduler(
            1,
            table -> {
              if (group.hasPlanningGrant(table.getTableId())) {
                woken.add(table.getTableId());
              }
              return Either.right(ReconcileResult.asyncPending());
            })) {
      assertTrue(mailbox.register(envelope));
      group.registerPending(
          envelope,
          null,
          CapabilityTag.CPU_GENERAL,
          5,
          () -> true,
          () -> mailbox.wakeUp(envelope, 0));
      assertEquals(1, planning.availableSlots(GROUP));
      assertFalse(group.hasPlanningGrant(1));
      assertNull(poll(0));
      assertEquals(Long.valueOf(1), woken.poll(2, TimeUnit.SECONDS));
      assertTrue(planning.hasPlanningGrant(1));
      assertFalse(group.hasPlanningGrant(1, 0));
      assertEquals(ControlPhase.IDLE, envelope.getPhase());
      assertEquals(0, envelope.getActiveProcessId());
      assertEquals(0, projections.get());
      for (TableActionClass action : TableActionClass.values()) {
        assertFalse(envelope.isActionActive(action));
      }
      assertTrue(group.consumePlanningGrant(1));
      assertFalse(group.consumePlanningGrant(1));
      assertFalse(group.hasPlanningGrant(1));
      assertEquals(1, planning.availableSlots(GROUP));
    }
  }

  @Test
  void maintenanceWithdrawsWaitingOrGrantedDemandAndHandsOffWithoutAnotherPoll() throws Exception {
    demand(idle(1), null, 1);
    demand(idle(2), null, 1);
    demand(idle(3), CapabilityTag.GPU_VECTOR, 1);
    demand(idle(4), null, 1);
    assertNull(poll(0));
    assertEquals(1L, woken.remove().longValue());
    assertTrue(planning.withdrawPending(2));
    assertFalse(group.withdrawPending(2));
    assertTrue(group.withdrawPending(1));
    assertFalse(group.withdrawPending(1));
    assertFalse(planning.isPlanning(1));
    assertEquals(4L, woken.remove().longValue());
    assertTrue(group.hasPlanningGrant(4));
    assertFalse(group.hasPlanningGrant(3));
    assertEquals(0, planning.availableSlots(GROUP));
    assertTrue(group.releaseUnusedGrant(4));
    assertEquals(1, planning.availableSlots(GROUP));
    assertNull(poll(0));
    assertTrue(woken.isEmpty());
  }

  @Test
  void handoffSkipsRejectedMailboxesAndRechecksResourceAvailability() throws Exception {
    demand(idle(1), null, 1);
    planning.registerPending(idle(2), null, null, 1, () -> true, () -> false);
    demand(idle(3), null, 1);
    demand(idle(4), null, 1);
    assertNull(poll(0));
    assertEquals(1L, woken.remove().longValue());
    assertTrue(group.withdrawPending(1));
    assertEquals(Long.valueOf(3), woken.poll());
    assertFalse(planning.isPlanning(2));
    onlineCores.set(0);
    assertTrue(planning.releaseUnusedGrant(3));
    assertEquals(1, planning.availableSlots(GROUP));
    assertTrue(woken.isEmpty());
    onlineCores.set(1);
    assertNull(poll(0));
    assertEquals(4L, woken.remove().longValue());
  }

  @Test
  void staleLeaseAndForeignGroupCannotConsumeTheCurrentGrant() throws Exception {
    TableControlEnvelope envelope = idle(1);
    demand(envelope, null, 1);
    assertNull(poll(0));
    envelope.setShardEpoch(2);
    assertFalse(group.hasPlanningGrant(1));
    assertFalse(group.consumePlanningGrant(1));
    planning.detach(envelope);
    TableControlEnvelope replacement = idle(1);
    demand(replacement, null, 1);
    assertNull(poll(0));
    group.withdrawPending(envelope);
    OptimizingGroupCoordinator other =
        new OptimizingGroupCoordinator(
            "other", config(1, null), planning, ready, null, null, null, null, null);
    try {
      assertFalse(other.hasPlanningGrant(1));
      assertFalse(other.consumePlanningGrant(1));
      assertFalse(other.withdrawPending(1));
      assertTrue(group.hasPlanningGrant(1));
      assertTrue(planning.consumePlanningGrant(1));
      assertEquals(1, planning.availableSlots(GROUP));
    } finally {
      other.close();
    }
  }

  @Test
  void reRegistrationReplacesCapabilityAndUrgencyWithoutDuplicatingDemand() throws Exception {
    TableControlEnvelope updated = idle(2);
    demand(idle(1), null, 2);
    demand(updated, CapabilityTag.GPU_VECTOR, 1);
    demand(updated, CapabilityTag.CPU_GENERAL, 3);
    demand(updated, CapabilityTag.CPU_GENERAL, 3);
    assertNull(poll(0));
    assertEquals(2L, woken.remove().longValue());
    demand(updated, CapabilityTag.CPU_GENERAL, 4);
    assertTrue(group.withdrawPending(2));
    assertEquals(1L, woken.remove().longValue());
    assertTrue(group.withdrawPending(1));
    assertEquals(1, planning.availableSlots(GROUP));
    assertNull(group.pollTask(Collections.singleton(CapabilityTag.GPU_VECTOR), "gpu", 1, 0));
    assertTrue(woken.isEmpty());
  }

  @Test
  void missingCapabilitiesDefaultToCpuGeneral() throws Exception {
    group.registerPendingCapabilities(idle(1), null, null, 1, () -> true, () -> woken.add(1L));
    group.registerPendingCapabilities(
        idle(2), null, Collections.emptySet(), 1, () -> true, () -> woken.add(2L));
    group.registerPendingCapabilities(
        idle(3), null, Collections.singleton(null), 1, () -> true, () -> woken.add(3L));
    group.registerPending(idle(4), null, null, 1, () -> true, () -> woken.add(4L));

    assertNull(group.pollTask(Collections.singleton(CapabilityTag.GPU_VECTOR), "gpu", 1, 0));
    assertTrue(woken.isEmpty());
    for (long tableId = 1; tableId <= 4; tableId++) {
      assertNull(poll(0));
      assertEquals(Long.valueOf(tableId), woken.poll());
      assertEquals(CapabilityTag.CPU_GENERAL, group.grantedCapability(tableId));
      assertTrue(group.consumePlanningGrant(tableId));
    }
  }

  @Test
  void firstSupportedCandidateWinsOneTableGrant() throws Exception {
    group.configure(config(2, null));
    OptimizingDerbyFixture fixture = new OptimizingDerbyFixture(2);
    assertTrue(group.admit(fixture.managed(false, false), null, () -> {}));
    assertNotNull(poll(0));
    TableControlEnvelope envelope = idle(1);
    Set<CapabilityTag> candidates =
        new LinkedHashSet<>(Arrays.asList(CapabilityTag.GPU_VECTOR, CapabilityTag.CPU_GENERAL));
    group.registerPendingCapabilities(
        envelope, null, candidates, 2, () -> true, () -> woken.add(1L));
    candidates.clear();
    assertNull(poll(0));
    assertEquals(CapabilityTag.CPU_GENERAL, group.grantedCapability(1));
    assertNull(planning.grantedCapability(1, "other"));
    assertEquals(1, planning.availableSlots(GROUP));

    candidates.add(CapabilityTag.GPU_VECTOR);
    candidates.add(CapabilityTag.CPU_GENERAL);
    group.registerPendingCapabilities(
        envelope, null, candidates, 2, () -> true, () -> woken.add(1L));
    assertNull(group.pollTask(Collections.singleton(CapabilityTag.GPU_VECTOR), "gpu", 1, 0));
    assertEquals(CapabilityTag.CPU_GENERAL, group.grantedCapability(1));
    assertEquals(1, woken.size());
    assertEquals(1, planning.availableSlots(GROUP));
    assertTrue(group.consumePlanningGrant(1));
    assertNull(group.grantedCapability(1));
    assertEquals(2, planning.availableSlots(GROUP));
    assertNotNull(poll(0));
  }

  @Test
  void multiCapabilityWorkerAndHandoffOnlyReserveTheMatchedTier() throws Exception {
    OptimizingDerbyFixture fixture = new OptimizingDerbyFixture(3);
    assertTrue(group.admit(fixture.managed(false, false), null, () -> {}));
    assertNotNull(poll(0));
    Set<CapabilityTag> candidates =
        new LinkedHashSet<>(
            Arrays.asList(null, CapabilityTag.GPU_VECTOR, CapabilityTag.CPU_GENERAL));
    for (long id = 1; id <= 2; id++) {
      TableControlEnvelope envelope = idle(id);
      group.registerPendingCapabilities(
          envelope, null, candidates, 1, () -> true, () -> woken.add(envelope.getTableId()));
    }
    Set<CapabilityTag> worker =
        new LinkedHashSet<>(Arrays.asList(CapabilityTag.CPU_GENERAL, CapabilityTag.GPU_VECTOR));
    assertNull(group.pollTask(worker, "both", 1, 0));
    assertEquals(CapabilityTag.GPU_VECTOR, group.grantedCapability(1));
    assertNotNull(poll(0));
    assertTrue(group.withdrawPending(1));
    assertEquals(CapabilityTag.GPU_VECTOR, group.grantedCapability(2));
    assertNotNull(poll(0));
    assertTrue(group.withdrawPending(2));
  }

  @Test
  void changedCapabilityRevokesAnIncompatibleGrantAndCannotCrossPidScopes() throws Exception {
    TableControlEnvelope envelope = idle(1);
    demand(envelope, null, 1);
    assertNull(poll(0));
    assertEquals(1L, woken.remove().longValue());
    demand(envelope, CapabilityTag.GPU_VECTOR, 1);
    assertFalse(group.hasPlanningGrant(1));
    assertEquals(1, planning.availableSlots(GROUP));
    assertNull(poll(0));
    assertTrue(woken.isEmpty());
    envelope.setActiveProcessId(17, 0);
    group.registerPending(envelope, 17, null, null, () -> true, () -> woken.add(17L));
    assertNull(poll(0));
    assertEquals(17L, woken.remove().longValue());
    assertTrue(group.hasPlanningGrant(1, 17));
    assertFalse(group.hasPlanningGrant(1));
    assertFalse(planning.consumePlanningGrant(1));
    assertFalse(group.withdrawPending(1));
    assertTrue(group.hasPlanningGrant(envelope, 17));
    group.withdrawPending(envelope);
    assertEquals(1, planning.availableSlots(GROUP));
  }

  @Test
  void tableGrantProtectsPlanningUntilTheWorkerExitsEvenAfterPidAllocation() throws Exception {
    TableControlEnvelope envelope = idle(1);
    demand(envelope, null, 1);
    assertNull(poll(0));
    envelope.setActiveProcessId(91, 0);
    envelope.setPhase(ControlPhase.PLANNING);
    AtomicInteger invoked = new AtomicInteger();
    assertFalse(
        planning.planGranted(
            envelope,
            () -> true,
            () -> true,
            () -> {
              invoked.incrementAndGet();
              assertFalse(group.withdrawPending(1));
              assertFalse(group.consumePlanningGrant(1));
              assertEquals(0, planning.availableSlots(GROUP));
              return null;
            }));
    assertEquals(1, invoked.get());
    assertEquals(1, planning.availableSlots(GROUP));
  }

  @Test
  void quotaPolicyOnlyProjectsOptimizingAttemptsAndAlwaysReleasesInternalQuota() throws Exception {
    verifyQuotaProjection(TableActionClass.REWRITE_DATA, true);
    verifyQuotaProjection(TableActionClass.BUILD_INDEX, true);
    verifyQuotaProjection(TableActionClass.EXPIRE_VERSIONS, false);
    group.bindQuotaProjectionPolicy(action -> false);
    verifyQuotaProjection(TableActionClass.REWRITE_DATA, false);
    group.bindQuotaProjectionPolicy(action -> true);
    verifyQuotaProjection(TableActionClass.SYNC_METADATA, false);
  }

  private void verifyQuotaProjection(TableActionClass action, boolean visible) throws Exception {
    OptimizingDerbyFixture fixture = new OptimizingDerbyFixture(1);
    DefaultTableRuntime runtime = view(0, 0, 0);
    group.bindOutputDecoder(bytes -> TaskCompletion.success("result", null));
    ManagedOptimizingProcess process =
        group.createProcess(
            fixture.envelope,
            fixture.pid,
            action,
            OptimizingType.MAJOR,
            CapabilityTag.CPU_GENERAL,
            false,
            false,
            Collections.singletonList(new ManagedTask(fixture.tasks.get(0), 0, 0, 0)));
    assertTrue(group.admit(process, runtime, () -> {}));
    long tableId = fixture.envelope.getTableId();
    String token = OptimizingDerbyFixture.TOKEN;
    int thread = OptimizingDerbyFixture.THREAD;
    OptimizingTask task = group.pollTask(null, token, thread, 0);
    assertNotNull(task);
    assertTrue(group.ackTask(token, thread, task.getTaskId()));
    assertEquals(1, group.quota().getInFlightCount(tableId));
    assertTrue(group.completeTask(token, OptimizingDerbyFixture.success(task)));
    assertEquals(0, group.quota().getInFlightCount(tableId));
    if (visible) {
      verify(runtime).publishTaskQuota(any());
    } else {
      verify(runtime, never()).publishTaskQuota(any());
    }
  }

  @Test
  void pendingCandidatesUseTheConfiguredSorterAndEligibility() throws Exception {
    SorterFactory custom =
        new SorterFactory() {
          @Override
          public String getIdentifier() {
            return "custom";
          }

          @Override
          public Comparator<DefaultTableRuntime> createComparator() {
            return Comparator.comparingLong(DefaultTableRuntime::getLastMinorOptimizingTime)
                .reversed();
          }
        };
    List<SorterFactory> sorters =
        Arrays.asList(null, new BalancedSorter(), new QuotaOccupySorter(), custom);
    List<List<Long>> expected =
        Arrays.asList(
            Arrays.asList(2L, 3L, 1L), Arrays.asList(2L, 3L, 1L),
            Arrays.asList(3L, 1L, 2L), Arrays.asList(1L, 3L, 2L));
    for (int i = 0; i < sorters.size(); i++) {
      group.configure(config(1, sorters.get(i)));
      List<TableControlEnvelope> envelopes =
          Arrays.asList(
              pending(1, view(30, 2, 0), null),
              pending(2, view(10, 3, 0), null),
              pending(3, view(20, 1, 0), null),
              pending(4, view(100, 0, 0), CapabilityTag.GPU_VECTOR),
              pending(5, view(0, 0, 600_000), null),
              pending(6, view(100, 0, 0), null));
      envelopes.get(5).setDispatchBlocked(true);

      assertTrue(woken.isEmpty());
      for (long id : expected.get(i)) {
        assertNull(poll(0));
        assertEquals(id, woken.remove().longValue());
        assertEquals(0, planning.availableSlots(GROUP));
        assertNull(poll(0));
        assertTrue(woken.isEmpty());
        group.withdrawPending(envelopes.get((int) id - 1));
      }
      envelopes.forEach(group::withdrawPending);
    }
  }

  @Test
  void nonBlockingMissFillsAtMostTheAvailableSlots() throws Exception {
    group.configure(config(2, null));
    List<TableControlEnvelope> candidates = new ArrayList<>();
    for (int id = 1; id <= 4; id++) {
      candidates.add(pending(id, null, null));
    }
    onlineCores.set(0);
    assertNull(poll(0));
    assertTrue(woken.isEmpty());
    onlineCores.set(6);
    group.coresChanged();
    assertTrue(woken.isEmpty());
    assertNull(poll(0));
    assertEquals(0, planning.availableSlots(GROUP));
    assertEquals(2, woken.size());
    assertTrue(group.hasPlanningGrant(candidates.get(0), 1));
    assertTrue(group.hasPlanningGrant(candidates.get(1), 2));
    assertNull(poll(0));
    assertEquals(2, woken.size());
  }

  @Test
  void readyTasksWinAndActiveGrantsKeepOverflowOutUntilReleased() throws Exception {
    OptimizingDerbyFixture fixture = new OptimizingDerbyFixture(2);
    assertTrue(group.admit(fixture.managed(false, false), null, () -> {}));
    TableControlEnvelope first = pending(1, null, null);
    TableControlEnvelope second = pending(2, null, null);
    assertNotNull(poll(0));
    assertTrue(woken.isEmpty());
    assertNull(poll(0));
    assertEquals(1L, woken.remove().longValue());
    // A patrol can have observed the pending cursor before the grant was installed.
    group.registerPending(first, 1, null, null, () -> true, () -> woken.add(1L));
    assertNull(poll(0));
    assertTrue(woken.isEmpty());

    ExecutorService worker = Executors.newSingleThreadExecutor();
    try {
      Future<OptimizingTask> waiting = worker.submit(() -> poll(TimeUnit.SECONDS.toNanos(5)));
      assertFalse(planning.planGranted(first, 1, () -> true, () -> true, () -> null));
      assertEquals(2L, woken.poll(2, TimeUnit.SECONDS).longValue());
      assertFalse(waiting.isDone());
      group.withdrawPending(second);
      OptimizingTask overflow = waiting.get(2, TimeUnit.SECONDS);
      assertEquals(fixture.pid, overflow.getTaskId().getProcessId());
      assertEquals(1, planning.availableSlots(GROUP));
    } finally {
      worker.shutdownNow();
    }
  }

  @Test
  void exceptionOwnershipLossAndDetachReleaseTheReservedSlot() throws Exception {
    TableControlEnvelope failed = pending(1, null, null);
    TableControlEnvelope lost = pending(2, null, null);
    TableControlEnvelope detached = pending(3, null, null);
    pending(4, null, null);
    assertNull(poll(0));
    assertEquals(1L, woken.remove().longValue());

    ExecutorService worker = Executors.newSingleThreadExecutor();
    try {
      Future<OptimizingTask> waiting = worker.submit(() -> poll(TimeUnit.SECONDS.toNanos(5)));
      assertThrows(
          IllegalStateException.class,
          () ->
              planning.planGranted(
                  failed,
                  1,
                  () -> true,
                  () -> true,
                  () -> {
                    throw new IllegalStateException("planner failure");
                  }));
      assertEquals(2L, woken.poll(2, TimeUnit.SECONDS).longValue());
      assertFalse(
          planning.planGranted(
              lost,
              2,
              () -> true,
              () -> false,
              () -> {
                throw new AssertionError("Lost ownership can reach the planner");
              }));
      assertEquals(3L, woken.poll(2, TimeUnit.SECONDS).longValue());
      planning.detach(detached);
      assertEquals(4L, woken.poll(2, TimeUnit.SECONDS).longValue());
      group.close();
      assertNull(waiting.get(2, TimeUnit.SECONDS));
      assertEquals(0, planning.availableSlots(GROUP));
    } finally {
      worker.shutdownNow();
    }
  }

  @Test
  void rejectedMailboxWakeReleasesSlotAndAllowsOverflow() throws Exception {
    OptimizingDerbyFixture fixture = new OptimizingDerbyFixture(2);
    assertTrue(group.admit(fixture.managed(false, false), null, () -> {}));
    assertNotNull(poll(0));
    TableControlEnvelope envelope = pendingEnvelope(1);
    try (SingleFlightMailBoxScheduler mailbox =
        new SingleFlightMailBoxScheduler(
            1,
            ignored -> {
              throw new AssertionError("unregistered mailbox executed");
            })) {
      group.registerPending(envelope, 1, null, null, () -> true, () -> mailbox.wakeUp(envelope, 0));
      OptimizingTask overflow = poll(0);
      assertNotNull(overflow);
      assertEquals(fixture.pid, overflow.getTaskId().getProcessId());
      assertFalse(group.hasPlanningGrant(envelope, 1));
      assertFalse(planning.isPlanning(envelope.getTableId()));
      assertEquals(1, planning.availableSlots(GROUP));
    }
  }

  @Test
  void mailboxErrorReleasesUnclaimedGrant() throws Exception {
    TableControlEnvelope envelope = pendingEnvelope(1);
    group.registerPending(
        envelope,
        1,
        null,
        null,
        () -> true,
        () -> {
          throw new AssertionError("injected wake error");
        });
    assertNull(poll(0));
    assertFalse(planning.isPlanning(envelope.getTableId()));
    assertEquals(1, planning.availableSlots(GROUP));
  }

  @Test
  void rejectedWakeAndWithdrawKeepTheClaimedPermitUntilPlanningReturns() throws Exception {
    OptimizingDerbyFixture fixture = new OptimizingDerbyFixture(2);
    assertTrue(group.admit(fixture.managed(false, false), null, () -> {}));
    assertNotNull(poll(0));
    TableControlEnvelope first = pendingEnvelope(1);
    CountDownLatch running = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    ExecutorService worker = Executors.newSingleThreadExecutor();
    AtomicReference<Future<Boolean>> result = new AtomicReference<>();
    try {
      group.registerPending(
          first,
          1,
          null,
          null,
          () -> true,
          () -> {
            result.set(
                worker.submit(
                    () ->
                        planning.planGranted(
                            first,
                            1,
                            () -> true,
                            () -> true,
                            () -> {
                              running.countDown();
                              await(release);
                              return null;
                            })));
            await(running);
            return false;
          });
      assertNull(poll(0));
      assertEquals(0, planning.availableSlots(GROUP));

      TableControlEnvelope next = pending(2, null, null);
      group.withdrawPending(first);
      assertNull(poll(0));
      assertEquals(0, planning.availableSlots(GROUP));
      assertTrue(woken.isEmpty());
      assertFalse(result.get().isDone());

      release.countDown();
      assertFalse(result.get().get(2, TimeUnit.SECONDS));
      assertEquals(1, planning.availableSlots(GROUP));
      assertNull(poll(0));
      assertEquals(2L, woken.remove().longValue());
      group.withdrawPending(next);
      assertEquals(fixture.pid, poll(0).getTaskId().getProcessId());
    } finally {
      release.countDown();
      worker.shutdownNow();
    }
  }

  @Test
  void removingGroupFencesPublicationButKeepsActivePlanInTheRingUntilExit() throws Exception {
    OptimizingDerbyFixture fixture = new OptimizingDerbyFixture(2);
    assertTrue(group.admit(fixture.managed(false, false), null, () -> {}));
    assertNotNull(poll(0));
    TableControlEnvelope envelope = pending(1, null, null);
    assertNull(poll(0));
    assertEquals(1L, woken.remove().longValue());
    CountDownLatch running = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    ExecutorService worker = Executors.newSingleThreadExecutor();
    try {
      Future<Boolean> result =
          worker.submit(
              () ->
                  planning.planGranted(
                      envelope,
                      1,
                      () -> true,
                      () -> true,
                      () -> {
                        running.countDown();
                        await(release);
                        return new PlanningAdmissionCoordinator.PlannedWork(
                            0,
                            (session, fence) -> {
                              throw new AssertionError("removed group published");
                            });
                      }));
      await(running);
      planning.removeGroup(GROUP);
      assertNull(poll(0));
      release.countDown();
      assertFalse(result.get(2, TimeUnit.SECONDS));
      assertFalse(planning.isPlanning(envelope.getTableId()));
      assertEquals(fixture.pid, poll(0).getTaskId().getProcessId());
    } finally {
      release.countDown();
      worker.shutdownNow();
    }
  }

  @Test
  void readyArrivalDuringAdmissionDoesNotCacheTheWrongCustomOrder() throws Exception {
    SorterFactory newestFirst =
        new SorterFactory() {
          @Override
          public String getIdentifier() {
            return "newest-first";
          }

          @Override
          public Comparator<DefaultTableRuntime> createComparator() {
            return Comparator.comparingLong(DefaultTableRuntime::getLastMinorOptimizingTime)
                .reversed();
          }
        };
    OptimizingDerbyFixture older = new OptimizingDerbyFixture(1);
    OptimizingDerbyFixture newer = new OptimizingDerbyFixture(1);
    OptimizingTask first =
        ready.poll(
            GROUP,
            null,
            true,
            OptimizingDerbyFixture.TOKEN,
            1,
            0,
            (capabilities, start) -> {
              // Install the custom sorter after the initial ready miss, before the grant probe.
              group.configure(config(1, newestFirst));
              assertTrue(group.admit(older.managed(false, false), view(10, 0, 0), () -> {}));
              assertTrue(group.admit(newer.managed(false, false), view(20, 0, 0), () -> {}));
              assertNull(start.get());
              return Long.MAX_VALUE;
            });
    assertNotNull(first);
    assertEquals(newer.pid, first.getTaskId().getProcessId());
  }

  @Test
  void brokenEligibilityFailsClosedAndBalancedKeysAreReadOnce() throws Exception {
    TableControlEnvelope broken = pendingEnvelope(1);
    group.registerPending(
        broken,
        1,
        null,
        null,
        () -> {
          throw new IllegalStateException("unavailable eligibility");
        },
        () -> woken.add(1L));
    DefaultTableRuntime newest = view(30, 0, 0);
    DefaultTableRuntime oldest = view(10, 0, 0);
    DefaultTableRuntime middle = view(20, 0, 0);
    pending(2, newest, null);
    pending(3, oldest, null);
    pending(4, middle, null);

    assertNull(poll(0));
    assertEquals(3L, woken.remove().longValue());
    assertFalse(group.hasPlanningGrant(broken, 1));
    for (DefaultTableRuntime runtime : Arrays.asList(newest, oldest, middle)) {
      verify(runtime).getLastFullOptimizingTime();
      verify(runtime).getLastMajorOptimizingTime();
      verify(runtime).getLastMinorOptimizingTime();
    }
  }

  @Test
  void quotaKeysAreReadOnceUsingTheOnlineCoreSnapshot() throws Exception {
    group.configure(config(1, new QuotaOccupySorter()));
    onlineCores.set(6);
    List<DefaultTableRuntime> runtimes = new ArrayList<>();
    for (int id = 1; id <= 3; id++) {
      DefaultTableRuntime runtime = view(0, 0, 0);
      runtimes.add(runtime);
      int priority = 4 - id;
      when(runtime.calculateQuotaOccupy(any()))
          .thenAnswer(
              invocation -> {
                IntSupplier threads = invocation.getArgument(0);
                assertEquals(6, threads.getAsInt());
                return (double) priority;
              });
      pending(id, runtime, null);
    }
    assertNull(poll(0));
    assertEquals(3L, woken.remove().longValue());
    for (DefaultTableRuntime runtime : runtimes) {
      verify(runtime).calculateQuotaOccupy(any());
      verify(runtime, never()).calculateQuotaOccupy();
    }
  }

  @Test
  void readyArrivalStopsTryingToStartTheRemainingCandidates() {
    pending(1, null, null);
    pending(2, null, null);
    AtomicInteger starts = new AtomicInteger();
    planning.requestPlanning(
        GROUP,
        null,
        onlineCores::get,
        Collections.singleton(CapabilityTag.CPU_GENERAL),
        () -> {
          starts.incrementAndGet();
          return null;
        });
    assertEquals(1, starts.get());
    assertEquals(1, planning.availableSlots(GROUP));
    assertTrue(woken.isEmpty());
  }

  @Test
  void longPollRechecksThePlanningIntervalWithoutAnotherEvent() throws Exception {
    DefaultTableRuntime runtime = view(0, 0, 300);
    TableControlEnvelope envelope = pending(1, runtime, null);
    ExecutorService worker = Executors.newSingleThreadExecutor();
    try {
      Future<OptimizingTask> waiting = worker.submit(() -> poll(TimeUnit.SECONDS.toNanos(5)));
      assertEquals(1L, woken.poll(2, TimeUnit.SECONDS).longValue());
      assertTrue(group.hasPlanningGrant(envelope, 1));
      assertTrue(System.currentTimeMillis() - runtime.getLastPlanTime() >= 300);
      group.close();
      assertNull(waiting.get(2, TimeUnit.SECONDS));
    } finally {
      worker.shutdownNow();
    }
  }

  private OptimizingGroupCoordinator.Config config(int slots, SorterFactory sorter) {
    return new OptimizingGroupCoordinator.Config(slots, 1, 0, 0, true, sorter, onlineCores::get);
  }

  private TableControlEnvelope pending(long id, DefaultTableRuntime runtime, CapabilityTag cap) {
    TableControlEnvelope envelope = pendingEnvelope(id);
    group.registerPending(envelope, id, runtime, cap, () -> true, () -> woken.add(id));
    return envelope;
  }

  private static TableControlEnvelope pendingEnvelope(long id) {
    TableControlEnvelope envelope = idle(id);
    envelope.setActiveProcessId(id, 0);
    return envelope;
  }

  private void demand(TableControlEnvelope envelope, CapabilityTag capability, int urgency) {
    group.registerPending(
        envelope, null, capability, urgency, () -> true, () -> woken.add(envelope.getTableId()));
  }

  private static TableControlEnvelope idle(long id) {
    TableControlEnvelope envelope = new TableControlEnvelope(id, (byte) 0);
    envelope.setGroupName(GROUP);
    return envelope;
  }

  private static void await(CountDownLatch latch) {
    try {
      assertTrue(latch.await(5, TimeUnit.SECONDS));
    } catch (InterruptedException interrupted) {
      Thread.currentThread().interrupt();
      throw new AssertionError(interrupted);
    }
  }

  private OptimizingTask poll(long waitNanos) throws InterruptedException {
    // A different thread keeps the first ready task in flight, in the overflow tier.
    return group.pollTask(
        null, OptimizingDerbyFixture.TOKEN, (int) Thread.currentThread().getId(), waitNanos);
  }

  private static DefaultTableRuntime view(long lastOptimizingTime, double quota, long minInterval) {
    DefaultTableRuntime runtime = mock(DefaultTableRuntime.class);
    OptimizingConfig config = mock(OptimizingConfig.class);
    when(config.getMinPlanInterval()).thenReturn(minInterval);
    when(runtime.getOptimizingConfig()).thenReturn(config);
    when(runtime.getLastPlanTime()).thenReturn(System.currentTimeMillis());
    when(runtime.getLastMinorOptimizingTime()).thenReturn(lastOptimizingTime);
    when(runtime.calculateQuotaOccupy()).thenReturn(quota);
    when(runtime.calculateQuotaOccupy(any())).thenReturn(quota);
    return runtime;
  }
}
