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
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import org.apache.amoro.api.OptimizingTask;
import org.apache.amoro.controlplane.spi.CapabilityTag;
import org.apache.amoro.server.controlplane.envelope.ControlPhase;
import org.apache.amoro.server.controlplane.envelope.TableControlEnvelope;
import org.apache.amoro.server.optimizing.sorter.QuotaOccupySorter;
import org.apache.amoro.server.optimizing.sorter.SorterFactory;
import org.apache.amoro.server.table.DefaultTableRuntime;
import org.junit.jupiter.api.Test;

import java.util.Collections;
import java.util.Comparator;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

class TestPlanningAdmissionAndTieredReadyRing {
  @Test
  void stalePlannerDoesNotReleaseReattachedGenerationOrItsSlot() throws Exception {
    ManagedReadyProcessRing ring = configuredRing();
    PlanningMemoryBudget budget = new PlanningMemoryBudget(80);
    PlanningAdmissionCoordinator planning = new PlanningAdmissionCoordinator(budget, ring);
    planning.configure("first", 1);
    planning.configure("second", 1);
    ring.configure("first", 1, null);
    ring.configure("second", 1, null);
    OptimizingDerbyFixture fixture = new OptimizingDerbyFixture(0);
    long tableId = fixture.id.getId();
    TableControlEnvelope envelope = fixture.envelope;
    envelope.setGroupName("first");
    assertEquals(30, planning.reserveAnalysis(envelope, 30));
    CountDownLatch oldStarted = new CountDownLatch(1);
    CountDownLatch newStarted = new CountDownLatch(1);
    CountDownLatch oldRelease = new CountDownLatch(1);
    CountDownLatch newRelease = new CountDownLatch(1);
    ExecutorService workers = Executors.newFixedThreadPool(2);
    try {
      Future<Boolean> old =
          workers.submit(
              () ->
                  planning.plan(
                      envelope,
                      () -> true,
                      () -> true,
                      () -> {
                        oldStarted.countDown();
                        await(oldRelease);
                        return new PlanningAdmissionCoordinator.PlannedWork(
                            40,
                            (session, fence) -> {
                              throw new AssertionError("old generation published");
                            });
                      }));
      await(oldStarted);
      assertEquals(0, planning.availableSlots("first"));
      planning.detach(envelope);
      TableControlEnvelope replacement = new TableControlEnvelope(tableId, (byte) 1);
      replacement.setShardEpoch(OptimizingDerbyFixture.EPOCH);
      replacement.setGroupName("second");
      assertEquals(45, planning.reserveAnalysis(replacement, 45));
      Future<Boolean> live =
          workers.submit(
              () ->
                  planning.plan(
                      replacement,
                      () -> true,
                      () -> true,
                      () -> {
                        newStarted.countDown();
                        await(newRelease);
                        return new PlanningAdmissionCoordinator.PlannedWork(
                            60, (session, fence) -> fence.getAsBoolean());
                      }));
      await(newStarted);
      oldRelease.countDown();
      assertFalse(old.get(5, TimeUnit.SECONDS));
      assertEquals(1, planning.availableSlots("first"));
      assertEquals(0, planning.availableSlots("second"));
      assertEquals(45, budget.getAnalysisBytes(tableId));
      assertFalse(
          planning.plan(
              replacement,
              () -> true,
              () -> true,
              () -> {
                throw new AssertionError("duplicate planning");
              }));
      newRelease.countDown();
      assertTrue(live.get(5, TimeUnit.SECONDS));
      assertEquals(1, planning.availableSlots("second"));
      assertEquals(60, budget.getPayloadBytes(tableId));
      planning.detach(replacement);
      assertEquals(0, budget.getUsedBytes());
    } finally {
      oldRelease.countDown();
      newRelease.countDown();
      workers.shutdownNow();
    }
  }

  @Test
  void saturationDegradesAnalysisAndTransfersBudgetWithoutOverRetaining() {
    PlanningMemoryBudget budget = new PlanningMemoryBudget(100);
    assertEquals(80, budget.reserveAnalysis(1, 0, 80));
    assertEquals(0, budget.reserveAnalysis(2, 0, 21));
    assertEquals(0, budget.getAnalysisBytes(2));
    assertTrue(budget.reservePayload(1, 0, 100));
    assertEquals(0, budget.getAnalysisBytes(1));
    assertEquals(100, budget.getUsedBytes());
    assertFalse(budget.reservePayload(2, 0, 1));
    budget.detach(1, 1);
    assertEquals(100, budget.getUsedBytes());
    budget.releasePayload(1, 0, 70);
    assertEquals(30, budget.getUsedBytes());
    budget.detach(1, 0);
    budget.detach(2, 0);
    assertEquals(0, budget.getUsedBytes());
  }

  @Test
  void overflowIsSecondTierAndCanRunOnlyWhenNoPlansAreActive() throws Exception {
    ManagedReadyProcessRing ring = configuredRing();
    ring.configure(OptimizingDerbyFixture.GROUP, 1, new QuotaOccupySorter());
    OptimizingDerbyFixture first = register(ring, 3);
    OptimizingDerbyFixture second = register(ring, 2);
    assertEquals(first.pid, poll(ring, false, 0).getTaskId().getProcessId());
    assertEquals(second.pid, poll(ring, true, 0).getTaskId().getProcessId());
    assertNull(poll(ring, false, 0));
    Runnable finish = ring.planningStarted(OptimizingDerbyFixture.GROUP);
    assertNull(poll(ring, true, 0));
    finish.run();
    assertEquals(first.pid, poll(ring, true, 0).getTaskId().getProcessId());
    assertEquals(2, ring.get(first.pid).inFlightCount());
  }

  @Test
  void producerWakesPollersWhetherItPublishesBeforeOrAfterTheyPark() throws Exception {
    ExecutorService executor = Executors.newSingleThreadExecutor();
    try {
      for (int iteration = 0; iteration < 6; iteration++) {
        ManagedReadyProcessRing ring = configuredRing();
        Runnable finish = ring.planningStarted(OptimizingDerbyFixture.GROUP);
        CountDownLatch entered = new CountDownLatch(1);
        Future<OptimizingTask> poller =
            executor.submit(
                () -> {
                  entered.countDown();
                  return poll(ring, false, TimeUnit.SECONDS.toNanos(30));
                });
        await(entered);
        OptimizingDerbyFixture fixture = register(ring, 1);
        OptimizingTask task = poller.get(5, TimeUnit.SECONDS);
        finish.run();
        assertNotNull(task);
        assertEquals(fixture.pid, task.getTaskId().getProcessId());
      }
    } finally {
      executor.shutdownNow();
    }
  }

  @Test
  void pollExpiresDuringActivePlanningAndUnrelatedWakeups() throws Exception {
    ManagedReadyProcessRing ring = configuredRing();
    Runnable finish = ring.planningStarted(OptimizingDerbyFixture.GROUP);
    ExecutorService executor = Executors.newFixedThreadPool(2);
    try {
      Future<OptimizingTask> result =
          executor.submit(() -> poll(ring, false, TimeUnit.MILLISECONDS.toNanos(120)));
      Future<?> wakeups =
          executor.submit(
              () -> {
                for (int i = 0; i < 200 && !result.isDone(); i++) {
                  ring.planningStarted(OptimizingDerbyFixture.GROUP).run();
                  java.util.concurrent.locks.LockSupport.parkNanos(
                      TimeUnit.MILLISECONDS.toNanos(10));
                }
              });
      assertNull(result.get(1, TimeUnit.SECONDS));
      wakeups.get(1, TimeUnit.SECONDS);
    } finally {
      finish.run();
      executor.shutdownNow();
    }
  }

  @Test
  void nullFromRankedCandidateFallsThroughToTheNextReadyProcess() throws Exception {
    ManagedReadyProcessRing ring = configuredRing();
    OptimizingDerbyFixture first = register(ring, 1);
    OptimizingDerbyFixture second = register(ring, 1);
    // Simulate a stale in-memory ready entry after the durable task left PLANNED.
    first.derby.write(
        org.apache.amoro.server.persistence.mapper.OptimizingProcessMapper.class,
        mapper ->
            mapper.cancelUnfinishedTasksFenced(
                first.id.getId(), first.pid, OptimizingDerbyFixture.NOW, "test competing write"));
    OptimizingTask selected = poll(ring, false, 0);
    assertNotNull(selected);
    assertEquals(second.pid, selected.getTaskId().getProcessId());
    assertNull(poll(ring, false, 0));
  }

  @Test
  void customSorterRanksExistingEntriesAfterPolicyChangesAndRankUpdates() throws Exception {
    ManagedReadyProcessRing ring = configuredRing();
    String group = OptimizingDerbyFixture.GROUP;
    OptimizingDerbyFixture first = new OptimizingDerbyFixture(2);
    OptimizingDerbyFixture second = new OptimizingDerbyFixture(2);
    DefaultTableRuntime firstView = mock(DefaultTableRuntime.class);
    DefaultTableRuntime secondView = mock(DefaultTableRuntime.class);
    java.util.concurrent.atomic.AtomicInteger creations =
        new java.util.concurrent.atomic.AtomicInteger();
    SorterFactory sorter =
        new SorterFactory() {
          @Override
          public String getIdentifier() {
            return "custom";
          }

          @Override
          public Comparator<DefaultTableRuntime> createComparator() {
            creations.incrementAndGet();
            return Comparator.comparingLong(DefaultTableRuntime::getLastMinorOptimizingTime);
          }
        };
    assertTrue(
        ring.register(
            group,
            first.managed(false, false),
            ControlPhase.EXECUTING,
            false,
            firstView,
            () -> {}));
    assertTrue(
        ring.register(
            group,
            second.managed(false, false),
            ControlPhase.EXECUTING,
            false,
            secondView,
            () -> {}));
    when(firstView.getLastMinorOptimizingTime()).thenReturn(20L);
    when(secondView.getLastMinorOptimizingTime()).thenReturn(10L);
    ring.configure(group, 2, sorter);
    for (int i = 0; i < 4; i++) {
      ring.planningStarted(group).run();
      assertNull(
          ring.poll(
              group,
              Collections.singleton(CapabilityTag.of("test-unmatched")),
              false,
              OptimizingDerbyFixture.TOKEN,
              OptimizingDerbyFixture.THREAD,
              0));
    }
    assertEquals(1, creations.get());
    assertEquals(second.pid, poll(ring, false, 0).getTaskId().getProcessId());
    when(firstView.getLastMinorOptimizingTime()).thenReturn(0L);
    ring.rankChanged(first.pid);
    assertEquals(first.pid, poll(ring, false, 0).getTaskId().getProcessId());
    assertEquals(2, creations.get());
  }

  @Test
  void detachCanInvalidateAnInFlightPlanningTransactionWithoutTakingItsJdbcLock() throws Exception {
    ManagedReadyProcessRing ring = configuredRing();
    OptimizingDerbyFixture fixture = new OptimizingDerbyFixture(0);
    PlanningAdmissionCoordinator planning = new PlanningAdmissionCoordinator(fixture.budget, ring);
    planning.configure(OptimizingDerbyFixture.GROUP, 1);
    CountDownLatch insidePublish = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    ExecutorService workers = Executors.newFixedThreadPool(2);
    try {
      Future<Boolean> planner =
          workers.submit(
              () ->
                  planning.plan(
                      fixture.envelope,
                      () -> true,
                      () -> true,
                      () ->
                          new PlanningAdmissionCoordinator.PlannedWork(
                              8,
                              (session, fence) -> {
                                assertFalse(Thread.holdsLock(fixture.envelope));
                                fixture.derby.write(
                                    org.apache.amoro.server.persistence.mapper.TableRuntimeMapper
                                        .class,
                                    mapper ->
                                        mapper.saveState(
                                            fixture.id.getId(), "test_plan", "written"));
                                insidePublish.countDown();
                                await(release);
                                return true;
                              })));
      await(insidePublish);
      planning.configure(OptimizingDerbyFixture.GROUP, 2);
      assertEquals(1, planning.availableSlots(OptimizingDerbyFixture.GROUP));
      planning.configure(OptimizingDerbyFixture.GROUP, 1);
      assertEquals(0, planning.availableSlots(OptimizingDerbyFixture.GROUP));
      workers.submit(() -> planning.detach(fixture.envelope)).get(2, TimeUnit.SECONDS);
      release.countDown();
      org.junit.jupiter.api.Assertions.assertThrows(
          java.util.concurrent.ExecutionException.class, () -> planner.get(2, TimeUnit.SECONDS));
      assertNull(
          fixture.derby.read(
              org.apache.amoro.server.persistence.mapper.TableRuntimeMapper.class,
              mapper -> mapper.getState(fixture.id.getId(), "test_plan")));
      assertEquals(1, planning.availableSlots(OptimizingDerbyFixture.GROUP));
      assertEquals(0, fixture.budget.getUsedBytes());
    } finally {
      release.countDown();
      workers.shutdownNow();
    }
  }

  @Test
  void removeGroupWakesWaitersAndOldPlanningCompletionCannotAffectTheNewRing() throws Exception {
    ManagedReadyProcessRing ring = configuredRing();
    PlanningMemoryBudget budget = new PlanningMemoryBudget(80);
    PlanningAdmissionCoordinator planning = new PlanningAdmissionCoordinator(budget, ring);
    String group = OptimizingDerbyFixture.GROUP;
    planning.configure(group, 1);
    ring.configure(group, 1, null);
    OptimizingDerbyFixture old = register(ring, 2);
    assertEquals(old.pid, poll(ring, false, 0).getTaskId().getProcessId());
    Runnable oldPlan = ring.planningStarted(group);
    ManagedReadyProcessRing.Group oldRegistration = ring.currentGroup(group);
    ManagedOptimizingProcess removed = ring.get(old.pid);
    ExecutorService executor = Executors.newSingleThreadExecutor();
    try {
      Future<OptimizingTask> poller =
          executor.submit(() -> poll(ring, false, TimeUnit.SECONDS.toNanos(30)));
      planning.removeGroup(group);
      ring.removeGroup(group);
      assertNull(poller.get(2, TimeUnit.SECONDS));
      assertNull(ring.get(old.pid));
      assertNull(ring.planningStarted(group));
      assertFalse(ring.register(group, removed, ControlPhase.EXECUTING, false, null, () -> {}));
      assertEquals(0, old.budget.getUsedBytes());
      assertEquals(0, planning.availableSlots(group));
      planning.configure(group, 2);
      ring.configure(group, 1, null);
      assertFalse(
          ring.register(oldRegistration, removed, ControlPhase.EXECUTING, false, null, () -> {}));
      OptimizingDerbyFixture replacement = register(ring, 2);
      assertEquals(replacement.pid, poll(ring, false, 0).getTaskId().getProcessId());
      Runnable newPlan = ring.planningStarted(group);
      oldPlan.run();
      assertEquals(2, planning.availableSlots(group));
      assertNull(poll(ring, true, 0));
      newPlan.run();
      assertEquals(replacement.pid, poll(ring, true, 0).getTaskId().getProcessId());
    } finally {
      executor.shutdownNow();
    }
  }

  private static ManagedReadyProcessRing configuredRing() {
    ManagedReadyProcessRing ring = new ManagedReadyProcessRing();
    ring.configure(OptimizingDerbyFixture.GROUP, Integer.MAX_VALUE, null);
    return ring;
  }

  private static OptimizingDerbyFixture register(ManagedReadyProcessRing ring, int taskCount) {
    OptimizingDerbyFixture fixture = new OptimizingDerbyFixture(taskCount);
    assertTrue(
        ring.register(
            OptimizingDerbyFixture.GROUP,
            fixture.managed(false, false),
            ControlPhase.EXECUTING,
            false,
            null,
            () -> {}));
    return fixture;
  }

  private static OptimizingTask poll(ManagedReadyProcessRing ring, boolean breakLimit, long wait)
      throws InterruptedException {
    return ring.poll(
        OptimizingDerbyFixture.GROUP,
        Collections.singleton(CapabilityTag.CPU_GENERAL),
        breakLimit,
        OptimizingDerbyFixture.TOKEN,
        OptimizingDerbyFixture.THREAD,
        wait);
  }

  private static void await(CountDownLatch latch) {
    try {
      assertTrue(latch.await(10, TimeUnit.SECONDS));
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new AssertionError(e);
    }
  }
}
