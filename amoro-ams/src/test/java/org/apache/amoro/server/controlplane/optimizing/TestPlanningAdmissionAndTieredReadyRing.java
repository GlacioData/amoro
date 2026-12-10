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
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import org.apache.amoro.api.OptimizingTask;
import org.apache.amoro.config.Configurations;
import org.apache.amoro.controlplane.spi.CapabilityTag;
import org.apache.amoro.controlplane.spi.TableActionClass;
import org.apache.amoro.optimizing.OptimizingType;
import org.apache.amoro.optimizing.TaskProperties;
import org.apache.amoro.server.AmoroManagementConf;
import org.apache.amoro.server.controlplane.dispatch.TaskTimeoutReaper;
import org.apache.amoro.server.controlplane.envelope.ControlPhase;
import org.apache.amoro.server.controlplane.envelope.TableControlEnvelope;
import org.apache.amoro.server.optimizing.sorter.QuotaOccupySorter;
import org.apache.amoro.server.optimizing.sorter.SorterFactory;
import org.apache.amoro.server.process.ProcessFactoryRouter;
import org.apache.amoro.server.table.DefaultTableRuntime;
import org.apache.amoro.utils.SerializationUtil;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.Collections;
import java.util.Comparator;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

class TestPlanningAdmissionAndTieredReadyRing {
  @Test
  void runtimeValidatesTheConfiguredCommitReconciliationTimeout() {
    Configurations config = new Configurations();
    config.set(AmoroManagementConf.OPTIMIZING_COMMIT_RECONCILE_TIMEOUT, Duration.ZERO);
    IllegalArgumentException rejected =
        assertThrows(
            IllegalArgumentException.class,
            () -> {
              try (OptimizingControlPlaneRuntime ignored =
                  new OptimizingControlPlaneRuntime(
                      config,
                      new ProcessFactoryRouter(Collections.emptyList()),
                      unused -> true,
                      new TaskTimeoutReaper(1000, 1000))) {
                // Release the runtime if it erroneously accepts the configuration.
              }
            });
    assertTrue(rejected.getMessage().contains("self-optimizing.commit-reconcile-timeout"));
  }

  @Test
  void skippedProcessFactoriesDoNotResurrectTheirOptimizingPlugins() {
    try (OptimizingControlPlaneRuntime controlPlane =
        new OptimizingControlPlaneRuntime(
            new org.apache.amoro.config.Configurations(),
            new org.apache.amoro.server.process.ProcessFactoryRouter(Collections.emptyList()),
            ignored -> true,
            new org.apache.amoro.server.controlplane.dispatch.TaskTimeoutReaper(1000, 1000))) {
      assertFalse(controlPlane.supports(org.apache.amoro.TableFormat.ICEBERG));
      assertFalse(controlPlane.supports(org.apache.amoro.TableFormat.PAIMON));
    }
  }

  @Test
  void vectorIndexIsDispatchedOnlyToACompatibleOptimizer() throws Exception {
    OptimizingDerbyFixture fixture = new OptimizingDerbyFixture(1);
    ManagedReadyProcessRing ring = configuredRing();
    ManagedOptimizingProcess indexBuild =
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
            bytes -> TaskCompletion.success("index", null));
    assertTrue(
        ring.register(
            OptimizingDerbyFixture.GROUP,
            indexBuild,
            ControlPhase.EXECUTING,
            false,
            null,
            () -> {}));

    assertNull(poll(ring, true, 0));
    assertEquals(0, indexBuild.inFlightCount());
    OptimizingTask gpuTask =
        ring.poll(
            OptimizingDerbyFixture.GROUP,
            Collections.singleton(CapabilityTag.GPU_VECTOR),
            false,
            OptimizingDerbyFixture.TOKEN,
            OptimizingDerbyFixture.THREAD,
            0);
    assertNotNull(gpuTask);
    assertEquals(fixture.pid, gpuTask.getTaskId().getProcessId());
    assertEquals(
        CapabilityTag.GPU_VECTOR.value(),
        gpuTask.getProperties().get(TaskProperties.CAPABILITY_TAG));
    assertTrue(
        SerializationUtil.simpleDeserialize(gpuTask.getTaskInput())
            instanceof OptimizingDerbyFixture.Input);
    assertEquals(1, indexBuild.inFlightCount());
  }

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
      assertEquals(0, planning.availableSlots("first"));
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
  void sameGroupConfigChangeInvalidatesPlanningPublication() {
    ManagedReadyProcessRing ready = configuredRing();
    PlanningMemoryBudget budget = new PlanningMemoryBudget(128);
    PlanningAdmissionCoordinator planning = new PlanningAdmissionCoordinator(budget, ready);
    planning.configure(OptimizingDerbyFixture.GROUP, 1);
    OptimizingDerbyFixture fixture = new OptimizingDerbyFixture(0);
    fixture.envelope.setConfigProfileId(1);
    assertEquals(16, planning.reserveAnalysis(fixture.envelope, 16));
    assertFalse(
        planning.plan(
            fixture.envelope,
            () -> true,
            () -> true,
            () -> {
              fixture.envelope.setConfigProfileId(2);
              return new PlanningAdmissionCoordinator.PlannedWork(
                  32,
                  (session, fence) -> {
                    throw new AssertionError("stale config reached durable publication");
                  });
            }));
    assertEquals(0, budget.getUsedBytes());
    assertEquals(1, planning.availableSlots(OptimizingDerbyFixture.GROUP));

    // Eliminating A -> B -> A profile ID reuse ABA via monotonic configVersion:
    fixture.envelope.setConfigProfileId(1);
    assertEquals(16, planning.reserveAnalysis(fixture.envelope, 16));
    assertFalse(
        planning.plan(
            fixture.envelope,
            () -> true,
            () -> true,
            () -> {
              fixture.envelope.setConfigProfileId(2);
              fixture.envelope.setConfigProfileId(1);
              return new PlanningAdmissionCoordinator.PlannedWork(
                  32,
                  (session, fence) -> {
                    throw new AssertionError(
                        "ABA configVersion change reached durable publication");
                  });
            }));
    assertEquals(0, budget.getUsedBytes());
    assertEquals(1, planning.availableSlots(OptimizingDerbyFixture.GROUP));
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
  void releasedUnchangedClaimWakesParkedPoller() throws Exception {
    ManagedReadyProcessRing ring = configuredRing();
    OptimizingDerbyFixture fixture = new OptimizingDerbyFixture(1);
    ManagedOptimizingProcess process = org.mockito.Mockito.spy(fixture.managed(false, false));
    CountDownLatch claimed = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    java.util.concurrent.atomic.AtomicInteger calls =
        new java.util.concurrent.atomic.AtomicInteger();
    org.mockito.Mockito.doAnswer(
            invocation -> {
              if (calls.getAndIncrement() == 0) {
                claimed.countDown();
                await(release);
                return null;
              }
              return invocation.callRealMethod();
            })
        .when(process)
        .poll(
            org.mockito.ArgumentMatchers.anyString(),
            org.mockito.ArgumentMatchers.anyInt(),
            org.mockito.ArgumentMatchers.anyLong(),
            org.mockito.ArgumentMatchers.anyInt());
    assertTrue(
        ring.register(
            OptimizingDerbyFixture.GROUP, process, ControlPhase.EXECUTING, false, null, () -> {}));
    ExecutorService workers = Executors.newFixedThreadPool(2);
    java.util.concurrent.atomic.AtomicReference<Thread> waiter =
        new java.util.concurrent.atomic.AtomicReference<>();
    try {
      Future<OptimizingTask> first = workers.submit(() -> poll(ring, false, 0));
      assertTrue(claimed.await(5, TimeUnit.SECONDS));
      Future<OptimizingTask> second =
          workers.submit(
              () -> {
                waiter.set(Thread.currentThread());
                return poll(ring, false, TimeUnit.SECONDS.toNanos(5));
              });
      long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(2);
      while ((waiter.get() == null || waiter.get().getState() != Thread.State.TIMED_WAITING)
          && System.nanoTime() < end) {
        Thread.sleep(1);
      }
      assertEquals(Thread.State.TIMED_WAITING, waiter.get().getState());
      release.countDown();
      assertNull(first.get(1, TimeUnit.SECONDS));
      assertNotNull(second.get(1, TimeUnit.SECONDS));
    } finally {
      release.countDown();
      workers.shutdownNow();
    }
  }

  @Test
  void appendFullCanPartiallyPublishWhenEnabled() {
    OptimizingDerbyFixture fixture = new OptimizingDerbyFixture(2);
    ManagedOptimizingProcess process =
        new ManagedOptimizingProcess(
            fixture.envelope,
            fixture.pid,
            TableActionClass.REWRITE_DATA,
            OptimizingType.FULL,
            CapabilityTag.CPU_GENERAL,
            true,
            false,
            fixture.quota,
            fixture.budget,
            java.util.Arrays.asList(
                new ManagedTask(fixture.tasks.get(0), 0, 0, 8),
                new ManagedTask(fixture.tasks.get(1), 0, 0, 8)),
            bytes -> TaskCompletion.success("result", null));
    process.activate(ControlPhase.EXECUTING, false, () -> {});
    OptimizingTask success = process.poll("worker", 1, 100, 2);
    OptimizingTask failure = process.poll("worker", 2, 100, 2);
    assertTrue(process.ackLegacy(success.getTaskId(), "worker", 1));
    assertTrue(process.ackLegacy(failure.getTaskId(), "worker", 2));
    assertTrue(process.complete("worker", OptimizingDerbyFixture.success(success), 200, 0));
    assertTrue(
        process.complete(
            "worker",
            new org.apache.amoro.api.OptimizingTaskResult(failure.getTaskId(), 2)
                .setErrorMessage("One append task failed"),
            200,
            0));
    assertEquals(ControlPhase.COMMITTING, process.getPhase());
    assertEquals(
        java.util.Arrays.asList(
            org.apache.amoro.server.optimizing.TaskRuntime.Status.SUCCESS,
            org.apache.amoro.server.optimizing.TaskRuntime.Status.FAILED),
        fixture.statuses());
  }

  @Test
  void dynamicTableQuotaAndWorkerAssignmentLookup() throws Exception {
    ManagedReadyProcessRing ring = configuredRing();
    java.util.concurrent.atomic.AtomicLong cores = new java.util.concurrent.atomic.AtomicLong(2);
    ring.configure(OptimizingDerbyFixture.GROUP, 1, null, cores::get);
    OptimizingDerbyFixture fixture = register(ring, 4);
    fixture.envelope.setTargetQuota(2);
    ring.rankChanged(fixture.pid);
    assertNotNull(poll(ring, false, 0));
    assertNotNull(poll(ring, false, 0));
    assertNull(poll(ring, false, 0));
    ring.resetStaleTasks(OptimizingDerbyFixture.GROUP, "unrelated", OptimizingDerbyFixture.THREAD);
    assertEquals(2, ring.get(fixture.pid).inFlightCount());
    assertTrue(
        ring.get(fixture.pid)
            .ackLegacy(
                fixture.tasks.get(0).getTaskId(),
                OptimizingDerbyFixture.TOKEN,
                OptimizingDerbyFixture.THREAD));
    ring.resetStaleTasks(
        OptimizingDerbyFixture.GROUP, OptimizingDerbyFixture.TOKEN, OptimizingDerbyFixture.THREAD);
    assertEquals(1, ring.get(fixture.pid).inFlightCount());
    assertTrue(
        ring.get(fixture.pid)
            .ackLegacy(
                fixture.tasks.get(1).getTaskId(),
                OptimizingDerbyFixture.TOKEN,
                OptimizingDerbyFixture.THREAD));
    ring.resetStaleTasks(
        OptimizingDerbyFixture.GROUP, OptimizingDerbyFixture.TOKEN, OptimizingDerbyFixture.THREAD);
    assertEquals(0, ring.get(fixture.pid).inFlightCount());
    fixture.envelope.setTargetQuota(0.5);
    ring.rankChanged(fixture.pid);
    assertNotNull(poll(ring, false, 0));
    assertNull(poll(ring, false, 0));
    cores.set(4);
    assertNotNull(poll(ring, false, 0));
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

  @Test
  void blockerClearMidPollRetriesCandidateImmediatelyViaEligibilityVersion() throws Exception {
    ManagedReadyProcessRing ring = configuredRing();
    OptimizingDerbyFixture fixture = new OptimizingDerbyFixture(1);
    ManagedOptimizingProcess process = fixture.managed(false, false);
    // Start unblocked so the process enters the tier, then gate poll() once to simulate a blocker
    // arriving right before process.poll() runs, placing the candidate in skippedVersions.
    ManagedOptimizingProcess spied = org.mockito.Mockito.spy(process);
    CountDownLatch returnedNullOnce = new CountDownLatch(1);
    java.util.concurrent.atomic.AtomicBoolean blockNextPoll =
        new java.util.concurrent.atomic.AtomicBoolean(true);
    org.mockito.Mockito.doAnswer(
            invocation -> {
              if (blockNextPoll.getAndSet(false)) {
                fixture.envelope.setDispatchBlocked(true);
                try {
                  return invocation.callRealMethod();
                } finally {
                  returnedNullOnce.countDown();
                }
              }
              return invocation.callRealMethod();
            })
        .when(spied)
        .poll(
            org.mockito.ArgumentMatchers.anyString(),
            org.mockito.ArgumentMatchers.anyInt(),
            org.mockito.ArgumentMatchers.anyLong(),
            org.mockito.ArgumentMatchers.anyInt());
    assertTrue(
        ring.register(
            OptimizingDerbyFixture.GROUP, spied, ControlPhase.EXECUTING, false, null, () -> {}));
    ExecutorService executor = Executors.newSingleThreadExecutor();
    try {
      Future<OptimizingTask> poller =
          executor.submit(() -> poll(ring, false, TimeUnit.SECONDS.toNanos(5)));
      assertTrue(returnedNullOnce.await(2, TimeUnit.SECONDS));
      fixture.envelope.setDispatchBlocked(false);
      ring.rankChanged(fixture.pid);
      OptimizingTask task = poller.get(2, TimeUnit.SECONDS);
      assertNotNull(task);
      assertEquals(fixture.pid, task.getTaskId().getProcessId());
    } finally {
      executor.shutdownNow();
    }
  }

  @Test
  void completedTaskOutputReservesDecodedBytesInPlanningMemoryBudgetAndReleasesOnCancelAndDetach() {
    PlanningMemoryBudget budget = new PlanningMemoryBudget(1024);
    OptimizingDerbyFixture fixture = new OptimizingDerbyFixture(2);
    long tableId = fixture.id.getId();
    long generation = fixture.envelope.useManagedSpecGeneration();
    assertTrue(budget.reservePayload(tableId, generation, 16L));
    ManagedOptimizingProcess process =
        new ManagedOptimizingProcess(
            fixture.envelope,
            fixture.pid,
            TableActionClass.REWRITE_DATA,
            OptimizingType.MINOR,
            CapabilityTag.CPU_GENERAL,
            false,
            false,
            fixture.quota,
            budget,
            java.util.Arrays.asList(
                new ManagedTask(fixture.tasks.get(0), 0, 0, 8),
                new ManagedTask(fixture.tasks.get(1), 0, 0, 8)),
            null);
    process.activate(ControlPhase.EXECUTING, false, () -> {});
    byte[] encodedOutput =
        org.apache.amoro.server.persistence.OptimizingPayloadCodec.encode("decoded-output");
    long expectedOutputBytes =
        org.apache.amoro.server.persistence.OptimizingPayloadCodec.uncompressedSize(encodedOutput);
    assertTrue(expectedOutputBytes > 0L);

    OptimizingTask first =
        process.poll(OptimizingDerbyFixture.TOKEN, OptimizingDerbyFixture.THREAD, 100, 2);
    assertNotNull(first);
    assertTrue(
        process.ackLegacy(
            first.getTaskId(), OptimizingDerbyFixture.TOKEN, OptimizingDerbyFixture.THREAD));
    assertTrue(
        process.complete(
            OptimizingDerbyFixture.TOKEN,
            new org.apache.amoro.api.OptimizingTaskResult(
                    first.getTaskId(), OptimizingDerbyFixture.THREAD)
                .setSummary(first.getProperties())
                .setTaskOutput(encodedOutput),
            200,
            0));
    assertEquals(8L + expectedOutputBytes, budget.getPayloadBytes(tableId));
    assertEquals(8L + expectedOutputBytes, budget.getUsedBytes());

    assertTrue(process.requestCancel(false));
    assertTrue(process.reconcileCancellation(300, null));
    assertEquals(0L, budget.getUsedBytes());
    process.detach();
    assertEquals(0L, budget.getUsedBytes());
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
