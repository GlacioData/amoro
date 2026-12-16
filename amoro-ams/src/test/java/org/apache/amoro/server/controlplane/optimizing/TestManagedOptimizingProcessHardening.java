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

import static org.apache.amoro.server.controlplane.optimizing.OptimizingDerbyFixture.GROUP;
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

import org.apache.amoro.api.OptimizingTask;
import org.apache.amoro.api.OptimizingTaskResult;
import org.apache.amoro.controlplane.spi.CapabilityTag;
import org.apache.amoro.exception.PersistenceException;
import org.apache.amoro.optimizing.OptimizingType;
import org.apache.amoro.process.ProcessStatus;
import org.apache.amoro.server.controlplane.dispatch.TaskTimeoutReaper;
import org.apache.amoro.server.controlplane.envelope.ControlPhase;
import org.apache.amoro.server.controlplane.optimizing.ManagedOptimizingProcess.CommitReadiness;
import org.apache.amoro.server.controlplane.optimizing.ManagedOptimizingProcess.ExecutionReconcileOutcome;
import org.apache.amoro.server.controlplane.reconcile.TableTransitions;
import org.apache.amoro.server.optimizing.OptimizingTaskMeta;
import org.apache.amoro.server.optimizing.TaskRuntime.Status;
import org.apache.amoro.server.persistence.mapper.OptimizingProcessMapper;
import org.apache.amoro.server.persistence.mapper.TableRuntimeMapper;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.Collections;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;
import java.util.stream.Collectors;

class TestManagedOptimizingProcessHardening {
  @Test
  void oversizedOutputFailsImmediatelyEvenWithOtherTablesInMemory() {
    OptimizingDerbyFixture fixture = new OptimizingDerbyFixture(1);
    assertEquals(128L, fixture.budget.getLimitBytes());
    ManagedOptimizingProcess process = process(fixture, fixture.budget.getLimitBytes() + 1, null);
    process.activate(ControlPhase.EXECUTING, false, () -> {});
    assertTrue(fixture.budget.reservePayload(-1, 0, 16));
    OptimizingTask task = dispatch(process);
    long version = process.executionProgressVersion();

    assertTrue(process.complete(TOKEN, success(task), NOW + 1, 3));

    assertTrue(process.executionProgressVersion() > version);
    assertDrained(fixture, process);
    assertRejectedOutput(fixture, 129, 1);
    assertEquals(16, fixture.budget.getUsedBytes());
  }

  @Test
  void pressureAtExactCapacityRetriesOnceAndThenFails() {
    OptimizingDerbyFixture fixture = new OptimizingDerbyFixture(1);
    ManagedOptimizingProcess process = process(fixture, 128, null);
    process.activate(ControlPhase.EXECUTING, false, () -> {});
    assertTrue(fixture.budget.reservePayload(-1, 0, 1));
    OptimizingTask first = dispatch(process);
    assertTrue(process.complete(TOKEN, success(first), NOW + 1, 1));
    assertReleased(process);
    assertEquals(ControlPhase.EXECUTING, process.getPhase());
    assertEquals(Collections.singletonList(Status.PLANNED), fixture.statuses());
    assertRejectedOutput(fixture, 128, 1);
    assertNotNull(fixture.tasks.get(0).getTaskDescriptor().getInput());
    assertEquals(9, fixture.budget.getUsedBytes());

    OptimizingTask second = dispatch(process);
    assertEquals(2, attempt(second));
    assertFalse(process.complete(TOKEN, legacy(first), NOW + 2, 1));
    assertTrue(process.complete(TOKEN, success(second), NOW + 3, 1));
    assertDrained(fixture, process);
    assertRejectedOutput(fixture, 128, 2);
    assertEquals(1, fixture.budget.getUsedBytes());
  }

  @Test
  void cancellationStopsRetriesUnderTransientMemoryPressure() {
    OptimizingDerbyFixture fixture = new OptimizingDerbyFixture(1);
    ManagedOptimizingProcess process = process(fixture, 128, null);
    process.activate(ControlPhase.EXECUTING, false, () -> {});
    assertTrue(fixture.budget.reservePayload(-1, 0, 1));
    OptimizingTask task = dispatch(process);
    assertTrue(process.requestCancel(false));
    assertTrue(process.complete(TOKEN, success(task), NOW + 1, 3));
    assertReleased(process);
    assertEquals(Collections.singletonList(Status.FAILED), fixture.statuses());
    assertEquals(ControlPhase.DRAINING, process.getPhase());
    assertRejectedOutput(fixture, 128, 1);
    assertEquals(1, fixture.budget.getUsedBytes());
  }

  @Test
  void failedAttemptFenceAndOuterRollbackRestoreTheInputReservationOnce() {
    OptimizingDerbyFixture fixture = new OptimizingDerbyFixture(1);
    ManagedOptimizingProcess process = process(fixture, 4, null);
    process.activate(ControlPhase.EXECUTING, false, () -> {});
    OptimizingTask task = dispatch(process);
    long before = process.executionProgressVersion();
    IllegalStateException rollback = new IllegalStateException("injected rollback");
    PersistenceException failure =
        assertThrows(
            PersistenceException.class,
            () ->
                fixture.derby.transaction(
                    () -> {
                      fixture.derby.write(
                          OptimizingProcessMapper.class,
                          mapper ->
                              assertEquals(1, mapper.backfillTaskAttemptId(fixture.pid, 1, 2L)));
                      assertFalse(process.complete(TOKEN, success(task), NOW + 1, 0));
                      throw rollback;
                    }));
    assertEquals(rollback, failure.getCause());
    assertEquals(8, fixture.budget.getUsedBytes());
    assertEquals(before, process.executionProgressVersion());
    assertEquals(1, process.inFlightCount());
    assertTrue(process.complete(TOKEN, success(task), NOW + 2, 0));
    assertEquals(4, fixture.budget.getUsedBytes());
    assertReleased(process);
  }

  @Test
  void staleWorkerUsesTheLiveGroupLimitAndPersistsTimeoutRetries() {
    OptimizingDerbyFixture fixture = new OptimizingDerbyFixture(1);
    ManagedReadyProcessRing ring = new ManagedReadyProcessRing();
    OptimizingGroupCoordinator group = group(ring, fixture);
    ManagedOptimizingProcess process = fixture.managed(false, false);
    assertTrue(group.admit(process, null, () -> {}));
    dispatch(process);
    long beforeReset = process.executionProgressVersion();
    ring.resetStaleTasks(GROUP, TOKEN, THREAD);
    assertTrue(process.executionProgressVersion() > beforeReset);
    assertReleased(process);
    assertEquals(0, group.executingTaskCount());
    assertEquals(1, group.pendingTaskCount());
    assertEquals(Collections.singletonList(Status.PLANNED), fixture.statuses());
    assertEquals(1, timeoutRetries(fixture));
    assertEquals(8, fixture.budget.getUsedBytes());

    group.configure(new OptimizingGroupCoordinator.Config(1, 1, 3, 1, true, null));
    assertEquals(2, attempt(dispatch(process)));
    long beforeFailure = process.executionProgressVersion();
    ring.resetStaleTasks(GROUP, TOKEN, THREAD);
    assertTrue(process.executionProgressVersion() > beforeFailure);
    assertEquals(2, timeoutRetries(fixture));
    assertDrained(fixture, process);
    assertEquals(0, group.pendingTaskCount());
    assertEquals(0, group.executingTaskCount());
    long drained = process.executionProgressVersion();
    ring.resetStaleTasks(GROUP, TOKEN, THREAD);
    assertEquals(drained, process.executionProgressVersion());
    group.close();
  }

  @Test
  void staleAssignmentsAllFailWhenPartialCommitIsDeferred() {
    OptimizingDerbyFixture fixture = new OptimizingDerbyFixture(3);
    AtomicReference<CommitReadiness> readiness = new AtomicReference<>(CommitReadiness.DEFER);
    ManagedOptimizingProcess process = process(fixture, 8, true, readiness::get);
    process.activate(ControlPhase.EXECUTING, false, () -> {}, null, () -> 0);
    assertTrue(process.complete(TOKEN, success(dispatch(process)), NOW + 1, 0));
    dispatch(process);
    dispatch(process);

    assertTrue(process.resetStaleTasks(new TaskAssignments.Worker(TOKEN, THREAD)));
    assertEquals(Arrays.asList(Status.SUCCESS, Status.FAILED, Status.FAILED), fixture.statuses());
    assertReleased(process);
    assertTrue(process.isCommitDeferred());
    assertEquals(ControlPhase.EXECUTING, process.getPhase());
    readiness.set(CommitReadiness.READY);
    assertTrue(process.reconcileExecution(NOW + 2));
    assertEquals(ControlPhase.COMMITTING, process.getPhase());
    assertFalse(process.reconcileExecution(NOW + 3));
  }

  @Test
  void staleAssignmentsDrainOnceWhenPublicationIsImpossible() {
    OptimizingDerbyFixture fixture = new OptimizingDerbyFixture(2);
    ManagedOptimizingProcess process = fixture.managed(false, false);
    process.activate(ControlPhase.EXECUTING, false, () -> {}, null, () -> 0);
    dispatch(process);
    dispatch(process);
    assertTrue(process.resetStaleTasks(new TaskAssignments.Worker(TOKEN, THREAD)));
    assertReleased(process);
    assertEquals(ControlPhase.DRAINING, process.getPhase());
    assertFalse(process.reconcileExecution(NOW + 1));
    assertTrue(fixture.statuses().containsAll(Arrays.asList(Status.FAILED, Status.CANCELED)));
  }

  @Test
  void exhaustedTimeoutDrainsSiblingsOnlyOnce() {
    OptimizingDerbyFixture fixture = new OptimizingDerbyFixture(2);
    ManagedOptimizingProcess process = fixture.activate(false, false);
    dispatch(process);
    dispatch(process);
    TaskTimeoutReaper reaper = new TaskTimeoutReaper(0, 0);
    reaper.evict(process, NOW + 1, 0, TOKEN);
    assertReleased(process);
    assertEquals(Arrays.asList(Status.FAILED, Status.CANCELED), fixture.statuses());
    assertEquals(ControlPhase.DRAINING, process.getPhase());
    assertEquals(0, fixture.budget.getUsedBytes());
  }

  @Test
  void legacyResultIsAcceptedOnFirstAttempt() {
    OptimizingDerbyFixture fixture = new OptimizingDerbyFixture(1);
    ManagedOptimizingProcess process = fixture.activate(false, false);
    OptimizingTask first = dispatch(process);
    assertEquals(1, attempt(first));
    assertTrue(process.complete(TOKEN, legacy(first), NOW + 1, 0));
    assertReleased(process);
    assertEquals(ControlPhase.COMMITTING, process.getPhase());
    assertFalse(process.reconcileExecution(NOW + 2));
  }

  @Test
  void sameWorkerCannotCompleteANewAttemptWithALateLegacyResult() {
    OptimizingDerbyFixture fixture = new OptimizingDerbyFixture(1);
    ManagedOptimizingProcess process = fixture.activate(false, false);
    OptimizingTask first = dispatch(process);
    long beforeTimeout = process.executionProgressVersion();
    new TaskTimeoutReaper(0, 1).reap(process, NOW + 1, 1, ignored -> false);
    assertTrue(process.executionProgressVersion() > beforeTimeout);
    assertReleased(process);
    OptimizingTask second = dispatch(process);
    assertEquals(2, attempt(second));
    long version = process.executionProgressVersion();

    assertFalse(process.complete(TOKEN, legacy(first), NOW + 2, 0));
    assertFalse(process.complete(TOKEN, success(first), NOW + 2, 0));
    assertEquals(version, process.executionProgressVersion());
    assertEquals(Collections.singletonList(Status.ACKED), fixture.statuses());
    assertEquals(1, process.inFlightCount());
    assertTrue(process.complete(TOKEN, success(second), NOW + 3, 0));
    assertReleased(process);
    assertEquals(ControlPhase.COMMITTING, process.getPhase());
  }

  @Test
  void deferredCommitOnlyPublishesCommittedProgress() {
    OptimizingDerbyFixture fixture = new OptimizingDerbyFixture(1);
    AtomicReference<CommitReadiness> readiness = new AtomicReference<>(CommitReadiness.DEFER);
    ManagedOptimizingProcess process = process(fixture, 32, readiness::get);
    OptimizingGroupCoordinator group = group(new ManagedReadyProcessRing(), fixture);
    assertTrue(group.admit(process, null, () -> {}));
    OptimizingTask task = dispatch(process);
    assertEquals(ExecutionReconcileOutcome.WAITING_TASKS, process.reconcileExecutionOutcome(NOW));
    assertFalse(process.isCommitDeferred());
    long before = process.executionProgressVersion();
    IllegalStateException rollback = new IllegalStateException("injected rollback");
    PersistenceException failure =
        assertThrows(
            PersistenceException.class,
            () ->
                fixture.derby.transaction(
                    () -> {
                      assertTrue(process.complete(TOKEN, success(task), NOW + 1, 0));
                      throw rollback;
                    }));
    assertEquals(rollback, failure.getCause());
    assertEquals(before, process.executionProgressVersion());
    assertFalse(process.isCommitDeferred());
    assertEquals(8, fixture.budget.getUsedBytes());
    assertEquals(Collections.singletonList(Status.ACKED), fixture.statuses());
    assertEquals(1, process.inFlightCount());

    assertTrue(process.complete(TOKEN, success(task), NOW + 2, 0));
    assertReleased(process);
    assertEquals(ControlPhase.EXECUTING, process.getPhase());
    assertTrue(process.isCommitDeferred());
    long deferred = process.executionProgressVersion();
    assertTrue(deferred > before);
    assertEquals(
        ExecutionReconcileOutcome.COMMIT_DEFERRED, process.reconcileExecutionOutcome(NOW + 3));
    assertFalse(process.reconcileExecution(NOW + 4));
    assertFalse(group.reconcileExecution(fixture.pid));
    assertEquals(deferred, process.executionProgressVersion());

    readiness.set(CommitReadiness.READY);
    assertEquals(
        ExecutionReconcileOutcome.PHASE_CHANGED,
        group.reconcileExecutionOutcome(fixture.pid, NOW + 5));
    assertEquals(ControlPhase.COMMITTING, process.getPhase());
    assertFalse(process.isCommitDeferred());
    assertTrue(process.executionProgressVersion() > deferred);
    assertEquals(
        ExecutionReconcileOutcome.PHASE_CHANGED, process.reconcileExecutionOutcome(NOW + 6));
    assertFalse(group.reconcileExecution(fixture.pid));
    group.close();
  }

  @Test
  void pollDemandAccountsForTheWorkersSupportedCapabilities() throws InterruptedException {
    OptimizingDerbyFixture fixture = new OptimizingDerbyFixture(2);
    ManagedReadyProcessRing ring = new ManagedReadyProcessRing();
    ring.configure(GROUP, 1, null);
    assertTrue(
        ring.register(
            GROUP, fixture.managed(false, false), ControlPhase.EXECUTING, false, null, () -> {}));
    assertNotNull(pollCpu(ring, false));
    AtomicReference<Runnable> finish = new AtomicReference<>();
    assertNull(
        ring.poll(
            GROUP,
            Collections.singleton(CapabilityTag.GPU_VECTOR),
            true,
            "gpu",
            THREAD,
            0,
            (supported, start) -> {
              finish.set(start.get());
              return Long.MAX_VALUE;
            }));
    assertNotNull(finish.get());
    assertNotNull(pollCpu(ring, true));
    finish.get().run();
    ring.removeGroup(GROUP);
  }

  @Test
  void gpuPlanningDoesNotBlockCpuOverflowButCpuAndLegacyPlansDo() throws InterruptedException {
    OptimizingDerbyFixture fixture = new OptimizingDerbyFixture(2);
    ManagedReadyProcessRing ring = new ManagedReadyProcessRing();
    ring.configure(GROUP, 1, null);
    assertTrue(
        ring.register(
            GROUP, fixture.managed(false, false), ControlPhase.EXECUTING, false, null, () -> {}));
    assertNotNull(pollCpu(ring, false));
    assertNull(pollCpu(ring, false));
    Runnable gpu = ring.planningStarted(GROUP, CapabilityTag.GPU_VECTOR);
    Runnable cpu = ring.planningStarted(GROUP, CapabilityTag.CPU_GENERAL);
    Runnable otherCpu = ring.planningStarted(GROUP, CapabilityTag.CPU_GENERAL);
    assertNotNull(gpu);
    assertNull(pollCpu(ring, true));
    cpu.run();
    cpu.run();
    assertNull(pollCpu(ring, true));
    otherCpu.run();
    Runnable legacy = ring.planningStarted(GROUP);
    assertNull(pollCpu(ring, true));
    legacy.run();
    assertNotNull(pollCpu(ring, true));
    gpu.run();
    ring.removeGroup(GROUP);
  }

  private static OptimizingTask pollCpu(ManagedReadyProcessRing ring, boolean overflow)
      throws InterruptedException {
    return ring.poll(
        GROUP, Collections.singleton(CapabilityTag.CPU_GENERAL), overflow, TOKEN, THREAD, 0);
  }

  private static OptimizingGroupCoordinator group(
      ManagedReadyProcessRing ring, OptimizingDerbyFixture fixture) {
    return new OptimizingGroupCoordinator(
        GROUP,
        new OptimizingGroupCoordinator.Config(1, 1, 3, 3, true, null),
        new PlanningAdmissionCoordinator(fixture.budget, ring),
        ring,
        null,
        null,
        null,
        null,
        null);
  }

  private static ManagedOptimizingProcess process(
      OptimizingDerbyFixture fixture, long bytes, Supplier<CommitReadiness> readiness) {
    return process(fixture, bytes, false, readiness);
  }

  private static ManagedOptimizingProcess process(
      OptimizingDerbyFixture fixture,
      long bytes,
      boolean partial,
      Supplier<CommitReadiness> readiness) {
    assertTrue(
        fixture.budget.reservePayload(
            fixture.id.getId(),
            fixture.envelope.useManagedSpecGeneration(),
            8L * fixture.tasks.size()));
    return new ManagedOptimizingProcess(
        fixture.envelope,
        fixture.pid,
        OptimizingType.MAJOR,
        CapabilityTag.CPU_GENERAL,
        partial,
        false,
        fixture.quota,
        fixture.budget,
        fixture.tasks.stream().map(t -> new ManagedTask(t, 0, 0, 8)).collect(Collectors.toList()),
        ignored -> TaskCompletion.success("result", null, bytes),
        readiness);
  }

  private static OptimizingTask dispatch(ManagedOptimizingProcess process) {
    OptimizingTask task = process.poll(TOKEN, THREAD, NOW, 2);
    assertNotNull(task);
    assertTrue(process.ackLegacy(task.getTaskId(), TOKEN, THREAD));
    return task;
  }

  private static OptimizingTaskResult legacy(OptimizingTask task) {
    return new OptimizingTaskResult(task.getTaskId(), THREAD).setTaskOutput(new byte[] {1});
  }

  private static int timeoutRetries(OptimizingDerbyFixture fixture) {
    return fixture.derby.read(
        OptimizingProcessMapper.class,
        mapper -> mapper.selectTaskTimeoutRetryCount(fixture.pid, 1));
  }

  private static void assertRejectedOutput(
      OptimizingDerbyFixture fixture, long bytes, int attempts) {
    OptimizingTaskMeta meta =
        fixture.derby.read(
            OptimizingProcessMapper.class,
            mapper -> mapper.selectOptimizeTaskMeta(fixture.id.getId(), fixture.pid, 1));
    assertEquals(
        "Retained task output (" + bytes + " bytes) exceeds planning memory budget",
        meta.getFailReason());
    assertEquals(attempts, meta.getRetryNum());
    assertEquals(attempts, fixture.tasks.get(0).getRunTimes());
    assertNull(fixture.tasks.get(0).getTaskDescriptor().getOutput());
  }

  private static void assertDrained(
      OptimizingDerbyFixture fixture, ManagedOptimizingProcess process) {
    assertReleased(process);
    assertFalse(process.hasReadyTasks());
    assertEquals(Status.FAILED, fixture.tasks.get(0).getStatus());
    assertEquals(Collections.singletonList(Status.FAILED), fixture.statuses());
    assertEquals(ControlPhase.DRAINING, process.getPhase());
    assertEquals(
        ProcessStatus.FAILED,
        TableTransitions.persistedOutcome(
            fixture.derby.read(
                TableRuntimeMapper.class,
                mapper -> mapper.getState(fixture.id.getId(), TableTransitions.STATE_KEY))));
    assertNull(fixture.tasks.get(0).getTaskDescriptor().getInput());
    assertEquals(0, fixture.budget.getPayloadBytes(fixture.id.getId()));
  }

  private static void assertReleased(ManagedOptimizingProcess process) {
    assertEquals(0, process.ackedTasks());
    assertEquals(0, process.inFlightCount());
    assertTrue(process.inFlightTasks().isEmpty());
  }
}
