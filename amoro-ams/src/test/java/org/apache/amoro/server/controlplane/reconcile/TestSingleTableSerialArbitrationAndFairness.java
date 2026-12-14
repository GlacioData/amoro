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

import static org.apache.amoro.server.controlplane.reconcile.LifecycleCheckpoint.actionKey;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import org.apache.amoro.Action;
import org.apache.amoro.AmoroTable;
import org.apache.amoro.ServerTableIdentifier;
import org.apache.amoro.TableFormat;
import org.apache.amoro.config.Configurations;
import org.apache.amoro.controlplane.spi.ActionDescriptor;
import org.apache.amoro.controlplane.spi.ActionEvalContext;
import org.apache.amoro.controlplane.spi.ActionPlanContext;
import org.apache.amoro.controlplane.spi.ActionUrgency;
import org.apache.amoro.controlplane.spi.CapabilityTag;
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
import org.apache.amoro.exception.RuntimeStateConflictException;
import org.apache.amoro.metrics.Counter;
import org.apache.amoro.metrics.MetricKey;
import org.apache.amoro.metrics.MetricRegistry;
import org.apache.amoro.process.ExecuteEngine;
import org.apache.amoro.process.ProcessStatus;
import org.apache.amoro.process.ProcessStatusInfo;
import org.apache.amoro.server.controlplane.TestUnifiedThreeChannelExecution.Derby;
import org.apache.amoro.server.controlplane.commit.FencedCommitCoordinator;
import org.apache.amoro.server.controlplane.dispatch.ReadyProcessRing;
import org.apache.amoro.server.controlplane.dispatch.TaskTimeoutReaper;
import org.apache.amoro.server.controlplane.envelope.ControlPhase;
import org.apache.amoro.server.controlplane.envelope.TableControlEnvelope;
import org.apache.amoro.server.controlplane.optimizing.ManagedProcessFinalizer;
import org.apache.amoro.server.controlplane.optimizing.ManagedReadyProcessRing;
import org.apache.amoro.server.controlplane.optimizing.OptimizingGroupCoordinator;
import org.apache.amoro.server.controlplane.optimizing.OptimizingRecoveryCoordinator;
import org.apache.amoro.server.controlplane.optimizing.OwnerReconciler;
import org.apache.amoro.server.controlplane.optimizing.PlanningAdmissionCoordinator;
import org.apache.amoro.server.controlplane.optimizing.PlanningMemoryBudget;
import org.apache.amoro.server.controlplane.persistence.ActionLaneEntry;
import org.apache.amoro.server.controlplane.persistence.ActionLaneStore;
import org.apache.amoro.server.controlplane.persistence.CommitReceiptStore;
import org.apache.amoro.server.controlplane.persistence.VersionPinStore;
import org.apache.amoro.server.controlplane.reconcile.ActionArbiter.ActionCandidate;
import org.apache.amoro.server.controlplane.reconcile.LifecycleCheckpoint.ActionScheduleState;
import org.apache.amoro.server.controlplane.scheduler.AsyncExternalActionTracker;
import org.apache.amoro.server.controlplane.scheduler.BoundedAsyncStagePools;
import org.apache.amoro.server.controlplane.scheduler.LocalMaintenanceExecutor;
import org.apache.amoro.server.controlplane.scheduler.SingleFlightMailBoxScheduler;
import org.apache.amoro.server.process.TableProcessMeta;
import org.apache.amoro.server.table.DefaultTableRuntime;
import org.apache.amoro.server.table.DefaultTableRuntimeFactory;
import org.apache.amoro.server.table.DefaultTableRuntimeStore;
import org.apache.amoro.table.TableProperties;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BooleanSupplier;

/** Exercises admission against the same durable cursor that the next reconciliation will read. */
@Isolated
class TestSingleTableSerialArbitrationAndFairness {
  @RegisterExtension static final Derby DB = new Derby();
  private static final long EPOCH = 11L;
  private static final AtomicLong IDS = new AtomicLong(460_000L);
  private static final TableVersionStamp VERSION = TableVersionStamp.singleDomain(41L, 100L);
  private static final ExecutionRequirement LOCAL = ExecutionRequirement.localMaintenance(1);
  private static final ExecutionRequirement REMOTE =
      ExecutionRequirement.externalAsyncEngine("spark");
  private static final ActionDescriptor REWRITE =
      ActionDescriptor.builder(TableActionClass.REWRITE_DATA, "rewrite-data", ActionUrgency.REWRITE)
          .build();
  private static final ActionDescriptor INDEX =
      ActionDescriptor.builder(TableActionClass.BUILD_INDEX, "build-index", ActionUrgency.INDEX)
          .requiredCapability(CapabilityTag.GPU_VECTOR)
          .build();
  // Deliberately give the later deadline both the higher urgency and the first evaluation.
  private static final ActionDescriptor EARLY =
      ActionDescriptor.builder(
              TableActionClass.RECLAIM_STORAGE, "clean-orphans", ActionUrgency.LOW_GC)
          .build();
  private static final ActionDescriptor LATE =
      ActionDescriptor.builder(
              TableActionClass.EXPIRE_VERSIONS,
              "expire-snapshots",
              ActionUrgency.NORMAL_MAINTENANCE)
          .build();

  @BeforeAll
  static void setUp() {
    Action.register(EARLY.getActionName());
    Action.register(LATE.getActionName());
  }

  @Test
  void onlyThePlanningOwnerMayPublishAndTransferTheSingleSlot() {
    try (Harness h = new Harness()) {
      long planning = IDS.getAndIncrement();
      long published = IDS.getAndIncrement();
      ActionArbiter arbiter = new ActionArbiter();
      ActionLaneEntry owner = ActionArbiter.planningLaneEntry(planning, EARLY, LOCAL);
      ActionLaneEntry rival = ActionArbiter.planningLaneEntry(published, LATE, REMOTE);
      h.lanes.registerLane(h.id, owner, EPOCH);
      ActionPlanContext context =
          ActionPlanContext.builder(h.runtime, EARLY)
              .processId(planning)
              .admittedRequirement(LOCAL)
              .build();
      TableActionPlan plan = localPlan(EARLY, published, false);
      assertEquals(
          ActionArbiter.PublishStatus.ACTIVE_CONFLICT,
          arbiter.publishOwnedPlan(context, plan, Collections.emptyList()).getStatus());
      assertTrue(
          arbiter
              .publishOwnedPlan(context, plan, Collections.singletonList(rival))
              .isActiveConflict());
      assertTrue(
          arbiter.publishOwnedPlan(context, plan, Arrays.asList(owner, rival)).isActiveConflict());
      assertTrue(
          arbiter.publishOwnedPlan(planning, plan, null, h.activeLanes()).isReplanRequired());
      assertTrue(
          arbiter.publishOwnedPlan(planning, plan, REMOTE, h.activeLanes()).isReplanRequired());
      assertThrows(
          RuntimeStateConflictException.class,
          () -> new ActionLaneStore().registerLane(h.id, rival, EPOCH));
      h.assertOnlyOwner(planning);
      assertConflict(arbiter, h.activeLanes(), LATE, REMOTE, 1L);
      ActionArbiter.PublishValidation validation =
          arbiter.publishOwnedPlan(context, plan, h.activeLanes());
      assertTrue(validation.isAdmitted());
      assertTrue(validation.requiresPidMigration());
      h.lanes.replaceLaneProcessId(h.id, planning, validation.getMigratedLane(), EPOCH);
      h.assertOnlyOwner(published);
      assertConflict(arbiter, h.activeLanes(), EARLY, LOCAL, 2L);
      assertTrue(arbiter.publishOwnedPlan(context, plan, h.activeLanes()).isActiveConflict());
      assertThrows(
          RuntimeStateConflictException.class, () -> h.lanes.registerLane(h.id, owner, EPOCH));
      h.assertOnlyOwner(published);
      h.lanes.removeLane(h.id, published, EPOCH);
      assertTrue(h.activeLanes().isEmpty());
    }
  }

  private static void assertConflict(
      ActionArbiter arbiter,
      List<ActionLaneEntry> lanes,
      ActionDescriptor action,
      ExecutionRequirement requirement,
      long now) {
    ActionArbiter.AdmissionDecision decision =
        arbiter.admitNewAction(
            Collections.singletonList(ActionCandidate.of(action, requirement, 0L)),
            false,
            lanes,
            Collections.emptyList(),
            Collections.emptyList(),
            now);
    assertFalse(decision.isAdmitted());
    assertEquals(ActionArbiter.RejectionReason.ACTIVE_CONFLICT, decision.getTableRejectionReason());
  }

  @Test
  void fiftyMinuteRewritePreservesDueOrderAcrossFailureBackoffAndRetry() throws Exception {
    try (Harness h = new Harness()) {
      MetricRegistry registry = new MetricRegistry();
      h.metrics.register(registry);
      MetricKey key =
          new MetricKey(
              LifecycleMetrics.AMS_LIFECYCLE_MAINTENANCE_STARVATION_PROMOTIONS_TOTAL,
              Collections.emptyMap());
      assertEquals(
          "ams_lifecycle_maintenance_starvation_promotions_total", key.getDefine().getName());
      Counter promotions = (Counter) registry.getMetrics().get(key);
      assertNotNull(promotions);
      long release = System.currentTimeMillis();
      long midnight = release - TimeUnit.MINUTES.toMillis(50);
      long five = midnight + TimeUnit.MINUTES.toMillis(5);
      long ten = midnight + TimeUnit.MINUTES.toMillis(10);
      long optimizingPid = IDS.getAndIncrement();
      ActionArbiter arbiter =
          new ActionArbiter(
              h.plugin.conflictPolicy(TableFormat.ICEBERG), Duration.ofMinutes(30), h.metrics);
      ActionLaneEntry rewrite =
          new ActionLaneEntry(
              optimizingPid,
              REWRITE.getActionClass(),
              REWRITE.getActionName(),
              REWRITE.getUrgency(),
              "AMORO",
              null,
              midnight);
      h.lanes.registerLane(h.id, rewrite, EPOCH);
      // Neither deadline was observed while the optimizer held the slot.
      h.save(
          LifecycleCheckpoint.initial(h.envelope)
              .withActionSchedule(
                  actionKey(EARLY), ActionArbiter.onEvaluatedNotNecessary(null, five))
              .withActionSchedule(
                  actionKey(LATE), ActionArbiter.onEvaluatedNotNecessary(null, ten)));
      assertConflict(arbiter, h.activeLanes(), EARLY, LOCAL, five);
      assertConflict(arbiter, h.activeLanes(), LATE, LOCAL, ten);
      assertConflict(arbiter, h.activeLanes(), EARLY, LOCAL, release - 1);
      assertEquals(0L, promotions.getCount());
      h.lanes.removeLane(h.id, optimizingPid, EPOCH);

      h.enable(REWRITE, LATE, EARLY);
      AtomicBoolean failFirst = new AtomicBoolean(true);
      List<String> evaluated = new ArrayList<>();
      when(h.plugin.evaluateAll(any()))
          .thenAnswer(
              call -> {
                ActionEvalContext request = call.getArgument(0);
                evaluated.add(request.getActionKey());
                if (request.getActionClass() == TableActionClass.REWRITE_DATA) {
                  return Collections.singletonList(
                      TableActionEvaluation.necessary(REWRITE, VERSION, VERSION));
                }
                return necessary(
                    request.getActionClass() == EARLY.getActionClass() ? EARLY : LATE, LOCAL);
              });
      when(h.plugin.plan(any()))
          .thenAnswer(
              call -> {
                ActionPlanContext ctx = call.getArgument(0);
                return localPlan(
                    ctx.getDescriptor(),
                    ctx.getProcessId(),
                    ctx.getDescriptor().equals(EARLY) && failFirst.getAndSet(false));
              });
      h.recover();
      h.beginEvaluation();
      h.step();
      long first = h.assertExecuting(EARLY, LOCAL);
      assertTrue(evaluated.contains(actionKey(EARLY)));
      assertTrue(evaluated.contains(actionKey(LATE)));
      assertTrue(evaluated.contains(actionKey(REWRITE)));
      assertEquals(1L, promotions.getCount());
      h.finish(first, ProcessStatus.FAILED);
      ActionScheduleState failed = h.schedule(EARLY);
      ActionScheduleState waiting = h.schedule(LATE);
      assertEquals(five, failed.getFirstDueAtMs());
      assertEquals(ten, waiting.getFirstDueAtMs());
      assertEquals(1, failed.getConsecutiveFailures());
      long retry = failed.getBackoffUntilMs();
      assertTrue(retry > System.currentTimeMillis());
      assertEquals(five, failed.getNextDueAtMs());
      assertEquals(retry, ActionArbiter.eligibleAtMs(failed));
      assertEquals(retry + 1, ActionArbiter.eligibleAtMs(failed.withNextDueAtMs(retry + 1)));
      assertEquals(ten, ActionArbiter.nextScheduleWakeupAtMs(Arrays.asList(failed, waiting)));

      evaluated.clear();
      h.beginEvaluation();
      h.step();
      assertFalse(evaluated.contains(actionKey(EARLY)), "backoff must precede slow evaluateAll");
      assertTrue(evaluated.contains(actionKey(LATE)));
      long second = h.assertExecuting(LATE, LOCAL);
      assertEquals(2L, promotions.getCount());
      h.finish(second, ProcessStatus.SUCCESS);
      assertEquals(failed, h.schedule(EARLY));
      assertEquals(0L, h.schedule(LATE).getFirstDueAtMs());

      assertTrue(ActionArbiter.shouldSkipDueToBackoff(failed, retry - 1));
      assertFalse(ActionArbiter.shouldSkipDueToBackoff(failed, retry));
      // Use the durable deadline. The optimizer is still eligible and has higher urgency.
      evaluated.clear();
      h.await(() -> System.currentTimeMillis() >= retry);
      h.beginEvaluation();
      h.step();
      assertTrue(evaluated.contains(actionKey(EARLY)));
      assertTrue(evaluated.contains(actionKey(REWRITE)));
      long third = h.assertExecuting(EARLY, LOCAL);
      assertNotEquals(first, third);
      assertEquals(
          five,
          h.controller.checkpoint.getActionSchedules().get(actionKey(EARLY)).getFirstDueAtMs());
      assertEquals(3L, promotions.getCount());
      h.finish(third, ProcessStatus.SUCCESS);
      ActionScheduleState succeeded = h.schedule(EARLY);
      assertEquals(0L, succeeded.getFirstDueAtMs());
      assertEquals(0L, succeeded.getBackoffUntilMs());
      assertEquals(0, succeeded.getConsecutiveFailures());
      assertTrue(succeeded.getLastSuccessAtMs() >= retry);
    }
  }

  @ParameterizedTest
  @CsvSource({"local,spark", "spark,local", "spark,other-engine"})
  void publicationDriftReturnsReservationAndRearbitrates(String admitted, String planned)
      throws Exception {
    try (Harness h = new Harness()) {
      ExecutionRequirement requirement = requirement(admitted);
      h.enable(EARLY);
      when(h.plugin.evaluateAll(any())).thenReturn(necessary(EARLY, requirement));
      AtomicLong rejected = new AtomicLong();
      when(h.plugin.plan(any()))
          .thenAnswer(
              call -> {
                ActionPlanContext ctx = call.getArgument(0);
                assertEquals(requirement, ctx.getAdmittedRequirement());
                h.assertPlanning(ctx);
                if (rejected.compareAndSet(0L, ctx.getProcessId())) {
                  if (requirement.getMode() == ExecutionMode.LOCAL_AMS_MAINTENANCE) {
                    assertEquals(
                        h.pools.localMaintenanceCapacity() - 1,
                        h.pools.localMaintenanceAvailableSlots());
                  } else {
                    assertThrows(RejectedExecutionException.class, h.pools::reserveTimerSlot);
                  }
                  TableActionPlan drift = plan(ctx, requirement(planned));
                  assertEquals(
                      ActionArbiter.PublishStatus.REPLAN_REQUIRED,
                      new ActionArbiter()
                          .publishOwnedPlan(ctx, drift, h.activeLanes())
                          .getStatus());
                  return drift;
                }
                return plan(ctx, requirement);
              });
      h.recover();
      h.beginEvaluation();
      h.step();
      assertTrue(rejected.get() > 0L);
      assertNull(DB.process(rejected.get()));
      assertEquals(ControlPhase.EVALUATING, h.saved().getPhase());
      h.assertReleased();
      h.step();
      long pid = h.assertExecuting(EARLY, requirement);
      verify(h.plugin, times(2)).evaluateAll(any());
      assertNotEquals(rejected.get(), pid);
      h.finish(pid, ProcessStatus.SUCCESS);
      assertNull(DB.process(rejected.get()));
    }
  }

  @ParameterizedTest
  @CsvSource({"local,spark", "spark,local"})
  void restartDiscardsUnpublishedPlanningWithoutReconstructingItsRequirement(
      String crashed, String next) throws Exception {
    try (Harness h = new Harness()) {
      long orphan = IDS.getAndIncrement();
      h.envelope.reconcileVersions(41L, -1L);
      h.save(LifecycleCheckpoint.initial(h.envelope).planning(orphan, EARLY, VERSION, false));
      new ActionLaneStore()
          .registerLane(
              h.id, ActionArbiter.planningLaneEntry(orphan, EARLY, requirement(crashed)), EPOCH);
      new VersionPinStore()
          .addPin(h.id, VersionPin.of(orphan, EARLY.getActionClass(), 41L, 100L, 1L), EPOCH);
      assertEquals(ControlPhase.PLANNING, h.saved().getPhase());
      assertNull(h.saved().getMode());
      h.assertOnlyOwner(orphan);
      assertEquals(orphan, h.activePins().get(0).getProcessId());
      assertNull(DB.process(orphan));

      ExecutionRequirement fresh = requirement(next);
      h.enable(EARLY);
      when(h.plugin.evaluateAll(any())).thenReturn(necessary(EARLY, fresh));
      when(h.plugin.plan(any()))
          .thenAnswer(
              call -> {
                ActionPlanContext ctx = call.getArgument(0);
                assertEquals(fresh, ctx.getAdmittedRequirement());
                assertNotEquals(orphan, ctx.getProcessId());
                h.assertPlanning(ctx);
                return plan(ctx, fresh);
              });
      h.recover();
      verify(h.plugin, never()).plan(any());
      h.assertIdle();
      assertFalse(h.envelope.hasVersionChanged());
      h.beginEvaluation();
      h.step();
      h.finish(h.assertExecuting(EARLY, fresh), ProcessStatus.SUCCESS);
      assertNull(DB.process(orphan));
      verify(h.plugin).evaluateAll(any());
      verify(h.plugin).plan(any());
    }
  }

  @Test
  void mailboxWakesOnPeriodicDeadlineWithoutAnyNewSnapshot() throws Exception {
    try (Harness h = new Harness()) {
      h.enable(EARLY);
      h.envelope.reconcileVersions(41L, -1L);
      h.save(
          LifecycleCheckpoint.initial(h.envelope)
              .withActionSchedule(
                  actionKey(EARLY),
                  ActionArbiter.onEvaluatedNotNecessary(null, System.currentTimeMillis() - 1)));
      List<Long> checks = new CopyOnWriteArrayList<>();
      when(h.plugin.evaluateAll(any()))
          .thenAnswer(
              call -> {
                ActionEvalContext ctx = call.getArgument(0);
                checks.add(ctx.getEvaluateTimeMillis());
                if (checks.size() == 2) {
                  return necessary(EARLY, LOCAL);
                }
                return Collections.singletonList(
                    TableActionEvaluation.notNecessary(
                        VERSION, checks.size() == 1 ? 250L : 60_000L));
              });
      AtomicLong pid = new AtomicLong();
      when(h.plugin.plan(any()))
          .thenAnswer(
              call -> {
                ActionPlanContext ctx = call.getArgument(0);
                pid.set(ctx.getProcessId());
                return plan(ctx, LOCAL);
              });
      h.recover();
      assertFalse(h.envelope.hasVersionChanged());
      h.scheduler = new SingleFlightMailBoxScheduler(1, h.controller::reconcile);
      assertTrue(h.scheduler.registerAndWake(h.envelope));
      h.await(() -> pid.get() > 0 && h.completed(pid.get()) && h.controller.isIdleAndSettled());
      assertEquals(2, checks.size());
      assertTrue(checks.get(1) >= checks.get(0) + 250L);
      assertEquals(41L, h.envelope.getObservedVersionId());
      assertFalse(h.envelope.hasVersionChanged());
      assertEquals(ProcessStatus.SUCCESS, DB.process(pid.get()).getStatus());
      assertTrue(h.schedule(EARLY).getLastSuccessAtMs() >= checks.get(1));
      h.assertIdle();
    }
  }

  private enum Gap {
    NO_GROUP,
    ZERO_CORES,
    CPU_ONLY,
    OPTIMIZING_DISABLED
  }

  @ParameterizedTest
  @CsvSource({
    "NO_GROUP,local", "NO_GROUP,spark",
    "ZERO_CORES,local", "ZERO_CORES,spark",
    "CPU_ONLY,local", "CPU_ONLY,spark",
    "OPTIMIZING_DISABLED,local", "OPTIMIZING_DISABLED,spark"
  })
  void maintenanceNeedsNoOptimizerGrant(Gap gap, String channel) throws Exception {
    try (Harness h = new Harness(gap)) {
      ExecutionRequirement requirement = requirement(channel);
      h.enable(INDEX, EARLY);
      AtomicBoolean maintenanceEnabled = new AtomicBoolean(false);
      when(h.plugin.evaluateAll(any()))
          .thenAnswer(
              call -> {
                ActionEvalContext ctx = call.getArgument(0);
                if (ctx.getActionClass() == TableActionClass.BUILD_INDEX) {
                  return necessary(
                      INDEX, ExecutionRequirement.optimizerTasks(CapabilityTag.GPU_VECTOR));
                }
                return maintenanceEnabled.get()
                    ? necessary(EARLY, requirement)
                    : Collections.singletonList(TableActionEvaluation.notNecessary(VERSION));
              });
      when(h.plugin.plan(any()))
          .thenAnswer(
              call -> {
                ActionPlanContext ctx = call.getArgument(0);
                assertEquals(EARLY, ctx.getDescriptor());
                assertEquals(requirement, ctx.getAdmittedRequirement());
                return plan(ctx, requirement);
              });
      h.recover();
      assertEquals(gap != Gap.OPTIMIZING_DISABLED, h.runtime.getOptimizingConfig().isEnabled());
      if (gap == Gap.NO_GROUP) {
        assertNull(h.runtime.getGroupName());
        assertNull(h.envelope.getGroupName());
        assertNull(h.controller.group);
      } else if (gap == Gap.OPTIMIZING_DISABLED) {
        assertEquals(1L, h.group.onlineCores());
      } else {
        // Let the GPU action register demand first. Neither a CPU-only worker nor a
        // GPU-capable worker in a zero-core group can obtain its planning grant.
        h.beginEvaluation();
        h.step();
        assertEquals(ControlPhase.IDLE, h.saved().getPhase());
        assertEquals(CapabilityTag.GPU_VECTOR, h.saved().getAction().getRequiredCapability());
        assertEquals(gap == Gap.ZERO_CORES ? 0L : 1L, h.group.onlineCores());
        CapabilityTag worker =
            gap == Gap.CPU_ONLY ? CapabilityTag.CPU_GENERAL : CapabilityTag.GPU_VECTOR;
        assertNull(
            h.group.pollTask(
                Collections.singleton(worker), "worker", 1, TimeUnit.MILLISECONDS.toNanos(10)));
        assertFalse(h.group.hasPlanningGrant(h.id));
        h.assertReleased();
      }
      maintenanceEnabled.set(true);
      h.request.set(true);
      h.beginEvaluation();
      h.step();
      long pid = h.assertExecuting(EARLY, requirement);
      h.finish(pid, ProcessStatus.SUCCESS);
      assertEquals(
          channel.equals("local") ? "LOCAL_AMS" : "spark", DB.process(pid).getExecutionEngine());
      assertTrue(h.schedule(EARLY).getLastSuccessAtMs() > 0L);
      verify(h.plugin).plan(any());
    }
  }

  private static ExecutionRequirement requirement(String channel) {
    return "local".equals(channel) ? LOCAL : ExecutionRequirement.externalAsyncEngine(channel);
  }

  private static List<TableActionEvaluation> necessary(
      ActionDescriptor descriptor, ExecutionRequirement req) {
    return Collections.singletonList(
        TableActionEvaluation.necessaryWithRequirement(descriptor, VERSION, VERSION, req));
  }

  private static TableActionPlan plan(ActionPlanContext ctx, ExecutionRequirement req) {
    if (req.getMode() == ExecutionMode.LOCAL_AMS_MAINTENANCE) {
      return localPlan(ctx.getDescriptor(), ctx.getProcessId(), false);
    }
    return TableActionPlan.externalAsyncEngine(
        ctx.getDescriptor(),
        VERSION,
        ctx.getProcessId(),
        ExternalAsyncJobSpec.of(
            ctx.getDescriptor().getActionName(), req.getEngineName(), Collections.emptyMap(), 0));
  }

  private static TableActionPlan localPlan(ActionDescriptor action, long pid, boolean fail) {
    return TableActionPlan.localMaintenance(
        action,
        VERSION,
        pid,
        LocalMaintenanceSpec.custom(
            context -> {
              if (fail) {
                throw new IllegalStateException("Injected maintenance failure");
              }
              return Collections.singletonMap("result", "done");
            }));
  }

  /** Step manually to observe publication boundaries. Workers still run on the real stage pools. */
  private static final class Harness implements AutoCloseable {
    final long id;
    final TableControlEnvelope envelope;
    final FormatLifecyclePlugin plugin = mock(FormatLifecyclePlugin.class);
    final LifecycleMetrics metrics = new LifecycleMetrics();
    final ActionLaneStore lanes = new ActionLaneStore();
    final BoundedAsyncStagePools pools = new BoundedAsyncStagePools(1, 1, 1, 8, 1, 1, 1, 1, 1);
    final AsyncExternalActionTracker tracker =
        new AsyncExternalActionTracker(pools, 10, 1000, System::nanoTime, new long[] {5, 10});
    final AtomicBoolean request = new AtomicBoolean();
    final DefaultTableRuntime runtime;
    final TableTransitions transitions;
    final TableLifecycleController controller;
    OptimizingGroupCoordinator group;
    SingleFlightMailBoxScheduler scheduler;

    Harness() {
      this(null);
    }

    Harness(Gap gap) {
      Map<String, String> options = new HashMap<>();
      options.put(
          TableProperties.ENABLE_SELF_OPTIMIZING, Boolean.toString(gap != Gap.OPTIMIZING_DISABLED));
      options.put(TableProperties.SELF_OPTIMIZING_MIN_PLAN_INTERVAL, "0");
      ServerTableIdentifier identifier =
          DB.createTable("serial_" + IDS.getAndIncrement(), TableFormat.ICEBERG, options);
      id = identifier.getId();
      envelope = new TableControlEnvelope(id, (byte) 1);
      AmoroTable<?> target = mock(AmoroTable.class);
      when(target.id()).thenReturn(identifier.getIdentifier());
      DefaultTableRuntimeFactory factory = new DefaultTableRuntimeFactory();
      factory.withTableLoader(ignored -> target);
      runtime = DB.runtime(factory, identifier, gap != Gap.NO_GROUP);
      DefaultTableRuntimeStore store = (DefaultTableRuntimeStore) runtime.store();
      runtime.enableManagedLifecycle();
      envelope.setShardEpoch(EPOCH);
      envelope.observeVersions(41L, -1L);
      envelope.bindRuntimeProjection(store::publishControlProjection);
      envelope.bindRuntimeProcessProjection(runtime::publishManagedProcessId);
      when(plugin.conflictPolicy(any())).thenCallRealMethod();
      when(plugin.isActionEnabled(any(), any())).thenCallRealMethod();
      when(plugin.isOptimizingEnabled(any())).thenCallRealMethod();
      when(plugin.isOptimizingEligible(any())).thenCallRealMethod();
      ExecuteEngine engine = mock(ExecuteEngine.class);
      when(engine.submitTableProcess(any(), any())).thenReturn("job-" + id);
      when(engine.getStatusInfo(any())).thenReturn(ProcessStatusInfo.of(ProcessStatus.SUCCESS));
      VersionPinStore pins = new VersionPinStore();
      CommitReceiptStore receipts = new CommitReceiptStore();
      FencedCommitCoordinator commits = new FencedCommitCoordinator(receipts, pins, lanes);
      transitions =
          new TableTransitions(
              pins,
              lanes,
              receipts,
              commits,
              gap == null ? new ReadyProcessRing() : null,
              tracker,
              pools,
              name -> engine,
              IDS::getAndIncrement,
              TimeUnit.MINUTES.toNanos(1));
      transitions.enableUnifiedMaintenance(
          new LocalMaintenanceExecutor(
              pools,
              metrics,
              lanes,
              pins,
              TableTransitions.localCheckpointTransitions(),
              DB.localWorkers()),
          metrics,
          new Configurations());
      controller =
          new TableLifecycleController(
              envelope,
              runtime,
              plugin,
              () -> target,
              () -> EPOCH,
              () -> request.getAndSet(false),
              e -> {
                if (scheduler != null) {
                  scheduler.wakeUp(e, 0);
                }
              },
              transitions);
      if (gap != null && gap != Gap.NO_GROUP) {
        envelope.setGroupName(runtime.getGroupName());
        ManagedReadyProcessRing ready = new ManagedReadyProcessRing();
        PlanningMemoryBudget budget = new PlanningMemoryBudget(16L << 20);
        ManagedProcessFinalizer finalizer =
            new ManagedProcessFinalizer(commits, receipts, pins, lanes);
        group =
            new OptimizingGroupCoordinator(
                runtime.getGroupName(),
                new OptimizingGroupCoordinator.Config(
                    1, 1, 0, 0, false, null, () -> gap == Gap.ZERO_CORES ? 0 : 1),
                new PlanningAdmissionCoordinator(budget, ready),
                ready,
                new OwnerReconciler(receipts, System::currentTimeMillis),
                new OptimizingRecoveryCoordinator(
                    ready, budget, receipts, finalizer, System::currentTimeMillis),
                new TaskTimeoutReaper(0, 0),
                commits,
                finalizer);
        controller.bindOptimizingGroup(
            group, null, () -> runtime.getOptimizingConfig().isEnabled());
      }
    }

    void enable(ActionDescriptor... actions) {
      Set<TableActionClass> classes = new LinkedHashSet<>();
      for (ActionDescriptor action : actions) {
        classes.add(action.getActionClass());
        when(plugin.supportedActionNames(TableFormat.ICEBERG, action.getActionClass()))
            .thenReturn(Collections.singletonList(action.getActionName()));
      }
      when(plugin.supportedActionClasses(TableFormat.ICEBERG)).thenReturn(classes);
    }

    void save(LifecycleCheckpoint checkpoint) {
      DB.save(id, checkpoint);
    }

    LifecycleCheckpoint saved() {
      return DB.checkpoint(id);
    }

    ActionScheduleState schedule(ActionDescriptor action) {
      return saved().getActionSchedules().get(actionKey(action));
    }

    List<ActionLaneEntry> activeLanes() {
      return new ActionLaneStore().loadOrGetActiveLanes(id);
    }

    List<VersionPin> activePins() {
      return new VersionPinStore().loadOrGetActivePins(id);
    }

    void assertOnlyOwner(long pid) {
      List<ActionLaneEntry> active = activeLanes();
      assertEquals(1, active.size());
      assertEquals(pid, active.get(0).getProcessId());
    }

    void assertPlanning(ActionPlanContext context) {
      long pid = context.getProcessId();
      LifecycleCheckpoint checkpoint = saved();
      assertEquals(ControlPhase.PLANNING, checkpoint.getPhase());
      assertEquals(pid, checkpoint.getProcessId());
      assertOnlyOwner(pid);
      List<VersionPin> pins = activePins();
      assertEquals(1, pins.size());
      assertEquals(pid, pins.get(0).getProcessId());
      assertNull(DB.process(pid));
      assertConflict(new ActionArbiter(), activeLanes(), LATE, REMOTE, System.currentTimeMillis());
    }

    void recover() {
      assertEquals(0L, controller.recoverAtStartup());
    }

    void step() {
      transitions.step(controller);
    }

    void beginEvaluation() {
      step();
      assertEquals(ControlPhase.EVALUATING, controller.checkpoint.getPhase());
    }

    long assertExecuting(ActionDescriptor descriptor, ExecutionRequirement requirement) {
      LifecycleCheckpoint checkpoint = controller.checkpoint;
      assertEquals(ControlPhase.EXECUTING, checkpoint.getPhase());
      assertEquals(descriptor, checkpoint.getAction());
      assertEquals(requirement.getMode(), checkpoint.getMode());
      assertTrue(checkpoint.getProcessId() > 0L);
      return checkpoint.getProcessId();
    }

    boolean completed(long pid) {
      TableProcessMeta process = DB.process(pid);
      return process != null
          && OptimizingRecoveryCoordinator.isTerminal(process.getStatus())
          && tracker.trackedCount() == 0
          && pools.localMaintenanceAvailableSlots() == pools.localMaintenanceCapacity();
    }

    void finish(long pid, ProcessStatus expected) throws InterruptedException {
      await(() -> completed(pid));
      TableProcessMeta process = DB.process(pid);
      assertEquals(expected, process.getStatus(), process.getFailMessage());
      step();
      assertIdle();
    }

    void await(BooleanSupplier condition) throws InterruptedException {
      long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
      while (!condition.getAsBoolean()) {
        assertTrue(System.nanoTime() < deadline, envelope::diagnosticSnapshot);
        Thread.sleep(5L);
      }
    }

    void assertIdle() {
      assertEquals(ControlPhase.IDLE, saved().getPhase());
      assertEquals(ControlPhase.IDLE, envelope.getPhase());
      assertReleased();
    }

    void assertReleased() {
      assertEquals(0L, saved().getProcessId());
      assertEquals(0L, envelope.getActiveProcessId());
      assertEquals(Long.MAX_VALUE, envelope.getMinPinnedVersionId());
      assertTrue(activeLanes().isEmpty());
      assertTrue(activePins().isEmpty());
      assertEquals(pools.localMaintenanceCapacity(), pools.localMaintenanceAvailableSlots());
      try (BoundedAsyncStagePools.TimerSlot timer = pools.reserveTimerSlot()) {
        assertNotNull(timer);
      }
    }

    @Override
    public void close() {
      if (scheduler != null) {
        scheduler.close();
      }
      if (group != null) {
        group.detach(envelope);
        group.close();
      }
      tracker.close();
      pools.close();
      metrics.close();
    }
  }
}
