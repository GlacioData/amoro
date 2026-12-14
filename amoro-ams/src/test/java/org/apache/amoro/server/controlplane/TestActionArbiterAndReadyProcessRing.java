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

package org.apache.amoro.server.controlplane;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import org.apache.amoro.TableFormat;
import org.apache.amoro.TableRuntime;
import org.apache.amoro.api.BlockableOperation;
import org.apache.amoro.api.OptimizingTaskId;
import org.apache.amoro.controlplane.spi.ActionConflictPolicy;
import org.apache.amoro.controlplane.spi.ActionDescriptor;
import org.apache.amoro.controlplane.spi.ActionEvalContext;
import org.apache.amoro.controlplane.spi.ActionPlanContext;
import org.apache.amoro.controlplane.spi.ActionUrgency;
import org.apache.amoro.controlplane.spi.CapabilityTag;
import org.apache.amoro.controlplane.spi.ExecutionMode;
import org.apache.amoro.controlplane.spi.ExecutionRequirement;
import org.apache.amoro.controlplane.spi.ExternalAsyncJobSpec;
import org.apache.amoro.controlplane.spi.LocalActionTask;
import org.apache.amoro.controlplane.spi.LocalMaintenanceSpec;
import org.apache.amoro.controlplane.spi.PinExclusionCapability;
import org.apache.amoro.controlplane.spi.StandardMaintenanceOp;
import org.apache.amoro.controlplane.spi.TableActionClass;
import org.apache.amoro.controlplane.spi.TableActionEvaluation;
import org.apache.amoro.controlplane.spi.TableActionPlan;
import org.apache.amoro.controlplane.spi.TableVersionStamp;
import org.apache.amoro.controlplane.spi.VersionPin;
import org.apache.amoro.metrics.Counter;
import org.apache.amoro.metrics.MetricKey;
import org.apache.amoro.metrics.MetricRegistry;
import org.apache.amoro.optimizing.OptimizingType;
import org.apache.amoro.process.StagedTaskDescriptor;
import org.apache.amoro.server.controlplane.dispatch.ReadyProcessRing;
import org.apache.amoro.server.controlplane.envelope.TableControlEnvelope;
import org.apache.amoro.server.controlplane.persistence.ActionLaneEntry;
import org.apache.amoro.server.controlplane.reconcile.ActionArbiter;
import org.apache.amoro.server.controlplane.reconcile.ActionArbiter.ActionCandidate;
import org.apache.amoro.server.controlplane.reconcile.ActionArbiter.AdmissionDecision;
import org.apache.amoro.server.controlplane.reconcile.ActionArbiter.PublishStatus;
import org.apache.amoro.server.controlplane.reconcile.ActionArbiter.PublishValidation;
import org.apache.amoro.server.controlplane.reconcile.ActionArbiter.RejectionReason;
import org.apache.amoro.server.controlplane.reconcile.LifecycleCheckpoint;
import org.apache.amoro.server.controlplane.reconcile.LifecycleCheckpoint.ActionScheduleState;
import org.apache.amoro.server.controlplane.reconcile.LifecycleMetrics;
import org.apache.amoro.server.optimizing.TaskRuntime;
import org.apache.amoro.server.table.blocker.ActiveBlockerCache;
import org.apache.amoro.server.table.blocker.TableBlocker;
import org.apache.amoro.table.TableIdentifier;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

class TestActionArbiterAndReadyProcessRing {
  @Test
  void checksConflictsLeasesPinsAndPriority() {
    ActionArbiter arbiter = new ActionArbiter(ActionConflictPolicy.lanceVectorIndexSafe());
    ActionDescriptor rewrite = action(TableActionClass.REWRITE_DATA, ActionUrgency.REWRITE, "dt=1");
    ActionDescriptor index = action(TableActionClass.BUILD_INDEX, ActionUrgency.INDEX, "dt=2");
    ActionDescriptor expire =
        action(TableActionClass.EXPIRE_VERSIONS, ActionUrgency.NORMAL_MAINTENANCE, null);
    ActionDescriptor reclaim =
        action(TableActionClass.RECLAIM_STORAGE, ActionUrgency.EMERGENCY, null);
    ActionArbiter baselineArbiter = new ActionArbiter(ActionConflictPolicy.defaultBaseline());
    ActionDescriptor sync =
        action(TableActionClass.SYNC_METADATA, ActionUrgency.NORMAL_MAINTENANCE, null);
    assertEquals(
        RejectionReason.ACTIVE_CONFLICT,
        baselineArbiter.rejectionReason(
            sync, singletonLane(rewrite), Collections.emptyList(), Collections.emptyList(), 10));
    assertEquals(
        RejectionReason.ACTIVE_CONFLICT,
        baselineArbiter.rejectionReason(
            action(TableActionClass.REWRITE_DATA, ActionUrgency.REWRITE, "dt=2"),
            singletonLane(rewrite),
            Collections.emptyList(),
            Collections.emptyList(),
            10));
    assertFalse(
        baselineArbiter
            .selectNextRunnable(
                Arrays.asList(sync, expire),
                singletonLane(rewrite),
                Collections.emptyList(),
                Collections.emptyList(),
                10)
            .isPresent());
    TableBlocker lease = new TableBlocker();
    lease.setOperations(Collections.singletonList(BlockableOperation.OPTIMIZE.name()));
    lease.setExpirationTime(20);
    assertEquals(
        ActionArbiter.RejectionReason.BLOCKED_BY_LEASE,
        arbiter.rejectionReason(
            rewrite,
            Collections.emptyList(),
            Collections.singletonList(lease),
            Collections.emptyList(),
            10));
    assertEquals(
        ActionArbiter.RejectionReason.NONE,
        arbiter.rejectionReason(
            rewrite,
            Collections.emptyList(),
            Collections.singletonList(lease),
            Collections.emptyList(),
            20));
    VersionPin pin = VersionPin.of(1, rewrite.getActionClass(), "base", 7, 6, 5);
    assertTrue(arbiter.isBlockedByPins(expire, Collections.singletonList(pin)));
    assertTrue(arbiter.isBlockedByPins(reclaim, Collections.singletonList(pin)));
    assertSame(
        reclaim,
        arbiter
            .selectNextRunnable(
                Arrays.asList(index, rewrite, reclaim, expire),
                Collections.emptyList(),
                Collections.emptyList(),
                Collections.emptyList(),
                10)
            .get());
  }

  @Test
  void enforcesSingleActiveSlotAndLegacyRecoveryBarrierBeforeAdmission() {
    MetricRegistry registry = new MetricRegistry();
    LifecycleMetrics metrics = new LifecycleMetrics(registry);
    metrics.register();
    try {
      long thirtyMin = TimeUnit.MINUTES.toMillis(30);
      ActionArbiter arbiter =
          new ActionArbiter(ActionConflictPolicy.defaultBaseline(), thirtyMin, metrics);
      ActionDescriptor sync =
          ActionDescriptor.builder(
                  TableActionClass.SYNC_METADATA, "sync-table-meta", ActionUrgency.EMERGENCY)
              .build();
      ActionCandidate starvedCandidate =
          ActionCandidate.of(
              "SYNC_METADATA:sync-table-meta",
              sync,
              ExecutionRequirement.localMaintenance(2),
              TimeUnit.MINUTES.toMillis(5));
      long now = TimeUnit.MINUTES.toMillis(50);

      AdmissionDecision barrierBlocked =
          arbiter.admitNewAction(
              Collections.singletonList(starvedCandidate),
              true,
              Collections.emptyList(),
              Collections.emptyList(),
              Collections.emptyList(),
              now);
      assertFalse(barrierBlocked.isAdmitted());
      assertEquals(
          RejectionReason.LEGACY_RECOVERY_BARRIER, barrierBlocked.getTableRejectionReason());
      assertEquals(
          RejectionReason.LEGACY_RECOVERY_BARRIER,
          barrierBlocked.rejectionReasonFor("SYNC_METADATA:sync-table-meta"));
      assertFalse(barrierBlocked.isStarvedPromotion());
      assertFalse(barrierBlocked.shouldWithdrawUnusedOptimizingGrant());
      assertEquals(0L, metrics.getMaintenanceStarvationPromotionsTotal());

      ActionDescriptor rewrite =
          action(TableActionClass.REWRITE_DATA, ActionUrgency.REWRITE, "dt=1");
      AdmissionDecision activeSlotBlocked =
          arbiter.admitNewAction(
              Collections.singletonList(starvedCandidate),
              false,
              singletonLane(rewrite),
              Collections.emptyList(),
              Collections.emptyList(),
              now);
      assertFalse(activeSlotBlocked.isAdmitted());
      assertEquals(RejectionReason.ACTIVE_CONFLICT, activeSlotBlocked.getTableRejectionReason());
      assertEquals(
          RejectionReason.ACTIVE_CONFLICT,
          activeSlotBlocked.rejectionReasonFor("SYNC_METADATA:sync-table-meta"));
      assertFalse(activeSlotBlocked.isStarvedPromotion());
      assertEquals(0L, metrics.getMaintenanceStarvationPromotionsTotal());
    } finally {
      metrics.close();
    }
  }

  @Test
  void publishOwnedPlanValidatesUniqueOwnerAndRequirementConsistency() {
    ActionArbiter arbiter = new ActionArbiter(ActionConflictPolicy.defaultBaseline());
    long planningPid = 101L;
    long finalPid = 202L;
    ActionDescriptor rewriteDesc =
        ActionDescriptor.builder(
                TableActionClass.REWRITE_DATA, "rewrite-data", ActionUrgency.REWRITE)
            .requiredCapability(CapabilityTag.GPU_VECTOR)
            .createdAtMillis(1000L)
            .build();
    ExecutionRequirement gpuReq = ExecutionRequirement.optimizerTasks(CapabilityTag.GPU_VECTOR);
    ActionLaneEntry planningLane =
        ActionArbiter.planningLaneEntry(planningPid, rewriteDesc, gpuReq);
    assertEquals(ActionArbiter.OPTIMIZER_ENGINE, planningLane.getExecutionEngine());

    StagedTaskDescriptor<?, ?, ?> task = mock(StagedTaskDescriptor.class);
    TableActionPlan validOptPlan =
        TableActionPlan.optimizerTasks(
            rewriteDesc,
            TableVersionStamp.singleDomain(10L, 100L),
            finalPid,
            true,
            Collections.singletonList(task),
            null,
            null,
            0,
            OptimizingType.MAJOR);

    // Reject missing lane, duplicate lanes, and foreign PID owner with ACTIVE_CONFLICT.
    PublishValidation missingOwner =
        arbiter.publishOwnedPlan(
            planningPid, validOptPlan, rewriteDesc, gpuReq, Collections.emptyList());
    assertTrue(missingOwner.isActiveConflict());
    assertEquals(RejectionReason.ACTIVE_CONFLICT, missingOwner.getRejectionReason());

    ActionLaneEntry foreignLane =
        new ActionLaneEntry(
            999L,
            TableActionClass.REWRITE_DATA,
            "rewrite-data",
            ActionUrgency.REWRITE,
            ActionArbiter.OPTIMIZER_ENGINE,
            null,
            1000L);
    PublishValidation duplicateLanes =
        arbiter.publishOwnedPlan(
            planningPid,
            validOptPlan,
            rewriteDesc,
            gpuReq,
            Arrays.asList(planningLane, foreignLane));
    assertTrue(duplicateLanes.isActiveConflict());
    assertEquals(RejectionReason.ACTIVE_CONFLICT, duplicateLanes.getRejectionReason());

    TableActionPlan replanFlagged =
        TableActionPlan.replanRequired(
            rewriteDesc,
            ExecutionMode.OPTIMIZER_TASKS,
            TableVersionStamp.singleDomain(11L, 101L),
            finalPid);
    PublishValidation foreignEvenOnReplan =
        arbiter.publishOwnedPlan(
            planningPid,
            replanFlagged,
            rewriteDesc,
            gpuReq,
            Collections.singletonList(foreignLane));
    assertTrue(foreignEvenOnReplan.isActiveConflict());

    // Explicit REPLAN_REQUIRED or missing requirement yields REPLAN_REQUIRED.
    PublishValidation replanValidation =
        arbiter.publishOwnedPlan(
            planningPid,
            replanFlagged,
            rewriteDesc,
            gpuReq,
            Collections.singletonList(planningLane));
    assertTrue(replanValidation.isReplanRequired());
    assertEquals(RejectionReason.REPLAN_REQUIRED, replanValidation.getRejectionReason());

    PublishValidation missingReq =
        arbiter.publishOwnedPlan(
            planningPid, validOptPlan, rewriteDesc, null, Collections.singletonList(planningLane));
    assertTrue(missingReq.isReplanRequired());

    // Capability drift on OPTIMIZER_TASKS yields REPLAN_REQUIRED.
    ActionDescriptor cpuDesc =
        ActionDescriptor.builder(
                TableActionClass.REWRITE_DATA, "rewrite-data", ActionUrgency.REWRITE)
            .requiredCapability(CapabilityTag.CPU_GENERAL)
            .build();
    TableActionPlan cpuPlan =
        TableActionPlan.optimizerTasks(
            cpuDesc,
            TableVersionStamp.singleDomain(10L, 100L),
            finalPid,
            true,
            Collections.singletonList(task),
            null,
            null,
            0);
    assertTrue(
        arbiter
            .publishOwnedPlan(
                planningPid, cpuPlan, rewriteDesc, gpuReq, Collections.singletonList(planningLane))
            .isReplanRequired());

    // ActionName / ActionClass drift yields REPLAN_REQUIRED.
    ActionDescriptor otherAction =
        ActionDescriptor.builder(
                TableActionClass.REWRITE_DATA, "full-rewrite", ActionUrgency.REWRITE)
            .requiredCapability(CapabilityTag.GPU_VECTOR)
            .build();
    TableActionPlan wrongNamePlan =
        TableActionPlan.optimizerTasks(
            otherAction,
            TableVersionStamp.singleDomain(10L, 100L),
            finalPid,
            true,
            Collections.singletonList(task),
            null,
            null,
            0);
    assertTrue(
        arbiter
            .publishOwnedPlan(
                planningPid,
                wrongNamePlan,
                rewriteDesc,
                gpuReq,
                Collections.singletonList(planningLane))
            .isReplanRequired());

    // Valid OPTIMIZER_TASKS plan produces atomic PID migration instruction.
    PublishValidation optAdmitted =
        arbiter.publishOwnedPlan(
            ActionPlanContext.builder(mock(TableRuntime.class), rewriteDesc)
                .processId(planningPid)
                .admittedRequirement(gpuReq)
                .build(),
            validOptPlan,
            Collections.singletonList(planningLane));
    assertTrue(optAdmitted.isAdmitted());
    assertEquals(PublishStatus.ADMITTED, optAdmitted.getStatus());
    assertEquals(RejectionReason.NONE, optAdmitted.getRejectionReason());
    assertEquals(planningPid, optAdmitted.getPlanningProcessId());
    assertEquals(finalPid, optAdmitted.getTargetProcessId());
    assertTrue(optAdmitted.requiresPidMigration());
    assertNotNull(optAdmitted.getMigratedLane());
    assertEquals(finalPid, optAdmitted.getMigratedLane().getProcessId());
    assertEquals(
        ActionArbiter.OPTIMIZER_ENGINE, optAdmitted.getMigratedLane().getExecutionEngine());

    // Mode drift and engineName drift for maintenance channels yield REPLAN_REQUIRED.
    ActionDescriptor cleanOrphans =
        ActionDescriptor.builder(
                TableActionClass.RECLAIM_STORAGE, "clean-orphans", ActionUrgency.LOW_GC)
            .build();
    ExecutionRequirement localReq = ExecutionRequirement.localMaintenance(1);
    ActionLaneEntry localLane =
        ActionArbiter.planningLaneEntry(planningPid, cleanOrphans, localReq);
    assertEquals(ActionArbiter.LOCAL_AMS_ENGINE, localLane.getExecutionEngine());

    TableActionPlan externalPlan =
        TableActionPlan.externalAsyncEngine(
            cleanOrphans,
            TableVersionStamp.empty(),
            finalPid,
            ExternalAsyncJobSpec.of("clean-orphans", "sl-spark-http", null, 3));
    assertTrue(
        arbiter
            .publishOwnedPlan(
                planningPid,
                externalPlan,
                cleanOrphans,
                localReq,
                Collections.singletonList(localLane))
            .isReplanRequired());

    ExecutionRequirement sparkReq = ExecutionRequirement.externalAsyncEngine("sl-spark-http");
    ActionLaneEntry sparkLane =
        ActionArbiter.planningLaneEntry(planningPid, cleanOrphans, sparkReq);
    assertEquals("sl-spark-http", sparkLane.getExecutionEngine());
    TableActionPlan otherEnginePlan =
        TableActionPlan.externalAsyncEngine(
            cleanOrphans,
            TableVersionStamp.empty(),
            finalPid,
            ExternalAsyncJobSpec.of("clean-orphans", "other-spark", null, 3));
    assertTrue(
        arbiter
            .publishOwnedPlan(
                planningPid,
                otherEnginePlan,
                cleanOrphans,
                sparkReq,
                Collections.singletonList(sparkLane))
            .isReplanRequired());

    // Matching EXTERNAL_ASYNC_ENGINE and LOCAL_AMS_MAINTENANCE plans succeed cleanly.
    PublishValidation sparkAdmitted =
        arbiter.publishOwnedPlan(
            planningPid,
            externalPlan,
            cleanOrphans,
            sparkReq,
            Collections.singletonList(sparkLane));
    assertTrue(sparkAdmitted.isAdmitted());
    assertEquals("sl-spark-http", sparkAdmitted.getMigratedLane().getExecutionEngine());

    TableActionPlan localPlan =
        TableActionPlan.localMaintenance(
            cleanOrphans,
            TableVersionStamp.empty(),
            planningPid,
            LocalMaintenanceSpec.standard(StandardMaintenanceOp.CLEAN_ORPHAN_FILES));
    PublishValidation localAdmitted =
        arbiter.publishOwnedPlan(
            planningPid, localPlan, cleanOrphans, localReq, Collections.singletonList(localLane));
    assertTrue(localAdmitted.isAdmitted());
    assertFalse(localAdmitted.requiresPidMigration());
    assertEquals(
        ActionArbiter.LOCAL_AMS_ENGINE, localAdmitted.getMigratedLane().getExecutionEngine());

    // EMPTY plan returns PublishStatus.EMPTY when owner matches.
    TableActionPlan emptyPlan =
        TableActionPlan.empty(
            cleanOrphans,
            ExecutionMode.LOCAL_AMS_MAINTENANCE,
            TableVersionStamp.empty(),
            planningPid);
    PublishValidation emptyValidation =
        arbiter.publishOwnedPlan(
            planningPid, emptyPlan, cleanOrphans, localReq, Collections.singletonList(localLane));
    assertTrue(emptyValidation.isEmptyPlan());
    assertEquals(PublishStatus.EMPTY, emptyValidation.getStatus());
  }

  @Test
  void enforcesConservativePinProtectionAndLocalFineGrainedBypass() {
    ActionArbiter arbiter = new ActionArbiter(ActionConflictPolicy.defaultBaseline());
    ActionDescriptor expire =
        ActionDescriptor.builder(
                TableActionClass.EXPIRE_VERSIONS,
                "expire-snapshots",
                ActionUrgency.NORMAL_MAINTENANCE)
            .build();
    ActionDescriptor reclaim =
        ActionDescriptor.builder(
                TableActionClass.RECLAIM_STORAGE, "clean-orphan-files", ActionUrgency.LOW_GC)
            .build();
    ActionDescriptor sync =
        ActionDescriptor.builder(
                TableActionClass.SYNC_METADATA, "sync-table-meta", ActionUrgency.NORMAL_MAINTENANCE)
            .build();
    List<VersionPin> pins =
        Collections.singletonList(
            VersionPin.of(1L, TableActionClass.REWRITE_DATA, "snapshot", 10L, 100L, 200L));

    // Conservative NONE blocks EXPIRE_VERSIONS and RECLAIM_STORAGE (both remote and local default).
    AdmissionDecision conservativeBlocked =
        arbiter.admitNewAction(
            Arrays.asList(
                ActionCandidate.of(
                    "EXPIRE_VERSIONS:expire-snapshots",
                    expire,
                    ExecutionRequirement.externalAsyncEngine("sl-spark-http"),
                    10L),
                ActionCandidate.of(
                    "RECLAIM_STORAGE:clean-orphan-files",
                    reclaim,
                    ExecutionRequirement.localMaintenance(1, PinExclusionCapability.NONE),
                    10L)),
            false,
            Collections.emptyList(),
            Collections.emptyList(),
            pins,
            500L);
    assertFalse(conservativeBlocked.isAdmitted());
    assertEquals(
        RejectionReason.BLOCKED_BY_PINS,
        conservativeBlocked.rejectionReasonFor("EXPIRE_VERSIONS:expire-snapshots"));
    assertEquals(
        RejectionReason.BLOCKED_BY_PINS,
        conservativeBlocked.rejectionReasonFor("RECLAIM_STORAGE:clean-orphan-files"));
    assertTrue(
        arbiter.isBlockedByPins(
            expire, ExecutionRequirement.externalAsyncEngine("sl-spark-http"), pins));
    assertTrue(arbiter.isBlockedByPins(expire, null, pins));

    // FINE_GRAINED_LOCAL_MAINTAINER allows local TableMaintainer execution while pins exist.
    ExecutionRequirement localFineGrained =
        ExecutionRequirement.localMaintenance(
            1, PinExclusionCapability.FINE_GRAINED_LOCAL_MAINTAINER);
    assertFalse(arbiter.isBlockedByPins(expire, localFineGrained, pins));
    assertFalse(arbiter.isBlockedByPins(reclaim, localFineGrained, pins));
    assertFalse(arbiter.isBlockedByPins(sync, ExecutionRequirement.localMaintenance(1), pins));

    AdmissionDecision fineGrainedAdmitted =
        arbiter.admitNewAction(
            Arrays.asList(
                ActionCandidate.of(
                    "EXPIRE_VERSIONS:expire-snapshots",
                    expire,
                    ExecutionRequirement.externalAsyncEngine("sl-spark-http"),
                    10L),
                ActionCandidate.of(
                    "RECLAIM_STORAGE:clean-orphan-files", reclaim, localFineGrained, 10L)),
            false,
            Collections.emptyList(),
            Collections.emptyList(),
            pins,
            500L);
    assertTrue(fineGrainedAdmitted.isAdmitted());
    assertEquals(
        "RECLAIM_STORAGE:clean-orphan-files", fineGrainedAdmitted.getWinner().get().getActionKey());
    assertEquals(
        RejectionReason.BLOCKED_BY_PINS,
        fineGrainedAdmitted.rejectionReasonFor("EXPIRE_VERSIONS:expire-snapshots"));
  }

  @Test
  void promotesStarvedMaintenanceByEarliestRealDueTimeAndIncrementsMetric() {
    MetricRegistry registry = new MetricRegistry();
    LifecycleMetrics metrics = new LifecycleMetrics(registry);
    metrics.register();
    try {
      long starvationThresholdMs = TimeUnit.MINUTES.toMillis(30);
      ActionArbiter arbiter =
          new ActionArbiter(ActionConflictPolicy.defaultBaseline(), starvationThresholdMs, metrics);

      long t00 = 1_000_000L;
      long t05 = t00 + TimeUnit.MINUTES.toMillis(5);
      long t10 = t00 + TimeUnit.MINUTES.toMillis(10);
      long t25 = t00 + TimeUnit.MINUTES.toMillis(25);
      long t50 = t00 + TimeUnit.MINUTES.toMillis(50);

      ActionDescriptor rewrite =
          ActionDescriptor.builder(
                  TableActionClass.REWRITE_DATA, "rewrite-data", ActionUrgency.REWRITE)
              .build();
      ActionDescriptor maintA =
          ActionDescriptor.builder(
                  TableActionClass.RECLAIM_STORAGE, "clean-orphan-files", ActionUrgency.LOW_GC)
              .build();
      ActionDescriptor maintB =
          ActionDescriptor.builder(
                  TableActionClass.EXPIRE_VERSIONS,
                  "expire-snapshots",
                  ActionUrgency.NORMAL_MAINTENANCE)
              .build();

      // Anchor firstDueAtMs on real scheduled due times (00:05 and 00:10), even if observed later.
      ActionScheduleState schedA = ActionArbiter.onEvaluatedNecessary(null, t05, t50);
      ActionScheduleState schedB = ActionArbiter.onEvaluatedNecessary(null, t10, t50);
      assertEquals(t05, schedA.getFirstDueAtMs());
      assertEquals(t10, schedB.getFirstDueAtMs());

      // Before starvation threshold (00:25 -> 20m < 30m), optimizing wins by urgency and does not
      // withdraw grant or increment starvation promotion metric.
      AdmissionDecision preStarvation =
          arbiter.admitNewAction(
              Arrays.asList(
                  ActionCandidate.of(
                      "RECLAIM_STORAGE:clean-orphan-files",
                      maintA,
                      ExecutionRequirement.localMaintenance(
                          1, PinExclusionCapability.FINE_GRAINED_LOCAL_MAINTAINER),
                      schedA,
                      true),
                  ActionCandidate.of(
                      "EXPIRE_VERSIONS:expire-snapshots",
                      maintB,
                      ExecutionRequirement.localMaintenance(
                          1, PinExclusionCapability.FINE_GRAINED_LOCAL_MAINTAINER),
                      schedB,
                      true),
                  ActionCandidate.of(
                      "REWRITE_DATA:rewrite-data",
                      rewrite,
                      ExecutionRequirement.optimizerTasks(CapabilityTag.CPU_GENERAL),
                      0L)),
              false,
              Collections.emptyList(),
              Collections.emptyList(),
              Collections.emptyList(),
              t25);
      assertTrue(preStarvation.isAdmitted());
      assertEquals("REWRITE_DATA:rewrite-data", preStarvation.getWinner().get().getActionKey());
      assertFalse(preStarvation.isStarvedPromotion());
      assertFalse(preStarvation.shouldWithdrawUnusedOptimizingGrant());
      assertEquals(0L, metrics.getMaintenanceStarvationPromotionsTotal());

      // When optimizing is blocked by lease at 00:25 (neither starved), higher-urgency B wins.
      TableBlocker optBlocker = new TableBlocker();
      optBlocker.setOperations(Collections.singletonList(BlockableOperation.OPTIMIZE.name()));
      optBlocker.setExpirationTime(t50);
      AdmissionDecision leaseYield =
          arbiter.admitNewAction(
              Arrays.asList(
                  ActionCandidate.of(
                      "RECLAIM_STORAGE:clean-orphan-files",
                      maintA,
                      ExecutionRequirement.localMaintenance(
                          1, PinExclusionCapability.FINE_GRAINED_LOCAL_MAINTAINER),
                      schedA,
                      true),
                  ActionCandidate.of(
                      "EXPIRE_VERSIONS:expire-snapshots",
                      maintB,
                      ExecutionRequirement.localMaintenance(
                          1, PinExclusionCapability.FINE_GRAINED_LOCAL_MAINTAINER),
                      schedB,
                      true),
                  ActionCandidate.of(
                      "REWRITE_DATA:rewrite-data",
                      rewrite,
                      ExecutionRequirement.optimizerTasks(CapabilityTag.CPU_GENERAL),
                      0L)),
              false,
              Collections.emptyList(),
              Collections.singletonList(optBlocker),
              Collections.emptyList(),
              t25);
      assertTrue(leaseYield.isAdmitted());
      assertEquals("EXPIRE_VERSIONS:expire-snapshots", leaseYield.getWinner().get().getActionKey());
      assertEquals(
          RejectionReason.BLOCKED_BY_LEASE,
          leaseYield.rejectionReasonFor("REWRITE_DATA:rewrite-data"));
      assertFalse(leaseYield.isStarvedPromotion());
      assertTrue(leaseYield.shouldWithdrawUnusedOptimizingGrant());
      assertEquals(0L, metrics.getMaintenanceStarvationPromotionsTotal());

      // After 50-min optimizing finishes at 00:50, A (00:05) beats both B (00:10, higher urgency)
      // and REWRITE_DATA, and increments ams_lifecycle_maintenance_starvation_promotions_total.
      AdmissionDecision starvedDecision =
          arbiter.admitNewAction(
              Arrays.asList(
                  ActionCandidate.of(
                      "EXPIRE_VERSIONS:expire-snapshots",
                      maintB,
                      ExecutionRequirement.localMaintenance(
                          1, PinExclusionCapability.FINE_GRAINED_LOCAL_MAINTAINER),
                      schedB,
                      true),
                  ActionCandidate.of(
                      "REWRITE_DATA:rewrite-data",
                      rewrite,
                      ExecutionRequirement.optimizerTasks(CapabilityTag.CPU_GENERAL),
                      0L),
                  ActionCandidate.of(
                      "RECLAIM_STORAGE:clean-orphan-files",
                      maintA,
                      ExecutionRequirement.localMaintenance(
                          1, PinExclusionCapability.FINE_GRAINED_LOCAL_MAINTAINER),
                      schedA,
                      true)),
              false,
              Collections.emptyList(),
              Collections.emptyList(),
              Collections.emptyList(),
              t50);
      assertTrue(starvedDecision.isAdmitted());
      assertEquals(
          "RECLAIM_STORAGE:clean-orphan-files", starvedDecision.getWinner().get().getActionKey());
      assertTrue(starvedDecision.isStarvedPromotion());
      assertTrue(starvedDecision.shouldWithdrawUnusedOptimizingGrant());
      Counter counter =
          (Counter)
              registry
                  .getMetrics()
                  .get(
                      new MetricKey(
                          LifecycleMetrics.AMS_LIFECYCLE_MAINTENANCE_STARVATION_PROMOTIONS_TOTAL,
                          Collections.emptyMap()));
      assertNotNull(counter);
      assertEquals(1L, counter.getCount());
      assertEquals(1L, metrics.getMaintenanceStarvationPromotionsTotal());
    } finally {
      metrics.close();
    }
  }

  @Test
  void backoffPreFilterPreservesFirstDueAndNotNecessaryClearsByRequestActionKey() {
    long t00 = 1_000_000L;
    long t05 = t00 + TimeUnit.MINUTES.toMillis(5);
    long t10 = t00 + TimeUnit.MINUTES.toMillis(10);
    long t15 = t00 + TimeUnit.MINUTES.toMillis(15);
    long t25 = t00 + TimeUnit.MINUTES.toMillis(25);
    long t60 = t00 + TimeUnit.MINUTES.toMillis(60);

    // Sentinel handling in eligibleAtMs.
    assertEquals(0L, ActionArbiter.eligibleAtMs(null));
    assertEquals(0L, ActionArbiter.eligibleAtMs(ActionScheduleState.of(0L, 0L, 0L, 0, 0L)));
    assertEquals(0L, ActionArbiter.eligibleAtMs(ActionScheduleState.of(-1L, 0L, -5L, 0, 0L)));
    assertEquals(t05, ActionArbiter.eligibleAtMs(ActionScheduleState.of(t05, 0L, -1L, 0, 0L)));
    assertEquals(t25, ActionArbiter.eligibleAtMs(ActionScheduleState.of(-1L, 0L, t25, 1, 0L)));
    assertEquals(t25, ActionArbiter.eligibleAtMs(ActionScheduleState.of(t05, t05, t25, 1, 0L)));
    assertEquals(t60, ActionArbiter.eligibleAtMs(ActionScheduleState.of(t60, 0L, t25, 1, 0L)));

    // Action A (00:05) enters backoff until 00:25 while preserving original firstDueAtMs = 00:05.
    ActionScheduleState dueA = ActionArbiter.onEvaluatedNecessary(null, t05, t05);
    dueA = ActionArbiter.onEvaluatedNecessary(dueA, t15, t15);
    assertEquals(t05, dueA.getFirstDueAtMs());
    ActionScheduleState backedOffA = ActionArbiter.onExecutionBackedOff(dueA, t25);
    assertEquals(t05, backedOffA.getFirstDueAtMs());
    assertEquals(1, backedOffA.getConsecutiveFailures());
    assertEquals(t25, ActionArbiter.eligibleAtMs(backedOffA));
    assertTrue(ActionArbiter.shouldSkipDueToBackoff(backedOffA, t15));
    assertFalse(ActionArbiter.shouldSkipDueToBackoff(backedOffA, t25));

    // Action B (00:10) is not backed off at 00:15 so it remains eligible to evaluate and run.
    ActionScheduleState dueB = ActionArbiter.onEvaluatedNecessary(null, t10, t15);
    assertFalse(ActionArbiter.shouldSkipDueToBackoff(dueB, t15));
    assertEquals(t10, ActionArbiter.eligibleAtMs(dueB));

    // Future schedule does not prematurely anchor firstDueAtMs.
    ActionScheduleState future = ActionArbiter.onEvaluatedNecessary(null, t60, t15);
    assertEquals(0L, future.getFirstDueAtMs());
    assertEquals(t60, future.getNextDueAtMs());

    // Table wakeup uses earliest positive timestamp ignoring <= 0 sentinels.
    assertEquals(0L, ActionArbiter.nextTableWakeupAtMs(Arrays.asList(0L, -1L, null)));
    assertEquals(
        t10,
        ActionArbiter.nextTableWakeupAtMs(
            Arrays.asList(
                0L,
                -1L,
                ActionArbiter.eligibleAtMs(backedOffA),
                ActionArbiter.eligibleAtMs(dueB))));
    assertEquals(t10, ActionArbiter.nextScheduleWakeupAtMs(Arrays.asList(backedOffA, dueB, null)));

    // Clearing firstDueAtMs on notNecessary uses request actionKey without affecting siblings.
    TableRuntime runtime = mock(TableRuntime.class);
    when(runtime.getFormat()).thenReturn(TableFormat.ICEBERG);
    ActionEvalContext expireRequest =
        ActionEvalContext.builder(runtime, TableActionClass.EXPIRE_VERSIONS)
            .actionName("expire-snapshots")
            .build();
    ActionEvalContext tagRequest =
        ActionEvalContext.builder(runtime, TableActionClass.EXPIRE_VERSIONS)
            .actionName("auto-create-tags")
            .build();

    ActionScheduleState expireState = ActionScheduleState.of(t05, t05, 0L, 0, t00);
    ActionScheduleState tagState = ActionScheduleState.of(t10, t10, 0L, 0, t00);
    Map<String, ActionScheduleState> initialSchedules = new HashMap<>();
    initialSchedules.put(expireRequest.getActionKey(), expireState);
    initialSchedules.put(tagRequest.getActionKey(), tagState);

    LifecycleCheckpoint checkpoint =
        LifecycleCheckpoint.initial(new TableControlEnvelope(1L, (byte) 1))
            .withActionSchedules(initialSchedules);
    Map<String, ActionScheduleState> afterNotNecessary =
        ActionArbiter.onEvaluatedNotNecessary(checkpoint.getActionSchedules(), expireRequest, t60);
    ActionScheduleState clearedExpire = afterNotNecessary.get(expireRequest.getActionKey());
    assertNotNull(clearedExpire);
    assertEquals(0L, clearedExpire.getFirstDueAtMs());
    assertEquals(t60, clearedExpire.getNextDueAtMs());
    assertEquals(t00, clearedExpire.getLastSuccessAtMs());
    assertEquals(tagState, afterNotNecessary.get(tagRequest.getActionKey()));

    // Verify execution success clears firstDueAtMs/backoff/failures and updates lastSuccessAtMs.
    ActionScheduleState completed = ActionArbiter.onExecutionSucceeded(backedOffA, t25, t60);
    assertEquals(t60, completed.getNextDueAtMs());
    assertEquals(0L, completed.getFirstDueAtMs());
    assertEquals(0L, completed.getBackoffUntilMs());
    assertEquals(0, completed.getConsecutiveFailures());
    assertEquals(t25, completed.getLastSuccessAtMs());
  }

  @Test
  void deterministicTieBreakersResourceAvailabilityAndCheckpointAdmission() {
    long thresholdMs = TimeUnit.MINUTES.toMillis(30);
    ActionArbiter arbiter =
        new ActionArbiter(ActionConflictPolicy.defaultBaseline(), thresholdMs, null);
    long t05 = TimeUnit.MINUTES.toMillis(5);
    long t50 = TimeUnit.MINUTES.toMillis(50);

    // Same starved timestamp -> urgency DESC -> priorityOrder ASC -> createdAt ASC -> actionKey
    // ASC.
    ActionDescriptor lowPriorityHighOrder =
        ActionDescriptor.builder(
                TableActionClass.RECLAIM_STORAGE, "b-action", ActionUrgency.NORMAL_MAINTENANCE)
            .priorityOrder(5)
            .createdAtMillis(100L)
            .build();
    ActionDescriptor sameUrgencyBetterOrder =
        ActionDescriptor.builder(
                TableActionClass.RECLAIM_STORAGE, "c-action", ActionUrgency.NORMAL_MAINTENANCE)
            .priorityOrder(1)
            .createdAtMillis(200L)
            .build();
    ActionDescriptor tieEarlierCreated =
        ActionDescriptor.builder(
                TableActionClass.EXPIRE_VERSIONS, "z-action", ActionUrgency.NORMAL_MAINTENANCE)
            .priorityOrder(1)
            .createdAtMillis(50L)
            .build();
    ActionDescriptor tieLexicographical =
        ActionDescriptor.builder(
                TableActionClass.EXPIRE_VERSIONS, "a-action", ActionUrgency.NORMAL_MAINTENANCE)
            .priorityOrder(1)
            .createdAtMillis(50L)
            .build();

    // Verify priorityOrder beats createdAtMillis at same starved firstDueAtMs & urgency.
    AdmissionDecision priorityWins =
        arbiter.admitNewAction(
            Arrays.asList(
                ActionCandidate.of("RECLAIM_STORAGE:b-action", lowPriorityHighOrder, null, t05),
                ActionCandidate.of("RECLAIM_STORAGE:c-action", sameUrgencyBetterOrder, null, t05)),
            false,
            Collections.emptyList(),
            Collections.emptyList(),
            Collections.emptyList(),
            t50);
    assertEquals("RECLAIM_STORAGE:c-action", priorityWins.getWinner().get().getActionKey());

    // Verify createdAtMillis ASC beats actionKey when priorityOrder ties.
    AdmissionDecision createdAtWins =
        arbiter.admitNewAction(
            Arrays.asList(
                ActionCandidate.of("RECLAIM_STORAGE:c-action", sameUrgencyBetterOrder, null, t05),
                ActionCandidate.of("EXPIRE_VERSIONS:z-action", tieEarlierCreated, null, t05)),
            false,
            Collections.emptyList(),
            Collections.emptyList(),
            Collections.emptyList(),
            t50);
    assertEquals("EXPIRE_VERSIONS:z-action", createdAtWins.getWinner().get().getActionKey());

    // Verify actionKey lexicographical ASC wins when urgency/priorityOrder/createdAtMillis tie.
    AdmissionDecision actionKeyWins =
        arbiter.admitNewAction(
            Arrays.asList(
                ActionCandidate.of("EXPIRE_VERSIONS:z-action", tieEarlierCreated, null, t05),
                ActionCandidate.of("EXPIRE_VERSIONS:a-action", tieLexicographical, null, t05)),
            false,
            Collections.emptyList(),
            Collections.emptyList(),
            Collections.emptyList(),
            t50);
    assertEquals("EXPIRE_VERSIONS:a-action", actionKeyWins.getWinner().get().getActionKey());

    // Verify resourceAvailable=false yields RESOURCE_UNAVAILABLE and allows eligible candidate to
    // win.
    Map<String, ActionScheduleState> schedules = new HashMap<>();
    schedules.put("EXPIRE_VERSIONS:a-action", ActionScheduleState.of(t05, t05, 0L, 0, 0L));
    schedules.put("EXPIRE_VERSIONS:z-action", ActionScheduleState.of(t05, t05, 0L, 0, 0L));
    LifecycleCheckpoint checkpoint =
        LifecycleCheckpoint.initial(new TableControlEnvelope(1L, (byte) 1))
            .withActionSchedules(schedules);
    TableActionEvaluation evalA =
        TableActionEvaluation.necessaryWithRequirement(
            tieLexicographical,
            TableVersionStamp.empty(),
            TableVersionStamp.empty(),
            ExecutionRequirement.externalAsyncEngine("spark-1"));
    TableActionEvaluation evalZ =
        TableActionEvaluation.necessaryWithRequirement(
            tieEarlierCreated,
            TableVersionStamp.empty(),
            TableVersionStamp.empty(),
            ExecutionRequirement.localMaintenance(1));
    AdmissionDecision checkpointDecision =
        arbiter.admitNewAction(
            checkpoint,
            Arrays.asList(
                ActionCandidate.of("EXPIRE_VERSIONS:a-action", evalA, null, false),
                ActionCandidate.of("EXPIRE_VERSIONS:z-action", evalZ, null, true)),
            Collections.emptyList(),
            Collections.emptyList(),
            Collections.emptyList(),
            t50);
    assertTrue(checkpointDecision.isAdmitted());
    assertEquals("EXPIRE_VERSIONS:z-action", checkpointDecision.getWinner().get().getActionKey());
    assertEquals(
        RejectionReason.RESOURCE_UNAVAILABLE,
        checkpointDecision.rejectionReasonFor("EXPIRE_VERSIONS:a-action"));
    assertTrue(checkpointDecision.isStarvedPromotion());
  }

  @Test
  void distributedMaintenanceOnOptimizerTasksHonorsOptimizeBlockerAndPreservesGrant() {
    long starvationThresholdMs = TimeUnit.MINUTES.toMillis(30);
    ActionArbiter arbiter =
        new ActionArbiter(ActionConflictPolicy.defaultBaseline(), starvationThresholdMs, null);
    long t00 = 1_000_000L;
    long t05 = t00 + TimeUnit.MINUTES.toMillis(5);
    long t25 = t00 + TimeUnit.MINUTES.toMillis(25);
    long t50 = t00 + TimeUnit.MINUTES.toMillis(50);

    ActionDescriptor distributedExpire =
        ActionDescriptor.builder(
                TableActionClass.EXPIRE_VERSIONS,
                "expire-snapshots",
                ActionUrgency.NORMAL_MAINTENANCE)
            .requiredCapability(CapabilityTag.CPU_GENERAL)
            .build();
    ActionDescriptor localSync =
        ActionDescriptor.builder(
                TableActionClass.SYNC_METADATA, "sync-table-meta", ActionUrgency.LOW_GC)
            .build();

    ActionCandidate optMaintCandidate =
        ActionCandidate.of(
            "EXPIRE_VERSIONS:expire-snapshots",
            distributedExpire,
            ExecutionRequirement.optimizerTasks(CapabilityTag.CPU_GENERAL),
            t05);
    ActionCandidate localCandidate =
        ActionCandidate.of(
            "SYNC_METADATA:sync-table-meta",
            localSync,
            ExecutionRequirement.localMaintenance(1),
            t25);

    TableBlocker optimizeBlocker = new TableBlocker();
    optimizeBlocker.setOperations(Collections.singletonList(BlockableOperation.OPTIMIZE.name()));
    optimizeBlocker.setExpirationTime(t50 + 1_000L);

    AdmissionDecision blockedDecision =
        arbiter.admitNewAction(
            Arrays.asList(optMaintCandidate, localCandidate),
            false,
            Collections.emptyList(),
            Collections.singletonList(optimizeBlocker),
            Collections.emptyList(),
            t25);
    assertTrue(blockedDecision.isAdmitted());
    assertEquals("SYNC_METADATA:sync-table-meta", blockedDecision.getWinner().get().getActionKey());
    assertEquals(
        RejectionReason.BLOCKED_BY_LEASE,
        blockedDecision.rejectionReasonFor("EXPIRE_VERSIONS:expire-snapshots"));
    assertTrue(blockedDecision.shouldWithdrawUnusedOptimizingGrant());

    // Without OPTIMIZE blocker, distributed maintenance on OPTIMIZER_TASKS wins and keeps grant.
    AdmissionDecision unblockedDecision =
        arbiter.admitNewAction(
            Arrays.asList(optMaintCandidate, localCandidate),
            false,
            Collections.emptyList(),
            Collections.emptyList(),
            Collections.emptyList(),
            t25);
    assertTrue(unblockedDecision.isAdmitted());
    assertEquals(
        "EXPIRE_VERSIONS:expire-snapshots", unblockedDecision.getWinner().get().getActionKey());
    assertFalse(unblockedDecision.shouldWithdrawUnusedOptimizingGrant());

    // Starvation promotion continues to follow actionClass.isOptimizingLane().
    ActionDescriptor rewrite =
        ActionDescriptor.builder(
                TableActionClass.REWRITE_DATA, "rewrite-data", ActionUrgency.REWRITE)
            .build();
    AdmissionDecision starvedDistMaint =
        arbiter.admitNewAction(
            Arrays.asList(
                ActionCandidate.of(
                    "REWRITE_DATA:rewrite-data",
                    rewrite,
                    ExecutionRequirement.optimizerTasks(CapabilityTag.CPU_GENERAL),
                    0L),
                optMaintCandidate),
            false,
            Collections.emptyList(),
            Collections.emptyList(),
            Collections.emptyList(),
            t50);
    assertTrue(starvedDistMaint.isAdmitted());
    assertEquals(
        "EXPIRE_VERSIONS:expire-snapshots", starvedDistMaint.getWinner().get().getActionKey());
    assertTrue(starvedDistMaint.isStarvedPromotion());
    assertFalse(starvedDistMaint.shouldWithdrawUnusedOptimizingGrant());
  }

  @Test
  void publishOwnedPlanValidatesPinExclusionCapabilityContract() {
    ActionArbiter arbiter = new ActionArbiter(ActionConflictPolicy.defaultBaseline());
    long planningPid = 301L;
    ActionDescriptor expireDesc =
        ActionDescriptor.builder(
                TableActionClass.EXPIRE_VERSIONS,
                "expire-snapshots",
                ActionUrgency.NORMAL_MAINTENANCE)
            .build();
    ExecutionRequirement fineGrainedReq =
        ExecutionRequirement.localMaintenance(
            1, PinExclusionCapability.FINE_GRAINED_LOCAL_MAINTAINER);
    ActionLaneEntry planningLane =
        ActionArbiter.planningLaneEntry(planningPid, expireDesc, fineGrainedReq);

    for (StandardMaintenanceOp allowed :
        Arrays.asList(
            StandardMaintenanceOp.EXPIRE_SNAPSHOTS, StandardMaintenanceOp.CLEAN_ORPHAN_FILES)) {
      TableActionPlan plan =
          TableActionPlan.localMaintenance(
              expireDesc,
              TableVersionStamp.empty(),
              planningPid,
              LocalMaintenanceSpec.standard(allowed));
      PublishValidation validation =
          arbiter.publishOwnedPlan(
              planningPid,
              plan,
              expireDesc,
              fineGrainedReq,
              Collections.singletonList(planningLane));
      assertTrue(validation.isAdmitted(), "Expected ADMITTED for " + allowed);
      assertEquals(PublishStatus.ADMITTED, validation.getStatus());
    }

    for (StandardMaintenanceOp disallowed :
        Arrays.asList(
            StandardMaintenanceOp.EXPIRE_DATA,
            StandardMaintenanceOp.CLEAN_DANGLING_DELETE_FILES,
            StandardMaintenanceOp.AUTO_CREATE_TAGS)) {
      TableActionPlan plan =
          TableActionPlan.localMaintenance(
              expireDesc,
              TableVersionStamp.empty(),
              planningPid,
              LocalMaintenanceSpec.standard(disallowed));
      PublishValidation validation =
          arbiter.publishOwnedPlan(
              planningPid,
              plan,
              expireDesc,
              fineGrainedReq,
              Collections.singletonList(planningLane));
      assertTrue(validation.isReplanRequired(), "Expected REPLAN_REQUIRED for " + disallowed);
      assertEquals(PublishStatus.REPLAN_REQUIRED, validation.getStatus());
      assertEquals(RejectionReason.REPLAN_REQUIRED, validation.getRejectionReason());
    }

    TableActionPlan customPlan =
        TableActionPlan.localMaintenance(
            expireDesc,
            TableVersionStamp.empty(),
            planningPid,
            LocalMaintenanceSpec.custom(mock(LocalActionTask.class)));
    PublishValidation customValidation =
        arbiter.publishOwnedPlan(
            planningPid,
            customPlan,
            expireDesc,
            fineGrainedReq,
            Collections.singletonList(planningLane));
    assertTrue(customValidation.isReplanRequired());
    assertEquals(PublishStatus.REPLAN_REQUIRED, customValidation.getStatus());

    // Conservative NONE still allows non-pin-aware ops and custom tasks when admitted without
    // bypass.
    ExecutionRequirement conservativeReq =
        ExecutionRequirement.localMaintenance(1, PinExclusionCapability.NONE);
    TableActionPlan expireDataPlan =
        TableActionPlan.localMaintenance(
            expireDesc,
            TableVersionStamp.empty(),
            planningPid,
            LocalMaintenanceSpec.standard(StandardMaintenanceOp.EXPIRE_DATA));
    assertTrue(
        arbiter
            .publishOwnedPlan(
                planningPid,
                expireDataPlan,
                expireDesc,
                conservativeReq,
                Collections.singletonList(planningLane))
            .isAdmitted());
    assertTrue(
        arbiter
            .publishOwnedPlan(
                planningPid,
                customPlan,
                expireDesc,
                conservativeReq,
                Collections.singletonList(planningLane))
            .isAdmitted());
  }

  @Test
  void asyncBlockerRefreshFailureAndCasExhaustionNotifyListeners() throws Exception {
    AtomicLong wallMs = new AtomicLong(1_000L);
    AtomicLong monoNs = new AtomicLong(1_000L);
    AtomicBoolean shouldThrow = new AtomicBoolean(true);
    AtomicBoolean exhaustCas = new AtomicBoolean(false);
    AtomicReference<ActiveBlockerCache> cacheRef = new AtomicReference<>();

    ActiveBlockerCache cache =
        new ActiveBlockerCache(
            1_500L,
            wallMs::get,
            monoNs::get,
            now -> {
              if (shouldThrow.get()) {
                throw new IllegalStateException("transient blocker query error");
              }
              if (exhaustCas.get()) {
                cacheRef.get().invalidate();
              }
              return Collections.emptyList();
            });
    cacheRef.set(cache);

    TableIdentifier tableId = TableIdentifier.of("cat", "db", "tbl_b08");
    ExecutorService executor = Executors.newSingleThreadExecutor();
    try {
      CountDownLatch listenerOnFailure = new CountDownLatch(1);
      CountDownLatch oneShotOnFailure = new CountDownLatch(1);
      Runnable failureListener = listenerOnFailure::countDown;
      cache.addRefreshListener(failureListener);

      ActiveBlockerCache.BlockerLookupResult first =
          cache.lookupNonBlocking(tableId, executor, oneShotOnFailure::countDown);
      assertTrue(first.isUnknownRefreshing());
      assertTrue(first.isRefreshScheduled());
      assertTrue(listenerOnFailure.await(5, TimeUnit.SECONDS));
      assertTrue(oneShotOnFailure.await(5, TimeUnit.SECONDS));
      assertFalse(cache.isRefreshInFlight());
      assertFalse(cache.hasFreshSnapshot());
      cache.removeRefreshListener(failureListener);

      // CAS retry exhaustion also notifies listeners and clears refreshInFlight.
      shouldThrow.set(false);
      exhaustCas.set(true);
      CountDownLatch listenerOnCasExhausted = new CountDownLatch(1);
      CountDownLatch oneShotOnCasExhausted = new CountDownLatch(1);
      Runnable casListener = listenerOnCasExhausted::countDown;
      cache.addRefreshListener(casListener);

      ActiveBlockerCache.BlockerLookupResult second =
          cache.lookupNonBlocking(tableId, executor, oneShotOnCasExhausted::countDown);
      assertTrue(second.isUnknownRefreshing());
      assertTrue(second.isRefreshScheduled());
      assertTrue(listenerOnCasExhausted.await(5, TimeUnit.SECONDS));
      assertTrue(oneShotOnCasExhausted.await(5, TimeUnit.SECONDS));
      assertFalse(cache.isRefreshInFlight());
      assertFalse(cache.hasFreshSnapshot());
      cache.removeRefreshListener(casListener);
    } finally {
      executor.shutdownNow();
    }
  }

  @Test
  void dispatchesByCapabilityAndKeepsTasksOnDatabaseFailure() {
    ReadyProcessRing ring = new ReadyProcessRing();
    TaskRuntime<?> cpu = task(1, 1);
    TaskRuntime<?> stale = task(1, 2);
    TaskRuntime<?> gpu = task(1, 3);
    ring.registerProcess(
        5,
        1,
        7,
        "group",
        ActionUrgency.REWRITE,
        1,
        Collections.singletonMap(CapabilityTag.CPU_GENERAL, Arrays.asList(cpu, stale)));
    ring.requeueTask(1, CapabilityTag.GPU_VECTOR, gpu);
    assertNull(ring.pollTask("other", null, "worker", 0, (e, t, k, n) -> true));
    assertThrows(
        IllegalStateException.class,
        () ->
            ring.pollTask(
                "group",
                Collections.emptySet(),
                "worker",
                0,
                (e, t, k, n) -> {
                  assertSame(cpu, t);
                  throw new IllegalStateException("injected DB failure");
                }));
    assertEquals(3, ring.readyTaskCount());
    assertEquals(1, ring.readyProcessCount());
    assertSame(cpu, ring.pollTask("group", null, "worker", 0, (e, t, k, n) -> true));
    assertSame(
        gpu,
        ring.pollTask(
            "group",
            new HashSet<>(Arrays.asList(CapabilityTag.CPU_GENERAL, CapabilityTag.GPU_VECTOR)),
            "worker",
            0,
            (e, t, k, n) -> t != stale));
    assertNull(
        ring.pollTask(
            "group",
            null,
            "worker",
            0,
            (e, t, k, n) -> {
              assertSame(stale, t);
              return false;
            }));
    assertEquals(0, ring.readyProcessCount());
    assertEquals(0, ring.readyTaskCount());
  }

  @Test
  void virtualFinishTimeBalancesQuotaAndUrgency() {
    ReadyProcessRing ring = new ReadyProcessRing();
    register(ring, 1, ActionUrgency.NORMAL_MAINTENANCE, 1, task(1, 1), task(1, 2));
    register(ring, 2, ActionUrgency.EMERGENCY, 1, task(2, 1), task(2, 2), task(2, 3));
    assertEquals(2, poll(ring).getProcessId());
    assertEquals(2, poll(ring).getProcessId());
    assertEquals(1, poll(ring).getProcessId());
    ring.updateQuota(1, 10);
    assertEquals(1, poll(ring).getProcessId());
    assertEquals(2, poll(ring).getProcessId());
  }

  @Test
  void concurrentPollersCanDispatchWhileAnotherDatabaseCommitIsPending() throws Exception {
    ReadyProcessRing ring = new ReadyProcessRing();
    TaskRuntime<?> first = task(1, 1);
    TaskRuntime<?> second = task(2, 1);
    register(ring, 1, ActionUrgency.REWRITE, 1, first);
    register(ring, 2, ActionUrgency.REWRITE, 1, second);
    CountDownLatch pending = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    ExecutorService executor = Executors.newFixedThreadPool(2);
    try {
      Future<TaskRuntime<?>> slow =
          executor.submit(
              () ->
                  ring.pollTask(
                      "group",
                      null,
                      "worker",
                      0,
                      (entry, task, token, thread) -> {
                        assertSame(first, task);
                        pending.countDown();
                        try {
                          assertTrue(release.await(10, TimeUnit.SECONDS));
                        } catch (InterruptedException interrupted) {
                          Thread.currentThread().interrupt();
                          throw new AssertionError(interrupted);
                        }
                        return true;
                      }));
      assertTrue(pending.await(10, TimeUnit.SECONDS));
      assertEquals(2, ring.readyTaskCount());
      assertSame(second, executor.submit(() -> poll(ring)).get(3, TimeUnit.SECONDS));
      assertNull(poll(ring));
      assertEquals(1, ring.readyTaskCount());
      release.countDown();
      assertSame(first, slow.get(10, TimeUnit.SECONDS));
      assertEquals(0, ring.readyTaskCount());
    } finally {
      release.countDown();
      executor.shutdownNow();
    }
  }

  @Test
  void drainsOneHundredSingleCapabilityProcessesAcrossSixteenConcurrentPollers() throws Exception {
    ReadyProcessRing ring = new ReadyProcessRing();
    int processCount = 100;
    int workers = 16;
    for (int i = 1; i <= processCount; i++) {
      register(ring, i, ActionUrgency.REWRITE, 1, task(i, 1));
    }
    ExecutorService executor = Executors.newFixedThreadPool(workers);
    CyclicBarrier start = new CyclicBarrier(workers);
    AtomicInteger polls = new AtomicInteger();
    Set<Long> claimed = ConcurrentHashMap.newKeySet();
    try {
      List<Future<?>> results = new ArrayList<>();
      for (int worker = 0; worker < workers; worker++) {
        results.add(
            executor.submit(
                () -> {
                  start.await(5, TimeUnit.SECONDS);
                  int attempt;
                  // Issue exactly one call per task. Every call has at least one unclaimed task
                  // available.
                  while ((attempt = polls.getAndIncrement()) < processCount) {
                    TaskRuntime<?> result = poll(ring);
                    assertNotNull(result, "poll returned null on request " + attempt);
                    assertTrue(
                        claimed.add(result.getProcessId()),
                        "duplicate claim " + result.getProcessId());
                  }
                  return null;
                }));
      }
      for (Future<?> result : results) {
        result.get(10, TimeUnit.SECONDS);
      }
      assertEquals(processCount, claimed.size());
      assertEquals(0, ring.readyTaskCount());
      assertNull(poll(ring));
    } finally {
      executor.shutdownNow();
    }
  }

  @Test
  void measuresPollP99WithOneThousandReadyProcesses() {
    ReadyProcessRing ring = new ReadyProcessRing();
    for (int i = 1; i <= 1000; i++) {
      register(ring, i, ActionUrgency.REWRITE, 1, task(i, 1), task(i, 2));
    }
    long[] samples = new long[1000];
    for (int i = 0; i < samples.length; i++) {
      long start = System.nanoTime();
      assertNotNull(poll(ring));
      samples[i] = System.nanoTime() - start;
    }
    Arrays.sort(samples);
    System.out.println("ReadyProcessRing poll P99 (ns): " + samples[989]);
    assertTrue(samples[989] < TimeUnit.MILLISECONDS.toNanos(10), "poll P99: " + samples[989]);
    assertEquals(1000, ring.readyProcessCount());
  }

  private static List<ActionLaneEntry> singletonLane(ActionDescriptor action) {
    return Collections.singletonList(
        new ActionLaneEntry(
            1,
            action.getActionClass(),
            action.getActionName(),
            action.getUrgency(),
            "test",
            action.getScopeKey(),
            action.getCreatedAtMillis()));
  }

  private static ActionDescriptor action(
      TableActionClass cls, ActionUrgency urgency, String scope) {
    return ActionDescriptor.builder(cls, cls.name(), urgency).scopeKey(scope).build();
  }

  private static TaskRuntime<?> task(long processId, int taskId) {
    return new TaskRuntime<>(new OptimizingTaskId(processId, taskId), null);
  }

  private static void register(
      ReadyProcessRing ring,
      long processId,
      ActionUrgency urgency,
      double quota,
      TaskRuntime<?>... tasks) {
    ring.registerProcess(
        processId,
        processId,
        7,
        "group",
        urgency,
        quota,
        Collections.singletonMap(CapabilityTag.CPU_GENERAL, Arrays.asList(tasks)));
  }

  private static TaskRuntime<?> poll(ReadyProcessRing ring) {
    return ring.pollTask("group", null, "worker", 0, (e, t, k, n) -> true);
  }
}
