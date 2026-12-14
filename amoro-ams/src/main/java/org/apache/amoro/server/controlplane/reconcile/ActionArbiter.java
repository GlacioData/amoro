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

import org.apache.amoro.api.BlockableOperation;
import org.apache.amoro.controlplane.spi.ActionConflictPolicy;
import org.apache.amoro.controlplane.spi.ActionDescriptor;
import org.apache.amoro.controlplane.spi.ActionEvalContext;
import org.apache.amoro.controlplane.spi.ActionPlanContext;
import org.apache.amoro.controlplane.spi.CapabilityTag;
import org.apache.amoro.controlplane.spi.ExecutionMode;
import org.apache.amoro.controlplane.spi.ExecutionRequirement;
import org.apache.amoro.controlplane.spi.ExternalAsyncJobSpec;
import org.apache.amoro.controlplane.spi.LocalMaintenanceSpec;
import org.apache.amoro.controlplane.spi.PinExclusionCapability;
import org.apache.amoro.controlplane.spi.StandardMaintenanceOp;
import org.apache.amoro.controlplane.spi.TableActionClass;
import org.apache.amoro.controlplane.spi.TableActionEvaluation;
import org.apache.amoro.controlplane.spi.TableActionPlan;
import org.apache.amoro.controlplane.spi.VersionPin;
import org.apache.amoro.server.AmoroManagementConf;
import org.apache.amoro.server.controlplane.persistence.ActionLaneEntry;
import org.apache.amoro.server.controlplane.reconcile.LifecycleCheckpoint.ActionScheduleState;
import org.apache.amoro.server.table.blocker.TableBlocker;
import org.apache.amoro.shade.guava32.com.google.common.base.Preconditions;

import javax.annotation.Nullable;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

/**
 * Single-table lifecycle arbiter enforcing strict serial execution ({@code <= 1} active slot per
 * table), conservative {@link VersionPin} protection, pre-evaluation backoff and real-due
 * anti-starvation scheduling, and fenced {@code PLANNING -> EXECUTING} plan publication checks.
 */
public final class ActionArbiter {

  public static final long DEFAULT_STARVATION_THRESHOLD_MILLIS =
      AmoroManagementConf.LIFECYCLE_MAINTENANCE_STARVATION_THRESHOLD.defaultValue().toMillis();

  public static final String OPTIMIZER_ENGINE = "AMORO";

  public static final String LOCAL_AMS_ENGINE = "LOCAL_AMS";

  private static final Comparator<ActionDescriptor> SCHEDULING_ORDER =
      Comparator.comparingInt((ActionDescriptor action) -> action.getUrgency().weight())
          .reversed()
          .thenComparingInt(ActionDescriptor::getPriorityOrder)
          .thenComparingLong(ActionDescriptor::getCreatedAtMillis)
          .thenComparing(ActionDescriptor::getActionName)
          .thenComparing(ActionDescriptor.admissionComparator());

  private final ActionConflictPolicy policy;
  private final long starvationThresholdMillis;
  @Nullable private final LifecycleMetrics metrics;

  public ActionArbiter() {
    this(ActionConflictPolicy.defaultBaseline());
  }

  public ActionArbiter(ActionConflictPolicy formatPolicy) {
    this(formatPolicy, DEFAULT_STARVATION_THRESHOLD_MILLIS, null);
  }

  public ActionArbiter(ActionConflictPolicy formatPolicy, long starvationThresholdMillis) {
    this(formatPolicy, starvationThresholdMillis, null);
  }

  public ActionArbiter(
      ActionConflictPolicy formatPolicy,
      Duration starvationThreshold,
      @Nullable LifecycleMetrics metrics) {
    this(
        formatPolicy,
        Objects.requireNonNull(starvationThreshold, "starvationThreshold").toMillis(),
        metrics);
  }

  public ActionArbiter(
      ActionConflictPolicy formatPolicy,
      long starvationThresholdMillis,
      @Nullable LifecycleMetrics metrics) {
    this.policy = ActionConflictPolicy.defaultBaseline().andThen(formatPolicy);
    Preconditions.checkArgument(
        starvationThresholdMillis >= 0L,
        "starvationThresholdMillis must be >= 0, got %s",
        starvationThresholdMillis);
    this.starvationThresholdMillis = starvationThresholdMillis;
    this.metrics = metrics;
  }

  public ActionConflictPolicy conflictPolicy() {
    return policy;
  }

  public long starvationThresholdMillis() {
    return starvationThresholdMillis;
  }

  /** Reason why a candidate action or plan publication could not be admitted. */
  public enum RejectionReason {
    NONE,
    LEGACY_RECOVERY_BARRIER,
    BLOCKED_BY_LEASE,
    BLOCKED_BY_PINS,
    ACTIVE_CONFLICT,
    RESOURCE_UNAVAILABLE,
    REPLAN_REQUIRED
  }

  /** Outcome classification for fenced {@code PLANNING} publication checks. */
  public enum PublishStatus {
    ADMITTED,
    EMPTY,
    ACTIVE_CONFLICT,
    REPLAN_REQUIRED
  }

  /**
   * Backward-compatible candidate selection preserving existing caller signatures until W3D
   * transitions switch to {@link #admitNewAction}. Enforces single-table strict serial execution.
   */
  public Optional<ActionDescriptor> selectNextRunnable(
      Collection<ActionDescriptor> candidates,
      Collection<ActionLaneEntry> lanes,
      Collection<TableBlocker> blockers,
      Collection<VersionPin> pins,
      long now) {
    Objects.requireNonNull(candidates, "candidates must not be null");
    return candidates.stream()
        .filter(
            candidate ->
                rejectionReason(candidate, lanes, blockers, pins, now) == RejectionReason.NONE)
        .min(SCHEDULING_ORDER);
  }

  /**
   * Backward-compatible rejection probe enforcing hard single-table serial execution ({@code
   * !lanes.isEmpty() -> ACTIVE_CONFLICT}) while preserving legacy lease/pin precedence for existing
   * callers until W3D.
   */
  public RejectionReason rejectionReason(
      ActionDescriptor candidate,
      Collection<ActionLaneEntry> lanes,
      Collection<TableBlocker> blockers,
      Collection<VersionPin> pins,
      long now) {
    Objects.requireNonNull(candidate, "candidate must not be null");
    if (candidate.getActionClass().isOptimizingLane() && hasOptimizeBlocker(blockers, now)) {
      return RejectionReason.BLOCKED_BY_LEASE;
    }
    if (isBlockedByPins(candidate, pins)) {
      return RejectionReason.BLOCKED_BY_PINS;
    }
    if (lanes != null && !lanes.isEmpty()) {
      return RejectionReason.ACTIVE_CONFLICT;
    }
    return RejectionReason.NONE;
  }

  public boolean isBlockedByPins(ActionDescriptor candidate, Collection<VersionPin> pins) {
    return isBlockedByPins(candidate, null, pins);
  }

  public boolean isBlockedByPins(
      ActionDescriptor candidate,
      @Nullable ExecutionRequirement requirement,
      Collection<VersionPin> pins) {
    Objects.requireNonNull(candidate, "candidate must not be null");
    if (pins == null || pins.isEmpty()) {
      return false;
    }
    TableActionClass actionClass = candidate.getActionClass();
    if (actionClass != TableActionClass.EXPIRE_VERSIONS
        && actionClass != TableActionClass.RECLAIM_STORAGE) {
      return false;
    }
    return !allowsFineGrainedPinBypass(requirement);
  }

  private static boolean allowsFineGrainedPinBypass(@Nullable ExecutionRequirement requirement) {
    return requirement != null
        && requirement.getMode() == ExecutionMode.LOCAL_AMS_MAINTENANCE
        && requirement.getPinCapability() == PinExclusionCapability.FINE_GRAINED_LOCAL_MAINTAINER;
  }

  private static boolean usesOptimizerTasks(ActionCandidate candidate) {
    ExecutionRequirement requirement = candidate.getRequirement();
    return requirement != null
        ? requirement.getMode() == ExecutionMode.OPTIMIZER_TASKS
        : candidate.getDescriptor().getActionClass().isOptimizingLane();
  }

  private static boolean isFineGrainedPinAwareLocalSpec(LocalMaintenanceSpec localSpec) {
    if (!localSpec.isStandardOp()) {
      return false;
    }
    StandardMaintenanceOp op = localSpec.getStandardOp();
    return op == StandardMaintenanceOp.EXPIRE_SNAPSHOTS
        || op == StandardMaintenanceOp.CLEAN_ORPHAN_FILES;
  }

  public static boolean hasOptimizeBlocker(Collection<TableBlocker> blockers, long now) {
    if (blockers == null || blockers.isEmpty()) {
      return false;
    }
    return blockers.stream()
        .anyMatch(
            blocker ->
                blocker != null
                    && blocker.getExpirationTime() > now
                    && TableBlocker.conflict(BlockableOperation.OPTIMIZE, blocker));
  }

  /**
   * Executes Step 0 through Step 3 arbitration using {@link LifecycleCheckpoint} to source the
   * legacy recovery barrier flag and persisted {@link ActionScheduleState} {@code firstDueAtMs}
   * timestamps.
   */
  public AdmissionDecision admitNewAction(
      LifecycleCheckpoint checkpoint,
      Collection<ActionCandidate> candidates,
      Collection<ActionLaneEntry> activeLanes,
      Collection<TableBlocker> blockers,
      Collection<VersionPin> activePins,
      long now) {
    Objects.requireNonNull(checkpoint, "checkpoint must not be null");
    Objects.requireNonNull(candidates, "candidates must not be null");
    Map<String, ActionScheduleState> schedules = checkpoint.getActionSchedules();
    List<ActionCandidate> resolved = new ArrayList<>(candidates.size());
    for (ActionCandidate candidate : candidates) {
      Objects.requireNonNull(candidate, "candidate must not be null");
      if (candidate.getFirstDueAtMs() <= 0L) {
        ActionScheduleState schedule = schedules.get(candidate.getActionKey());
        if (schedule != null && schedule.getFirstDueAtMs() > 0L) {
          resolved.add(candidate.withFirstDueAtMs(schedule.getFirstDueAtMs()));
          continue;
        }
      }
      resolved.add(candidate);
    }
    return admitNewAction(
        resolved,
        checkpoint.isLegacyRecoveryBarrierActive(),
        activeLanes,
        blockers,
        activePins,
        now);
  }

  /**
   * Arbitrates at most one new action for a table across all three execution channels while
   * enforcing legacy recovery barriers, single-table strict serial slots, conservative pin
   * protection, optimize lease blockers, and real-due anti-starvation fairness.
   */
  public AdmissionDecision admitNewAction(
      Collection<ActionCandidate> candidates,
      boolean legacyRecoveryBarrierActive,
      Collection<ActionLaneEntry> activeLanes,
      Collection<TableBlocker> blockers,
      Collection<VersionPin> activePins,
      long now) {
    Objects.requireNonNull(candidates, "candidates must not be null");
    Map<String, RejectionReason> rejections = new LinkedHashMap<>();

    // Step 0: Global table-level barriers forbid admitting any new action.
    if (legacyRecoveryBarrierActive) {
      for (ActionCandidate candidate : candidates) {
        Objects.requireNonNull(candidate, "candidate must not be null");
        rejections.putIfAbsent(candidate.getActionKey(), RejectionReason.LEGACY_RECOVERY_BARRIER);
      }
      return AdmissionDecision.tableRejected(RejectionReason.LEGACY_RECOVERY_BARRIER, rejections);
    }
    if (activeLanes != null && !activeLanes.isEmpty()) {
      for (ActionCandidate candidate : candidates) {
        Objects.requireNonNull(candidate, "candidate must not be null");
        rejections.putIfAbsent(candidate.getActionKey(), RejectionReason.ACTIVE_CONFLICT);
      }
      return AdmissionDecision.tableRejected(RejectionReason.ACTIVE_CONFLICT, rejections);
    }

    // Step 2: Non-blocking eligibility & resource filter per candidate.
    boolean optimizeBlocked = hasOptimizeBlocker(blockers, now);
    List<ActionCandidate> eligible = new ArrayList<>(candidates.size());
    for (ActionCandidate candidate : candidates) {
      Objects.requireNonNull(candidate, "candidate must not be null");
      ActionDescriptor descriptor = candidate.getDescriptor();
      TableActionClass actionClass = descriptor.getActionClass();

      if (isBlockedByPins(descriptor, candidate.getRequirement(), activePins)) {
        rejections.putIfAbsent(candidate.getActionKey(), RejectionReason.BLOCKED_BY_PINS);
        continue;
      }
      if (usesOptimizerTasks(candidate) && optimizeBlocked) {
        rejections.putIfAbsent(candidate.getActionKey(), RejectionReason.BLOCKED_BY_LEASE);
        continue;
      }
      if (!candidate.isResourceAvailable()) {
        rejections.putIfAbsent(candidate.getActionKey(), RejectionReason.RESOURCE_UNAVAILABLE);
        continue;
      }
      eligible.add(candidate);
    }

    if (eligible.isEmpty()) {
      return AdmissionDecision.noneAdmitted(rejections);
    }

    // Step 3: Anti-starvation deterministic fair selection.
    ActionCandidate winner = eligible.get(0);
    for (int i = 1; i < eligible.size(); i++) {
      ActionCandidate challenger = eligible.get(i);
      if (compareEligible(challenger, winner, now) < 0) {
        winner = challenger;
      }
    }
    rejections.remove(winner.getActionKey());

    boolean starvedPromotion = isStarved(winner, now);
    if (starvedPromotion && metrics != null) {
      metrics.recordMaintenanceStarvationPromotion();
    }
    boolean withdrawUnusedOptimizingGrant = !usesOptimizerTasks(winner);
    return AdmissionDecision.admitted(
        winner, rejections, starvedPromotion, withdrawUnusedOptimizingGrant);
  }

  /**
   * Validates ownership and admitted {@link ExecutionRequirement} consistency inside the {@code
   * PLANNING -> EXECUTING} publication transaction before committing a plan.
   */
  public PublishValidation publishOwnedPlan(
      ActionPlanContext planContext,
      TableActionPlan plan,
      Collection<ActionLaneEntry> activeLanes) {
    Objects.requireNonNull(planContext, "planContext must not be null");
    return publishOwnedPlan(
        planContext.getProcessId(),
        plan,
        planContext.getDescriptor(),
        planContext.getAdmittedRequirement(),
        activeLanes);
  }

  /**
   * Validates ownership and admitted {@link ExecutionRequirement} consistency inside the {@code
   * PLANNING -> EXECUTING} publication transaction before committing a plan.
   */
  public PublishValidation publishOwnedPlan(
      long planningProcessId,
      TableActionPlan plan,
      @Nullable ExecutionRequirement admittedRequirement,
      Collection<ActionLaneEntry> activeLanes) {
    return publishOwnedPlan(planningProcessId, plan, null, admittedRequirement, activeLanes);
  }

  /**
   * Validates ownership and admitted {@link ExecutionRequirement} consistency inside the {@code
   * PLANNING -> EXECUTING} publication transaction before committing a plan.
   */
  public PublishValidation publishOwnedPlan(
      long planningProcessId,
      TableActionPlan plan,
      @Nullable ActionDescriptor admittedDescriptor,
      @Nullable ExecutionRequirement admittedRequirement,
      Collection<ActionLaneEntry> activeLanes) {
    Objects.requireNonNull(plan, "plan must not be null");

    // 1. Unique matching planning owner must still hold the single active table slot.
    if (planningProcessId <= 0L || activeLanes == null || activeLanes.size() != 1) {
      return PublishValidation.activeConflict(
          planningProcessId,
          "Expected unique planning lane owner "
              + planningProcessId
              + " but found "
              + (activeLanes == null ? 0 : activeLanes.size())
              + " active lanes");
    }
    ActionLaneEntry ownerLane = activeLanes.iterator().next();
    if (ownerLane == null || ownerLane.getProcessId() != planningProcessId) {
      return PublishValidation.activeConflict(
          planningProcessId,
          "Expected planning lane owner "
              + planningProcessId
              + " but active lane is owned by "
              + (ownerLane == null ? "null" : ownerLane.getProcessId()));
    }

    // 2. Reject explicit REPLAN_REQUIRED or handle EMPTY before requirement validation.
    if (plan.isReplanRequired()) {
      return PublishValidation.replanRequired(
          planningProcessId, "Planner requested replan due to observed version drift");
    }
    if (plan.isEmpty()) {
      return PublishValidation.empty(planningProcessId);
    }

    // 3. Validate READY plan consistency with admitted requirement, lane, and descriptor.
    if (plan.getPlannedProcessId() <= 0L) {
      return PublishValidation.replanRequired(
          planningProcessId,
          "Planned processId must be positive, got " + plan.getPlannedProcessId());
    }
    if (admittedRequirement == null) {
      return PublishValidation.replanRequired(
          planningProcessId, "Missing admitted ExecutionRequirement for planning publication");
    }

    ActionDescriptor planDescriptor = plan.getDescriptor();
    if (ownerLane.getActionClass() != planDescriptor.getActionClass()
        || !Objects.equals(ownerLane.getActionName(), planDescriptor.getActionName())) {
      return PublishValidation.replanRequired(
          planningProcessId,
          "Planned action "
              + planDescriptor.getActionClass()
              + ":"
              + planDescriptor.getActionName()
              + " drifted from lane "
              + ownerLane.getActionClass()
              + ":"
              + ownerLane.getActionName());
    }
    if (admittedDescriptor != null
        && (admittedDescriptor.getActionClass() != planDescriptor.getActionClass()
            || !Objects.equals(
                admittedDescriptor.getActionName(), planDescriptor.getActionName()))) {
      return PublishValidation.replanRequired(
          planningProcessId,
          "Planned action "
              + planDescriptor.getActionClass()
              + ":"
              + planDescriptor.getActionName()
              + " drifted from admitted descriptor "
              + admittedDescriptor.getActionClass()
              + ":"
              + admittedDescriptor.getActionName());
    }
    if (plan.getMode() != admittedRequirement.getMode()) {
      return PublishValidation.replanRequired(
          planningProcessId,
          "Planned mode "
              + plan.getMode()
              + " drifted from admitted mode "
              + admittedRequirement.getMode());
    }

    switch (admittedRequirement.getMode()) {
      case OPTIMIZER_TASKS:
        CapabilityTag requiredCapability = admittedRequirement.getRequiredCapability();
        if (!Objects.equals(requiredCapability, planDescriptor.getRequiredCapability())
            || (admittedDescriptor != null
                && !Objects.equals(
                    admittedDescriptor.getRequiredCapability(),
                    planDescriptor.getRequiredCapability()))) {
          return PublishValidation.replanRequired(
              planningProcessId,
              "Planned capability "
                  + planDescriptor.getRequiredCapability()
                  + " drifted from admitted capability "
                  + requiredCapability);
        }
        break;
      case LOCAL_AMS_MAINTENANCE:
        LocalMaintenanceSpec localSpec = plan.getLocalMaintenanceSpec();
        if (localSpec == null) {
          return PublishValidation.replanRequired(
              planningProcessId, "Missing LocalMaintenanceSpec for LOCAL_AMS_MAINTENANCE plan");
        }
        if (admittedRequirement.getPinCapability()
                == PinExclusionCapability.FINE_GRAINED_LOCAL_MAINTAINER
            && !isFineGrainedPinAwareLocalSpec(localSpec)) {
          return PublishValidation.replanRequired(
              planningProcessId,
              "LocalMaintenanceSpec "
                  + localSpec
                  + " is not pin-aware for admitted PinExclusionCapability."
                  + admittedRequirement.getPinCapability());
        }
        break;
      case EXTERNAL_ASYNC_ENGINE:
        ExternalAsyncJobSpec externalJobSpec = plan.getExternalJobSpec();
        if (externalJobSpec == null
            || !Objects.equals(
                admittedRequirement.getEngineName(), externalJobSpec.getExecutionEngine())) {
          return PublishValidation.replanRequired(
              planningProcessId,
              "Planned engine "
                  + (externalJobSpec == null ? null : externalJobSpec.getExecutionEngine())
                  + " drifted from admitted engine "
                  + admittedRequirement.getEngineName());
        }
        break;
      default:
        throw new IllegalStateException(
            "Unsupported ExecutionMode: " + admittedRequirement.getMode());
    }

    long createdAt =
        planDescriptor.getCreatedAtMillis() > 0L
            ? planDescriptor.getCreatedAtMillis()
            : ownerLane.getCreatedAt();
    ActionLaneEntry migratedLane =
        new ActionLaneEntry(
            plan.getPlannedProcessId(),
            planDescriptor.getActionClass(),
            planDescriptor.getActionName(),
            planDescriptor.getUrgency(),
            executionEngineFor(plan),
            planDescriptor.getScopeKey(),
            createdAt);
    return PublishValidation.admitted(planningProcessId, plan.getPlannedProcessId(), migratedLane);
  }

  public boolean isStarved(ActionCandidate candidate, long now) {
    Objects.requireNonNull(candidate, "candidate must not be null");
    if (candidate.getDescriptor().getActionClass().isOptimizingLane()) {
      return false;
    }
    long firstDueAtMs = candidate.getFirstDueAtMs();
    return firstDueAtMs > 0L
        && now >= firstDueAtMs
        && (now - firstDueAtMs) >= starvationThresholdMillis;
  }

  private int compareEligible(ActionCandidate left, ActionCandidate right, long now) {
    boolean leftStarved = isStarved(left, now);
    boolean rightStarved = isStarved(right, now);
    if (leftStarved != rightStarved) {
      return leftStarved ? -1 : 1;
    }
    if (leftStarved) {
      int byFirstDue = Long.compare(left.getFirstDueAtMs(), right.getFirstDueAtMs());
      if (byFirstDue != 0) {
        return byFirstDue;
      }
    }
    ActionDescriptor leftDesc = left.getDescriptor();
    ActionDescriptor rightDesc = right.getDescriptor();
    int byUrgency =
        Integer.compare(rightDesc.getUrgency().weight(), leftDesc.getUrgency().weight());
    if (byUrgency != 0) {
      return byUrgency;
    }
    int byPriority = Integer.compare(leftDesc.getPriorityOrder(), rightDesc.getPriorityOrder());
    if (byPriority != 0) {
      return byPriority;
    }
    int byCreatedAt = Long.compare(leftDesc.getCreatedAtMillis(), rightDesc.getCreatedAtMillis());
    if (byCreatedAt != 0) {
      return byCreatedAt;
    }
    int byActionKey = left.getActionKey().compareTo(right.getActionKey());
    if (byActionKey != 0) {
      return byActionKey;
    }
    return ActionDescriptor.admissionComparator().compare(leftDesc, rightDesc);
  }

  /** Returns the canonical lane {@code executionEngine} marker for {@code mode}. */
  public static String executionEngineFor(
      ExecutionMode mode, @Nullable ExecutionRequirement requirement) {
    Objects.requireNonNull(mode, "mode must not be null");
    switch (mode) {
      case OPTIMIZER_TASKS:
        return OPTIMIZER_ENGINE;
      case LOCAL_AMS_MAINTENANCE:
        return LOCAL_AMS_ENGINE;
      case EXTERNAL_ASYNC_ENGINE:
        String engineName = requirement == null ? null : requirement.getEngineName();
        Preconditions.checkArgument(
            engineName != null && !engineName.trim().isEmpty(),
            "EXTERNAL_ASYNC_ENGINE requires a non-blank engineName");
        return engineName.trim();
      default:
        throw new IllegalArgumentException("Unsupported ExecutionMode: " + mode);
    }
  }

  /** Returns the canonical lane {@code executionEngine} marker for {@code plan}. */
  public static String executionEngineFor(TableActionPlan plan) {
    Objects.requireNonNull(plan, "plan must not be null");
    switch (plan.getMode()) {
      case OPTIMIZER_TASKS:
        return OPTIMIZER_ENGINE;
      case LOCAL_AMS_MAINTENANCE:
        return LOCAL_AMS_ENGINE;
      case EXTERNAL_ASYNC_ENGINE:
        ExternalAsyncJobSpec spec = plan.getExternalJobSpec();
        Preconditions.checkArgument(
            spec != null && !spec.getExecutionEngine().trim().isEmpty(),
            "EXTERNAL_ASYNC_ENGINE plan requires a non-null ExternalAsyncJobSpec");
        return spec.getExecutionEngine();
      default:
        throw new IllegalArgumentException("Unsupported ExecutionMode: " + plan.getMode());
    }
  }

  /** Builds the initial {@code PLANNING} lane entry preserving channel identity across crashes. */
  public static ActionLaneEntry planningLaneEntry(
      long planningProcessId, ActionDescriptor descriptor, ExecutionRequirement requirement) {
    Objects.requireNonNull(descriptor, "descriptor must not be null");
    Objects.requireNonNull(requirement, "requirement must not be null");
    return new ActionLaneEntry(
        planningProcessId,
        descriptor.getActionClass(),
        descriptor.getActionName(),
        descriptor.getUrgency(),
        executionEngineFor(requirement.getMode(), requirement),
        descriptor.getScopeKey(),
        descriptor.getCreatedAtMillis());
  }

  /**
   * Computes {@code Math.max(nextDueAtMs, backoffUntilMs)} ignoring {@code <= 0} sentinels ({@code
   * <= 0} means due immediately / no backoff).
   */
  public static long eligibleAtMs(@Nullable ActionScheduleState schedule) {
    if (schedule == null) {
      return 0L;
    }
    long nextDue = schedule.getNextDueAtMs() > 0L ? schedule.getNextDueAtMs() : 0L;
    long backoff = schedule.getBackoffUntilMs() > 0L ? schedule.getBackoffUntilMs() : 0L;
    return Math.max(nextDue, backoff);
  }

  /**
   * Returns {@code true} when {@code now < backoffUntilMs} so storage-heavy evaluations are skipped
   * prior to execution while retaining the original {@code firstDueAtMs}.
   */
  public static boolean shouldSkipDueToBackoff(@Nullable ActionScheduleState schedule, long now) {
    return schedule != null && schedule.getBackoffUntilMs() > now;
  }

  /**
   * Clears {@code firstDueAtMs = 0L}, clears expired backoff/failure counters, and updates {@code
   * nextDueAtMs} while preserving {@code lastSuccessAtMs} when an action evaluates unnecessary.
   */
  public static ActionScheduleState onEvaluatedNotNecessary(
      @Nullable ActionScheduleState existing, long nextDueAtMs) {
    long sanitizedNextDue = Math.max(0L, nextDueAtMs);
    long lastSuccess = existing == null ? 0L : Math.max(0L, existing.getLastSuccessAtMs());
    return ActionScheduleState.of(sanitizedNextDue, 0L, 0L, 0, lastSuccess);
  }

  /**
   * Updates the schedule map entry keyed by {@code actionKey} when evaluation returns unnecessary.
   */
  public static Map<String, ActionScheduleState> onEvaluatedNotNecessary(
      @Nullable Map<String, ActionScheduleState> schedules, String actionKey, long nextDueAtMs) {
    String key = normalizeActionKey(actionKey);
    Map<String, ActionScheduleState> updated =
        schedules == null ? new LinkedHashMap<>() : new LinkedHashMap<>(schedules);
    updated.put(key, onEvaluatedNotNecessary(updated.get(key), nextDueAtMs));
    return Collections.unmodifiableMap(updated);
  }

  /**
   * Updates the schedule map entry keyed by the request's {@link ActionEvalContext#getActionKey()}
   * when evaluation returns unnecessary (since unnecessary evaluations carry no descriptor).
   */
  public static Map<String, ActionScheduleState> onEvaluatedNotNecessary(
      @Nullable Map<String, ActionScheduleState> schedules,
      ActionEvalContext request,
      long nextDueAtMs) {
    Objects.requireNonNull(request, "request must not be null");
    return onEvaluatedNotNecessary(schedules, request.getActionKey(), nextDueAtMs);
  }

  /**
   * Anchors {@code firstDueAtMs} on the real {@code scheduledDueAtMs} ({@code <= now}) rather than
   * the later observation time after another long-running action finishes.
   */
  public static ActionScheduleState onEvaluatedNecessary(
      @Nullable ActionScheduleState existing, long scheduledDueAtMs, long now) {
    long existingNextDue = existing == null ? 0L : Math.max(0L, existing.getNextDueAtMs());
    long existingFirstDue = existing == null ? 0L : Math.max(0L, existing.getFirstDueAtMs());
    long backoff = existing == null ? 0L : Math.max(0L, existing.getBackoffUntilMs());
    int failures = existing == null ? 0 : Math.max(0, existing.getConsecutiveFailures());
    long lastSuccess = existing == null ? 0L : Math.max(0L, existing.getLastSuccessAtMs());

    long nextDue = scheduledDueAtMs > 0L ? scheduledDueAtMs : existingNextDue;
    long firstDue = existingFirstDue;
    if (scheduledDueAtMs > 0L && scheduledDueAtMs <= now) {
      firstDue =
          existingFirstDue > 0L ? Math.min(existingFirstDue, scheduledDueAtMs) : scheduledDueAtMs;
    }
    return ActionScheduleState.of(nextDue, firstDue, backoff, failures, lastSuccess);
  }

  /**
   * Updates the schedule map entry keyed by {@code actionKey} when evaluation returns necessary.
   */
  public static Map<String, ActionScheduleState> onEvaluatedNecessary(
      @Nullable Map<String, ActionScheduleState> schedules,
      String actionKey,
      long scheduledDueAtMs,
      long now) {
    String key = normalizeActionKey(actionKey);
    Map<String, ActionScheduleState> updated =
        schedules == null ? new LinkedHashMap<>() : new LinkedHashMap<>(schedules);
    updated.put(key, onEvaluatedNecessary(updated.get(key), scheduledDueAtMs, now));
    return Collections.unmodifiableMap(updated);
  }

  /** Resets {@code firstDueAtMs}, backoff, and failure count upon successful action completion. */
  public static ActionScheduleState onExecutionSucceeded(
      @Nullable ActionScheduleState existing, long completedAtMs, long nextDueAtMs) {
    return ActionScheduleState.of(
        Math.max(0L, nextDueAtMs), 0L, 0L, 0, Math.max(0L, completedAtMs));
  }

  /**
   * Advances {@code backoffUntilMs} and {@code consecutiveFailures} on execution/eval failure while
   * preserving the original {@code firstDueAtMs} and {@code lastSuccessAtMs}.
   */
  public static ActionScheduleState onExecutionBackedOff(
      @Nullable ActionScheduleState existing, long backoffUntilMs) {
    long nextDue = existing == null ? 0L : Math.max(0L, existing.getNextDueAtMs());
    long firstDue = existing == null ? 0L : Math.max(0L, existing.getFirstDueAtMs());
    int failures = existing == null ? 1 : Math.max(0, existing.getConsecutiveFailures()) + 1;
    long lastSuccess = existing == null ? 0L : Math.max(0L, existing.getLastSuccessAtMs());
    return ActionScheduleState.of(
        nextDue, firstDue, Math.max(0L, backoffUntilMs), failures, lastSuccess);
  }

  /**
   * Returns the earliest positive wakeup timestamp across {@code eligibleAtTimes}, or {@code 0}.
   */
  public static long nextTableWakeupAtMs(@Nullable Collection<Long> eligibleAtTimes) {
    if (eligibleAtTimes == null || eligibleAtTimes.isEmpty()) {
      return 0L;
    }
    long earliest = Long.MAX_VALUE;
    for (Long time : eligibleAtTimes) {
      if (time != null && time > 0L && time < earliest) {
        earliest = time;
      }
    }
    return earliest == Long.MAX_VALUE ? 0L : earliest;
  }

  /** Returns the earliest positive wakeup timestamp across {@code schedules}, or {@code 0}. */
  public static long nextScheduleWakeupAtMs(@Nullable Collection<ActionScheduleState> schedules) {
    if (schedules == null || schedules.isEmpty()) {
      return 0L;
    }
    long earliest = Long.MAX_VALUE;
    for (ActionScheduleState schedule : schedules) {
      long eligible = eligibleAtMs(schedule);
      if (eligible > 0L && eligible < earliest) {
        earliest = eligible;
      }
    }
    return earliest == Long.MAX_VALUE ? 0L : earliest;
  }

  private static String normalizeActionKey(String actionKey) {
    Objects.requireNonNull(actionKey, "actionKey must not be null");
    String trimmed = actionKey.trim();
    Preconditions.checkArgument(!trimmed.isEmpty(), "actionKey must not be blank");
    return trimmed;
  }

  /** Immutable candidate submitted to {@link #admitNewAction}. */
  public static final class ActionCandidate {
    private final String actionKey;
    private final ActionDescriptor descriptor;
    @Nullable private final ExecutionRequirement requirement;
    private final long firstDueAtMs;
    private final boolean resourceAvailable;

    private ActionCandidate(
        String actionKey,
        ActionDescriptor descriptor,
        @Nullable ExecutionRequirement requirement,
        long firstDueAtMs,
        boolean resourceAvailable) {
      this.actionKey = normalizeActionKey(actionKey);
      this.descriptor = Objects.requireNonNull(descriptor, "descriptor must not be null");
      this.requirement = requirement;
      Preconditions.checkArgument(
          firstDueAtMs >= 0L, "firstDueAtMs must be >= 0, got %s", firstDueAtMs);
      this.firstDueAtMs = firstDueAtMs;
      this.resourceAvailable = resourceAvailable;
    }

    public static ActionCandidate of(
        String actionKey,
        TableActionEvaluation evaluation,
        @Nullable ActionScheduleState schedule) {
      return of(actionKey, evaluation, schedule, true);
    }

    public static ActionCandidate of(
        String actionKey,
        TableActionEvaluation evaluation,
        @Nullable ActionScheduleState schedule,
        boolean resourceAvailable) {
      Objects.requireNonNull(evaluation, "evaluation must not be null");
      Preconditions.checkArgument(
          evaluation.isNecessary() && evaluation.getDescriptor() != null,
          "Admission candidate requires a necessary TableActionEvaluation");
      return of(
          actionKey,
          evaluation.getDescriptor(),
          evaluation.getExecutionRequirement(),
          schedule,
          resourceAvailable);
    }

    public static ActionCandidate of(
        ActionDescriptor descriptor,
        @Nullable ExecutionRequirement requirement,
        long firstDueAtMs) {
      Objects.requireNonNull(descriptor, "descriptor must not be null");
      return new ActionCandidate(
          LifecycleCheckpoint.actionKey(descriptor), descriptor, requirement, firstDueAtMs, true);
    }

    public static ActionCandidate of(
        String actionKey,
        ActionDescriptor descriptor,
        @Nullable ExecutionRequirement requirement,
        long firstDueAtMs) {
      return new ActionCandidate(actionKey, descriptor, requirement, firstDueAtMs, true);
    }

    public static ActionCandidate of(
        String actionKey,
        ActionDescriptor descriptor,
        @Nullable ExecutionRequirement requirement,
        @Nullable ActionScheduleState schedule,
        boolean resourceAvailable) {
      long firstDue = schedule == null ? 0L : Math.max(0L, schedule.getFirstDueAtMs());
      return new ActionCandidate(actionKey, descriptor, requirement, firstDue, resourceAvailable);
    }

    public static Builder builder(ActionDescriptor descriptor) {
      return new Builder(descriptor);
    }

    public String getActionKey() {
      return actionKey;
    }

    public ActionDescriptor getDescriptor() {
      return descriptor;
    }

    @Nullable
    public ExecutionRequirement getRequirement() {
      return requirement;
    }

    public long getFirstDueAtMs() {
      return firstDueAtMs;
    }

    public boolean isResourceAvailable() {
      return resourceAvailable;
    }

    public ActionCandidate withFirstDueAtMs(long firstDueAtMs) {
      return new ActionCandidate(
          actionKey, descriptor, requirement, firstDueAtMs, resourceAvailable);
    }

    public ActionCandidate withResourceAvailable(boolean resourceAvailable) {
      return new ActionCandidate(
          actionKey, descriptor, requirement, firstDueAtMs, resourceAvailable);
    }

    @Override
    public boolean equals(Object o) {
      if (this == o) {
        return true;
      }
      if (!(o instanceof ActionCandidate)) {
        return false;
      }
      ActionCandidate that = (ActionCandidate) o;
      return firstDueAtMs == that.firstDueAtMs
          && resourceAvailable == that.resourceAvailable
          && actionKey.equals(that.actionKey)
          && descriptor.equals(that.descriptor)
          && Objects.equals(requirement, that.requirement);
    }

    @Override
    public int hashCode() {
      return Objects.hash(actionKey, descriptor, requirement, firstDueAtMs, resourceAvailable);
    }

    @Override
    public String toString() {
      return "ActionCandidate{"
          + "actionKey='"
          + actionKey
          + '\''
          + ", descriptor="
          + descriptor
          + ", requirement="
          + requirement
          + ", firstDueAtMs="
          + firstDueAtMs
          + ", resourceAvailable="
          + resourceAvailable
          + '}';
    }

    /** Builder for {@link ActionCandidate}. */
    public static final class Builder {
      private final ActionDescriptor descriptor;
      @Nullable private String actionKey;
      @Nullable private ExecutionRequirement requirement;
      private long firstDueAtMs = 0L;
      private boolean resourceAvailable = true;

      private Builder(ActionDescriptor descriptor) {
        this.descriptor = Objects.requireNonNull(descriptor, "descriptor must not be null");
      }

      public Builder actionKey(@Nullable String actionKey) {
        this.actionKey = actionKey == null ? null : normalizeActionKey(actionKey);
        return this;
      }

      public Builder requirement(@Nullable ExecutionRequirement requirement) {
        this.requirement = requirement;
        return this;
      }

      public Builder scheduleState(@Nullable ActionScheduleState schedule) {
        this.firstDueAtMs = schedule == null ? 0L : Math.max(0L, schedule.getFirstDueAtMs());
        return this;
      }

      public Builder firstDueAtMs(long firstDueAtMs) {
        Preconditions.checkArgument(
            firstDueAtMs >= 0L, "firstDueAtMs must be >= 0, got %s", firstDueAtMs);
        this.firstDueAtMs = firstDueAtMs;
        return this;
      }

      public Builder resourceAvailable(boolean resourceAvailable) {
        this.resourceAvailable = resourceAvailable;
        return this;
      }

      public ActionCandidate build() {
        String key = actionKey != null ? actionKey : LifecycleCheckpoint.actionKey(descriptor);
        return new ActionCandidate(key, descriptor, requirement, firstDueAtMs, resourceAvailable);
      }
    }
  }

  /** Immutable outcome returned by {@link #admitNewAction}. */
  public static final class AdmissionDecision {
    @Nullable private final ActionCandidate winner;
    private final RejectionReason tableRejectionReason;
    private final Map<String, RejectionReason> rejectedReasons;
    private final boolean starvedPromotion;
    private final boolean withdrawUnusedOptimizingGrant;

    private AdmissionDecision(
        @Nullable ActionCandidate winner,
        RejectionReason tableRejectionReason,
        Map<String, RejectionReason> rejectedReasons,
        boolean starvedPromotion,
        boolean withdrawUnusedOptimizingGrant) {
      this.winner = winner;
      this.tableRejectionReason =
          Objects.requireNonNull(tableRejectionReason, "tableRejectionReason must not be null");
      this.rejectedReasons =
          rejectedReasons.isEmpty()
              ? Collections.emptyMap()
              : Collections.unmodifiableMap(new LinkedHashMap<>(rejectedReasons));
      this.starvedPromotion = starvedPromotion;
      this.withdrawUnusedOptimizingGrant = withdrawUnusedOptimizingGrant;
    }

    private static AdmissionDecision tableRejected(
        RejectionReason tableReason, Map<String, RejectionReason> rejections) {
      return new AdmissionDecision(null, tableReason, rejections, false, false);
    }

    private static AdmissionDecision noneAdmitted(Map<String, RejectionReason> rejections) {
      return new AdmissionDecision(null, RejectionReason.NONE, rejections, false, false);
    }

    private static AdmissionDecision admitted(
        ActionCandidate winner,
        Map<String, RejectionReason> rejections,
        boolean starvedPromotion,
        boolean withdrawUnusedOptimizingGrant) {
      return new AdmissionDecision(
          winner,
          RejectionReason.NONE,
          rejections,
          starvedPromotion,
          withdrawUnusedOptimizingGrant);
    }

    public boolean isAdmitted() {
      return winner != null;
    }

    public Optional<ActionCandidate> getWinner() {
      return Optional.ofNullable(winner);
    }

    public Optional<ActionDescriptor> getWinnerDescriptor() {
      return winner == null ? Optional.empty() : Optional.of(winner.getDescriptor());
    }

    public Optional<ExecutionRequirement> getWinnerRequirement() {
      return winner == null ? Optional.empty() : Optional.ofNullable(winner.getRequirement());
    }

    public RejectionReason getTableRejectionReason() {
      return tableRejectionReason;
    }

    public RejectionReason getPrimaryRejectionReason() {
      if (winner != null) {
        return RejectionReason.NONE;
      }
      if (tableRejectionReason != RejectionReason.NONE) {
        return tableRejectionReason;
      }
      if (!rejectedReasons.isEmpty()) {
        return rejectedReasons.values().iterator().next();
      }
      return RejectionReason.NONE;
    }

    public Map<String, RejectionReason> getRejectedReasons() {
      return rejectedReasons;
    }

    public RejectionReason rejectionReasonFor(String actionKey) {
      Objects.requireNonNull(actionKey, "actionKey must not be null");
      if (tableRejectionReason != RejectionReason.NONE) {
        return tableRejectionReason;
      }
      return rejectedReasons.getOrDefault(actionKey, RejectionReason.NONE);
    }

    public boolean isStarvedPromotion() {
      return starvedPromotion;
    }

    public boolean shouldWithdrawUnusedOptimizingGrant() {
      return withdrawUnusedOptimizingGrant;
    }

    @Override
    public String toString() {
      return "AdmissionDecision{"
          + "admitted="
          + (winner != null)
          + ", winner="
          + (winner == null ? null : winner.getActionKey())
          + ", tableRejectionReason="
          + tableRejectionReason
          + ", rejectedReasons="
          + rejectedReasons
          + ", starvedPromotion="
          + starvedPromotion
          + ", withdrawUnusedOptimizingGrant="
          + withdrawUnusedOptimizingGrant
          + '}';
    }
  }

  /**
   * Immutable validation & atomic PID/Lane migration result returned by {@link #publishOwnedPlan}.
   */
  public static final class PublishValidation {
    private final PublishStatus status;
    private final RejectionReason rejectionReason;
    private final long planningProcessId;
    private final long targetProcessId;
    @Nullable private final ActionLaneEntry migratedLane;
    @Nullable private final String reason;

    private PublishValidation(
        PublishStatus status,
        RejectionReason rejectionReason,
        long planningProcessId,
        long targetProcessId,
        @Nullable ActionLaneEntry migratedLane,
        @Nullable String reason) {
      this.status = Objects.requireNonNull(status, "status must not be null");
      this.rejectionReason =
          Objects.requireNonNull(rejectionReason, "rejectionReason must not be null");
      this.planningProcessId = planningProcessId;
      this.targetProcessId = targetProcessId;
      this.migratedLane = migratedLane;
      this.reason = reason;
    }

    private static PublishValidation admitted(
        long planningProcessId, long targetProcessId, ActionLaneEntry migratedLane) {
      return new PublishValidation(
          PublishStatus.ADMITTED,
          RejectionReason.NONE,
          planningProcessId,
          targetProcessId,
          Objects.requireNonNull(migratedLane, "migratedLane"),
          null);
    }

    private static PublishValidation empty(long planningProcessId) {
      return new PublishValidation(
          PublishStatus.EMPTY, RejectionReason.NONE, planningProcessId, 0L, null, null);
    }

    private static PublishValidation activeConflict(long planningProcessId, String reason) {
      return new PublishValidation(
          PublishStatus.ACTIVE_CONFLICT,
          RejectionReason.ACTIVE_CONFLICT,
          planningProcessId,
          0L,
          null,
          reason);
    }

    private static PublishValidation replanRequired(long planningProcessId, String reason) {
      return new PublishValidation(
          PublishStatus.REPLAN_REQUIRED,
          RejectionReason.REPLAN_REQUIRED,
          planningProcessId,
          0L,
          null,
          reason);
    }

    public PublishStatus getStatus() {
      return status;
    }

    public boolean isAdmitted() {
      return status == PublishStatus.ADMITTED;
    }

    public boolean isEmptyPlan() {
      return status == PublishStatus.EMPTY;
    }

    public boolean isActiveConflict() {
      return status == PublishStatus.ACTIVE_CONFLICT;
    }

    public boolean isReplanRequired() {
      return status == PublishStatus.REPLAN_REQUIRED;
    }

    public RejectionReason getRejectionReason() {
      return rejectionReason;
    }

    public long getPlanningProcessId() {
      return planningProcessId;
    }

    public long getTargetProcessId() {
      return targetProcessId;
    }

    public boolean requiresPidMigration() {
      return status == PublishStatus.ADMITTED && planningProcessId != targetProcessId;
    }

    @Nullable
    public ActionLaneEntry getMigratedLane() {
      return migratedLane;
    }

    @Nullable
    public String getReason() {
      return reason;
    }

    @Override
    public String toString() {
      return "PublishValidation{"
          + "status="
          + status
          + ", rejectionReason="
          + rejectionReason
          + ", planningProcessId="
          + planningProcessId
          + ", targetProcessId="
          + targetProcessId
          + ", requiresPidMigration="
          + requiresPidMigration()
          + ", reason='"
          + reason
          + '\''
          + '}';
    }
  }
}
