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

import static org.apache.amoro.server.controlplane.optimizing.OptimizingRecoveryCoordinator.collectEnabledActions;
import static org.apache.amoro.server.controlplane.optimizing.OptimizingRecoveryCoordinator.pruneSchedules;
import static org.apache.amoro.server.controlplane.optimizing.OptimizingRecoveryCoordinator.scheduleWaitUntilMs;
import static org.apache.amoro.server.controlplane.optimizing.OptimizingRecoveryCoordinator.stamp;
import static org.apache.amoro.server.controlplane.optimizing.OptimizingRecoveryCoordinator.updateEvaluatedSchedule;

import org.apache.amoro.AmoroTable;
import org.apache.amoro.controlplane.spi.ActionDescriptor;
import org.apache.amoro.controlplane.spi.ActionEvalContext;
import org.apache.amoro.controlplane.spi.ActionUrgency;
import org.apache.amoro.controlplane.spi.CapabilityTag;
import org.apache.amoro.controlplane.spi.ExecutionMode;
import org.apache.amoro.controlplane.spi.ExecutionRequirement;
import org.apache.amoro.controlplane.spi.TableActionClass;
import org.apache.amoro.controlplane.spi.TableActionEvaluation;
import org.apache.amoro.controlplane.spi.TableVersionStamp;
import org.apache.amoro.controlplane.spi.VersionPin;
import org.apache.amoro.server.controlplane.optimizing.OptimizingProjectionPolicy;
import org.apache.amoro.server.controlplane.optimizing.OptimizingRecoveryCoordinator.ProcessRecovery;
import org.apache.amoro.server.controlplane.persistence.ActionLaneEntry;
import org.apache.amoro.server.controlplane.reconcile.ActionArbiter.ActionCandidate;
import org.apache.amoro.server.controlplane.reconcile.LifecycleCheckpoint.ActionScheduleState;
import org.apache.amoro.server.controlplane.scheduler.AsyncExternalActionTracker;
import org.apache.amoro.server.controlplane.scheduler.BoundedAsyncStagePools;
import org.apache.amoro.server.controlplane.scheduler.LocalMaintenanceExecutor;
import org.apache.amoro.server.table.DefaultTableRuntime;
import org.apache.amoro.server.table.blocker.TableBlocker;

import javax.annotation.Nullable;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;

/** Eligibility, pending optimizer demand and short-lived maintenance permits for one evaluation. */
final class TableTransitionAdmission {
  private final Map<String, Integer> localAdmissions = new HashMap<>();
  private final BoundedAsyncStagePools pools;
  private final AsyncExternalActionTracker external;
  private final ProcessRecovery recovery;

  TableTransitionAdmission(
      BoundedAsyncStagePools pools, AsyncExternalActionTracker external, ProcessRecovery recovery) {
    this.pools = pools;
    this.external = external;
    this.recovery = recovery;
  }

  Admission open(LocalMaintenanceExecutor local, LifecycleMetrics metrics) {
    return new Admission(local, metrics);
  }

  /** Evaluate plugins before acquiring the table fence. The locked admission rechecks resources. */
  static final class Evaluation {
    private final TableLifecycleController table;
    private final LifecycleCheckpoint current;
    private final boolean unifiedMaintenanceEnabled;
    private final long now;
    final Map<ActionDescriptor, TableActionEvaluation> evaluations = new LinkedHashMap<>();
    final Map<String, ActionScheduleState> schedules;
    long delay;
    boolean retry;
    boolean evaluatedOptimizing;
    @Nullable AmoroTable<?> target;

    Evaluation(
        TableLifecycleController table,
        LifecycleCheckpoint current,
        List<VersionPin> activePins,
        boolean unifiedMaintenanceEnabled,
        long now,
        long coldPatrolNanos) {
      this.table = table;
      this.current = current;
      this.unifiedMaintenanceEnabled = unifiedMaintenanceEnabled;
      this.now = now;
      Set<String> enabledKeys = new HashSet<>();
      Set<TableActionClass> classOnlyActions = new HashSet<>();
      Map<TableActionClass, List<String>> enabledClassNames =
          collectEnabledActions(
              table.plugin,
              table.runtime,
              table.optimizingAllowed.getAsBoolean(),
              unifiedMaintenanceEnabled,
              enabledKeys,
              classOnlyActions);
      schedules = pruneSchedules(current.getActionSchedules(), enabledKeys, classOnlyActions);
      delay = coldPatrolNanos;
      TableVersionStamp observed = stamp(current.observedBase, current.observedChange);
      TableVersionStamp reconciled = stamp(current.reconciledBase, current.reconciledChange);
      for (Map.Entry<TableActionClass, List<String>> entry : enabledClassNames.entrySet()) {
        TableActionClass actionClass = entry.getKey();
        boolean optimizing = actionClass.isOptimizingLane();
        evaluatedOptimizing |= optimizing;
        List<String> names = entry.getValue();
        boolean classOnly = !optimizing && classOnlyActions.contains(actionClass);
        for (String name : names.isEmpty() ? Collections.<String>singletonList(null) : names) {
          ActionEvalContext request =
              ActionEvalContext.builder(table.runtime, actionClass)
                  .actionName(name)
                  .activePins(activePins)
                  .observedVersion(observed)
                  .lastReconciledVersion(reconciled)
                  .evaluateTimeMillis(now)
                  .forceEvaluate(current.forceEvaluation)
                  .build();
          evaluateAction(request, classOnly);
        }
      }
      if (table.group != null) {
        if (!table.optimizingAllowed.getAsBoolean()) {
          ((DefaultTableRuntime) table.runtime).setLatestEvaluatedNeedOptimizing(false);
        } else if (evaluatedOptimizing && (!retry || !evaluations.isEmpty())) {
          ((DefaultTableRuntime) table.runtime)
              .setLatestEvaluatedNeedOptimizing(
                  evaluations.keySet().stream()
                      .anyMatch(d -> d.getActionClass().isOptimizingLane()));
        }
      }
    }

    private boolean waiting(String key, String actionName) {
      ActionScheduleState prior = schedules.get(key);
      long until = scheduleWaitUntilMs(table.plugin, table.runtime, actionName, prior);
      if (until > now) {
        delay = Math.min(delay, TimeUnit.MILLISECONDS.toNanos(until - now));
        table.evaluateAfterMs = Math.min(table.evaluateAfterMs, until);
        return true;
      }
      return ActionArbiter.shouldSkipDueToBackoff(prior, now);
    }

    private void evaluateAction(ActionEvalContext request, boolean classOnly) {
      TableActionClass actionClass = request.getActionClass();
      boolean optimizing = actionClass.isOptimizingLane();
      String key = request.getActionKey();
      String effectiveName =
          request.getActionName() != null
              ? request.getActionName()
              : actionClass.defaultActionName();
      if (!optimizing && waiting(key, effectiveName)) {
        return;
      }
      if (target == null) {
        target = table.table.get();
      }
      ActionEvalContext context = request.toBuilder().table(target).build();
      Set<String> classOnlyReturnedKeys = classOnly ? new HashSet<String>() : null;
      for (TableActionEvaluation evaluation : table.plugin.evaluateAll(context)) {
        ActionDescriptor descriptor = evaluation.getDescriptor();
        if (table.group != null
            && OptimizingProjectionPolicy.allowPendingAndMetricsUpdate(
                descriptor == null ? actionClass : descriptor.getActionClass())
            && evaluation.getReusableAnalysis() != null) {
          ((DefaultTableRuntime) table.runtime)
              .updateTableSummaryIfCurrent(evaluation.getReusableAnalysis());
        }
        long check = evaluation.getNextCheckDelayMillis();
        if (!optimizing) {
          String actionKey = descriptor == null ? key : LifecycleCheckpoint.actionKey(descriptor);
          if (classOnlyReturnedKeys != null) {
            classOnlyReturnedKeys.add(actionKey);
          }
          if (descriptor != null && current.isResolved(descriptor)) {
            continue;
          }
          if (descriptor != null && classOnly && waiting(actionKey, descriptor.getActionName())) {
            continue;
          }
          check =
              updateEvaluatedSchedule(
                  table.plugin,
                  table.runtime,
                  schedules,
                  actionKey,
                  effectiveName,
                  evaluation,
                  now);
        }
        if (evaluation.isNecessary()
            && !current.isResolved(descriptor)
            && evaluation.getExecutionRequirement() != null
            && (unifiedMaintenanceEnabled
                || (descriptor.getActionClass().isOptimizingLane()
                    && evaluation.getExecutionRequirement().getMode()
                        == ExecutionMode.OPTIMIZER_TASKS))) {
          evaluations.putIfAbsent(descriptor, evaluation);
        }
        if (check > 0) {
          table.evaluateAfterMs = Math.min(table.evaluateAfterMs, now + check);
          retry |= evaluation.isRetryable();
          delay = Math.min(delay, TimeUnit.MILLISECONDS.toNanos(check));
        }
      }
      if (classOnlyReturnedKeys != null) {
        String prefix = actionClass.name() + ":";
        schedules
            .keySet()
            .removeIf(
                scheduleKey ->
                    scheduleKey.startsWith(prefix) && !classOnlyReturnedKeys.contains(scheduleKey));
      }
    }
  }

  private static List<ActionCandidate> eligiblePendingCandidates(
      ActionArbiter arbiter,
      LifecycleCheckpoint current,
      List<ActionCandidate> candidates,
      List<ActionLaneEntry> active,
      List<TableBlocker> blockers,
      List<VersionPin> pins,
      long now) {
    if (!active.isEmpty()
        || current.isLegacyRecoveryBarrierActive()
        || ActionArbiter.hasOptimizeBlocker(blockers, now)) {
      return Collections.emptyList();
    }
    List<ActionCandidate> pending = new ArrayList<>();
    for (ActionCandidate candidate : candidates) {
      if (candidate.getRequirement().getMode() == ExecutionMode.OPTIMIZER_TASKS
          && !arbiter.isBlockedByPins(
              candidate.getDescriptor(), candidate.getRequirement(), pins)) {
        pending.add(candidate);
      }
    }
    if (pending.size() > 1) {
      // Match ActionArbiter's starvation, urgency and stable tie breaks without granting a slot
      // or recording a promotion. ActionCandidate.of carries the evaluated schedule's first due
      // time.
      pending.sort(
          Comparator.comparingLong(
                  (ActionCandidate c) ->
                      arbiter.isStarved(c, now) ? c.getFirstDueAtMs() : Long.MAX_VALUE)
              .thenComparing(c -> c.getDescriptor().getUrgency(), ActionUrgency.comparator())
              .thenComparingInt(c -> c.getDescriptor().getPriorityOrder())
              .thenComparingLong(c -> c.getDescriptor().getCreatedAtMillis())
              .thenComparing(ActionCandidate::getActionKey)
              .thenComparing(
                  ActionCandidate::getDescriptor, ActionDescriptor.admissionComparator()));
    }
    return pending;
  }

  @Nullable
  private static ActionDescriptor selectPrimaryPending(
      LifecycleCheckpoint current, List<ActionCandidate> pending) {
    if (pending.size() <= 1) {
      return pending.isEmpty() ? null : pending.get(0).getDescriptor();
    }
    ActionDescriptor first = pending.get(0).getDescriptor();
    if (current.action == null) {
      return first;
    }
    if (pending.size() == 2) {
      return sameOffer(first, current.action) ? pending.get(1).getDescriptor() : first;
    }
    // Interleave capability queues in rank order. Simply skipping the last capability would
    // starve the second GPU candidate in a GPU/GPU/CPU list.
    Map<CapabilityTag, Deque<ActionDescriptor>> queues = new LinkedHashMap<>();
    for (ActionCandidate candidate : pending) {
      ActionDescriptor action = candidate.getDescriptor();
      queues
          .computeIfAbsent(action.getRequiredCapability(), ignored -> new ArrayDeque<>())
          .add(action);
    }
    Deque<Deque<ActionDescriptor>> rotation = new ArrayDeque<>(queues.values());
    boolean takeNext = false;
    while (!rotation.isEmpty()) {
      Deque<ActionDescriptor> queue = rotation.remove();
      ActionDescriptor action = queue.remove();
      if (takeNext) {
        return action;
      }
      takeNext = sameOffer(action, current.action);
      if (!queue.isEmpty()) {
        rotation.add(queue);
      }
    }
    return first;
  }

  @Nullable
  static ActionDescriptor pending(
      ActionArbiter arbiter,
      LifecycleCheckpoint current,
      List<ActionCandidate> candidates,
      List<ActionLaneEntry> active,
      List<TableBlocker> blockers,
      List<VersionPin> pins,
      long now) {
    return selectPrimaryPending(
        current,
        eligiblePendingCandidates(arbiter, current, candidates, active, blockers, pins, now));
  }

  static Set<CapabilityTag> pendingCapabilities(
      ActionArbiter arbiter,
      LifecycleCheckpoint current,
      List<ActionCandidate> candidates,
      List<ActionLaneEntry> active,
      List<TableBlocker> blockers,
      List<VersionPin> pins,
      long now) {
    List<ActionCandidate> pending =
        eligiblePendingCandidates(arbiter, current, candidates, active, blockers, pins, now);
    ActionDescriptor primary = selectPrimaryPending(current, pending);
    if (primary == null) {
      return Collections.emptySet();
    }
    Set<CapabilityTag> capabilities = new LinkedHashSet<>();
    capabilities.add(primary.getRequiredCapability());
    for (ActionCandidate candidate : pending) {
      capabilities.add(candidate.getDescriptor().getRequiredCapability());
    }
    return Collections.unmodifiableSet(capabilities);
  }

  private static boolean sameOffer(ActionDescriptor left, ActionDescriptor right) {
    return left.getActionClass() == right.getActionClass()
        && left.getActionName().equals(right.getActionName())
        && Objects.equals(left.getScopeKey(), right.getScopeKey())
        && left.getRequiredCapability().equals(right.getRequiredCapability());
  }

  final class Admission implements AutoCloseable {
    ExecutionRequirement requirement;
    LocalMaintenanceExecutor.Reservation reservation;
    BoundedAsyncStagePools.TimerSlot timer;
    private String limitedAction;
    LifecycleCheckpoint localCheckpoint;
    boolean transferred;

    private final LocalMaintenanceExecutor local;
    private final LifecycleMetrics metrics;

    private Admission(LocalMaintenanceExecutor local, LifecycleMetrics metrics) {
      this.local = local;
      this.metrics = metrics;
    }

    List<ActionCandidate> candidates(
        TableLifecycleController table,
        @Nullable ActionDescriptor offered,
        Collection<TableActionEvaluation> evaluations,
        Map<String, ActionScheduleState> schedules,
        boolean legacyReady) {
      CapabilityTag grantedCapability =
          table.group == null ? null : table.group.grantedCapability(table.envelope.getTableId());
      List<ActionCandidate> candidates = new ArrayList<>(evaluations.size());
      for (TableActionEvaluation evaluation : evaluations) {
        ActionDescriptor action = evaluation.getDescriptor();
        String key = LifecycleCheckpoint.actionKey(action);
        ExecutionRequirement execution = evaluation.getExecutionRequirement();
        boolean available;
        switch (execution.getMode()) {
          case OPTIMIZER_TASKS:
            CapabilityTag required = action.getRequiredCapability();
            boolean capabilityMatches =
                grantedCapability != null
                    ? grantedCapability.equals(required)
                    : (offered == null || offered.getRequiredCapability().equals(required));
            available =
                table.group == null
                    ? legacyReady
                    : capabilityMatches
                        && table.group.hasPlanningGrant(table.envelope.getTableId())
                        && table.group.onlineCores() > 0
                        && !TableTransitions.isPlanningBlocked(table);
            break;
          case LOCAL_AMS_MAINTENANCE:
            available = local != null && table.runtime instanceof DefaultTableRuntime;
            break;
          case EXTERNAL_ASYNC_ENGINE:
            available =
                !external.isClosed()
                    && recovery.lookupEngine(execution.getEngineName()) != null
                    && (pools.asyncExternalPollerExecutor() == null
                        || !pools.asyncExternalPollerExecutor().isShutdown());
            break;
          default:
            throw new IllegalStateException("Unsupported execution mode");
        }
        candidates.add(ActionCandidate.of(key, evaluation, schedules.get(key), available));
      }
      return candidates;
    }

    boolean reserve(ActionArbiter.ActionCandidate candidate) {
      requirement = candidate.getRequirement();
      switch (requirement.getMode()) {
        case LOCAL_AMS_MAINTENANCE:
          reservation = local.tryReserve();
          if (reservation == null) {
            return false;
          }
          int limit = requirement.getConcurrencyLimit();
          if (limit > 0) {
            synchronized (localAdmissions) {
              int used = localAdmissions.getOrDefault(candidate.getActionKey(), 0);
              if (used >= limit) {
                reservation.close();
                reservation = null;
                metrics.recordLocalMaintenanceRejected();
                return false;
              }
              limitedAction = candidate.getActionKey();
              localAdmissions.put(limitedAction, used + 1);
            }
          }
          return true;
        case EXTERNAL_ASYNC_ENGINE:
          try {
            timer = pools.reserveTimerSlot();
            return timer != null;
          } catch (RejectedExecutionException saturated) {
            return false;
          }
        default:
          return true;
      }
    }

    boolean maintenance() {
      return reservation != null || timer != null;
    }

    void releaseLimit() {
      synchronized (localAdmissions) {
        if (limitedAction != null) {
          localAdmissions.computeIfPresent(
              limitedAction, (key, count) -> count > 1 ? count - 1 : null);
          limitedAction = null;
        }
      }
    }

    @Override
    public void close() {
      if (reservation != null) {
        reservation.close();
        if (!transferred) {
          releaseLimit();
        }
      }
      if (timer != null) {
        timer.close();
      }
    }
  }
}
