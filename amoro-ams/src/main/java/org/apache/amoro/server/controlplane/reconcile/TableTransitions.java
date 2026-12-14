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

import static org.apache.amoro.server.controlplane.optimizing.OptimizingRecoveryCoordinator.admitManagedOptimizingProcess;
import static org.apache.amoro.server.controlplane.optimizing.OptimizingRecoveryCoordinator.clearOptimizingDemandState;
import static org.apache.amoro.server.controlplane.optimizing.OptimizingRecoveryCoordinator.clearOptimizingProjection;
import static org.apache.amoro.server.controlplane.optimizing.OptimizingRecoveryCoordinator.collectEnabledActions;
import static org.apache.amoro.server.controlplane.optimizing.OptimizingRecoveryCoordinator.commitContext;
import static org.apache.amoro.server.controlplane.optimizing.OptimizingRecoveryCoordinator.committingStartTime;
import static org.apache.amoro.server.controlplane.optimizing.OptimizingRecoveryCoordinator.groupPlannedTasksByCapability;
import static org.apache.amoro.server.controlplane.optimizing.OptimizingRecoveryCoordinator.hasNonIdleOptimizingState;
import static org.apache.amoro.server.controlplane.optimizing.OptimizingRecoveryCoordinator.isDeterministicCommitPreparationFailure;
import static org.apache.amoro.server.controlplane.optimizing.OptimizingRecoveryCoordinator.isPendingSummaryCleared;
import static org.apache.amoro.server.controlplane.optimizing.OptimizingRecoveryCoordinator.isTerminal;
import static org.apache.amoro.server.controlplane.optimizing.OptimizingRecoveryCoordinator.loadProbeTable;
import static org.apache.amoro.server.controlplane.optimizing.OptimizingRecoveryCoordinator.nextScheduleWakeupAtMs;
import static org.apache.amoro.server.controlplane.optimizing.OptimizingRecoveryCoordinator.persistOptimizerProcessPublication;
import static org.apache.amoro.server.controlplane.optimizing.OptimizingRecoveryCoordinator.projectActionMasks;
import static org.apache.amoro.server.controlplane.optimizing.OptimizingRecoveryCoordinator.projectStatusCode;
import static org.apache.amoro.server.controlplane.optimizing.OptimizingRecoveryCoordinator.pruneSchedules;
import static org.apache.amoro.server.controlplane.optimizing.OptimizingRecoveryCoordinator.recordEmptyPlanSchedule;
import static org.apache.amoro.server.controlplane.optimizing.OptimizingRecoveryCoordinator.recordMaintenanceAttemptSchedule;
import static org.apache.amoro.server.controlplane.optimizing.OptimizingRecoveryCoordinator.scheduleWaitUntilMs;
import static org.apache.amoro.server.controlplane.optimizing.OptimizingRecoveryCoordinator.stamp;
import static org.apache.amoro.server.controlplane.optimizing.OptimizingRecoveryCoordinator.taskRuntimes;
import static org.apache.amoro.server.controlplane.optimizing.OptimizingRecoveryCoordinator.updateCheckpoint;
import static org.apache.amoro.server.controlplane.optimizing.OptimizingRecoveryCoordinator.updateEvaluatedSchedule;

import org.apache.amoro.AmoroTable;
import org.apache.amoro.TableRuntime;
import org.apache.amoro.config.Configurations;
import org.apache.amoro.controlplane.TerminalState;
import org.apache.amoro.controlplane.TransitionResult;
import org.apache.amoro.controlplane.spi.ActionCommitContext;
import org.apache.amoro.controlplane.spi.ActionDescriptor;
import org.apache.amoro.controlplane.spi.ActionEvalContext;
import org.apache.amoro.controlplane.spi.ActionPlanContext;
import org.apache.amoro.controlplane.spi.ActionUrgency;
import org.apache.amoro.controlplane.spi.CommitPublicationProbe;
import org.apache.amoro.controlplane.spi.CommitReceipt;
import org.apache.amoro.controlplane.spi.ExecutionMode;
import org.apache.amoro.controlplane.spi.ExecutionRequirement;
import org.apache.amoro.controlplane.spi.ExternalAsyncJobSpec;
import org.apache.amoro.controlplane.spi.TableActionClass;
import org.apache.amoro.controlplane.spi.TableActionEvaluation;
import org.apache.amoro.controlplane.spi.TableActionPlan;
import org.apache.amoro.controlplane.spi.TableVersionStamp;
import org.apache.amoro.controlplane.spi.VersionPin;
import org.apache.amoro.exception.RuntimeStateConflictException;
import org.apache.amoro.optimizing.BaseOptimizingInput;
import org.apache.amoro.optimizing.OptimizingType;
import org.apache.amoro.optimizing.TableOptimizingCommitter;
import org.apache.amoro.process.ExecuteEngine;
import org.apache.amoro.process.ProcessStatus;
import org.apache.amoro.process.StagedTaskDescriptor;
import org.apache.amoro.server.AmoroManagementConf;
import org.apache.amoro.server.controlplane.commit.FencedCommitCoordinator;
import org.apache.amoro.server.controlplane.commit.FencedCommitCoordinator.CommitOutcome;
import org.apache.amoro.server.controlplane.commit.FencedTableTransaction;
import org.apache.amoro.server.controlplane.dispatch.ReadyProcessRing;
import org.apache.amoro.server.controlplane.envelope.ControlPhase;
import org.apache.amoro.server.controlplane.envelope.TableControlEnvelope;
import org.apache.amoro.server.controlplane.optimizing.ManagedOptimizingProcess;
import org.apache.amoro.server.controlplane.optimizing.ManagedTask;
import org.apache.amoro.server.controlplane.optimizing.OptimizingControlPlaneRuntime;
import org.apache.amoro.server.controlplane.optimizing.OptimizingProjectionPolicy;
import org.apache.amoro.server.controlplane.optimizing.OptimizingRecoveryCoordinator;
import org.apache.amoro.server.controlplane.optimizing.OptimizingRecoveryCoordinator.ProcessRecovery;
import org.apache.amoro.server.controlplane.optimizing.OwnerReconciler;
import org.apache.amoro.server.controlplane.optimizing.PlanningAdmissionCoordinator;
import org.apache.amoro.server.controlplane.persistence.ActionLaneEntry;
import org.apache.amoro.server.controlplane.persistence.ActionLaneStore;
import org.apache.amoro.server.controlplane.persistence.CommitReceiptStore;
import org.apache.amoro.server.controlplane.persistence.ProcessRecoveryEvidence;
import org.apache.amoro.server.controlplane.persistence.VersionPinStore;
import org.apache.amoro.server.controlplane.reconcile.LifecycleCheckpoint.ActionScheduleState;
import org.apache.amoro.server.controlplane.reconcile.TableLifecycleController.OwnershipUnknown;
import org.apache.amoro.server.controlplane.scheduler.AsyncExternalActionTracker;
import org.apache.amoro.server.controlplane.scheduler.BoundedAsyncStagePools;
import org.apache.amoro.server.controlplane.scheduler.LocalMaintenanceExecutor;
import org.apache.amoro.server.controlplane.scheduler.SingleFlightMailBoxScheduler.ReconcileResult;
import org.apache.amoro.server.optimizing.OptimizingProcess;
import org.apache.amoro.server.optimizing.OptimizingStatus;
import org.apache.amoro.server.optimizing.TaskRuntime;
import org.apache.amoro.server.persistence.NestedSqlSession;
import org.apache.amoro.server.persistence.OptimizingProcessState;
import org.apache.amoro.server.persistence.PersistentBase;
import org.apache.amoro.server.persistence.TableRuntimeState;
import org.apache.amoro.server.persistence.TaskFilesPersistence;
import org.apache.amoro.server.persistence.mapper.OptimizingProcessMapper;
import org.apache.amoro.server.persistence.mapper.TableBlockerMapper;
import org.apache.amoro.server.persistence.mapper.TableProcessMapper;
import org.apache.amoro.server.persistence.mapper.TableRuntimeMapper;
import org.apache.amoro.server.process.TableProcessMeta;
import org.apache.amoro.server.table.DefaultTableRuntime;
import org.apache.amoro.server.table.FullCompactionCompletion;
import org.apache.amoro.server.table.blocker.TableBlocker;
import org.apache.amoro.table.TableIdentifier;
import org.apache.amoro.table.TableSummary;
import org.apache.amoro.utils.ExceptionUtil;
import org.apache.amoro.utils.SnowflakeIdGenerator;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.Executor;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import java.util.function.Function;
import java.util.function.LongPredicate;
import java.util.function.LongSupplier;
import java.util.function.Supplier;
import java.util.stream.Collectors;

/** Seven-state lifecycle. Each durable transition publishes its envelope only after commit. */
public final class TableTransitions extends PersistentBase {
  private static final Logger LOG = LoggerFactory.getLogger(TableTransitions.class);
  public static final String STATE_KEY = "table_lifecycle";
  private static final String OPTIMIZER_ENGINE = "AMORO";
  private static final ReconcileResult NEXT = ReconcileResult.of(TransitionResult.UNCOMPLETED);
  private static final long ACTIVE_PATROL_NANOS = TimeUnit.SECONDS.toNanos(1);

  private final ProcessRecovery recovery;
  private final VersionPinStore pins;
  private final ActionLaneStore lanes;
  private final CommitReceiptStore receipts;
  private final FencedCommitCoordinator commits;
  private final FencedTableTransaction transaction = new FencedTableTransaction();
  private final ReadyProcessRing ready;
  private final AsyncExternalActionTracker external;
  private final BoundedAsyncStagePools pools;
  private final LongSupplier processIds;
  private final long coldPatrolNanos;
  // PR3: ProcessService remains the sole production maintenance owner. Opt in before attaching
  // tables.
  private boolean unifiedMaintenanceEnabled = false;
  private LocalMaintenanceExecutor local;
  private LifecycleMetrics metrics;
  private Configurations config = new Configurations();
  private LongPredicate dropping = id -> false;
  private final Map<String, Integer> localAdmissions = new HashMap<>();

  public TableTransitions enableUnifiedMaintenance(
      LocalMaintenanceExecutor executor,
      LifecycleMetrics lifecycleMetrics,
      Configurations settings) {
    return enableUnifiedMaintenance(executor, lifecycleMetrics, settings, id -> false);
  }

  /** Supply the drop guard at cutover. A missing local executor disables local admission only. */
  public TableTransitions enableUnifiedMaintenance(
      LocalMaintenanceExecutor executor,
      LifecycleMetrics lifecycleMetrics,
      Configurations settings,
      LongPredicate tableDropping) {
    local = executor;
    metrics = Objects.requireNonNull(lifecycleMetrics, "metrics");
    config = Objects.requireNonNull(settings, "settings");
    dropping = Objects.requireNonNull(tableDropping, "tableDropping");
    unifiedMaintenanceEnabled = true;
    return this;
  }

  public boolean isUnifiedMaintenanceEnabled() {
    return unifiedMaintenanceEnabled;
  }

  public static LocalMaintenanceExecutor.CheckpointTransitions localCheckpointTransitions() {
    return new LocalMaintenanceExecutor.CheckpointTransitions() {
      @Override
      public LifecycleCheckpoint executing(LifecycleCheckpoint planning, TableActionPlan plan) {
        return planning.executing(
            plan.getPlannedProcessId(),
            plan.getPinnedVersion(),
            ExecutionMode.LOCAL_AMS_MAINTENANCE,
            false,
            null);
      }

      @Override
      public LifecycleCheckpoint draining(LifecycleCheckpoint current) {
        return current.at(ControlPhase.DRAINING);
      }

      @Override
      public LifecycleCheckpoint afterAction(LifecycleCheckpoint current, boolean resolved) {
        return current.afterAction(resolved);
      }
    };
  }

  public TableTransitions(
      VersionPinStore pins,
      ActionLaneStore lanes,
      CommitReceiptStore receipts,
      ReadyProcessRing ready,
      AsyncExternalActionTracker external,
      BoundedAsyncStagePools pools,
      Function<String, ExecuteEngine> engines,
      long coldPatrolNanos) {
    this(
        pins,
        lanes,
        receipts,
        ready,
        external,
        pools,
        engines,
        SnowflakeIdGenerator.INSTANCE::generateId,
        coldPatrolNanos);
  }

  /** Accepts a globally unique, increasing process ID source for multi-node deployments. */
  public TableTransitions(
      VersionPinStore pins,
      ActionLaneStore lanes,
      CommitReceiptStore receipts,
      ReadyProcessRing ready,
      AsyncExternalActionTracker external,
      BoundedAsyncStagePools pools,
      Function<String, ExecuteEngine> engines,
      LongSupplier processIds,
      long coldPatrolNanos) {
    this(
        pins,
        lanes,
        receipts,
        new FencedCommitCoordinator(receipts, pins, lanes),
        Objects.requireNonNull(ready, "ready"),
        external,
        pools,
        engines,
        processIds,
        coldPatrolNanos);
  }

  /** Creates transitions driven by the managed optimizer groups. */
  public TableTransitions(
      VersionPinStore pins,
      ActionLaneStore lanes,
      CommitReceiptStore receipts,
      FencedCommitCoordinator commits,
      AsyncExternalActionTracker external,
      BoundedAsyncStagePools pools,
      Function<String, ExecuteEngine> engines,
      long coldPatrolNanos) {
    this(
        pins,
        lanes,
        receipts,
        commits,
        null,
        external,
        pools,
        engines,
        SnowflakeIdGenerator.INSTANCE::generateId,
        coldPatrolNanos);
  }

  TableTransitions(
      VersionPinStore pins,
      ActionLaneStore lanes,
      CommitReceiptStore receipts,
      FencedCommitCoordinator commits,
      ReadyProcessRing ready,
      AsyncExternalActionTracker external,
      BoundedAsyncStagePools pools,
      Function<String, ExecuteEngine> engines,
      LongSupplier processIds,
      long coldPatrolNanos) {
    this.pins = Objects.requireNonNull(pins, "pins");
    this.lanes = Objects.requireNonNull(lanes, "lanes");
    this.receipts = Objects.requireNonNull(receipts, "receipts");
    this.commits = Objects.requireNonNull(commits, "commits");
    this.ready = ready;
    this.external = Objects.requireNonNull(external, "external");
    this.pools = Objects.requireNonNull(pools, "pools");
    Objects.requireNonNull(engines, "engines");
    this.processIds = Objects.requireNonNull(processIds, "processIds");
    ReconcileResult.after(TransitionResult.COMPLETED, coldPatrolNanos);
    this.coldPatrolNanos = coldPatrolNanos;
    this.recovery = new ProcessRecovery(pins, lanes, receipts, external, engines, () -> config);
  }

  Executor stageExecutor(ControlPhase phase) {
    switch (phase) {
      case EVALUATING:
        if (unifiedMaintenanceEnabled && pools.maintenanceEvalExecutor() != null) {
          return pools.maintenanceEvalExecutor();
        }
        return pools.evalPlanExecutor();
      case IDLE:
        return unifiedMaintenanceEnabled ? pools.evalPlanExecutor() : null;
      case PLANNING:
        return pools.evalPlanExecutor();
      case EXECUTING:
      case DRAINING:
      case COMMITTING:
      case RECONCILING_COMMIT:
        return pools.commitProbeExecutor();
      default:
        return null;
    }
  }

  void restore(TableLifecycleController table) {
    table.requireOwnership();
    long id = table.envelope.getTableId();
    LifecycleCheckpoint checkpoint;
    if (unifiedMaintenanceEnabled) {
      checkpoint = recovery.restore(new RecoveryContext(table));
      long nextDue =
          nextScheduleWakeupAtMs(
              true, table.plugin, table.runtime, checkpoint.getActionSchedules());
      if (nextDue > 0L) {
        table.evaluateAfterMs = Math.min(table.evaluateAfterMs, nextDue);
      }
    } else {
      pins.evictCache(id);
      lanes.evictCache(id);
      receipts.evictCache(id);
      TableRuntimeState saved =
          getAs(TableRuntimeMapper.class, mapper -> mapper.getState(id, STATE_KEY));
      checkpoint =
          saved == null ? recovery.recoverCheckpoint(table.envelope) : restoredCursor(saved);
      CommitReceipt receipt = receipts.loadOrGetReceipt(id);
      if (receipt.isInFlight()
          && receipt.getProcessId() == checkpoint.processId
          && checkpoint.phase != ControlPhase.RECONCILING_COMMIT) {
        LifecycleCheckpoint probing = checkpoint.at(ControlPhase.RECONCILING_COMMIT);
        probing.version = checkpoint.version;
        checkpoint = probing;
      }
      if (isMaintenance(checkpoint)) {
        table.checkpoint = checkpoint;
        return;
      }
    }
    project(table, checkpoint);
    if (table.group != null
        && OptimizingProjectionPolicy.allowPendingAndMetricsUpdate(actionClass(checkpoint, null))
        && (urgency(checkpoint) > 0 || checkpoint.phase == ControlPhase.PLANNING)) {
      TableSummary summary =
          getAs(TableRuntimeMapper.class, mapper -> mapper.selectRuntime(id)).getTableSummary();
      if (summary != null) {
        table.envelope.updatePlanningSummary(
            summary.getPendingFileCount(),
            summary.getPendingFileSize(),
            ((DefaultTableRuntime) table.runtime).getLastPlanTime());
      }
    }
    if (!unifiedMaintenanceEnabled
        && (checkpoint.phase == ControlPhase.PLANNING
            || (checkpoint.phase == ControlPhase.IDLE && checkpoint.processId > 0))
        && loadProcess(checkpoint.processId) == null
        && !receipts.loadOrGetReceipt(id).isBound()) {
      if (checkpoint.cancelRequested) {
        discardPlan(table, false);
      } else if (table.group != null && checkpoint.action != null) {
        parkPending(table);
      } else {
        discardPlan(table, true);
      }
    }
  }

  /** Operations that depend on the live controller or package-owned checkpoint transitions. */
  public final class RecoveryContext {
    private final TableLifecycleController controller;

    private RecoveryContext(TableLifecycleController controller) {
      this.controller = controller;
    }

    public TableControlEnvelope envelope() {
      return controller.envelope;
    }

    public TableRuntime runtime() {
      return controller.runtime;
    }

    public boolean missingManagedProcess(long pid) {
      return controller.group != null && controller.group.process(pid) == null;
    }

    public void reevaluate() {
      controller.evaluateAfterMs = 0L;
    }

    public void wakeUp() {
      controller.wakeUp();
    }

    public boolean dropping() {
      return controller.retiring || dropping.test(controller.envelope.getTableId());
    }

    public boolean canceled(long pid) {
      return controller.cancelRequested(pid);
    }

    public long scheduleIntervalMillis(@Nullable ActionDescriptor action) {
      return OptimizingRecoveryCoordinator.scheduleIntervalMillis(
          controller.plugin, controller.runtime, action);
    }

    public boolean enabled(TableProcessMeta row) {
      TableActionClass action = row.resolveActionClassOptional().orElse(null);
      if (action == null
          || !controller.plugin.supportedActionClasses(runtime().getFormat()).contains(action)) {
        return false;
      }
      List<String> names = controller.plugin.supportedActionNames(runtime().getFormat(), action);
      return names.isEmpty() || names.contains(row.getProcessType());
    }

    public <T> T owned(Function<NestedSqlSession, T> work) {
      return executeOwned(controller, work);
    }

    public void requireOwnership() {
      controller.requireOwnership();
    }
  }

  public static LifecycleCheckpoint recoveredCursor(
      LifecycleCheckpoint base,
      ControlPhase phase,
      long pid,
      ActionDescriptor action,
      TableVersionStamp pin,
      ExecutionMode mode) {
    return base.recovered(phase, pid, action, pin, mode);
  }

  public static LifecycleCheckpoint recoveryPhase(LifecycleCheckpoint current, ControlPhase phase) {
    return phase == ControlPhase.IDLE ? current.idle(false) : current.at(phase);
  }

  public static LifecycleCheckpoint settleAttempt(LifecycleCheckpoint current, boolean resolved) {
    return current.action == null ? current.idle(false) : current.afterAction(resolved);
  }

  private <T> T executeOwned(TableLifecycleController table, Function<NestedSqlSession, T> action) {
    return executeOwned(table, null, action);
  }

  private <T> T executeOwned(
      TableLifecycleController table,
      TableIdentifier identifier,
      Function<NestedSqlSession, T> action) {
    table.requireOwnership();
    return transaction.execute(
        table.envelope.getTableId(),
        table.shardEpoch(),
        identifier,
        session -> {
          table.requireShardOwnership();
          return action.apply(session);
        });
  }

  boolean cancelUnmanagedProcess(TableLifecycleController table, long pid) {
    long id = table.envelope.getTableId();
    return executeOwned(
        table,
        session -> {
          TableRuntimeMapper mapper = getMapper(session, TableRuntimeMapper.class);
          TableRuntimeState saved = mapper.getCurrentState(id, STATE_KEY);
          LifecycleCheckpoint current =
              saved == null
                  ? recovery.recoverCheckpoint(table.envelope)
                  : LifecycleCheckpoint.decode(saved);
          if ((!unifiedMaintenanceEnabled && isMaintenance(current))
              || current.processId != pid
              || (saved == null && current.phase != ControlPhase.RECONCILING_COMMIT)
              || (current.phase != ControlPhase.PLANNING
                  && current.phase != ControlPhase.DRAINING
                  && current.phase != ControlPhase.IDLE
                  && !current.phase.isCommitPhase())) {
            return false;
          }
          if (!current.discardsCommit()) {
            LifecycleCheckpoint canceled = current.at(current.phase);
            canceled.cancelRequested = true;
            canceled.commitOnCancel = false;
            updateCheckpoint(mapper, id, saved, canceled);
          }
          session.afterCommit(() -> table.requestCancel(id, pid));
          return true;
        });
  }

  static boolean discardRequested(TableLifecycleController table, long processId) {
    if (table.cancelRequested(processId)) {
      return true;
    }
    ManagedOptimizingProcess active = table.group == null ? null : table.group.process(processId);
    return active != null && active.isCancelRequested() && !active.canCommitCanceled();
  }

  ReconcileResult step(TableLifecycleController table) {
    table.requireShardOwnership();
    long observedEvalRequest = table.observedEvaluationRequestVersion();
    boolean settleEvalRequest = true;
    try {
      LifecycleCheckpoint current = table.checkpoint;
      if (current.phase == ControlPhase.EXECUTING
          && current.processId > 0
          && current.mode == ExecutionMode.OPTIMIZER_TASKS
          && !table.isTableOwned()) {
        return ReconcileResult.after(TransitionResult.COMPLETED, TimeUnit.SECONDS.toNanos(1));
      }
      table.requireOwnership();
      if ((table.group != null
              && current.mode == ExecutionMode.OPTIMIZER_TASKS
              && table.envelope.getPhase() != current.phase)
          || (!current.discardsCommit()
              && (current.phase.isCommitPhase()
                  ? discardRequested(table, current.processId)
                  : table.cancelRequested(current.processId)))) {
        restore(table);
        current = table.checkpoint;
      }
      if (!unifiedMaintenanceEnabled && isMaintenance(current)) {
        return coldPatrol();
      }
      if (unifiedMaintenanceEnabled
          && current.isLegacyRecoveryBarrierActive()
          && !current.phase.isCommitPhase()
          && current.mode != ExecutionMode.OPTIMIZER_TASKS) {
        restore(table);
        current = table.checkpoint;
        if (current.isLegacyRecoveryBarrierActive() && current.mode == null) {
          return activePatrol();
        }
      }
      if (current.mode == ExecutionMode.LOCAL_AMS_MAINTENANCE
          || current.mode == ExecutionMode.EXTERNAL_ASYNC_ENGINE) {
        return reconcileMaintenance(table, current);
      }
      if (table.retiring) {
        if (current.processId == 0) {
          if (current.phase != ControlPhase.IDLE) {
            if (table.group != null
                && current.phase == ControlPhase.EVALUATING
                && !current.persistedEvaluating) {
              settleIdleInMemory(table, current.idle(false), current.version);
            } else {
              advance(table, current.idle(true));
            }
          }
          return ReconcileResult.of(TransitionResult.COMPLETED);
        }
        if (current.phase == ControlPhase.IDLE || current.phase == ControlPhase.PLANNING) {
          table.withdrawPendingPlanning();
          return discardPlan(table, false);
        }
        if (current.phase == ControlPhase.EXECUTING || current.phase == ControlPhase.COMMITTING) {
          if (current.phase == ControlPhase.EXECUTING && table.group != null) {
            ManagedOptimizingProcess active = table.group.process(current.processId);
            if (active != null) {
              active.requestCancel(false);
            }
          }
          LifecycleCheckpoint draining = current.at(ControlPhase.DRAINING);
          if (current.phase == ControlPhase.EXECUTING) {
            draining.cancelRequested = true;
          }
          draining.commitOnCancel = false;
          advance(table, draining);
          return NEXT;
        }
      }
      if (table.cancelRequested(current.processId) && !current.discardsCommit()) {
        LifecycleCheckpoint requested = current.at(current.phase);
        requested.cancelRequested = true;
        requested.commitOnCancel = false;
        advance(table, requested);
        return NEXT;
      }
      if (current.cancelRequested
          && (current.phase == ControlPhase.PLANNING
              || (current.phase == ControlPhase.IDLE && current.processId != 0))) {
        table.withdrawPendingPlanning();
        return discardPlan(table, false);
      }
      if (current.phase == ControlPhase.EXECUTING && current.discardsCommit()) {
        advance(table, current.at(ControlPhase.DRAINING));
        return NEXT;
      }
      switch (current.phase) {
        case IDLE:
          if (unifiedMaintenanceEnabled && dropping.test(table.envelope.getTableId())) {
            table.withdrawPendingPlanning();
            return activePatrol();
          }
          if (!unifiedMaintenanceEnabled
              && table.group != null
              && table.optimizingAllowed.getAsBoolean()
              && table.optimizingBlocked.getAsBoolean()
              && !current.cancelRequested) {
            table.withdrawPendingPlanning();
            return coldPatrol();
          }
          if (table.group != null && !table.optimizingAllowed.getAsBoolean()) {
            table.withdrawPendingPlanning();
            DefaultTableRuntime runtime = (DefaultTableRuntime) table.runtime;
            boolean optimizingAction =
                current.action != null && current.action.getActionClass().isOptimizingLane();
            if (hasNonIdleOptimizingState(table.envelope, runtime, current)) {
              long expectedVersion = current.version;
              LifecycleCheckpoint cleared = optimizingAction ? current.idle(false) : current;
              executeOwned(
                  table,
                  session -> {
                    write(table, session, expectedVersion, cleared, TableActionClass.REWRITE_DATA);
                    NestedSqlSession.registerAfterCommit(() -> clearOptimizingDemandState(runtime));
                    return null;
                  });
              current = table.checkpoint;
            } else {
              runtime.setLatestEvaluatedNeedOptimizing(false);
            }
            if (!unifiedMaintenanceEnabled) {
              table.recordIdleCheck();
              return coldPatrol();
            }
          }
          boolean due =
              table.maintenanceDue.getAsBoolean()
                  | (System.currentTimeMillis() >= table.evaluateAfterMs)
                  | (table.group != null
                      && table.group.hasPlanningGrant(table.envelope.getTableId()));
          if (current.action != null
              && table.group != null
              && !due
              && current.observedBase == table.envelope.getObservedVersionId()
              && current.observedChange == table.envelope.getObservedChangeVersionId()) {
            registerPending(table, current);
            return idlePatrol(table);
          }
          if (!current.pendingSiblings && !table.envelope.hasVersionChanged() && !due) {
            table.recordIdleCheck();
            return idlePatrol(table);
          }
          table.evaluateAfterMs = Long.MAX_VALUE;
          LifecycleCheckpoint evaluating = current.evaluating(table.envelope);
          evaluating.forceEvaluation = table.group != null && due;
          evaluating.evaluationRequestVersion = observedEvalRequest;
          if (table.group != null || unifiedMaintenanceEnabled) {
            evaluating.version = current.version;
            evaluating.persistedEvaluating = false;
            project(table, evaluating);
          } else {
            advance(table, evaluating);
          }
          settleEvalRequest = false;
          return NEXT;
        case EVALUATING:
          settleEvalRequest = false;
          return evaluate(table);
        case PLANNING:
          return plan(table);
        case EXECUTING:
          return execute(table);
        case COMMITTING:
        case RECONCILING_COMMIT:
          return commit(table);
        case DRAINING:
          return drain(table);
        default:
          throw new IllegalStateException("Unexpected phase " + current.phase);
      }
    } finally {
      if (settleEvalRequest) {
        table.settleEvaluationRequest(observedEvalRequest);
      }
    }
  }

  private ActionArbiter arbiter(TableLifecycleController table) {
    return new ActionArbiter(
        table.plugin.conflictPolicy(table.runtime.getFormat()),
        config.get(AmoroManagementConf.LIFECYCLE_MAINTENANCE_STARVATION_THRESHOLD),
        metrics);
  }

  private ReconcileResult evaluate(TableLifecycleController table) {
    LifecycleCheckpoint current = table.checkpoint;
    try (Admission admission = new Admission()) {
      long id = table.envelope.getTableId();
      long now = System.currentTimeMillis();
      List<VersionPin> activePins = pins.loadOrGetActivePins(id);
      Map<ActionDescriptor, TableActionEvaluation> evaluations = new LinkedHashMap<>();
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
      Map<String, ActionScheduleState> schedules =
          pruneSchedules(current.getActionSchedules(), enabledKeys, classOnlyActions);
      long delay = coldPatrolNanos;
      boolean retry = false;
      boolean evaluatedOptimizing = false;
      AmoroTable<?> target = null;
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
                  .observedVersion(stamp(current.observedBase, current.observedChange))
                  .lastReconciledVersion(stamp(current.reconciledBase, current.reconciledChange))
                  .evaluateTimeMillis(now)
                  .forceEvaluate(current.forceEvaluation)
                  .build();
          String key = request.getActionKey();
          ActionScheduleState prior = schedules.get(key);
          String effectiveName =
              request.getActionName() != null
                  ? request.getActionName()
                  : actionClass.defaultActionName();
          long waitUntil = scheduleWaitUntilMs(table.plugin, table.runtime, effectiveName, prior);
          if (!optimizing
              && (ActionArbiter.shouldSkipDueToBackoff(prior, now) || waitUntil > now)) {
            if (waitUntil > now) {
              delay = Math.min(delay, TimeUnit.MILLISECONDS.toNanos(waitUntil - now));
              table.evaluateAfterMs = Math.min(table.evaluateAfterMs, waitUntil);
            }
            continue;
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
              String actionKey =
                  descriptor == null ? key : LifecycleCheckpoint.actionKey(descriptor);
              if (classOnlyReturnedKeys != null) {
                classOnlyReturnedKeys.add(actionKey);
              }
              if (descriptor != null && current.isResolved(descriptor)) {
                continue;
              }
              ActionScheduleState old = schedules.get(actionKey);
              if (descriptor != null && classOnly) {
                long descriptorWaitUntil =
                    scheduleWaitUntilMs(
                        table.plugin, table.runtime, descriptor.getActionName(), old);
                if (ActionArbiter.shouldSkipDueToBackoff(old, now) || descriptorWaitUntil > now) {
                  if (descriptorWaitUntil > now) {
                    delay =
                        Math.min(delay, TimeUnit.MILLISECONDS.toNanos(descriptorWaitUntil - now));
                    table.evaluateAfterMs = Math.min(table.evaluateAfterMs, descriptorWaitUntil);
                  }
                  continue;
                }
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
                        scheduleKey.startsWith(prefix)
                            && !classOnlyReturnedKeys.contains(scheduleKey));
          }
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
      LifecycleCheckpoint evaluated = current.withActionSchedules(schedules);
      if (table.group != null
          && !current.persistedEvaluating
          && !retry
          && evaluations.isEmpty()
          && current.observedBase == current.reconciledBase
          && current.observedChange == current.reconciledChange
          && !current.pendingSiblings
          && schedules.equals(current.getActionSchedules())
          && isPendingSummaryCleared((DefaultTableRuntime) table.runtime)
          && ((DefaultTableRuntime) table.runtime).getOptimizingStatus() == OptimizingStatus.IDLE) {
        table.withdrawPendingPlanning();
        settleIdleInMemory(table, current.idle(true), current.version);
        table.recordIdleCheck();
        return table.envelope.hasVersionChanged()
            ? NEXT
            : ReconcileResult.after(TransitionResult.COMPLETED, delay);
      }
      boolean evaluateAgain = retry;
      TableActionClass evaluatedLane = evaluatedOptimizing ? TableActionClass.REWRITE_DATA : null;
      TableIdentifier identifier =
          target == null ? table.runtime.getTableIdentifier().getIdentifier() : target.id();
      ActionArbiter arbiter = arbiter(table);
      List<ActionArbiter.ActionCandidate> candidates = new ArrayList<>();
      for (TableActionEvaluation evaluation : evaluations.values()) {
        String key = LifecycleCheckpoint.actionKey(evaluation.getDescriptor());
        ExecutionRequirement requirement = evaluation.getExecutionRequirement();
        boolean available;
        switch (requirement.getMode()) {
          case OPTIMIZER_TASKS:
            available =
                table.group == null
                    ? ready != null
                    : table.group.hasPlanningGrant(id)
                        && table.group.onlineCores() > 0
                        && !isPlanningBlocked(table);
            break;
          case LOCAL_AMS_MAINTENANCE:
            available = local != null && table.runtime instanceof DefaultTableRuntime;
            break;
          case EXTERNAL_ASYNC_ENGINE:
            available =
                !external.isClosed()
                    && recovery.lookupEngine(requirement.getEngineName()) != null
                    && (pools.asyncExternalPollerExecutor() == null
                        || !pools.asyncExternalPollerExecutor().isShutdown());
            break;
          default:
            throw new IllegalStateException("Unsupported execution mode");
        }
        candidates.add(
            ActionArbiter.ActionCandidate.of(key, evaluation, schedules.get(key), available));
      }
      ReconcileResult result =
          executeOwned(
              table,
              identifier,
              session -> {
                if (table.retiring || dropping.test(id)) {
                  boolean clearOptimizing =
                      table.group != null
                          && hasNonIdleOptimizingState(table.envelope, table.runtime, evaluated);
                  write(
                      table,
                      session,
                      current.version,
                      evaluated.idle(false),
                      clearOptimizing
                          ? TableActionClass.REWRITE_DATA
                          : actionClass(evaluated, null));
                  if (clearOptimizing) {
                    NestedSqlSession.registerAfterCommit(
                        () -> clearOptimizingDemandState(table.runtime));
                  }
                  return activePatrol();
                }
                boolean clearOptimizing =
                    table.group != null
                        && !table.optimizingAllowed.getAsBoolean()
                        && hasNonIdleOptimizingState(table.envelope, table.runtime, current);
                long decisionTime = System.currentTimeMillis();
                List<TableBlocker> blockers = blockers(session, identifier, decisionTime);
                pins.evictCache(id);
                lanes.evictCache(id);
                List<ActionLaneEntry> active = lanes.loadOrGetActiveLanes(id);
                List<VersionPin> protectedVersions = pins.loadOrGetActivePins(id);
                while (!candidates.isEmpty()) {
                  ActionArbiter.AdmissionDecision decision =
                      arbiter.admitNewAction(
                          evaluated, candidates, active, blockers, protectedVersions, decisionTime);
                  if (!decision.isAdmitted()) {
                    break;
                  }
                  ActionArbiter.ActionCandidate winner = decision.getWinner().get();
                  if (!admission.reserve(winner)) {
                    candidates.remove(winner);
                    continue;
                  }
                  ActionDescriptor descriptor = winner.getDescriptor();
                  TableActionEvaluation evaluation = evaluations.get(descriptor);
                  boolean managed =
                      table.group != null
                          && winner.getRequirement().getMode() == ExecutionMode.OPTIMIZER_TASKS;
                  if (!managed && table.group != null) {
                    table.group.releaseUnusedGrant(id);
                  }
                  long pid = processIds.getAsLong();
                  TableVersionStamp pin =
                      managed ? TableVersionStamp.empty() : evaluation.getPinVersion();
                  if (!pin.isEmpty() && pin.getDomainVersions().isEmpty()) {
                    return activePatrol();
                  }
                  if (clearOptimizing) {
                    clearOptimizingProjection(
                        table.envelope, table.runtime, table.shardEpoch(), session);
                  }
                  lanes.registerLane(
                      id,
                      ActionArbiter.planningLaneEntry(pid, descriptor, winner.getRequirement()),
                      table.shardEpoch());
                  addPins(table, pid, descriptor, pin, now);
                  LifecycleCheckpoint planning =
                      evaluated.planning(
                          pid, descriptor, pin, evaluateAgain || evaluations.size() > 1);
                  write(table, session, planning);
                  if (!managed) {
                    session.afterCommit(() -> planning.analysis = evaluation.getReusableAnalysis());
                  }
                  return NEXT;
                }
                if (table.group != null) {
                  table.withdrawPendingPlanning();
                  for (ActionArbiter.ActionCandidate candidate : candidates) {
                    if (candidate.getRequirement().getMode() == ExecutionMode.OPTIMIZER_TASKS
                        && active.isEmpty()
                        && !evaluated.isLegacyRecoveryBarrierActive()) {
                      ActionDescriptor descriptor = candidate.getDescriptor();
                      TableActionEvaluation evaluation = evaluations.get(descriptor);
                      if (OptimizingProjectionPolicy.allowPendingAndMetricsUpdate(
                          descriptor.getActionClass())) {
                        table.envelope.updatePlanningSummary(
                            Math.max(0, evaluation.getPendingFileCount()),
                            evaluation.getPendingFileSize(),
                            ((DefaultTableRuntime) table.runtime).getLastPlanTime());
                      }
                      if (clearOptimizing) {
                        clearOptimizingProjection(
                            table.envelope, table.runtime, table.shardEpoch(), session);
                      }
                      // Demand is revocable. Do not allocate a PID, pin or lane until a worker
                      // grants the table.
                      write(
                          table,
                          session,
                          evaluated
                              .planning(
                                  0,
                                  descriptor,
                                  TableVersionStamp.empty(),
                                  evaluateAgain || evaluations.size() > 1)
                              .at(ControlPhase.IDLE));
                      // A grant can race completion of this async evaluation. Recheck it
                      // immediately, before the mailbox parks on an idle timer.
                      if (evaluations.size() > 1) {
                        table.evaluateAfterMs =
                            Math.min(table.evaluateAfterMs, decisionTime + 1000L);
                      }
                      return NEXT;
                    }
                  }
                }
                if (!evaluateAgain && evaluations.isEmpty()) {
                  TableActionClass idleLane =
                      clearOptimizing ? TableActionClass.REWRITE_DATA : evaluatedLane;
                  write(table, session, current.version, evaluated.idle(true), idleLane);
                  if (clearOptimizing) {
                    NestedSqlSession.registerAfterCommit(
                        () -> clearOptimizingDemandState(table.runtime));
                  }
                } else {
                  if (clearOptimizing) {
                    clearOptimizingProjection(
                        table.envelope, table.runtime, table.shardEpoch(), session);
                  }
                  if (!schedules.equals(current.getActionSchedules())) {
                    write(table, session, evaluated);
                  }
                }
                return null;
              });
      if (admission.maintenance() && table.checkpoint.phase == ControlPhase.PLANNING) {
        // Keep the permit on this stack across the two short transactions. Never park a permit
        // on an envelope that could be detached before its next mailbox invocation.
        return planMaintenance(table, admission, target, arbiter);
      }
      if (result != null) {
        return result;
      }
      if (!evaluations.isEmpty()) {
        delay = Math.min(delay, ACTIVE_PATROL_NANOS);
      }
      return ReconcileResult.after(TransitionResult.COMPLETED, delay);
    } finally {
      table.settleEvaluationRequest(current.evaluationRequestVersion);
    }
  }

  private final class Admission implements AutoCloseable {
    private ExecutionRequirement requirement;
    private LocalMaintenanceExecutor.Reservation reservation;
    private BoundedAsyncStagePools.TimerSlot timer;
    private String limitedAction;
    private LifecycleCheckpoint localCheckpoint;
    private boolean transferred;

    private boolean reserve(ActionArbiter.ActionCandidate candidate) {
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

    private boolean maintenance() {
      return reservation != null || timer != null;
    }

    private void releaseLimit() {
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

  private ReconcileResult planMaintenance(
      TableLifecycleController table,
      Admission admission,
      AmoroTable<?> target,
      ActionArbiter arbiter) {
    LifecycleCheckpoint current = table.checkpoint;
    long id = table.envelope.getTableId();
    long epoch = table.shardEpoch();
    long configVersion = table.envelope.getConfigVersion();
    try {
      ActionPlanContext context = planContext(table, target, admission.requirement).build();
      TableActionPlan plan = table.plugin.plan(context);
      if (!plan.isReady()) {
        return discardPlan(table, plan.isReplanRequired(), !plan.isReplanRequired());
      }
      ExecuteEngine engine =
          admission.timer == null
              ? null
              : recovery.lookupEngine(admission.requirement.getEngineName());
      boolean published =
          executeOwned(
              table,
              target.id(),
              session -> {
                lanes.evictCache(id);
                pins.evictCache(id);
                ActionArbiter.PublishValidation validation =
                    arbiter.publishOwnedPlan(context, plan, lanes.loadOrGetActiveLanes(id));
                LifecycleCheckpoint locked = readCheckpoint(session, id);
                if (locked == null
                    || locked.version != current.version
                    || locked.processId != current.processId
                    || locked.phase != ControlPhase.PLANNING) {
                  throw new RuntimeStateConflictException(id, STATE_KEY);
                }
                if (!validation.isAdmitted()
                    || table.retiring
                    || dropping.test(id)
                    || table.cancelRequested(current.processId)
                    || locked.cancelRequested
                    || (admission.timer != null && engine == null)
                    || configVersion != table.envelope.getConfigVersion()
                    || !current.action.equals(plan.getDescriptor())
                    || (!current.pin.isEmpty() && !current.pin.agreesWith(plan.getPinnedVersion()))
                    || arbiter.isBlockedByPins(
                        current.action, admission.requirement, otherPins(id, current.processId))) {
                  releasePlanning(table, current);
                  write(table, session, current.evaluating(table.envelope));
                  return false;
                }
                if (admission.reservation != null) {
                  // Register projection before admit registers its post-commit worker dispatch.
                  session.afterCommit(
                      () -> {
                        admission.transferred = true;
                        project(table, admission.localCheckpoint);
                      });
                  admission.reservation.admit(
                      session,
                      (DefaultTableRuntime) table.runtime,
                      epoch,
                      validation,
                      plan,
                      (outcome, failure) -> {
                        admission.releaseLimit();
                        table.wakeUp();
                      });
                  admission.localCheckpoint = readCheckpoint(session, id);
                } else {
                  long pid = plan.getPlannedProcessId();
                  long now = System.currentTimeMillis();
                  ExternalAsyncJobSpec spec = plan.getExternalJobSpec();
                  lanes.replaceLaneProcessId(
                      id, current.processId, validation.getMigratedLane(), epoch);
                  if (current.pin.isEmpty()) {
                    addPins(table, pid, current.action, plan.getPinnedVersion(), now);
                  } else {
                    pins.transferPins(id, current.processId, pid, epoch);
                  }
                  getMapper(session, TableProcessMapper.class)
                      .insertProcessWithActionClass(
                          id,
                          pid,
                          null,
                          ProcessStatus.PENDING,
                          current.action.getActionName(),
                          "prepared",
                          spec.getExecutionEngine(),
                          0,
                          now,
                          AsyncExternalActionTracker.frozenParameters(spec),
                          Collections.emptyMap(),
                          current.action.getActionClass().name());
                  LifecycleCheckpoint prepared =
                      current
                          .executing(pid, plan.getPinnedVersion(), plan.getMode(), false, null)
                          .withRemoteSubmission(
                              ProcessRecoveryEvidence.intentKey(id, pid, 0),
                              ProcessRecoveryEvidence.PREPARED,
                              0);
                  write(table, session, prepared);
                  TableProcessMeta meta =
                      getMapper(session, TableProcessMapper.class).getProcessMeta(pid);
                  session.afterCommit(
                      () -> {
                        // The tracker acquires its own timer on registration. A lost handoff
                        // remains PREPARED.
                        admission.timer.close();
                        recovery.trackExternal(
                            new RecoveryContext(table), prepared, meta, engine, false);
                      });
                }
                return true;
              });
      return published ? NEXT : activePatrol();
    } finally {
      // If planning threw, its permit is about to close. Reload and discard the unpublished
      // cursor under the fence instead of resuming it as an optimizer plan.
      if (table.checkpoint == current) {
        table.checkpoint = null;
      }
      current.analysis = null;
    }
  }

  private List<VersionPin> otherPins(long tableId, long pid) {
    return pins.loadOrGetActivePins(tableId).stream()
        .filter(pin -> pin.getProcessId() != pid)
        .collect(Collectors.toList());
  }

  private ActionPlanContext.Builder planContext(
      TableLifecycleController table, AmoroTable<?> target, ExecutionRequirement requirement) {
    LifecycleCheckpoint current = table.checkpoint;
    return ActionPlanContext.builder(table.runtime, current.action)
        .table(target)
        .processId(current.processId)
        .expectedPinnedVersion(current.pin)
        .activePins(pins.loadOrGetActivePins(table.envelope.getTableId()))
        .admittedRequirement(requirement)
        .reusableAnalysis(current.analysis);
  }

  private static boolean optimizerAllowed(
      TableLifecycleController table, LifecycleCheckpoint current) {
    return !current.action.getActionClass().isOptimizingLane()
        || table.optimizingAllowed.getAsBoolean();
  }

  private static boolean isPlanningBlocked(TableLifecycleController table) {
    return table.envelope.isDispatchBlocked() || table.optimizingBlocked.getAsBoolean();
  }

  private static void registerPending(TableLifecycleController table, LifecycleCheckpoint current) {
    table.group.registerPending(
        table.envelope,
        (DefaultTableRuntime) table.runtime,
        current.action.getRequiredCapability(),
        current.action.getUrgency().weight(),
        () -> !table.retiring && optimizerAllowed(table, current) && !isPlanningBlocked(table),
        table::wakeUp);
  }

  private ReconcileResult parkPending(TableLifecycleController table) {
    LifecycleCheckpoint current = table.checkpoint;
    table.withdrawPendingPlanning();
    executeOwned(
        table,
        session -> {
          releasePlanning(table, current);
          write(
              table,
              session,
              current
                  .planning(0, current.action, TableVersionStamp.empty(), current.pendingSiblings)
                  .at(ControlPhase.IDLE));
          return null;
        });
    return NEXT;
  }

  private void releasePlanning(TableLifecycleController table, LifecycleCheckpoint current) {
    if (current.processId > 0) {
      lanes.removeLane(table.envelope.getTableId(), current.processId, table.shardEpoch());
      releasePin(table, current);
    }
  }

  private ReconcileResult plan(TableLifecycleController table) {
    if (table.group == null) {
      PlanningAdmissionCoordinator.PlannedWork work = preparePlan(table);
      if (work != null) {
        AmoroTable<?> target = table.table.get();
        executeOwned(table, target.id(), session -> work.publish(session, () -> true));
      }
      return NEXT;
    }
    if (!optimizerAllowed(table, table.checkpoint)) {
      table.withdrawPendingPlanning();
      return discardPlan(table, false);
    }
    if (!table.group.hasPlanningGrant(table.envelope.getTableId())
        || table.group.onlineCores() == 0
        || isPlanningBlocked(table)) {
      return parkPending(table);
    }
    boolean optimizing = table.checkpoint.action.getActionClass().isOptimizingLane();
    if (optimizing && table.runtime instanceof DefaultTableRuntime) {
      OptimizingControlPlaneRuntime.syncDispatchPriority(
          (DefaultTableRuntime) table.runtime, table.envelope, table.group);
    }
    boolean published =
        table.group.planGranted(
            table.envelope,
            () ->
                !table.retiring
                    && !table.cancelRequested(table.checkpoint.processId)
                    && optimizerAllowed(table, table.checkpoint),
            table::checkPlanningOwnership,
            () -> {
              DefaultTableRuntime runtime = (DefaultTableRuntime) table.runtime;
              if (optimizing) {
                runtime.setLastPlanTime(System.currentTimeMillis());
              }
              return preparePlan(table);
            });
    if (!published
        && table.checkpoint.phase == ControlPhase.PLANNING
        && (table.cancelRequested(table.checkpoint.processId)
            || !optimizerAllowed(table, table.checkpoint))) {
      return discardPlan(table, false);
    }
    return published || table.checkpoint.phase != ControlPhase.PLANNING ? NEXT : parkPending(table);
  }

  private PlanningAdmissionCoordinator.PlannedWork preparePlan(TableLifecycleController table) {
    LifecycleCheckpoint current = table.checkpoint;
    long id = table.envelope.getTableId();
    TableRuntimeState durable =
        getAs(TableRuntimeMapper.class, mapper -> mapper.getState(id, STATE_KEY));
    if (durable == null || durable.getStateVersion() != current.version) {
      throw new RuntimeStateConflictException(id, STATE_KEY);
    }
    AmoroTable<?> target = table.table.get();
    ActionPlanContext.Builder context =
        planContext(
            table,
            target,
            ExecutionRequirement.optimizerTasks(current.action.getRequiredCapability()));
    if (table.group != null) {
      long cores = table.group.onlineCores();
      if (cores == 0) {
        return null;
      }
      context
          .availableCores(cores)
          .maxInputSizePerThread(((DefaultTableRuntime) table.runtime).getMaxInputSizePerThread());
    }
    long planningConfigVersion = table.envelope.getConfigVersion();
    Map<String, String> planningConfig =
        table.group == null
            ? null
            : new HashMap<>(((DefaultTableRuntime) table.runtime).getTableConfig());
    TableActionPlan plan;
    ActionPlanContext request = context.build();
    try {
      plan = table.plugin.plan(request);
    } finally {
      current.analysis = null;
      if (table.group != null) {
        table.group.releaseAnalysis(table.envelope);
      }
    }
    table.requireOwnership();
    if (plan.isReady()
        && (plan.getMode() != ExecutionMode.OPTIMIZER_TASKS
            || !current.action.equals(plan.getDescriptor())
            || ((table.group == null || !current.pin.isEmpty())
                && !current.pin.agreesWith(plan.getPinnedVersion()))
            || plan.getPlannedProcessId() <= 0)) {
      discardPlan(table, true);
      return null;
    }
    if (!plan.isReady()) {
      discardPlan(table, plan.isReplanRequired(), !plan.isReplanRequired());
      return null;
    }
    if (table.cancelRequested(current.processId) || !optimizerAllowed(table, current)) {
      discardPlan(table, false);
      return null;
    }
    TableVersionStamp effectivePin =
        table.group != null && current.pin.isEmpty() ? plan.getPinnedVersion() : current.pin;
    if (table.group != null
        && !effectivePin.isEmpty()
        && effectivePin.getDomainVersions().isEmpty()) {
      discardPlan(table, true);
      return null;
    }
    long processId = plan.getPlannedProcessId();
    boolean optimizing =
        OptimizingProjectionPolicy.allowStatusProjection(current.action.getActionClass());
    OptimizingType type =
        !optimizing
            ? null
            : plan.getOptimizingType() == null && table.group != null
                ? OptimizingType.MAJOR
                : plan.getOptimizingType();
    LifecycleCheckpoint executing =
        current.executing(
            processId, effectivePin, plan.getMode(), plan.isRequiresCentralCommit(), type);
    boolean replanOnRecovery =
        optimizing
            && table.group != null
            && table.plugin.supportsReplanOnRecovery(() -> target, type);
    List<TaskRuntime<? extends StagedTaskDescriptor<? extends BaseOptimizingInput, ?, ?>>> tasks =
        taskRuntimes(id, executing, plan);
    String token =
        table
            .plugin
            .extractCommitToken(plan)
            .orElseGet(() -> CommitReceipt.defaultCommitToken(processId));
    List<ManagedTask> managed = new ArrayList<>();
    long retained = 0;
    if (table.group != null) {
      for (TaskRuntime<?> task : tasks) {
        ManagedTask prepared = ManagedTask.planned(task);
        retained = Math.addExact(retained, prepared.inputBytes());
        managed.add(prepared);
      }
    }
    byte[] encodedInputs = TaskFilesPersistence.encodeTaskInputs(tasks);
    return new PlanningAdmissionCoordinator.PlannedWork(
        retained,
        target.id(),
        (session, fence) -> {
          table.requireShardOwnership();
          pins.evictCache(id);
          lanes.evictCache(id);
          long now = System.currentTimeMillis();
          ActionArbiter arbiter = arbiter(table);
          ActionArbiter.PublishValidation publication =
              arbiter.publishOwnedPlan(request, plan, lanes.loadOrGetActiveLanes(id));
          boolean blocked =
              optimizing
                  && (table.envelope.isDispatchBlocked()
                      || ActionArbiter.hasOptimizeBlocker(
                          blockers(session, target.id(), now), now));
          if (!publication.isAdmitted()
              || table.retiring
              || dropping.test(id)
              || blocked
              || table.cancelRequested(current.processId)
              || !optimizerAllowed(table, current)
              || arbiter.isBlockedByPins(
                  current.action,
                  request.getAdmittedRequirement(),
                  otherPins(id, current.processId))
              || table.envelope.getConfigVersion() != planningConfigVersion
              || (planningConfig != null
                  && !planningConfig.equals(
                      getMapper(session, TableRuntimeMapper.class)
                          .selectRuntime(id)
                          .getTableConfig()))) {
            releasePlanning(table, current);
            write(
                table,
                session,
                blocked && table.group != null
                    ? current
                        .planning(
                            0, current.action, TableVersionStamp.empty(), current.pendingSiblings)
                        .at(ControlPhase.IDLE)
                    : current.evaluating(table.envelope));
            return false;
          }
          if (!current.pin.getDomainVersions().isEmpty()) {
            pins.transferPins(id, current.processId, processId, table.shardEpoch());
          } else if (table.group != null && !effectivePin.isEmpty()) {
            addPins(table, processId, current.action, effectivePin, now);
          }
          persistOptimizerProcessPublication(
              session,
              id,
              processId,
              current.action,
              type,
              effectivePin,
              plan,
              tasks,
              encodedInputs,
              now);
          lanes.replaceLaneProcessId(
              id, current.processId, publication.getMigratedLane(), table.shardEpoch());
          receipts.bindEmpty(
              id,
              CommitReceipt.empty(processId, table.shardEpoch(), token, now),
              table.shardEpoch());
          write(table, session, executing);
          NestedSqlSession.registerAfterCommit(
              () -> {
                table.requireOwnership();
                if (table.group == null) {
                  registerReady(table, tasks);
                } else {
                  admitManagedOptimizingProcess(
                      table.group,
                      table.envelope,
                      (DefaultTableRuntime) table.runtime,
                      processId,
                      current.action,
                      type,
                      effectivePin,
                      replanOnRecovery,
                      managed,
                      optimizing,
                      table.commitReadiness,
                      table::wakeUp,
                      table::requireOwnership,
                      table.cancelRequested(processId) || !optimizerAllowed(table, current),
                      now);
                }
              });
          return true;
        });
  }

  private ReconcileResult discardPlan(TableLifecycleController table, boolean retry) {
    return discardPlan(table, retry, false);
  }

  private ReconcileResult discardPlan(
      TableLifecycleController table, boolean retry, boolean emptyPlan) {
    LifecycleCheckpoint current = table.checkpoint;
    if (table.group != null) {
      current.analysis = null;
      table.group.releaseAnalysis(table.envelope);
    }
    executeOwned(
        table,
        session -> {
          releasePlanning(table, current);
          boolean optimizingAction =
              current.action == null || current.action.getActionClass().isOptimizingLane();
          LifecycleCheckpoint next =
              retry
                  ? current.evaluating(table.envelope)
                  : (optimizingAction
                          && table.group != null
                          && !table.optimizingAllowed.getAsBoolean()
                      ? current.idle(false)
                      : current.afterAction(true));
          if (!retry
              && emptyPlan
              && current.action != null
              && !current.action.getActionClass().isOptimizingLane()) {
            next =
                recordEmptyPlanSchedule(
                    table.plugin, table.runtime, next, current.action, System.currentTimeMillis());
          }
          LifecycleCheckpoint saved = readCheckpoint(session, table.envelope.getTableId());
          long version =
              saved != null
                      && saved.processId == current.processId
                      && saved.phase == ControlPhase.PLANNING
                      && saved.cancelRequested
                  ? saved.version
                  : current.version;
          LifecycleCheckpoint committed = next;
          write(table, session, version, committed);
          NestedSqlSession.registerAfterCommit(
              () -> {
                table.clearCancel(current.processId);
                long wakeupAt =
                    nextScheduleWakeupAtMs(
                        unifiedMaintenanceEnabled,
                        table.plugin,
                        table.runtime,
                        committed.getActionSchedules());
                if (wakeupAt > 0L) {
                  table.evaluateAfterMs = Math.min(table.evaluateAfterMs, wakeupAt);
                }
                if (!retry
                    && table.group != null
                    && current.action != null
                    && current.action.getActionClass().isOptimizingLane()) {
                  DefaultTableRuntime runtime = (DefaultTableRuntime) table.runtime;
                  if (!table.optimizingAllowed.getAsBoolean()) {
                    runtime.setLatestEvaluatedNeedOptimizing(false);
                  }
                  runtime.refreshManagedLifecycle();
                }
              });
          return null;
        });
    return retry
        ? ReconcileResult.after(TransitionResult.COMPLETED, ACTIVE_PATROL_NANOS)
        : settled(table);
  }

  private ReconcileResult execute(TableLifecycleController table) {
    LifecycleCheckpoint current = table.checkpoint;
    long id = table.envelope.getTableId();
    if (table.group != null) {
      return table.group.reconcileExecution(current.processId)
          ? NEXT
          : ReconcileResult.of(TransitionResult.COMPLETED);
    }
    CommitReceipt receipt = receipts.loadOrGetReceipt(id);
    if (receipt.isInFlight()) {
      advance(table, current.at(ControlPhase.RECONCILING_COMMIT));
      return NEXT;
    }
    if (receipt.isBound()
        && receipt.getShardEpoch() < table.shardEpoch()
        && receipt.getState() == CommitReceipt.State.EMPTY) {
      adoptEmptyReceipt(table, receipt);
    }
    if (!ready.containsProcess(current.processId, table.shardEpoch())) {
      restoreReady(table);
    }
    List<TaskRuntime.Status> statuses =
        getAs(
                OptimizingProcessMapper.class,
                mapper ->
                    mapper.selectOptimizeTaskMetasWithoutFailReasonByProcess(id, current.processId))
            .stream()
            .map(task -> task.getStatus())
            .collect(Collectors.toList());
    if (statuses.isEmpty()
        || statuses.stream()
            .anyMatch(
                status ->
                    status == TaskRuntime.Status.FAILED || status == TaskRuntime.Status.CANCELED)) {
      advance(table, current.at(ControlPhase.DRAINING));
      return NEXT;
    }
    if (statuses.stream().anyMatch(status -> status != TaskRuntime.Status.SUCCESS)) {
      return activePatrol();
    }
    if (!current.requiresCommit) {
      return finish(table, ProcessStatus.SUCCESS, null);
    }
    advance(table, current.at(ControlPhase.COMMITTING));
    ready.removeProcess(current.processId, table.shardEpoch());
    return NEXT;
  }

  private CommitReceipt adoptEmptyReceipt(TableLifecycleController table, CommitReceipt receipt) {
    long tableId = table.envelope.getTableId();
    long epoch = table.shardEpoch();
    if (receipt.isBound()
        && receipt.getState() == CommitReceipt.State.EMPTY
        && receipt.getShardEpoch() < epoch
        && receipt.getProcessId() == table.checkpoint.processId) {
      return executeOwned(
          table,
          session -> {
            receipts.evictCache(tableId);
            receipts.adoptEmpty(tableId, receipt.getProcessId(), epoch, System.currentTimeMillis());
            return receipts.loadOrGetReceipt(tableId);
          });
    }
    return receipt;
  }

  private static boolean isFencingFailure(Throwable failure) {
    return failure instanceof TerminalState
        || failure instanceof OwnershipUnknown
        || failure instanceof RuntimeStateConflictException;
  }

  private ReconcileResult failCommitPreparation(TableLifecycleController table, Throwable failure) {
    if (failure instanceof VirtualMachineError || failure instanceof ThreadDeath) {
      throw (Error) failure;
    }
    if (failure instanceof RuntimeException
        && !isDeterministicCommitPreparationFailure(
            (RuntimeException) failure, TableTransitions::isFencingFailure)) {
      throw (RuntimeException) failure;
    }
    LOG.warn(
        "Cannot prepare commit for table {} process {}",
        table.envelope.getTableId(),
        table.checkpoint.processId,
        failure);
    return finish(table, ProcessStatus.FAILED, ExceptionUtil.getErrorMessage(failure));
  }

  private void bindCommitToken(TableLifecycleController table, long processId, String token) {
    long id = table.envelope.getTableId();
    long epoch = table.shardEpoch();
    CommitReceipt intent = CommitReceipt.empty(processId, epoch, token, System.currentTimeMillis());
    executeOwned(
        table,
        session -> {
          receipts.evictCache(id);
          receipts.bindRecoveryIdentity(id, intent, epoch);
          return null;
        });
  }

  private static CommitOutcome withCommitOwnership(
      TableLifecycleController table, Supplier<CommitOutcome> publication) {
    return FencedTableTransaction.withPublicationGuard(
        table.envelope.getTableId(),
        table.shardEpoch(),
        () -> {
          table.requireShardOwnership();
          if (!table.isTableOwned()) {
            // TerminalState would discard the coordinator's known publication before retry.
            throw RetryCommitProbe.INSTANCE;
          }
        },
        publication);
  }

  private ReconcileResult commit(TableLifecycleController table) {
    LifecycleCheckpoint current = table.checkpoint;
    long id = table.envelope.getTableId();
    long epoch = table.shardEpoch();
    long committingSince = committingStartTime(table.runtime);
    long entryMillis = System.currentTimeMillis();
    long invocationStart = System.nanoTime();
    recordCommitStage(
        table,
        current,
        "process_lock_wait",
        invocationStart,
        "acquired",
        committingSince,
        false,
        entryMillis);
    TableProcessMeta process = loadProcess(current.processId);
    CommitReceipt receipt = adoptEmptyReceipt(table, receipts.loadOrGetReceipt(id));
    if (!receipt.isInFlight() && process != null && isTerminal(process.getStatus())) {
      return finish(table, process.getStatus(), process.getFailMessage());
    }
    boolean reconciling = current.phase == ControlPhase.RECONCILING_COMMIT || receipt.isInFlight();
    CommitPublicationProbe probe = table.plugin.publicationProbe(table.runtime.getFormat());
    AtomicReference<ProcessStatus> completed = new AtomicReference<>();
    AtomicLong terminalWriteStart = new AtomicLong();
    java.util.concurrent.atomic.AtomicBoolean probeRecorded =
        new java.util.concurrent.atomic.AtomicBoolean();
    FencedCommitCoordinator.TerminalWriter finishPublication =
        (session, status, reason) -> {
          terminalWriteStart.set(System.nanoTime());
          completed.set(finish(table, session, status, reason));
        };
    FencedCommitCoordinator.TerminalWriter finishProbe =
        (session, status, reason) -> {
          terminalWriteStart.set(System.nanoTime());
          NestedSqlSession.registerAfterCommit(
              () -> {
                if (probeRecorded.compareAndSet(false, true)) {
                  table.recordProbeResolution();
                }
              });
          completed.set(finish(table, session, status, reason));
        };
    CommitOutcome outcome;
    boolean outcomeCommitted = false;
    try {
      if (reconciling) {
        BooleanSupplier cancelRequested =
            () -> {
              table.requireOwnership();
              return current.discardsCommit() || discardRequested(table, current.processId);
            };
        boolean databaseCanceled =
            process != null
                && (process.getStatus() == ProcessStatus.CANCELED
                    || process.getStatus() == ProcessStatus.CANCELING);
        outcome =
            withCommitOwnership(
                table,
                () ->
                    commits.reconcileInFlightCommit(
                        id,
                        current.processId,
                        epoch,
                        intent ->
                            loadProbeTable(
                                table.table,
                                intent,
                                () -> databaseCanceled || cancelRequested.getAsBoolean(),
                                commits.inFlightReconcileTimeoutMillis(),
                                TableTransitions::isFencingFailure),
                        probe,
                        cancelRequested,
                        (target, intent) ->
                            recovery.loadRecoveryCommitter(
                                table.plugin,
                                table.envelope,
                                current,
                                process,
                                target,
                                intent,
                                current.requiresCommit,
                                current.optimizingType),
                        finishProbe));
      } else {
        if (!current.requiresCommit && current.action != null && !current.recoveryReplay) {
          return finish(table, current.commitStatus, null);
        }
        if (process == null) {
          return finish(table, ProcessStatus.CLOSED, "Missing optimizing process");
        }
        if (receipt.isBound()
            && (receipt.getShardEpoch() != epoch
                || receipt.getState() == CommitReceipt.State.SEALED)) {
          advance(table, current.at(ControlPhase.DRAINING));
          return NEXT;
        }
        AmoroTable<?> target;
        OptimizingProcessState state;
        try {
          target = table.table.get();
          state =
              getAs(
                  OptimizingProcessMapper.class,
                  mapper -> mapper.getProcessState(current.processId));
        } catch (Error failure) {
          return failCommitPreparation(table, failure);
        }
        if (state == null) {
          String reason = "Missing optimizing process state for process " + current.processId;
          LOG.warn("{} on table {}", reason, id);
          return finish(table, ProcessStatus.FAILED, reason);
        }
        String defaultToken = CommitReceipt.defaultCommitToken(current.processId);
        String currentToken = receipt.isBound() ? receipt.getCommitToken() : defaultToken;
        boolean resolveNativeToken =
            !receipt.isBound()
                || (receipt.getState() == CommitReceipt.State.EMPTY
                    && defaultToken.equals(currentToken));
        List<StagedTaskDescriptor<?, ?, ?>> tasks;
        Optional<String> nativeToken;
        try {
          tasks = recovery.successfulCommitTasks(id, current.processId);
          nativeToken =
              resolveNativeToken
                  ? table
                      .plugin
                      .recoveryCommitToken(tasks)
                      .filter(candidate -> !candidate.isEmpty())
                  : Optional.empty();
        } catch (RuntimeException | Error failure) {
          return failCommitPreparation(table, failure);
        }
        String commitToken = nativeToken.orElse(currentToken);
        if (resolveNativeToken && (current.recoveryReplay || nativeToken.isPresent())) {
          bindCommitToken(table, current.processId, commitToken);
        }

        Optional<TableOptimizingCommitter> committer;
        try {
          ActionCommitContext context =
              commitContext(target, current, epoch, commitToken, state, tasks);
          long buildStart = System.nanoTime();
          boolean built = false;
          try {
            committer = table.plugin.createCommitter(context);
            built = committer.isPresent();
          } finally {
            recordCommitStage(
                table,
                current,
                "committer_build",
                buildStart,
                built ? "returned" : "failed",
                committingSince,
                false,
                -1L);
          }
        } catch (RuntimeException | Error failure) {
          return failCommitPreparation(table, failure);
        }
        if (!committer.isPresent()) {
          advance(table, current.at(ControlPhase.DRAINING));
          return NEXT;
        }
        outcome =
            withCommitOwnership(
                table,
                () ->
                    commits.commit(
                        id,
                        current.processId,
                        epoch,
                        commitToken,
                        target,
                        () -> {
                          table.requireShardOwnership();
                          if (table.retiring) {
                            return true;
                          }
                          ManagedOptimizingProcess active =
                              table.group == null ? null : table.group.process(current.processId);
                          return active != null
                              ? active.isCancelRequested() && !active.canCommitCanceled()
                              : !current.commitOnCancel
                                  && (current.cancelRequested
                                      || table.cancelRequested(current.processId));
                        },
                        () -> committer.get().commit(commitMode(current)),
                        probe,
                        finishPublication));
      }
      outcomeCommitted = true;
    } finally {
      if (terminalWriteStart.get() > 0L) {
        ProcessStatus finishedStatus = outcomeCommitted ? completed.get() : null;
        recordCommitStage(
            table,
            current,
            "persist_completion",
            terminalWriteStart.get(),
            finishedStatus == null ? "persistence_failed" : finishedStatus.name(),
            committingSince,
            finishedStatus == ProcessStatus.SUCCESS,
            -1L);
      }
    }
    if (completed.get() != null) {
      if ((outcome == CommitOutcome.RECONCILED_PUBLISHED
              || outcome == CommitOutcome.RECONCILED_NOT_PUBLISHED)
          && probeRecorded.compareAndSet(false, true)) {
        table.recordProbeResolution();
      }
      return completed.get() == ProcessStatus.SUCCESS
              || current.cancelRequested
              || table.cancelRequested(current.processId)
          ? settled(table)
          : patrol(table);
    }
    ProcessStatus terminalStatus =
        current.commitStatus != null ? current.commitStatus : ProcessStatus.SUCCESS;
    switch (outcome) {
      case COMMITTED:
        return finish(table, terminalStatus, null);
      case RECONCILED_PUBLISHED:
        table.recordProbeResolution();
        return finish(table, terminalStatus, null);
      case RECONCILED_NOT_PUBLISHED:
        table.recordProbeResolution();
        return finish(table, ProcessStatus.FAILED, "Commit publication ruled out");
      case DEFINITELY_NOT_PUBLISHED:
        return finish(table, ProcessStatus.FAILED, "Commit publication ruled out");
      case STALE_FULL_SKIPPED:
        return finish(table, ProcessStatus.CLOSED, FullCompactionCompletion.REASON);
      case BLOCKED_RETRY:
        return activePatrol();
      case SEALED_ABORTED:
        advance(table, current.at(ControlPhase.DRAINING));
        return NEXT;
      case CONCURRENT_PUBLISH_RETRY:
        throw RetryCommitProbe.INSTANCE;
      case RETRY_NORMAL_COMMIT:
        advance(table, current.at(ControlPhase.COMMITTING));
        return NEXT;
      case RECONCILE_REQUIRED:
      case INDETERMINATE_RETRY:
        if (current.phase != ControlPhase.RECONCILING_COMMIT) {
          advanceToCommitReconciliation(table);
          if (table.checkpoint.discardsCommit()) {
            return NEXT;
          }
        }
        throw RetryCommitProbe.INSTANCE;
      default:
        throw new IllegalStateException("Unknown commit outcome " + outcome);
    }
  }

  private ReconcileResult drain(TableLifecycleController table) {
    LifecycleCheckpoint current = table.checkpoint;
    long id = table.envelope.getTableId();
    TableProcessMeta process = loadProcess(current.processId);
    TableActionClass transitionActionClass = actionClass(current, process);
    if (current.mode == ExecutionMode.OPTIMIZER_TASKS
        && process != null
        && !isTerminal(process.getStatus())) {
      long committingSince =
          OptimizingProjectionPolicy.allowPendingAndMetricsUpdate(transitionActionClass)
              ? committingStartTime(table.runtime)
              : -1L;
      long start = System.nanoTime();
      AtomicReference<String> outcomeRef = new AtomicReference<>("persistence_failed");
      AtomicReference<Boolean> finishedInDrain = new AtomicReference<>(false);
      boolean reconcileCommit;
      try {
        reconcileCommit =
            executeOwned(
                table,
                session -> {
                  receipts.evictCache(id);
                  CommitReceipt receipt = receipts.loadOrGetReceipt(id);
                  String token =
                      receipt.isBound()
                          ? receipt.getCommitToken()
                          : CommitReceipt.defaultCommitToken(current.processId);
                  CommitOutcome sealed =
                      commits.sealOnDrain(id, current.processId, table.shardEpoch(), token);
                  if (sealed == CommitOutcome.RECONCILE_REQUIRED) {
                    write(table, session, current.at(ControlPhase.RECONCILING_COMMIT));
                    return true;
                  }
                  finishedInDrain.set(true);
                  getMapper(session, OptimizingProcessMapper.class)
                      .cancelUnfinishedTasksFenced(
                          id,
                          current.processId,
                          System.currentTimeMillis(),
                          "Lifecycle action drained");
                  ProcessStatus drainStatus = drainStatus(table, current);
                  ProcessStatus terminal =
                      finish(table, session, drainStatus, "Lifecycle action drained");
                  outcomeRef.set(terminal.name());
                  return false;
                });
      } finally {
        if (finishedInDrain.get()) {
          recordCommitStage(
              table,
              current,
              "persist_completion",
              start,
              outcomeRef.get(),
              committingSince,
              false,
              -1L);
        }
      }
      return reconcileCommit ? NEXT : settled(table);
    }
    return finish(
        table,
        process == null ? ProcessStatus.CLOSED : process.getStatus(),
        "Lifecycle action drained");
  }

  private static ProcessStatus drainStatus(
      TableLifecycleController table, LifecycleCheckpoint current) {
    if (table.cancelRequested(current.processId)) {
      return ProcessStatus.CANCELED;
    }
    if (current.cancelRequested) {
      return ProcessStatus.CLOSED;
    }
    if (current.commitStatus != null && current.commitStatus != ProcessStatus.SUCCESS) {
      return current.commitStatus;
    }
    return ProcessStatus.CLOSED;
  }

  private ReconcileResult finish(
      TableLifecycleController table, ProcessStatus status, String reason) {
    LifecycleCheckpoint current = table.checkpoint;
    boolean resolved =
        status == ProcessStatus.SUCCESS
            || current.cancelRequested
            || table.cancelRequested(current.processId);
    long committingSince = committingStartTime(table.runtime);
    long start = System.nanoTime();
    AtomicReference<String> outcomeRef = new AtomicReference<>("persistence_failed");
    AtomicReference<Boolean> succeededRef = new AtomicReference<>(false);
    try {
      executeOwned(
          table,
          session -> {
            ProcessStatus terminal = finish(table, session, status, reason);
            outcomeRef.set(terminal.name());
            succeededRef.set(terminal == ProcessStatus.SUCCESS);
            return null;
          });
    } finally {
      recordCommitStage(
          table,
          current,
          "persist_completion",
          start,
          outcomeRef.get(),
          committingSince,
          succeededRef.get(),
          -1L);
    }
    return resolved ? settled(table) : patrol(table);
  }

  private ProcessStatus finish(
      TableLifecycleController table,
      NestedSqlSession session,
      ProcessStatus status,
      String reason) {
    table.requireShardOwnership();
    long id = table.envelope.getTableId();
    long epoch = table.shardEpoch();
    LifecycleCheckpoint current = commitCheckpointWithCancellation(table, session, id);
    TableProcessMapper mapper = getMapper(session, TableProcessMapper.class);
    TableProcessMeta process = mapper.getProcessMeta(current.processId);
    TableActionClass transitionActionClass = actionClass(current, process);
    boolean optimizing =
        OptimizingProjectionPolicy.allowPendingAndMetricsUpdate(transitionActionClass);
    ProcessStatus terminalStatus = status;
    if (process != null) {
      boolean terminal = isTerminal(process.getStatus());
      terminalStatus = terminal ? process.getStatus() : status;
      Map<String, String> summary = process.getSummary();
      if (optimizing && table.group != null) {
        OptimizingProcess view = ((DefaultTableRuntime) table.runtime).getOptimizingProcess();
        if (view != null && view.getProcessId() == current.processId) {
          summary = view.getSummary().summaryAsMap(false);
        }
      }
      if ((!terminal || !Objects.equals(summary, process.getSummary()))
          && mapper.updateProcessIfVersion(
                  id,
                  current.processId,
                  process.getExternalProcessIdentifier(),
                  terminalStatus,
                  process.getProcessStage(),
                  process.getRetryNumber(),
                  terminal ? process.getFinishTime() : System.currentTimeMillis(),
                  terminal ? process.getFailMessage() : reason,
                  process.getProcessParameters(),
                  summary,
                  process.getStateVersion())
              != 1) {
        throw new RuntimeStateConflictException(id, "table_process");
      }
    }
    if (OptimizingProjectionPolicy.allowOptimizingWatermarkUpdate(transitionActionClass)
        && table.group != null
        && process != null
        && current.mode == ExecutionMode.OPTIMIZER_TASKS) {
      DefaultTableRuntime runtime = (DefaultTableRuntime) table.runtime;
      OptimizingProcessState optimized =
          getMapper(session, OptimizingProcessMapper.class).getProcessState(current.processId);
      if (optimized != null && current.optimizingType != null) {
        runtime.persistManagedCompletion(
            session,
            current.processId,
            transitionActionClass,
            current.optimizingType,
            process.getCreateTime(),
            optimized.getTargetSnapshotId(),
            optimized.getTargetChangeSnapshotId(),
            terminalStatus == ProcessStatus.SUCCESS,
            FullCompactionCompletion.isSkipped(process) ? process.getFinishTime() : 0L);
      }
    }
    releasePin(table, current);
    lanes.removeLane(id, current.processId, epoch);
    receipts.evictCache(id);
    CommitReceipt receipt = receipts.loadOrGetReceipt(id);
    if (receipt.isBound() && receipt.getProcessId() == current.processId) {
      if (receipt.getState() == CommitReceipt.State.EMPTY) {
        receipts.markSealed(
            id,
            current.processId,
            receipt.getShardEpoch(),
            receipt.getCommitToken(),
            System.currentTimeMillis(),
            epoch);
      }
      receipts.clearTerminalReceipt(id, current.processId, receipt.getShardEpoch(), epoch);
    }
    if (current.processId > 0) {
      OwnerReconciler.clearOwner(session, id, current.processId);
    }
    boolean canceled =
        terminalStatus == ProcessStatus.CANCELED
            || terminalStatus == ProcessStatus.KILLED
            || current.cancelRequested
            || table.cancelRequested(current.processId);
    boolean skipped = process != null && FullCompactionCompletion.isSkipped(process);
    boolean resolved = terminalStatus == ProcessStatus.SUCCESS || skipped || canceled;
    LifecycleCheckpoint next = settleAttempt(current, resolved);
    if (unifiedMaintenanceEnabled
        && !optimizing
        && current.mode == ExecutionMode.OPTIMIZER_TASKS
        && current.action != null
        && !current.action.getActionClass().isOptimizingLane()) {
      next =
          recordMaintenanceAttemptSchedule(
              table.plugin,
              table.runtime,
              next,
              current.action,
              terminalStatus,
              canceled,
              skipped,
              config.get(AmoroManagementConf.LIFECYCLE_REMOTE_MAINTENANCE_RETRY_DELAY).toMillis(),
              System.currentTimeMillis());
    }
    LifecycleCheckpoint committed = next;
    write(table, session, current.version, committed, transitionActionClass);
    NestedSqlSession.registerAfterCommit(
        () -> {
          long wakeupAt =
              nextScheduleWakeupAtMs(
                  unifiedMaintenanceEnabled,
                  table.plugin,
                  table.runtime,
                  committed.getActionSchedules());
          if (wakeupAt > 0L) {
            table.evaluateAfterMs = Math.min(table.evaluateAfterMs, wakeupAt);
          }
          if (table.group == null) {
            if (ready != null) {
              ready.removeProcess(current.processId, table.shardEpoch());
            }
          } else {
            table.group.finished(table.envelope, current.processId);
            if (optimizing) {
              DefaultTableRuntime runtime = (DefaultTableRuntime) table.runtime;
              runtime.publishManagedProcess(null);
              OptimizingControlPlaneRuntime.syncDispatchPriority(
                  runtime, table.envelope, table.group);
              runtime.refreshManagedLifecycle();
            }
          }
          table.clearCancel(current.processId);
        });
    return terminalStatus;
  }

  private static LifecycleCheckpoint commitCheckpointWithCancellation(
      TableLifecycleController table, NestedSqlSession session, long tableId) {
    LifecycleCheckpoint current = table.checkpoint;
    if (!current.phase.isCommitPhase()) {
      return current;
    }
    LifecycleCheckpoint saved = readCheckpoint(session, tableId);
    // The operator may persist a cancel while the probe is in the format plugin.
    return saved != null
            && saved.processId == current.processId
            && saved.phase.isCommitPhase()
            && saved.discardsCommit()
        ? saved
        : current;
  }

  private void addPins(
      TableLifecycleController table,
      long processId,
      ActionDescriptor action,
      TableVersionStamp pin,
      long now) {
    OptimizingRecoveryCoordinator.addPins(
        pins, table.envelope.getTableId(), table.shardEpoch(), processId, action, pin, now);
  }

  private void releasePin(TableLifecycleController table, LifecycleCheckpoint current) {
    if (current.processId > 0
        && (current.mode == ExecutionMode.OPTIMIZER_TASKS || !current.pin.isEmpty())) {
      pins.removePin(table.envelope.getTableId(), current.processId, table.shardEpoch());
    }
  }

  /** Database-backed scheduling callback for the ready ring. */
  public boolean scheduleTask(
      ReadyProcessRing.ProcessEntry entry, TaskRuntime<?> task, String token, int threadId) {
    long now = System.currentTimeMillis();
    Map<String, String> properties = task.nextScheduleProperties();
    try {
      return transaction.execute(
          entry.getTableId(),
          entry.getShardEpoch(),
          session -> {
            if (!ready.containsProcess(entry.getProcessId(), entry.getShardEpoch())) {
              return false;
            }
            int rows =
                getMapper(session, OptimizingProcessMapper.class)
                    .scheduleTaskIfPlanned(
                        entry.getProcessId(),
                        task.getTaskId().getTaskId(),
                        token,
                        threadId,
                        now,
                        properties);
            if (rows == 1) {
              NestedSqlSession.registerAfterCommit(
                  () -> task.projectScheduled(token, threadId, now, properties));
            }
            return rows == 1;
          });
    } catch (RuntimeStateConflictException staleOwner) {
      ready.removeProcess(entry.getProcessId(), entry.getShardEpoch());
      return false;
    }
  }

  private void registerReady(TableLifecycleController table, List<? extends TaskRuntime<?>> tasks) {
    LifecycleCheckpoint current = table.checkpoint;
    ready.registerProcess(
        table.envelope.getTableId(),
        current.processId,
        table.shardEpoch(),
        table.envelope.getGroupName(),
        current.action.getUrgency(),
        1.0,
        groupPlannedTasksByCapability(
            tasks, current.action.getRequiredCapability(), table::wakeUp));
  }

  private void restoreReady(TableLifecycleController table) {
    registerReady(
        table, recovery.loadTasks(table.envelope.getTableId(), table.checkpoint.processId));
  }

  private ReconcileResult reconcileMaintenance(
      TableLifecycleController table, LifecycleCheckpoint current) {
    long id = table.envelope.getTableId();
    long pid = current.processId;
    TableProcessMeta meta = loadProcess(pid);
    if (meta != null && meta.getTableId() != id) {
      throw new RuntimeStateConflictException(id, "table_process");
    }
    if (meta != null && isTerminal(meta.getStatus())) {
      table.clearCancel(pid);
      restore(table);
      return table.checkpoint.processId == pid ? activePatrol() : NEXT;
    }
    boolean cancel =
        table.retiring
            || table.cancelRequested(pid)
            || current.cancelRequested
            || dropping.test(id)
            || current.phase == ControlPhase.DRAINING;
    if (current.mode == ExecutionMode.EXTERNAL_ASYNC_ENGINE) {
      if (meta != null) {
        recovery.recoverExternal(new RecoveryContext(table), current, meta);
        if (cancel) {
          external.cancelProcess(id, pid, "Lifecycle action canceled");
        }
      }
    } else if (local != null && table.runtime instanceof DefaultTableRuntime) {
      if (local.isTracked(id, pid)) {
        if (cancel || (meta != null && meta.getStatus() == ProcessStatus.CANCELING)) {
          local.cancelLocalExecution(id, pid);
        }
      } else {
        local.reconcileRecoveredLocalMaintenance(
            (DefaultTableRuntime) table.runtime,
            pid,
            table.shardEpoch(),
            System.currentTimeMillis(),
            config
                .get(AmoroManagementConf.LIFECYCLE_LOCAL_MAINTENANCE_TAKEOVER_SAFETY_WINDOW)
                .toMillis(),
            false,
            false);
        restore(table);
        if (table.checkpoint.processId != pid) {
          table.clearCancel(pid);
          return NEXT;
        }
      }
    }
    return activePatrol();
  }

  private TableProcessMeta loadProcess(long processId) {
    return processId == 0
        ? null
        : getAs(TableProcessMapper.class, mapper -> mapper.getProcessMeta(processId));
  }

  private static List<TableBlocker> blockers(
      NestedSqlSession session, TableIdentifier id, long now) {
    return getMapper(session, TableBlockerMapper.class)
        .selectBlockers(id.getCatalog(), id.getDatabase(), id.getTableName(), now);
  }

  public static boolean requestPlanningCancellation(TableControlEnvelope envelope, long processId) {
    long tableId = envelope.getTableId();
    long epoch = envelope.getShardEpoch();
    return new FencedTableTransaction()
        .execute(
            tableId,
            epoch,
            session -> {
              if (envelope.isDetached() || envelope.getShardEpoch() != epoch) {
                return false;
              }
              TableRuntimeMapper mapper = getMapper(session, TableRuntimeMapper.class);
              TableRuntimeState state = mapper.getCurrentState(tableId, STATE_KEY);
              if (state == null) {
                return false;
              }
              LifecycleCheckpoint current = LifecycleCheckpoint.decode(state);
              if (current.processId != processId || current.phase != ControlPhase.PLANNING) {
                return false;
              }
              if (!current.cancelRequested) {
                LifecycleCheckpoint requested = current.at(current.phase);
                requested.cancelRequested = true;
                updateCheckpoint(mapper, tableId, state, requested);
              }
              return true;
            });
  }

  /** Persists task-derived phase and external status under the caller's table epoch fence. */
  public static void writeManagedPhase(
      NestedSqlSession session,
      ManagedOptimizingProcess process,
      ControlPhase phase,
      boolean cancelRequested,
      ProcessStatus outcome) {
    writeManagedPhase(session, process, phase, cancelRequested, outcome, false);
  }

  public static void writeManagedPhase(
      NestedSqlSession session,
      ManagedOptimizingProcess process,
      ControlPhase phase,
      boolean cancelRequested,
      ProcessStatus outcome,
      boolean recoveryReplay) {
    writeManagedPhase(
        session,
        process,
        phase,
        cancelRequested,
        outcome,
        recoveryReplay,
        process.canCommitCanceled());
  }

  public static void writeManagedCancellation(
      NestedSqlSession session, ManagedOptimizingProcess process, boolean commitPartial) {
    writeManagedPhase(session, process, process.getPhase(), true, null, false, commitPartial);
  }

  private static void writeManagedPhase(
      NestedSqlSession session,
      ManagedOptimizingProcess process,
      ControlPhase phase,
      boolean cancelRequested,
      ProcessStatus outcome,
      boolean recoveryReplay,
      boolean commitPartial) {
    TableControlEnvelope envelope = process.getEnvelope();
    long id = envelope.getTableId();
    long pid = process.getProcessId();
    TableRuntimeMapper mapper = getMapper(session, TableRuntimeMapper.class);
    TableRuntimeState saved = mapper.getCurrentState(id, STATE_KEY);
    LifecycleCheckpoint current =
        saved == null ? LifecycleCheckpoint.initial(envelope) : LifecycleCheckpoint.decode(saved);
    if (current.processId != pid && current.phase.isBusy()) {
      throw new RuntimeStateConflictException(id, STATE_KEY);
    }
    TableActionClass transitionActionClass = process.getActionClass();
    boolean optimizing = OptimizingProjectionPolicy.allowStatusProjection(transitionActionClass);
    LifecycleCheckpoint next =
        current.processId == pid
            ? current.at(phase)
            : current.recovered(
                phase,
                pid,
                ActionDescriptor.builder(
                        process.getActionClass(),
                        optimizing
                            ? process.getOptimizingType().name()
                            : transitionActionClass.defaultActionName(),
                        ActionUrgency.REWRITE)
                    .requiredCapability(process.getCapabilityTag())
                    .build(),
                TableVersionStamp.empty(),
                ExecutionMode.OPTIMIZER_TASKS);
    next.cancelRequested = cancelRequested;
    next.commitOnCancel = commitPartial;
    next.recoveryReplay |= recoveryReplay;
    next.optimizingType = optimizing ? process.getOptimizingType() : null;
    if (outcome != null) {
      next.commitStatus = outcome;
    }
    updateCheckpoint(mapper, id, saved, next);
    if (!optimizing) {
      session.afterCommit(
          () ->
              envelope.projectManagedNonOptimizingProcess(
                  process.getSpecGeneration(),
                  process.getShardEpoch(),
                  pid,
                  phase,
                  ExecutionMode.OPTIMIZER_TASKS));
      return;
    }
    projectStatusCode(
        session, mapper, id, process.getShardEpoch(), phase, next.optimizingType, 0, envelope);
    NestedSqlSession.registerAfterCommit(
        () ->
            envelope.projectManagedProcess(
                process.getSpecGeneration(),
                process.getShardEpoch(),
                pid,
                phase,
                next.optimizingType));
  }

  /** Checkpoints a failover drain without loading any task descriptors or payloads. */
  public static void checkpointRecoveredDrain(
      NestedSqlSession session,
      TableControlEnvelope envelope,
      long pid,
      long epoch,
      OptimizingType type,
      ProcessStatus outcome) {
    long tableId = envelope.getTableId();
    TableRuntimeMapper mapper = getMapper(session, TableRuntimeMapper.class);
    TableRuntimeState saved = mapper.getCurrentState(tableId, STATE_KEY);
    LifecycleCheckpoint next;
    if (saved == null) {
      next =
          LifecycleCheckpoint.initial(envelope)
              .recovered(
                  ControlPhase.DRAINING,
                  pid,
                  null,
                  TableVersionStamp.empty(),
                  ExecutionMode.OPTIMIZER_TASKS);
    } else {
      LifecycleCheckpoint current = LifecycleCheckpoint.decode(saved);
      if (current.processId != pid) {
        throw new RuntimeStateConflictException(tableId, STATE_KEY);
      }
      next = current.at(ControlPhase.DRAINING);
    }
    TableActionClass transitionActionClass =
        actionClass(
            next,
            next.action == null
                ? getMapper(session, TableProcessMapper.class).getProcessMeta(pid)
                : null);
    boolean optimizing = OptimizingProjectionPolicy.allowStatusProjection(transitionActionClass);
    next.optimizingType = optimizing ? type : null;
    next.commitStatus = outcome;
    updateCheckpoint(mapper, tableId, saved, next);
    if (!optimizing) {
      long generation = envelope.getSpecGeneration();
      session.afterCommit(
          () ->
              envelope.projectManagedNonOptimizingProcess(
                  generation, epoch, pid, ControlPhase.DRAINING, ExecutionMode.OPTIMIZER_TASKS));
      return;
    }
    projectStatusCode(session, mapper, tableId, epoch, ControlPhase.DRAINING, type, 0, envelope);
    NestedSqlSession.registerAfterCommit(
        () -> {
          envelope.setActiveProcessId(pid);
          envelope.projectOptimizingState(ControlPhase.DRAINING, type, 0);
        });
  }

  public static void projectManagedIdle(
      NestedSqlSession session,
      long tableId,
      long pid,
      long epoch,
      int urgency,
      TableControlEnvelope envelope) {
    TableRuntimeMapper mapper = getMapper(session, TableRuntimeMapper.class);
    TableRuntimeState saved = mapper.getCurrentState(tableId, STATE_KEY);
    LifecycleCheckpoint current = saved == null ? null : LifecycleCheckpoint.decode(saved);
    TableActionClass transitionActionClass =
        pid == 0 && (current == null || current.action == null)
            ? TableActionClass.REWRITE_DATA
            : actionClass(
                current,
                pid > 0 && (current == null || current.action == null)
                    ? getMapper(session, TableProcessMapper.class).getProcessMeta(pid)
                    : null);
    if (current != null) {
      if (current.phase.isBusy() && current.processId != pid) {
        throw new RuntimeStateConflictException(tableId, STATE_KEY);
      }
      updateCheckpoint(mapper, tableId, saved, current.idle(false));
    }
    if (!OptimizingProjectionPolicy.allowStatusProjection(transitionActionClass)) {
      if (envelope != null) {
        long generation = envelope.getSpecGeneration();
        session.afterCommit(
            () ->
                envelope.projectManagedNonOptimizingProcess(
                    generation, epoch, 0, ControlPhase.IDLE, null));
      }
      return;
    }
    projectStatusCode(session, mapper, tableId, epoch, ControlPhase.IDLE, null, urgency, envelope);
    if (envelope != null) {
      NestedSqlSession.registerAfterCommit(
          () -> {
            envelope.setActiveProcessId(0);
            envelope.setActiveExecutionMode(null);
            envelope.projectOptimizingState(ControlPhase.IDLE, null, urgency);
          });
    }
  }

  public static ControlPhase persistedPhase(TableRuntimeState state) {
    return LifecycleCheckpoint.decode(state).phase;
  }

  public static ActionDescriptor persistedAction(TableRuntimeState state) {
    return LifecycleCheckpoint.decode(state).action;
  }

  public static boolean persistedCommitOnCancel(TableRuntimeState state) {
    return LifecycleCheckpoint.decode(state).commitOnCancel;
  }

  public static long persistedProcessId(TableRuntimeState state) {
    return Math.max(0L, LifecycleCheckpoint.decode(state).processId);
  }

  public static ProcessStatus persistedOutcome(TableRuntimeState state) {
    return LifecycleCheckpoint.decode(state).commitStatus;
  }

  public static boolean persistedRecoveryReplay(TableRuntimeState state) {
    return LifecycleCheckpoint.decode(state).recoveryReplay;
  }

  public static boolean persistedCancellation(TableRuntimeState state) {
    return LifecycleCheckpoint.decode(state).cancelRequested;
  }

  public static boolean blocksManagedCommit(NestedSqlSession session, long tableId, long pid) {
    LifecycleCheckpoint current = readCheckpoint(session, tableId);
    return current != null
        && current.processId == pid
        && (current.phase == ControlPhase.DRAINING || current.discardsCommit());
  }

  public static boolean hasManagedCheckpoint(NestedSqlSession session, long tableId, long pid) {
    LifecycleCheckpoint current = readCheckpoint(session, tableId);
    return current != null && current.processId == pid && current.optimizingType != null;
  }

  public static boolean hasManagedCancellation(NestedSqlSession session, long tableId, long pid) {
    LifecycleCheckpoint current = readCheckpoint(session, tableId);
    return current != null && current.processId == pid && current.discardsCommit();
  }

  public static ProcessStatus committedStatus(NestedSqlSession session, long tableId, long pid) {
    LifecycleCheckpoint current = readCheckpoint(session, tableId);
    return current != null && current.processId == pid
        ? current.commitStatus
        : ProcessStatus.SUCCESS;
  }

  public static ProcessStatus unpublishedStatus(
      NestedSqlSession session, long tableId, long pid, ProcessStatus fallback) {
    LifecycleCheckpoint current = readCheckpoint(session, tableId);
    if (current == null || current.processId != pid) {
      return fallback;
    }
    if (current.cancelRequested) {
      return ProcessStatus.CLOSED;
    }
    return current.commitStatus == ProcessStatus.SUCCESS ? fallback : current.commitStatus;
  }

  private static LifecycleCheckpoint readCheckpoint(NestedSqlSession session, long tableId) {
    TableRuntimeState state =
        getMapper(session, TableRuntimeMapper.class).getCurrentState(tableId, STATE_KEY);
    return state == null ? null : LifecycleCheckpoint.decode(state);
  }

  private void advance(TableLifecycleController table, LifecycleCheckpoint next) {
    executeOwned(
        table,
        session -> {
          write(table, session, next);
          return null;
        });
  }

  private void advanceToCommitReconciliation(TableLifecycleController table) {
    long tableId = table.envelope.getTableId();
    executeOwned(
        table,
        session -> {
          LifecycleCheckpoint current = commitCheckpointWithCancellation(table, session, tableId);
          write(table, session, current.version, current.at(ControlPhase.RECONCILING_COMMIT));
          return null;
        });
  }

  private void write(
      TableLifecycleController table, NestedSqlSession session, LifecycleCheckpoint next) {
    write(table, session, table.checkpoint.version, next);
  }

  private void write(
      TableLifecycleController table,
      NestedSqlSession session,
      long version,
      LifecycleCheckpoint next) {
    TableActionClass transitionActionClass =
        actionClass(next.action == null ? table.checkpoint : next, null);
    write(table, session, version, next, transitionActionClass);
  }

  private void write(
      TableLifecycleController table,
      NestedSqlSession session,
      long version,
      LifecycleCheckpoint next,
      TableActionClass transitionActionClass) {
    long id = table.envelope.getTableId();
    TableRuntimeMapper mapper = getMapper(session, TableRuntimeMapper.class);
    // The 009 wire protocol distinguishes pending demand from idle by a nonzero marker.
    // Use the coordinator's table-demand sentinel, never allocate a process before the grant.
    String encoded =
        !unifiedMaintenanceEnabled && urgency(next) > 0 && next.processId == 0
            ? next.planning(-1L, next.action, next.pin, next.pendingSiblings)
                .at(ControlPhase.IDLE)
                .encode()
            : next.encode();
    if (version < 0) {
      if (mapper.getCurrentState(id, STATE_KEY) != null) {
        throw new RuntimeStateConflictException(id, STATE_KEY);
      }
      mapper.saveState(id, STATE_KEY, encoded);
    } else if (mapper.setStateValueIfVersion(id, STATE_KEY, version, encoded) != 1) {
      throw new RuntimeStateConflictException(id, STATE_KEY);
    }
    next.version = version + 1;
    next.persistedEvaluating = next.phase == ControlPhase.EVALUATING;
    NestedSqlSession.registerAfterCommit(() -> project(table, next, transitionActionClass));
    if (!OptimizingProjectionPolicy.allowStatusProjection(transitionActionClass)) {
      return;
    }
    projectStatusCode(
        session,
        mapper,
        id,
        table.shardEpoch(),
        next.phase,
        next.optimizingType,
        urgency(next),
        table.envelope);
  }

  long coldPatrolNanos() {
    return coldPatrolNanos;
  }

  private static void settleIdleInMemory(
      TableLifecycleController table, LifecycleCheckpoint settled, long preservedVersion) {
    settled.version = preservedVersion;
    settled.persistedEvaluating = false;
    project(table, settled);
  }

  private static TableActionClass actionClass(
      LifecycleCheckpoint checkpoint, TableProcessMeta process) {
    if (checkpoint != null && checkpoint.action != null) {
      return checkpoint.action.getActionClass();
    }
    if (process != null) {
      return process.resolveActionClassOptional().orElse(null);
    }
    return checkpoint != null && checkpoint.optimizingType != null
        ? TableActionClass.REWRITE_DATA
        : null;
  }

  public static boolean isMaintenance(LifecycleCheckpoint checkpoint) {
    return checkpoint.mode == ExecutionMode.LOCAL_AMS_MAINTENANCE
        || checkpoint.mode == ExecutionMode.EXTERNAL_ASYNC_ENGINE
        || (checkpoint.action != null && !checkpoint.action.getActionClass().isOptimizingLane());
  }

  public static LifecycleCheckpoint restoredCursor(TableRuntimeState saved) {
    LifecycleCheckpoint current = LifecycleCheckpoint.decode(saved);
    if (current.phase == ControlPhase.IDLE && current.processId < 0) {
      LifecycleCheckpoint demand =
          current
              .planning(0L, current.action, current.pin, current.pendingSiblings)
              .at(ControlPhase.IDLE);
      demand.version = current.version;
      return demand;
    }
    return current;
  }

  private static void project(TableLifecycleController table, LifecycleCheckpoint checkpoint) {
    project(table, checkpoint, actionClass(checkpoint, null));
  }

  private static void project(
      TableLifecycleController table,
      LifecycleCheckpoint checkpoint,
      TableActionClass transitionActionClass) {
    table.checkpoint = checkpoint;
    TableControlEnvelope envelope = table.envelope;
    projectActionMasks(envelope, checkpoint.action, checkpoint.pin);
    envelope.reconcileVersions(checkpoint.reconciledBase, checkpoint.reconciledChange);
    if (OptimizingProjectionPolicy.allowStatusProjection(transitionActionClass)) {
      envelope.setActiveExecutionMode(checkpoint.mode);
      envelope.setActiveProcessId(
          checkpoint.processId, hasPersistedProcess(checkpoint.phase) ? checkpoint.processId : 0L);
      envelope.projectOptimizingState(
          checkpoint.phase, checkpoint.optimizingType, urgency(checkpoint));
    } else {
      envelope.projectManagedNonOptimizingProcess(
          envelope.getSpecGeneration(),
          table.shardEpoch(),
          checkpoint.processId,
          checkpoint.phase,
          checkpoint.mode);
    }
    if (table.group != null) {
      table.group.onTableChanged(envelope);
      if (checkpoint.phase == ControlPhase.IDLE
          && !checkpoint.isLegacyRecoveryBarrierActive()
          && checkpoint.action != null
          && !checkpoint.cancelRequested
          && !table.retiring) {
        registerPending(table, checkpoint);
      }
    }
  }

  private static boolean hasPersistedProcess(ControlPhase phase) {
    return phase == ControlPhase.EXECUTING
        || phase == ControlPhase.COMMITTING
        || phase == ControlPhase.RECONCILING_COMMIT
        || phase == ControlPhase.DRAINING;
  }

  private static int urgency(LifecycleCheckpoint checkpoint) {
    return checkpoint.phase == ControlPhase.IDLE
            && checkpoint.action != null
            && checkpoint.action.getActionClass().isOptimizingLane()
        ? 1
        : 0;
  }

  private ReconcileResult coldPatrol() {
    return ReconcileResult.after(TransitionResult.COMPLETED, coldPatrolNanos);
  }

  private ReconcileResult idlePatrol(TableLifecycleController table) {
    long remaining = Math.max(1L, table.evaluateAfterMs - System.currentTimeMillis());
    return ReconcileResult.after(
        TransitionResult.COMPLETED,
        Math.min(coldPatrolNanos, TimeUnit.MILLISECONDS.toNanos(remaining)));
  }

  private ReconcileResult settled(TableLifecycleController table) {
    return table.checkpoint.pendingSiblings ? NEXT : patrol(table);
  }

  private ReconcileResult patrol(TableLifecycleController table) {
    return table.checkpoint.pendingSiblings || table.envelope.hasVersionChanged()
        ? activePatrol()
        : idlePatrol(table);
  }

  private static ReconcileResult activePatrol() {
    return ReconcileResult.after(TransitionResult.COMPLETED, ACTIVE_PATROL_NANOS);
  }

  private static TableOptimizingCommitter.CommitMode commitMode(LifecycleCheckpoint current) {
    return current.recoveryReplay
        ? TableOptimizingCommitter.CommitMode.RECOVERY_REPLAY
        : TableOptimizingCommitter.CommitMode.NORMAL;
  }

  private static void recordCommitStage(
      TableLifecycleController table,
      LifecycleCheckpoint current,
      String stage,
      long startNanos,
      String outcome,
      long committingSince,
      boolean completed,
      long entryMillis) {
    OptimizingRecoveryCoordinator.recordCommitStage(
        LOG,
        table.runtime,
        current.processId,
        current.optimizingType,
        current.recoveryReplay,
        actionClass(current, null),
        stage,
        startNanos,
        outcome,
        committingSince,
        completed,
        entryMillis);
  }

  static final class RetryCommitProbe extends RuntimeException {
    private static final long serialVersionUID = 1L;
    private static final RetryCommitProbe INSTANCE = new RetryCommitProbe();

    private RetryCommitProbe() {
      super(null, null, false, false);
    }
  }
}
