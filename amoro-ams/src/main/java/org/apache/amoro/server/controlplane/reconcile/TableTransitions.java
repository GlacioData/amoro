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

import org.apache.amoro.Action;
import org.apache.amoro.AmoroTable;
import org.apache.amoro.api.BlockableOperation;
import org.apache.amoro.api.OptimizingTaskId;
import org.apache.amoro.controlplane.TerminalState;
import org.apache.amoro.controlplane.TransitionResult;
import org.apache.amoro.controlplane.spi.ActionCommitContext;
import org.apache.amoro.controlplane.spi.ActionDescriptor;
import org.apache.amoro.controlplane.spi.ActionEvalContext;
import org.apache.amoro.controlplane.spi.ActionPlanContext;
import org.apache.amoro.controlplane.spi.ActionUrgency;
import org.apache.amoro.controlplane.spi.CapabilityTag;
import org.apache.amoro.controlplane.spi.CommitPublicationProbe;
import org.apache.amoro.controlplane.spi.CommitReceipt;
import org.apache.amoro.controlplane.spi.ExecutionMode;
import org.apache.amoro.controlplane.spi.ExternalAsyncJobSpec;
import org.apache.amoro.controlplane.spi.TableActionClass;
import org.apache.amoro.controlplane.spi.TableActionEvaluation;
import org.apache.amoro.controlplane.spi.TableActionPlan;
import org.apache.amoro.controlplane.spi.TableVersionStamp;
import org.apache.amoro.controlplane.spi.VersionPin;
import org.apache.amoro.exception.PersistenceException;
import org.apache.amoro.exception.RuntimeStateConflictException;
import org.apache.amoro.optimizing.BaseOptimizingInput;
import org.apache.amoro.optimizing.OptimizingType;
import org.apache.amoro.optimizing.TableOptimizingCommitter;
import org.apache.amoro.optimizing.TaskProperties;
import org.apache.amoro.process.ExecuteEngine;
import org.apache.amoro.process.ProcessEvent;
import org.apache.amoro.process.ProcessStatus;
import org.apache.amoro.process.StagedTaskDescriptor;
import org.apache.amoro.process.TableProcess;
import org.apache.amoro.process.TableProcessStore;
import org.apache.amoro.server.controlplane.commit.FencedCommitCoordinator;
import org.apache.amoro.server.controlplane.commit.FencedCommitCoordinator.CommitOutcome;
import org.apache.amoro.server.controlplane.commit.FencedTableTransaction;
import org.apache.amoro.server.controlplane.dispatch.ReadyProcessRing;
import org.apache.amoro.server.controlplane.envelope.ControlPhase;
import org.apache.amoro.server.controlplane.envelope.TableControlEnvelope;
import org.apache.amoro.server.controlplane.optimizing.ManagedOptimizingProcess;
import org.apache.amoro.server.controlplane.optimizing.ManagedOptimizingProcessView;
import org.apache.amoro.server.controlplane.optimizing.ManagedTask;
import org.apache.amoro.server.controlplane.optimizing.OptimizingControlPlaneRuntime;
import org.apache.amoro.server.controlplane.optimizing.OptimizingStatusProjector;
import org.apache.amoro.server.controlplane.optimizing.OwnerReconciler;
import org.apache.amoro.server.controlplane.optimizing.PlanningAdmissionCoordinator;
import org.apache.amoro.server.controlplane.persistence.ActionLaneEntry;
import org.apache.amoro.server.controlplane.persistence.ActionLaneStore;
import org.apache.amoro.server.controlplane.persistence.CommitReceiptStore;
import org.apache.amoro.server.controlplane.persistence.ProcessChannelResolver;
import org.apache.amoro.server.controlplane.persistence.ProcessChannelResolver.Outcome;
import org.apache.amoro.server.controlplane.persistence.ProcessRecoveryEvidence;
import org.apache.amoro.server.controlplane.persistence.VersionPinStore;
import org.apache.amoro.server.controlplane.reconcile.TableLifecycleController.OwnershipUnknown;
import org.apache.amoro.server.controlplane.scheduler.AsyncExternalActionTracker;
import org.apache.amoro.server.controlplane.scheduler.BoundedAsyncStagePools;
import org.apache.amoro.server.controlplane.scheduler.SingleFlightMailBoxScheduler.ReconcileResult;
import org.apache.amoro.server.optimizing.OptimizingCommitObservation;
import org.apache.amoro.server.optimizing.OptimizingProcess;
import org.apache.amoro.server.optimizing.OptimizingStatus;
import org.apache.amoro.server.optimizing.TaskRuntime;
import org.apache.amoro.server.persistence.NestedSqlSession;
import org.apache.amoro.server.persistence.OptimizingPayloadCodec.PayloadLimitException;
import org.apache.amoro.server.persistence.OptimizingPayloadException;
import org.apache.amoro.server.persistence.OptimizingProcessState;
import org.apache.amoro.server.persistence.PersistentBase;
import org.apache.amoro.server.persistence.TableRuntimeMeta;
import org.apache.amoro.server.persistence.TableRuntimeState;
import org.apache.amoro.server.persistence.TaskFilesPersistence;
import org.apache.amoro.server.persistence.mapper.OptimizingProcessMapper;
import org.apache.amoro.server.persistence.mapper.TableBlockerMapper;
import org.apache.amoro.server.persistence.mapper.TableProcessMapper;
import org.apache.amoro.server.persistence.mapper.TableRuntimeMapper;
import org.apache.amoro.server.process.DefaultTableProcessStore;
import org.apache.amoro.server.process.TableProcessMeta;
import org.apache.amoro.server.table.DefaultTableRuntime;
import org.apache.amoro.server.table.DefaultTableRuntimeStore;
import org.apache.amoro.server.table.FullCompactionCompletion;
import org.apache.amoro.server.table.blocker.TableBlocker;
import org.apache.amoro.table.TableIdentifier;
import org.apache.amoro.table.TableSummary;
import org.apache.amoro.utils.ExceptionUtil;
import org.apache.amoro.utils.SnowflakeIdGenerator;
import org.apache.commons.lang3.exception.ExceptionUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.InvalidClassException;
import java.io.StreamCorruptedException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import java.util.function.Function;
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

  private final VersionPinStore pins;
  private final ActionLaneStore lanes;
  private final CommitReceiptStore receipts;
  private final FencedCommitCoordinator commits;
  private final FencedTableTransaction transaction = new FencedTableTransaction();
  private final ReadyProcessRing ready;
  private final AsyncExternalActionTracker external;
  private final BoundedAsyncStagePools pools;
  private final Function<String, ExecuteEngine> engines;
  private final LongSupplier processIds;
  private final long coldPatrolNanos;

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
    this.engines = Objects.requireNonNull(engines, "engines");
    this.processIds = Objects.requireNonNull(processIds, "processIds");
    ReconcileResult.after(TransitionResult.COMPLETED, coldPatrolNanos);
    this.coldPatrolNanos = coldPatrolNanos;
  }

  Executor stageExecutor(ControlPhase phase) {
    switch (phase) {
      case EVALUATING:
      case PLANNING:
        return pools.evalPlanExecutor();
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
    pins.evictCache(id);
    lanes.evictCache(id);
    receipts.evictCache(id);
    TableRuntimeState saved =
        getAs(TableRuntimeMapper.class, mapper -> mapper.getState(id, STATE_KEY));
    LifecycleCheckpoint checkpoint =
        saved == null ? recoverCheckpoint(table.envelope) : LifecycleCheckpoint.decode(saved);
    CommitReceipt receipt = receipts.loadOrGetReceipt(id);
    if (receipt.isInFlight()
        && receipt.getProcessId() == checkpoint.processId
        && checkpoint.phase != ControlPhase.RECONCILING_COMMIT) {
      LifecycleCheckpoint probing = checkpoint.at(ControlPhase.RECONCILING_COMMIT);
      probing.version = checkpoint.version;
      checkpoint = probing;
    }
    if (table.group != null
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
    project(table, checkpoint);
    if (table.group != null
        && checkpoint.phase == ControlPhase.PLANNING
        && !table.group.hasPlanningGrant(table.envelope, checkpoint.processId)) {
      parkPending(table);
    }
  }

  /**
   * Legacy runtime initialization can delete unknown state keys. Rebuild the cursor from the
   * control rows it preserves, using drain for work whose planning details were lost.
   */
  private LifecycleCheckpoint recoverCheckpoint(TableControlEnvelope envelope) {
    long id = envelope.getTableId();
    LifecycleCheckpoint initial = LifecycleCheckpoint.initial(envelope);
    CommitReceipt receipt = receipts.loadOrGetReceipt(id);
    List<ActionLaneEntry> activeLanes = lanes.loadOrGetActiveLanes(id);
    List<VersionPin> activePins = pins.loadOrGetActivePins(id);
    if (receipt.isBound()) {
      long processId = receipt.getProcessId();
      ActionLaneEntry lane =
          activeLanes.stream()
              .filter(entry -> entry.getProcessId() == processId)
              .findFirst()
              .orElse(null);
      ControlPhase recovery =
          receipt.isInFlight() ? ControlPhase.RECONCILING_COMMIT : ControlPhase.DRAINING;
      return initial.recovered(
          recovery,
          processId,
          descriptor(lane),
          recoverPinnedVersion(activePins, processId),
          ExecutionMode.OPTIMIZER_TASKS);
    }
    if (!activeLanes.isEmpty()) {
      ActionLaneEntry lane = activeLanes.get(0);
      long processId = lane.getProcessId();
      boolean optimizer = OPTIMIZER_ENGINE.equals(lane.getExecutionEngine());
      return initial.recovered(
          optimizer ? ControlPhase.DRAINING : ControlPhase.EXECUTING,
          processId,
          descriptor(lane),
          recoverPinnedVersion(activePins, processId),
          optimizer ? ExecutionMode.OPTIMIZER_TASKS : ExecutionMode.EXTERNAL_ASYNC_ENGINE);
    }
    if (!activePins.isEmpty()) {
      long processId = activePins.get(0).getProcessId();
      return initial.recovered(
          ControlPhase.DRAINING,
          processId,
          null,
          recoverPinnedVersion(activePins, processId),
          null);
    }
    return initial;
  }

  private static ActionDescriptor descriptor(ActionLaneEntry lane) {
    return lane == null
        ? null
        : ActionDescriptor.builder(lane.getActionClass(), lane.getActionName(), lane.getUrgency())
            .scopeKey(lane.getScopeKey())
            .createdAtMillis(lane.getCreatedAt())
            .build();
  }

  private static TableVersionStamp recoverPinnedVersion(List<VersionPin> pins, long processId) {
    Map<String, Long> versions = new HashMap<>();
    for (VersionPin pin : pins) {
      if (pin.getProcessId() == processId) {
        versions.put(pin.getVersionDomain(), pin.getPinnedVersionId());
      }
    }
    return TableVersionStamp.of(versions, TableVersionStamp.UNKNOWN_ORDER, null);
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
              saved == null ? recoverCheckpoint(table.envelope) : LifecycleCheckpoint.decode(saved);
          if (current.processId != pid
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
          if (table.group != null && current.processId > 0) {
            return admitPending(table, current);
          }
          if (table.group != null
              && table.optimizingAllowed.getAsBoolean()
              && table.optimizingBlocked.getAsBoolean()
              && !current.cancelRequested) {
            return coldPatrol();
          }
          if (table.group != null && !table.optimizingAllowed.getAsBoolean()) {
            if (((DefaultTableRuntime) table.runtime).getOptimizingStatus()
                != OptimizingStatus.IDLE) {
              executeOwned(
                  table,
                  session -> {
                    projectManagedIdle(
                        session,
                        table.envelope.getTableId(),
                        0L,
                        table.shardEpoch(),
                        0,
                        table.envelope);
                    NestedSqlSession.registerAfterCommit(
                        () -> ((DefaultTableRuntime) table.runtime).refreshManagedLifecycle());
                    return null;
                  });
            }
            table.recordIdleCheck();
            return coldPatrol();
          }
          boolean due =
              table.maintenanceDue.getAsBoolean()
                  | (table.group != null && System.currentTimeMillis() >= table.evaluateAfterMs);
          if (!current.pendingSiblings && !table.envelope.hasVersionChanged() && !due) {
            table.recordIdleCheck();
            return coldPatrol();
          }
          table.evaluateAfterMs = Long.MAX_VALUE;
          LifecycleCheckpoint evaluating = current.evaluating(table.envelope);
          evaluating.forceEvaluation = table.group != null && due;
          evaluating.evaluationRequestVersion = observedEvalRequest;
          if (table.group != null) {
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

  private ReconcileResult evaluate(TableLifecycleController table) {
    LifecycleCheckpoint current = table.checkpoint;
    try {
      long id = table.envelope.getTableId();
      long now = System.currentTimeMillis();
      AmoroTable<?> target = table.table.get();
      List<VersionPin> activePins = pins.loadOrGetActivePins(id);
      Map<ActionDescriptor, TableActionEvaluation> evaluations = new LinkedHashMap<>();
      long delay = coldPatrolNanos;
      boolean retry = false;
      for (TableActionClass actionClass :
          table.plugin.supportedActionClasses(table.runtime.getFormat())) {
        if (table.group != null && !actionClass.isOptimizingLane()) {
          continue;
        }
        ActionEvalContext context =
            ActionEvalContext.builder(table.runtime, actionClass)
                .table(target)
                .activePins(activePins)
                .observedVersion(stamp(current.observedBase, current.observedChange))
                .lastReconciledVersion(stamp(current.reconciledBase, current.reconciledChange))
                .evaluateTimeMillis(now)
                .forceEvaluate(current.forceEvaluation)
                .build();
        for (TableActionEvaluation evaluation : table.plugin.evaluateAll(context)) {
          if (table.group != null && evaluation.getReusableAnalysis() != null) {
            ((DefaultTableRuntime) table.runtime)
                .updateTableSummaryIfCurrent(evaluation.getReusableAnalysis());
          }
          if (evaluation.isNecessary() && !current.isResolved(evaluation.getDescriptor())) {
            evaluations.putIfAbsent(evaluation.getDescriptor(), evaluation);
          }
          if (evaluation.isRetryable() || evaluation.getNextCheckDelayMillis() > 0) {
            if (table.group != null) {
              table.evaluateAfterMs =
                  Math.min(table.evaluateAfterMs, now + evaluation.getNextCheckDelayMillis());
            }
            retry |= evaluation.isRetryable();
            delay =
                Math.min(
                    delay, TimeUnit.MILLISECONDS.toNanos(evaluation.getNextCheckDelayMillis()));
          }
        }
      }
      ActionArbiter arbiter =
          new ActionArbiter(table.plugin.conflictPolicy(table.runtime.getFormat()));
      if (table.group != null && (!retry || !evaluations.isEmpty())) {
        ((DefaultTableRuntime) table.runtime)
            .setLatestEvaluatedNeedOptimizing(!evaluations.isEmpty());
      }
      boolean evaluateAgain = retry;
      boolean optimizingAllowed = table.group == null || table.optimizingAllowed.getAsBoolean();
      boolean alreadyReconciledIdle =
          table.group != null
              && !current.persistedEvaluating
              && optimizingAllowed
              && !evaluateAgain
              && evaluations.isEmpty()
              && current.observedBase == current.reconciledBase
              && current.observedChange == current.reconciledChange
              && !current.pendingSiblings
              && isPendingSummaryCleared((DefaultTableRuntime) table.runtime)
              && ((DefaultTableRuntime) table.runtime).getOptimizingStatus()
                  == OptimizingStatus.IDLE;
      if (alreadyReconciledIdle) {
        settleIdleInMemory(table, current.idle(true), current.version);
        table.recordIdleCheck();
        return table.envelope.hasVersionChanged()
            ? NEXT
            : ReconcileResult.after(TransitionResult.COMPLETED, delay);
      }
      ReconcileResult result =
          executeOwned(
              table,
              target.id(),
              session -> {
                if (table.group != null && !table.optimizingAllowed.getAsBoolean()) {
                  write(table, session, current.idle(false));
                  NestedSqlSession.registerAfterCommit(
                      () -> ((DefaultTableRuntime) table.runtime).refreshManagedLifecycle());
                  return null;
                }
                List<TableBlocker> blockers =
                    blockers(session, target.id(), System.currentTimeMillis());
                pins.evictCache(id);
                lanes.evictCache(id);
                Optional<ActionDescriptor> chosen =
                    arbiter.selectNextRunnable(
                        evaluations.keySet(),
                        lanes.loadOrGetActiveLanes(id),
                        blockers,
                        pins.loadOrGetActivePins(id),
                        System.currentTimeMillis());
                if (!chosen.isPresent()) {
                  if (!evaluateAgain && evaluations.isEmpty()) {
                    write(table, session, current.idle(true));
                  }
                  return null;
                }
                ActionDescriptor descriptor = chosen.get();
                TableActionEvaluation evaluation = evaluations.get(descriptor);
                long processId = processIds.getAsLong();
                TableVersionStamp pin =
                    table.group == null ? evaluation.getPinVersion() : TableVersionStamp.empty();
                if (!pin.isEmpty()) {
                  if (pin.getDomainVersions().isEmpty()) {
                    return null;
                  }
                  addPins(table, processId, descriptor, pin, now);
                }
                LifecycleCheckpoint pending =
                    current.planning(
                        processId, descriptor, pin, evaluateAgain || evaluations.size() > 1);
                if (table.group != null) {
                  table.envelope.updatePlanningSummary(
                      Math.max(0, evaluation.getPendingFileCount()),
                      evaluation.getPendingFileSize(),
                      ((DefaultTableRuntime) table.runtime).getLastPlanTime());
                }
                write(
                    table, session, table.group == null ? pending : pending.at(ControlPhase.IDLE));
                if (table.group == null) {
                  NestedSqlSession.registerAfterCommit(
                      () -> table.checkpoint.analysis = evaluation.getReusableAnalysis());
                }
                return table.group == null ? NEXT : coldPatrol();
              });
      if (result != null) {
        return result;
      }
      if (table.group != null
          && !current.persistedEvaluating
          && table.checkpoint.phase == ControlPhase.EVALUATING) {
        settleIdleInMemory(table, current.idle(false), current.version);
        if (!evaluations.isEmpty() && delay >= coldPatrolNanos) {
          delay = ACTIVE_PATROL_NANOS;
        }
        if (delay > 0L && delay < coldPatrolNanos) {
          long delayMillis = Math.max(1L, TimeUnit.NANOSECONDS.toMillis(delay));
          table.evaluateAfterMs =
              Math.min(table.evaluateAfterMs, System.currentTimeMillis() + delayMillis);
        }
      }
      if (current.pendingSiblings && !evaluations.isEmpty()) {
        delay = Math.min(delay, ACTIVE_PATROL_NANOS);
      }
      return table.envelope.hasVersionChanged()
          ? NEXT
          : ReconcileResult.after(TransitionResult.COMPLETED, delay);
    } finally {
      table.settleEvaluationRequest(current.evaluationRequestVersion);
    }
  }

  private ReconcileResult admitPending(
      TableLifecycleController table, LifecycleCheckpoint current) {
    if (!table.optimizingAllowed.getAsBoolean()) {
      table.withdrawPendingPlanning();
      return discardPlan(table, false);
    }
    if (table.group.hasPlanningGrant(table.envelope, current.processId)) {
      if (table.group.onlineCores() > 0
          && !isPlanningBlocked(table)
          && PlanningAdmissionCoordinator.minPlanDelayMillis(
                  (DefaultTableRuntime) table.runtime, System.currentTimeMillis())
              <= 0L) {
        advance(table, current.at(ControlPhase.PLANNING));
        return NEXT;
      }
      table.group.withdrawPending(table.envelope);
    }
    registerPending(table, current);
    return coldPatrol();
  }

  private static boolean isPlanningBlocked(TableLifecycleController table) {
    return table.envelope.isDispatchBlocked() || table.optimizingBlocked.getAsBoolean();
  }

  private static void registerPending(TableLifecycleController table, LifecycleCheckpoint current) {
    table.group.registerPending(
        table.envelope,
        current.processId,
        (DefaultTableRuntime) table.runtime,
        current.action.getRequiredCapability(),
        () ->
            !table.retiring
                && !table.cancelRequested(current.processId)
                && table.optimizingAllowed.getAsBoolean()
                && !isPlanningBlocked(table),
        table::wakeUp);
  }

  private ReconcileResult parkPending(TableLifecycleController table) {
    LifecycleCheckpoint current = table.checkpoint;
    table.group.withdrawPending(table.envelope);
    executeOwned(
        table,
        session -> {
          releasePin(table, current);
          write(table, session, current.unpinnedPending());
          return null;
        });
    return coldPatrol();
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
    if (!table.optimizingAllowed.getAsBoolean()) {
      table.withdrawPendingPlanning();
      return discardPlan(table, false);
    }
    if (!table.group.hasPlanningGrant(table.envelope, table.checkpoint.processId)
        || table.group.onlineCores() == 0
        || isPlanningBlocked(table)) {
      return parkPending(table);
    }
    if (table.runtime instanceof DefaultTableRuntime) {
      OptimizingControlPlaneRuntime.syncDispatchPriority(
          (DefaultTableRuntime) table.runtime, table.envelope, table.group);
    }
    boolean published =
        table.group.planGranted(
            table.envelope,
            table.checkpoint.processId,
            () ->
                !table.retiring
                    && !table.cancelRequested(table.checkpoint.processId)
                    && table.optimizingAllowed.getAsBoolean(),
            table::checkPlanningOwnership,
            () -> {
              DefaultTableRuntime runtime = (DefaultTableRuntime) table.runtime;
              runtime.setLastPlanTime(System.currentTimeMillis());
              return preparePlan(table);
            });
    if (!published
        && table.checkpoint.phase == ControlPhase.PLANNING
        && (table.cancelRequested(table.checkpoint.processId)
            || !table.optimizingAllowed.getAsBoolean())) {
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
        ActionPlanContext.builder(table.runtime, current.action)
            .table(target)
            .processId(current.processId)
            .expectedPinnedVersion(current.pin)
            .activePins(pins.loadOrGetActivePins(id))
            .reusableAnalysis(current.analysis);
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
    try {
      plan = table.plugin.plan(context.build());
    } finally {
      current.analysis = null;
      if (table.group != null) {
        table.group.releaseAnalysis(table.envelope);
      }
    }
    table.requireOwnership();
    if (plan.isReady()
        && (!current.action.equals(plan.getDescriptor())
            || ((table.group == null || !current.pin.isEmpty())
                && !current.pin.agreesWith(plan.getPinnedVersion()))
            || plan.getPlannedProcessId() <= 0)) {
      discardPlan(table, true);
      return null;
    }
    if (!plan.isReady()) {
      discardPlan(table, plan.isReplanRequired());
      return null;
    }
    if (table.cancelRequested(current.processId)
        || (table.group != null && !table.optimizingAllowed.getAsBoolean())) {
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
    OptimizingType type =
        plan.getOptimizingType() == null && table.group != null
            ? OptimizingType.MAJOR
            : plan.getOptimizingType();
    LifecycleCheckpoint executing =
        current.executing(
            processId, effectivePin, plan.getMode(), plan.isRequiresCentralCommit(), type);
    boolean replanOnRecovery =
        table.group != null && table.plugin.supportsReplanOnRecovery(() -> target, type);
    ExternalAsyncJobSpec externalSpec = plan.getExternalJobSpec();
    String engine = externalSpec == null ? OPTIMIZER_ENGINE : externalSpec.getExecutionEngine();
    Map<String, String> parameters =
        externalSpec == null ? Collections.emptyMap() : externalSpec.getParameters();
    List<TaskRuntime<? extends StagedTaskDescriptor<? extends BaseOptimizingInput, ?, ?>>> tasks =
        externalSpec == null ? taskRuntimes(id, executing, plan) : Collections.emptyList();
    String token =
        externalSpec == null
            ? table
                .plugin
                .extractCommitToken(plan)
                .orElseGet(() -> CommitReceipt.defaultCommitToken(processId))
            : null;
    List<ManagedTask> managed = new ArrayList<>();
    long retained = 0;
    if (table.group != null) {
      for (TaskRuntime<?> task : tasks) {
        ManagedTask prepared = ManagedTask.planned(task);
        retained = Math.addExact(retained, prepared.inputBytes());
        managed.add(prepared);
      }
    }
    byte[] encodedInputs =
        externalSpec == null ? TaskFilesPersistence.encodeTaskInputs(tasks) : null;
    return new PlanningAdmissionCoordinator.PlannedWork(
        retained,
        target.id(),
        (session, fence) -> {
          table.requireShardOwnership();
          if (table.envelope.getConfigVersion() != planningConfigVersion
              || (planningConfig != null
                  && !planningConfig.equals(
                      getMapper(session, TableRuntimeMapper.class)
                          .selectRuntime(id)
                          .getTableConfig()))) {
            releasePin(table, current);
            write(table, session, current.evaluating(table.envelope));
            return false;
          }
          // Check again after planning. A blocker may have arrived while the format was reading
          // files.
          pins.evictCache(id);
          lanes.evictCache(id);
          List<VersionPin> otherPins =
              pins.loadOrGetActivePins(id).stream()
                  .filter(pin -> pin.getProcessId() != current.processId)
                  .collect(Collectors.toList());
          long now = System.currentTimeMillis();
          ActionArbiter arbiter =
              new ActionArbiter(table.plugin.conflictPolicy(table.runtime.getFormat()));
          if (table.group != null
              && table.optimizingAllowed.getAsBoolean()
              && (table.envelope.isDispatchBlocked()
                  || TableBlocker.conflict(
                      BlockableOperation.OPTIMIZE, blockers(session, target.id(), now)))) {
            releasePin(table, current);
            write(table, session, current.unpinnedPending());
            return false;
          }
          if (table.retiring
              || table.cancelRequested(current.processId)
              || (table.group != null && !table.optimizingAllowed.getAsBoolean())
              || arbiter.rejectionReason(
                      current.action,
                      lanes.loadOrGetActiveLanes(id),
                      blockers(session, target.id(), now),
                      otherPins,
                      now)
                  != ActionArbiter.RejectionReason.NONE) {
            releasePin(table, current);
            write(table, session, current.afterAction(table.cancelRequested(current.processId)));
            NestedSqlSession.registerAfterCommit(() -> table.clearCancel(current.processId));
            return false;
          }
          if (!current.pin.getDomainVersions().isEmpty()) {
            pins.transferPins(id, current.processId, processId, table.shardEpoch());
          } else if (table.group != null && !effectivePin.isEmpty()) {
            addPins(table, processId, current.action, effectivePin, now);
          }
          getMapper(session, TableProcessMapper.class)
              .insertProcessWithActionClass(
                  id,
                  processId,
                  "",
                  externalSpec == null ? ProcessStatus.RUNNING : ProcessStatus.PENDING,
                  type == null ? current.action.getActionName() : type.name(),
                  "executing",
                  engine,
                  0,
                  now,
                  parameters,
                  Collections.emptyMap(),
                  current.action.getActionClass().name());
          lanes.registerLane(
              id,
              new ActionLaneEntry(
                  processId,
                  current.action.getActionClass(),
                  current.action.getActionName(),
                  current.action.getUrgency(),
                  engine,
                  current.action.getScopeKey(),
                  current.action.getCreatedAtMillis()),
              table.shardEpoch());
          if (externalSpec == null) {
            OptimizingProcessMapper mapper = getMapper(session, OptimizingProcessMapper.class);
            mapper.insertInternalProcessState(
                id,
                processId,
                baseVersion(effectivePin),
                changeVersion(effectivePin),
                plan.getFromSequence(),
                plan.getToSequence());
            mapper.insertTaskRuntimes(tasks);
            TaskFilesPersistence.persistEncodedTaskInputs(processId, encodedInputs);
            receipts.bindEmpty(
                id,
                CommitReceipt.empty(processId, table.shardEpoch(), token, now),
                table.shardEpoch());
          }
          write(table, session, executing);
          NestedSqlSession.registerAfterCommit(
              () -> {
                table.requireOwnership();
                if (externalSpec == null) {
                  if (table.group == null) {
                    registerReady(table, tasks);
                  } else {
                    DefaultTableRuntime runtime = (DefaultTableRuntime) table.runtime;
                    ManagedOptimizingProcess process =
                        table.group.createProcess(
                            table.envelope,
                            processId,
                            current.action.getActionClass(),
                            type,
                            current.action.getRequiredCapability(),
                            runtime.isAllowPartialCommit(),
                            replanOnRecovery,
                            managed,
                            table.commitReadiness);
                    ManagedOptimizingProcessView view =
                        new ManagedOptimizingProcessView(
                            process,
                            baseVersion(effectivePin),
                            changeVersion(effectivePin),
                            now,
                            table::wakeUp);
                    runtime.publishManagedProcess(view);
                    try {
                      table.requireOwnership();
                    } catch (RuntimeException lost) {
                      runtime.detachOptimizingProcess(view);
                      process.detach();
                      throw lost;
                    }
                    boolean canceled =
                        table.cancelRequested(processId) || !table.optimizingAllowed.getAsBoolean();
                    if (!table.group.admit(process, runtime, table::wakeUp, canceled)) {
                      runtime.detachOptimizingProcess(view);
                      process.detach();
                    } else if (canceled) {
                      process.requestCancel(false);
                      table.wakeUp();
                    }
                  }
                } else {
                  startExternal(
                      table, externalSpec.getPreparedProcess(), externalSpec.getMaxRetries());
                }
              });
          return true;
        });
  }

  private ReconcileResult discardPlan(TableLifecycleController table, boolean retry) {
    LifecycleCheckpoint current = table.checkpoint;
    if (table.group != null) {
      current.analysis = null;
      table.group.releaseAnalysis(table.envelope);
    }
    executeOwned(
        table,
        session -> {
          releasePin(table, current);
          LifecycleCheckpoint next =
              retry
                  ? current.evaluating(table.envelope)
                  : (table.group != null && !table.optimizingAllowed.getAsBoolean()
                      ? current.idle(false)
                      : current.afterAction(true));
          write(table, session, next);
          NestedSqlSession.registerAfterCommit(
              () -> {
                table.clearCancel(current.processId);
                if (!retry && table.group != null) {
                  ((DefaultTableRuntime) table.runtime).refreshManagedLifecycle();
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
    if (current.mode == ExecutionMode.EXTERNAL_ASYNC_ENGINE) {
      TableProcessMeta process = loadProcess(current.processId);
      if (isTerminal(process.getStatus())) {
        return finish(table, process.getStatus(), process.getFailMessage());
      }
      if (!external.isTracked(id, current.processId)) {
        recoverExternal(table, process);
      }
      return activePatrol();
    }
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

  private AmoroTable<?> loadProbeTable(
      TableLifecycleController table, CommitReceipt receipt, BooleanSupplier cancelRequested) {
    try {
      return table.table.get();
    } catch (VirtualMachineError | ThreadDeath fatal) {
      throw fatal;
    } catch (RuntimeException | Error failure) {
      if (!receipt.isInFlight()
          || (!cancelRequested.getAsBoolean()
              && (receipt.getUpdatedAt() <= 0L
                  || System.currentTimeMillis() - receipt.getUpdatedAt()
                      < commits.inFlightReconcileTimeoutMillis()))
          || ExceptionUtils.getThrowableList(failure).stream()
              .anyMatch(cause -> isFencingFailure(cause) || isPersistenceFailure(cause))) {
        throw failure;
      }
      return null;
    }
  }

  private static boolean isDeterministicCommitPreparationFailure(RuntimeException failure) {
    List<Throwable> causes = ExceptionUtils.getThrowableList(failure);
    if (causes.stream().anyMatch(TableTransitions::isFencingFailure)) {
      return false;
    }
    // The codec decodes an in-memory byte array. MyBatis wraps decode failures from rewrite_output.
    if (causes.stream()
        .anyMatch(
            cause ->
                cause instanceof OptimizingPayloadException
                    || cause instanceof PayloadLimitException
                    || cause instanceof ClassCastException
                    || cause instanceof InvalidClassException
                    || cause instanceof StreamCorruptedException)) {
      return true;
    }
    return (failure instanceof IllegalArgumentException || failure instanceof IllegalStateException)
        && causes.stream()
            .noneMatch(
                cause ->
                    isPersistenceFailure(cause)
                        || cause instanceof IOException
                        || cause instanceof UncheckedIOException);
  }

  private static boolean isFencingFailure(Throwable failure) {
    return failure instanceof TerminalState
        || failure instanceof OwnershipUnknown
        || failure instanceof RuntimeStateConflictException;
  }

  private static boolean isPersistenceFailure(Throwable failure) {
    return failure instanceof PersistenceException
        || failure instanceof org.apache.ibatis.exceptions.PersistenceException;
  }

  private ReconcileResult failCommitPreparation(TableLifecycleController table, Throwable failure) {
    if (failure instanceof VirtualMachineError || failure instanceof ThreadDeath) {
      throw (Error) failure;
    }
    if (failure instanceof RuntimeException
        && !isDeterministicCommitPreparationFailure((RuntimeException) failure)) {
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

  private static ActionCommitContext commitContext(
      AmoroTable<?> target,
      LifecycleCheckpoint current,
      long epoch,
      String token,
      OptimizingProcessState state,
      List<StagedTaskDescriptor<?, ?, ?>> tasks) {
    return ActionCommitContext.builder(target, current.action)
        .processId(current.processId)
        .shardEpoch(epoch)
        .commitToken(token)
        .targetVersionId(state.getTargetSnapshotId())
        .targetChangeVersionId(state.getTargetChangeSnapshotId())
        .successTasks(tasks)
        .fromSequence(state.getFromSequence())
        .toSequence(state.getToSequence())
        .build();
  }

  private List<StagedTaskDescriptor<?, ?, ?>> successfulCommitTasks(long tableId, long processId) {
    return loadTasks(tableId, processId).stream()
        .filter(task -> task.getStatus() == TaskRuntime.Status.SUCCESS)
        .map(TaskRuntime::getTaskDescriptor)
        .collect(Collectors.toList());
  }

  private Optional<TableOptimizingCommitter> loadRecoveryCommitter(
      TableLifecycleController table,
      LifecycleCheckpoint current,
      TableProcessMeta process,
      AmoroTable<?> target,
      CommitReceipt receipt) {
    if (!table.plugin.supportsRecoveryCommitReplay()
        || current.action == null
        || !current.requiresCommit
        || process == null) {
      return Optional.empty();
    }
    OptimizingType type =
        current.optimizingType != null
            ? current.optimizingType
            : OptimizingType.valueOf(process.getProcessType());
    if (table.plugin.supportsReplanOnRecovery(() -> target, type)) {
      return Optional.empty();
    }
    OptimizingProcessState state =
        getAs(OptimizingProcessMapper.class, mapper -> mapper.getProcessState(current.processId));
    if (state == null) {
      return Optional.empty();
    }
    List<StagedTaskDescriptor<?, ?, ?>> tasks =
        successfulCommitTasks(table.envelope.getTableId(), current.processId);
    if (tasks.isEmpty()
        || tasks.stream().anyMatch(task -> task.getInput() == null || task.getOutput() == null)) {
      return Optional.empty();
    }
    String token = receipt.getCommitToken();
    if (!table.plugin.recoveryCommitToken(tasks).map(token::equals).orElse(true)) {
      return Optional.empty();
    }
    return table.plugin.createCommitter(
        commitContext(target, current, table.shardEpoch(), token, state, tasks));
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
    long committingSince = committingStartTime(table);
    long entryMillis = System.currentTimeMillis();
    long invocationStart = System.nanoTime();
    OptimizingType type = current.optimizingType;
    TableOptimizingCommitter.CommitMode mode =
        current.recoveryReplay
            ? TableOptimizingCommitter.CommitMode.RECOVERY_REPLAY
            : TableOptimizingCommitter.CommitMode.NORMAL;
    recordCommitStage(
        table,
        current.processId,
        type,
        mode,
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
                                table,
                                intent,
                                () -> databaseCanceled || cancelRequested.getAsBoolean()),
                        probe,
                        cancelRequested,
                        (target, intent) ->
                            loadRecoveryCommitter(table, current, process, target, intent),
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
          tasks = successfulCommitTasks(id, current.processId);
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
                current.processId,
                type,
                mode,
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
                        () -> committer.get().commit(mode),
                        probe,
                        finishPublication));
      }
      outcomeCommitted = true;
    } finally {
      if (terminalWriteStart.get() > 0L) {
        ProcessStatus finishedStatus = outcomeCommitted ? completed.get() : null;
        recordCommitStage(
            table,
            current.processId,
            type,
            mode,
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
    if (current.mode == ExecutionMode.EXTERNAL_ASYNC_ENGINE
        && process != null
        && !isTerminal(process.getStatus())) {
      if (!external.isTracked(id, current.processId)) {
        recoverExternal(table, process);
      }
      external.cancelProcess(id, current.processId, "Lifecycle action canceled");
      return activePatrol();
    }
    if (current.mode == ExecutionMode.OPTIMIZER_TASKS
        && process != null
        && !isTerminal(process.getStatus())) {
      long committingSince = committingStartTime(table);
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
              current.processId,
              current.optimizingType,
              current.recoveryReplay
                  ? TableOptimizingCommitter.CommitMode.RECOVERY_REPLAY
                  : TableOptimizingCommitter.CommitMode.NORMAL,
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
    long committingSince = committingStartTime(table);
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
          current.processId,
          current.optimizingType,
          current.recoveryReplay
              ? TableOptimizingCommitter.CommitMode.RECOVERY_REPLAY
              : TableOptimizingCommitter.CommitMode.NORMAL,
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
    ProcessStatus terminalStatus = status;
    if (process != null) {
      boolean terminal = isTerminal(process.getStatus());
      terminalStatus = terminal ? process.getStatus() : status;
      Map<String, String> summary = process.getSummary();
      if (table.group != null) {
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
    if (table.group != null && process != null && current.mode == ExecutionMode.OPTIMIZER_TASKS) {
      DefaultTableRuntime runtime = (DefaultTableRuntime) table.runtime;
      OptimizingProcessState optimized =
          getMapper(session, OptimizingProcessMapper.class).getProcessState(current.processId);
      if (optimized != null && current.optimizingType != null) {
        runtime.persistManagedCompletion(
            session,
            current.processId,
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
    write(
        table,
        session,
        current.version,
        current.afterAction(
            terminalStatus == ProcessStatus.SUCCESS
                || (process != null && FullCompactionCompletion.isSkipped(process))
                || current.cancelRequested
                || table.cancelRequested(current.processId)));
    NestedSqlSession.registerAfterCommit(
        () -> {
          if (table.group == null) {
            ready.removeProcess(current.processId, table.shardEpoch());
          } else {
            table.group.finished(table.envelope, current.processId);
            DefaultTableRuntime runtime = (DefaultTableRuntime) table.runtime;
            runtime.publishManagedProcess(null);
            OptimizingControlPlaneRuntime.syncDispatchPriority(
                runtime, table.envelope, table.group);
            runtime.refreshManagedLifecycle();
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
    // An unknown version timestamp gets the earliest retention floor.
    long orderMillis = Math.max(0L, pin.getRetentionOrderMillis());
    pin.getDomainVersions()
        .forEach(
            (domain, version) ->
                pins.addPin(
                    table.envelope.getTableId(),
                    VersionPin.of(
                        processId, action.getActionClass(), domain, version, orderMillis, now),
                    table.shardEpoch()));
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
    Map<CapabilityTag, List<TaskRuntime<?>>> byCapability =
        tasks.stream()
            .filter(task -> task.getStatus() == TaskRuntime.Status.PLANNED)
            .collect(
                Collectors.groupingBy(
                    task -> {
                      Map<String, String> properties = task.getProperties();
                      String property =
                          properties == null ? null : properties.get(TaskProperties.CAPABILITY_TAG);
                      return property == null
                          ? current.action.getRequiredCapability()
                          : CapabilityTag.of(property);
                    }));
    byCapability
        .values()
        .forEach(
            batch -> batch.forEach(task -> task.getCompletedFuture().whenCompleted(table::wakeUp)));
    ready.registerProcess(
        table.envelope.getTableId(),
        current.processId,
        table.shardEpoch(),
        table.envelope.getGroupName(),
        current.action.getUrgency(),
        1.0,
        byCapability);
  }

  private void restoreReady(TableLifecycleController table) {
    registerReady(table, loadTasks(table.envelope.getTableId(), table.checkpoint.processId));
  }

  private List<TaskRuntime<? extends StagedTaskDescriptor<? extends BaseOptimizingInput, ?, ?>>>
      loadTasks(long tableId, long processId) {
    List<TaskRuntime<? extends StagedTaskDescriptor<? extends BaseOptimizingInput, ?, ?>>> tasks =
        getAs(
            OptimizingProcessMapper.class, mapper -> mapper.selectTaskRuntimes(tableId, processId));
    Map<Integer, BaseOptimizingInput> inputs = TaskFilesPersistence.loadTaskInputs(processId);
    tasks.forEach(
        task -> restoreInput(task.getTaskDescriptor(), inputs.get(task.getTaskId().getTaskId())));
    return tasks;
  }

  @SuppressWarnings("unchecked")
  private static <I extends BaseOptimizingInput> void restoreInput(
      StagedTaskDescriptor<I, ?, ?> task, BaseOptimizingInput input) {
    task.setInput((I) input);
  }

  @SuppressWarnings("unchecked")
  private static List<
          TaskRuntime<? extends StagedTaskDescriptor<? extends BaseOptimizingInput, ?, ?>>>
      taskRuntimes(long tableId, LifecycleCheckpoint current, TableActionPlan plan) {
    List<TaskRuntime<? extends StagedTaskDescriptor<? extends BaseOptimizingInput, ?, ?>>> tasks =
        new ArrayList<>();
    int nextTaskId = 1;
    for (StagedTaskDescriptor<?, ?, ?> descriptor : plan.getTasks()) {
      if (descriptor.getTableId() != tableId) {
        throw new IllegalArgumentException("Optimizer task belongs to a different table");
      }
      if (!(descriptor.getInput() instanceof BaseOptimizingInput)) {
        throw new IllegalArgumentException("Optimizer task requires BaseOptimizingInput");
      }
      tasks.add(
          new TaskRuntime<>(
              new OptimizingTaskId(current.processId, nextTaskId++),
              (StagedTaskDescriptor<? extends BaseOptimizingInput, ?, ?>) descriptor));
    }
    return tasks;
  }

  private void recoverExternal(TableLifecycleController table, TableProcessMeta meta) {
    ProcessChannelResolver.Resolution resolution =
        ProcessChannelResolver.resolve(
            meta, table.runtime.getFormat(), ProcessRecoveryEvidence.none());
    if (resolution.getOutcome() != Outcome.TRACK_EXTERNAL
        && resolution.getOutcome() != Outcome.TRACK_CANCELING) {
      LOG.warn(
          "Holding external action lane for table {} process {} (engine {}, status {}, recovery {})",
          meta.getTableId(),
          meta.getProcessId(),
          meta.getExecutionEngine(),
          meta.getStatus(),
          resolution.getOutcome());
      return;
    }
    TableProcessStore store =
        newExternalStore(table, meta, Action.register(meta.getProcessType()), 0);
    TableProcess process =
        table
            .plugin
            .recoverExternalAction(table.runtime, store)
            .orElseThrow(
                () ->
                    new IllegalStateException(
                        "External action cannot be recovered: " + meta.getProcessId()));
    trackExternal(table, process, store, meta.getExecutionEngine(), true);
  }

  private void startExternal(TableLifecycleController table, TableProcess process, int retries) {
    if (process == null) {
      return; // The format can reconstruct the process from its durable parameters on the next
      // step.
    }
    TableProcessMeta meta = loadProcess(table.checkpoint.processId);
    trackExternal(
        table,
        process,
        newExternalStore(table, meta, process.getAction(), retries),
        meta.getExecutionEngine(),
        false);
  }

  private void trackExternal(
      TableLifecycleController table,
      TableProcess process,
      TableProcessStore store,
      String engineName,
      boolean adopt) {
    ExecuteEngine engine =
        Objects.requireNonNull(engines.apply(engineName), "Unknown external engine " + engineName);
    long id = table.envelope.getTableId();
    long pid = store.getProcessId();
    if (adopt) {
      external.adoptRecovered(
          id, pid, process, store, engine, (tableId, processId, status) -> table.wakeUp());
    } else {
      external.trackAndSubmit(
          id, pid, process, store, engine, (tableId, processId, status) -> table.wakeUp());
    }
  }

  private TableProcessStore newExternalStore(
      TableLifecycleController table, TableProcessMeta meta, Action action, int retries) {
    return new DefaultTableProcessStore(meta.getProcessId(), table.runtime, meta, action, retries) {
      @Override
      public boolean tryTransitState(
          ProcessStatus status,
          ProcessEvent event,
          String identifier,
          String reason,
          Map<String, String> parameters,
          Map<String, String> summary) {
        if (meta.getTableId() != table.envelope.getTableId()) {
          throw new RuntimeStateConflictException(table.envelope.getTableId(), "table_process");
        }
        return executeOwned(
            table,
            session ->
                super.tryTransitState(status, event, identifier, reason, parameters, summary));
      }
    };
  }

  private TableProcessMeta loadProcess(long processId) {
    return processId == 0
        ? null
        : getAs(TableProcessMapper.class, mapper -> mapper.getProcessMeta(processId));
  }

  private static boolean isTerminal(ProcessStatus status) {
    return status == ProcessStatus.SUCCESS
        || status == ProcessStatus.FAILED
        || status == ProcessStatus.CLOSED
        || status == ProcessStatus.CANCELED
        || status == ProcessStatus.KILLED;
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
    LifecycleCheckpoint next =
        current.processId == pid
            ? current.at(phase)
            : current.recovered(
                phase,
                pid,
                ActionDescriptor.builder(
                        process.getActionClass(),
                        process.getOptimizingType().name(),
                        ActionUrgency.REWRITE)
                    .requiredCapability(process.getCapabilityTag())
                    .build(),
                TableVersionStamp.empty(),
                ExecutionMode.OPTIMIZER_TASKS);
    next.cancelRequested = cancelRequested;
    next.commitOnCancel = commitPartial;
    next.recoveryReplay |= recoveryReplay;
    next.optimizingType = process.getOptimizingType();
    if (outcome != null) {
      next.commitStatus = outcome;
    }
    updateCheckpoint(mapper, id, saved, next);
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
    next.optimizingType = type;
    next.commitStatus = outcome;
    updateCheckpoint(mapper, tableId, saved, next);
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
    if (saved != null) {
      LifecycleCheckpoint current = LifecycleCheckpoint.decode(saved);
      if (current.phase.isBusy() && current.processId != pid) {
        throw new RuntimeStateConflictException(tableId, STATE_KEY);
      }
      updateCheckpoint(mapper, tableId, saved, current.idle(false));
    }
    projectStatusCode(session, mapper, tableId, epoch, ControlPhase.IDLE, null, urgency, envelope);
    if (envelope != null) {
      NestedSqlSession.registerAfterCommit(
          () -> {
            envelope.setActiveProcessId(0);
            envelope.projectOptimizingState(ControlPhase.IDLE, null, urgency);
          });
    }
  }

  private static void projectStatusCode(
      NestedSqlSession session,
      TableRuntimeMapper mapper,
      long tableId,
      long epoch,
      ControlPhase phase,
      OptimizingType type,
      int urgency,
      TableControlEnvelope envelope) {
    TableRuntimeMeta runtime = mapper.selectRuntime(tableId);
    int projected = OptimizingStatusProjector.project(phase, type, urgency).getCode();
    boolean changed = !Objects.equals(runtime.getStatusCode(), projected);
    if (changed) {
      runtime.setStatusCode(projected);
    }
    if (projected == OptimizingStatus.PENDING.getCode()
        && envelope != null
        && runtime.getTableSummary() != null
        && (runtime.getTableSummary().getPendingFileCount() != envelope.getPendingFileCount()
            || runtime.getTableSummary().getPendingFileSize() != envelope.getPendingBytes())) {
      runtime.getTableSummary().setPendingFileCount(envelope.getPendingFileCount());
      runtime.getTableSummary().setPendingFileSize(envelope.getPendingBytes());
      changed = true;
    }
    if (phase == ControlPhase.IDLE
        && urgency == 0
        && runtime.getTableSummary() != null
        && (runtime.getTableSummary().getPendingFileCount() != 0
            || runtime.getTableSummary().getPendingFileSize() != 0L)) {
      runtime.getTableSummary().setPendingFileCount(0);
      runtime.getTableSummary().setPendingFileSize(0L);
      changed = true;
    }
    if (changed) {
      if (mapper.updateRuntimeIfVersion(runtime, epoch, runtime.getStateVersion()) != 1) {
        throw new RuntimeStateConflictException(tableId, "table_runtime");
      }
      if (envelope != null) {
        runtime.setStateVersion(runtime.getStateVersion() + 1);
        NestedSqlSession.registerAfterCommit(
            () -> envelope.setStateVersion(runtime.getStateVersion()));
        session.afterCommitProjection(() -> envelope.publishRuntimeMeta(runtime));
      }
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
    return LifecycleCheckpoint.decode(state).processId;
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

  private static void updateCheckpoint(
      TableRuntimeMapper mapper, long id, TableRuntimeState saved, LifecycleCheckpoint next) {
    if (saved == null) {
      mapper.saveState(id, STATE_KEY, next.encode());
    } else if (mapper.setStateValueIfVersion(id, STATE_KEY, saved.getStateVersion(), next.encode())
        != 1) {
      throw new RuntimeStateConflictException(id, STATE_KEY);
    }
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
    long id = table.envelope.getTableId();
    TableRuntimeMapper mapper = getMapper(session, TableRuntimeMapper.class);
    String encoded = next.encode();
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
    NestedSqlSession.registerAfterCommit(() -> project(table, next));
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

  private static boolean isPendingSummaryCleared(DefaultTableRuntime runtime) {
    try {
      TableSummary summary = runtime.getCurrentTableSummary();
      return summary == null
          || (summary.getPendingFileCount() == 0 && summary.getPendingFileSize() == 0L);
    } catch (RuntimeException unavailable) {
      return true;
    }
  }

  private static void settleIdleInMemory(
      TableLifecycleController table, LifecycleCheckpoint settled, long preservedVersion) {
    settled.version = preservedVersion;
    settled.persistedEvaluating = false;
    project(table, settled);
  }

  private static void project(TableLifecycleController table, LifecycleCheckpoint checkpoint) {
    table.checkpoint = checkpoint;
    TableControlEnvelope envelope = table.envelope;
    for (TableActionClass actionClass : TableActionClass.values()) {
      if (checkpoint.action != null && checkpoint.action.getActionClass() == actionClass) {
        envelope.markActionActive(actionClass);
      } else {
        envelope.clearActionActive(actionClass);
      }
    }
    envelope.setActiveProcessId(
        checkpoint.processId, hasPersistedProcess(checkpoint.phase) ? checkpoint.processId : 0L);
    envelope.setMinPinnedVersionId(
        checkpoint.pin.getDomainVersions().values().stream()
            .mapToLong(Long::longValue)
            .min()
            .orElse(Long.MAX_VALUE));
    envelope.reconcileVersions(checkpoint.reconciledBase, checkpoint.reconciledChange);
    envelope.projectOptimizingState(
        checkpoint.phase, checkpoint.optimizingType, urgency(checkpoint));
    if (table.group != null) {
      table.group.onTableChanged(envelope);
      if (checkpoint.phase == ControlPhase.IDLE
          && checkpoint.processId > 0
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
    return checkpoint.pendingSiblings
            || (checkpoint.phase == ControlPhase.IDLE && checkpoint.processId > 0)
        ? 1
        : 0;
  }

  private ReconcileResult coldPatrol() {
    return ReconcileResult.after(TransitionResult.COMPLETED, coldPatrolNanos);
  }

  private ReconcileResult settled(TableLifecycleController table) {
    return table.checkpoint.pendingSiblings ? NEXT : patrol(table);
  }

  private ReconcileResult patrol(TableLifecycleController table) {
    return table.checkpoint.pendingSiblings || table.envelope.hasVersionChanged()
        ? activePatrol()
        : coldPatrol();
  }

  private static ReconcileResult activePatrol() {
    return ReconcileResult.after(TransitionResult.COMPLETED, ACTIVE_PATROL_NANOS);
  }

  private static TableVersionStamp stamp(long base, long change) {
    Map<String, Long> versions = new HashMap<>();
    if (base >= 0) {
      versions.put(TableVersionStamp.BASE_DOMAIN, base);
    }
    if (change >= 0) {
      versions.put(TableVersionStamp.CHANGE_DOMAIN, change);
    }
    return TableVersionStamp.of(versions, TableVersionStamp.UNKNOWN_ORDER, null);
  }

  private static long baseVersion(TableVersionStamp stamp) {
    return stamp
        .versionOf(TableVersionStamp.BASE_DOMAIN)
        .orElse(stamp.versionOf(TableVersionStamp.DEFAULT_DOMAIN).orElse(-1L));
  }

  private static long changeVersion(TableVersionStamp stamp) {
    return stamp.versionOf(TableVersionStamp.CHANGE_DOMAIN).orElse(-1L);
  }

  private static long committingStartTime(TableLifecycleController table) {
    try {
      if (table.runtime instanceof DefaultTableRuntime) {
        DefaultTableRuntime runtime = (DefaultTableRuntime) table.runtime;
        if (runtime.getOptimizingStatus() == OptimizingStatus.COMMITTING
            && runtime.store() instanceof DefaultTableRuntimeStore) {
          return ((DefaultTableRuntimeStore) runtime.store()).getStatusCodeUpdateTime();
        }
      }
    } catch (RuntimeException ignored) {
      // Missing observation context is not a process failure.
    }
    return -1L;
  }

  public static void recordRecoveredCommitCompletion(
      DefaultTableRuntime runtime,
      long processId,
      OptimizingType type,
      long startNanos,
      String outcome,
      long committingSince,
      boolean completed) {
    try {
      OptimizingCommitObservation.record(
          LOG,
          runtime.getTableIdentifier(),
          processId,
          type,
          TableOptimizingCommitter.CommitMode.RECOVERY_REPLAY,
          "persist_completion",
          startNanos,
          outcome,
          committingSince,
          completed,
          -1L);
    } catch (RuntimeException ignored) {
      // Missing or broken logging configuration must not abort recovery transitions.
    }
  }

  private static void recordCommitStage(
      TableLifecycleController table,
      long processId,
      OptimizingType type,
      TableOptimizingCommitter.CommitMode mode,
      String stage,
      long startNanos,
      String outcome,
      long committingSince,
      boolean completed,
      long entryMillis) {
    try {
      OptimizingCommitObservation.record(
          LOG,
          table.runtime.getTableIdentifier(),
          processId,
          type,
          mode,
          stage,
          startNanos,
          outcome,
          committingSince,
          completed,
          entryMillis);
    } catch (RuntimeException ignored) {
      // Missing or broken logging configuration must not abort table transitions.
    }
  }

  static final class RetryCommitProbe extends RuntimeException {
    private static final long serialVersionUID = 1L;
    private static final RetryCommitProbe INSTANCE = new RetryCommitProbe();

    private RetryCommitProbe() {
      super(null, null, false, false);
    }
  }
}
