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

import org.apache.amoro.Action;
import org.apache.amoro.AmoroTable;
import org.apache.amoro.TableFormat;
import org.apache.amoro.TableRuntime;
import org.apache.amoro.api.OptimizingTaskId;
import org.apache.amoro.config.Configurations;
import org.apache.amoro.controlplane.spi.ActionCommitContext;
import org.apache.amoro.controlplane.spi.ActionDescriptor;
import org.apache.amoro.controlplane.spi.ActionUrgency;
import org.apache.amoro.controlplane.spi.CapabilityTag;
import org.apache.amoro.controlplane.spi.CommitReceipt;
import org.apache.amoro.controlplane.spi.ExecutionMode;
import org.apache.amoro.controlplane.spi.FormatLifecyclePlugin;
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
import org.apache.amoro.process.ProcessStatus;
import org.apache.amoro.process.StagedTaskDescriptor;
import org.apache.amoro.process.TableProcess;
import org.apache.amoro.server.AmoroManagementConf;
import org.apache.amoro.server.controlplane.commit.FencedCommitCoordinator.CommitOutcome;
import org.apache.amoro.server.controlplane.commit.FencedTableTransaction;
import org.apache.amoro.server.controlplane.envelope.ControlPhase;
import org.apache.amoro.server.controlplane.envelope.TableControlEnvelope;
import org.apache.amoro.server.controlplane.optimizing.OptimizingRecoveryCoordinator.RecoveryAnomaly.Reason;
import org.apache.amoro.server.controlplane.persistence.ActionLaneEntry;
import org.apache.amoro.server.controlplane.persistence.ActionLaneStore;
import org.apache.amoro.server.controlplane.persistence.CommitReceiptStore;
import org.apache.amoro.server.controlplane.persistence.ProcessChannelResolver;
import org.apache.amoro.server.controlplane.persistence.ProcessRecoveryEvidence;
import org.apache.amoro.server.controlplane.persistence.VersionPinStore;
import org.apache.amoro.server.controlplane.reconcile.ActionArbiter;
import org.apache.amoro.server.controlplane.reconcile.LifecycleCheckpoint;
import org.apache.amoro.server.controlplane.reconcile.LifecycleCheckpoint.ActionScheduleState;
import org.apache.amoro.server.controlplane.reconcile.TableTransitions;
import org.apache.amoro.server.controlplane.reconcile.TableTransitions.RecoveryContext;
import org.apache.amoro.server.controlplane.scheduler.AsyncExternalActionTracker;
import org.apache.amoro.server.controlplane.scheduler.AsyncExternalActionTracker.AttemptGuard;
import org.apache.amoro.server.controlplane.scheduler.AsyncExternalActionTracker.AttemptUpdate;
import org.apache.amoro.server.controlplane.scheduler.SingleFlightMailBoxScheduler;
import org.apache.amoro.server.controlplane.sharding.EpochShardCoordinator;
import org.apache.amoro.server.optimizing.OptimizingCommitObservation;
import org.apache.amoro.server.optimizing.OptimizingStatus;
import org.apache.amoro.server.optimizing.TaskRuntime;
import org.apache.amoro.server.persistence.NestedSqlSession;
import org.apache.amoro.server.persistence.OptimizingPayloadCodec;
import org.apache.amoro.server.persistence.OptimizingPayloadCodec.PayloadLimitException;
import org.apache.amoro.server.persistence.OptimizingPayloadException;
import org.apache.amoro.server.persistence.OptimizingProcessState;
import org.apache.amoro.server.persistence.PersistenceFailureReporter;
import org.apache.amoro.server.persistence.PersistentBase;
import org.apache.amoro.server.persistence.TableRuntimeMeta;
import org.apache.amoro.server.persistence.TableRuntimeState;
import org.apache.amoro.server.persistence.TaskFilesPersistence;
import org.apache.amoro.server.persistence.mapper.OptimizingProcessMapper;
import org.apache.amoro.server.persistence.mapper.TableProcessMapper;
import org.apache.amoro.server.persistence.mapper.TableRuntimeMapper;
import org.apache.amoro.server.process.DefaultTableProcessStore;
import org.apache.amoro.server.process.TableProcessMeta;
import org.apache.amoro.server.table.DefaultTableRuntime;
import org.apache.amoro.server.table.DefaultTableRuntimeStore;
import org.apache.amoro.server.table.FullCompactionCompletion;
import org.apache.amoro.table.TableCleanupState;
import org.apache.amoro.table.TableSummary;
import org.apache.commons.lang3.exception.ExceptionUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.io.IOException;
import java.io.InvalidClassException;
import java.io.StreamCorruptedException;
import java.io.UncheckedIOException;
import java.time.Duration;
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
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.function.BiPredicate;
import java.util.function.BooleanSupplier;
import java.util.function.Function;
import java.util.function.LongSupplier;
import java.util.function.Predicate;
import java.util.function.Supplier;
import java.util.function.ToLongFunction;
import java.util.stream.Collectors;

/** Adopts durable optimizing work before making its attempts visible to optimizers. */
public final class OptimizingRecoveryCoordinator extends PersistentBase {
  public enum Route {
    NONE,
    RUNNING,
    COMMIT,
    RECOVERY_REPLAY,
    PROBE,
    DRAIN,
    CLOSED,
    RETRY
  }

  private final FencedOptimizingTransaction transaction = new FencedOptimizingTransaction();
  private final ManagedReadyProcessRing ring;
  private final PlanningMemoryBudget budget;
  private final CommitReceiptStore receipts;
  private final ManagedProcessFinalizer finalizer;
  private final LongSupplier clock;
  private final ConcurrentHashMap<RecoveryGate.Key, RecoveryGate> gates = new ConcurrentHashMap<>();
  private final TaskLoader loader;
  private final boolean loadPersistedInputs;

  public OptimizingRecoveryCoordinator(
      ManagedReadyProcessRing ring,
      PlanningMemoryBudget budget,
      CommitReceiptStore receipts,
      ManagedProcessFinalizer finalizer,
      LongSupplier clock) {
    this(ring, budget, receipts, finalizer, clock, null);
  }

  OptimizingRecoveryCoordinator(
      ManagedReadyProcessRing ring,
      PlanningMemoryBudget budget,
      CommitReceiptStore receipts,
      ManagedProcessFinalizer finalizer,
      LongSupplier clock,
      TaskLoader loader) {
    this.ring = ring;
    this.budget = budget;
    this.receipts = receipts;
    this.finalizer = finalizer;
    this.clock = clock;
    this.loadPersistedInputs = loader == null;
    this.loader =
        loadPersistedInputs
            ? (tableId, pid) ->
                getAs(
                    OptimizingProcessMapper.class,
                    mapper -> new ArrayList<>(mapper.selectTaskRuntimes(tableId, pid)))
            : loader;
  }

  public Result recover(
      TableControlEnvelope envelope,
      FormatLifecyclePlugin plugin,
      QuotaLedger quota,
      boolean allowPartial,
      CapabilityTag capability,
      DefaultTableRuntime sorterView,
      Function<byte[], TaskCompletion> decode,
      ToLongFunction<TaskRuntime<?>> retainedBytes,
      SingleFlightMailBoxScheduler scheduler) {
    return recover(
        envelope,
        plugin,
        quota,
        allowPartial,
        capability,
        sorterView,
        decode,
        retainedBytes,
        scheduler,
        null);
  }

  public Result recover(
      TableControlEnvelope envelope,
      FormatLifecyclePlugin plugin,
      QuotaLedger quota,
      boolean allowPartial,
      CapabilityTag capability,
      DefaultTableRuntime sorterView,
      Function<byte[], TaskCompletion> decode,
      ToLongFunction<TaskRuntime<?>> retainedBytes,
      SingleFlightMailBoxScheduler scheduler,
      Supplier<ManagedOptimizingProcess.CommitReadiness> commitReadiness) {
    if (NestedSqlSession.hasActiveSession()) {
      throw new IllegalStateException("Recovery must publish after its own transaction");
    }
    long tableId = envelope.getTableId();
    long epoch = envelope.getShardEpoch();
    long generation = envelope.useManagedSpecGeneration();
    String groupName = envelope.getGroupName();
    ManagedReadyProcessRing.Group registration = ring.currentGroup(groupName);
    if (registration == null) {
      return new Result(Route.NONE, 0, epoch, 0);
    }
    final TableRuntimeState state;
    final long pid;
    try {
      state =
          getAs(
              TableRuntimeMapper.class,
              mapper -> mapper.getState(tableId, TableTransitions.STATE_KEY));
      if (state != null) {
        LifecycleCheckpoint cursor = LifecycleCheckpoint.decode(state);
        if ((cursor.getAction() != null && !cursor.getAction().getActionClass().isOptimizingLane())
            || (cursor.getMode() != null && cursor.getMode() != ExecutionMode.OPTIMIZER_TASKS)
            || (cursor.isLegacyRecoveryBarrierActive() && cursor.getProcessId() == 0L)) {
          // Maintenance recovery belongs exclusively to the explicitly enabled transitions.
          return new Result(Route.NONE, cursor.getProcessId(), epoch, 0);
        }
      }
      pid =
          state == null
              ? getAs(
                  TableRuntimeMapper.class,
                  mapper ->
                      OwnerReconciler.ownerId(mapper.getState(tableId, OwnerReconciler.OWNER_KEY)))
              : TableTransitions.persistedProcessId(state);
      if (pid == 0 || envelope.isDetached()) {
        if (pid == 0 && !envelope.isDetached()) {
          normalizeOrphanedPlanningWithoutProcess(envelope, tableId, epoch, sorterView);
        }
        return new Result(Route.NONE, 0, epoch, 0, false);
      }
    } catch (RuntimeException failure) {
      PersistenceFailureReporter.record(PersistenceFailureReporter.Phase.STATEMENT, failure);
      long delay = TimeUnit.SECONDS.toMillis(30);
      scheduler.wakeUp(envelope, TimeUnit.MILLISECONDS.toNanos(delay));
      return new Result(Route.RETRY, 0, epoch, delay);
    }
    RecoveryGate.Key key = new RecoveryGate.Key(tableId, pid, epoch);
    RecoveryGate gate =
        gates.compute(
            key,
            (ignored, existing) ->
                existing != null && existing.generation >= generation
                    ? existing
                    : new RecoveryGate(generation));
    if (gate.generation != generation) {
      return new Result(Route.NONE, pid, epoch, 0);
    }
    synchronized (gate) {
      if (gate.running || gate.retryAt > clock.getAsLong()) {
        return new Result(Route.RETRY, pid, epoch, Math.max(0, gate.retryAt - clock.getAsLong()));
      }
      gate.running = true;
    }
    try {
      ManagedOptimizingProcess existing = ring.get(pid);
      if (existing != null
          && existing.getShardEpoch() == epoch
          && existing.getSpecGeneration() == generation) {
        return new Result(routeFor(existing.getPhase(), gate.replay), pid, epoch, 0);
      }
      if (existing != null
          && (existing.getShardEpoch() < epoch
              || (existing.getShardEpoch() == epoch
                  && existing.getSpecGeneration() < generation))) {
        ring.remove(existing);
      }
      Outcome outcome =
          recoverOwned(
              envelope,
              epoch,
              generation,
              groupName,
              registration,
              pid,
              state,
              plugin,
              quota,
              allowPartial,
              capability,
              sorterView,
              decode,
              retainedBytes,
              () -> scheduler.wakeUp(envelope, 0),
              commitReadiness);
      synchronized (gate) {
        gate.failures = 0;
        gate.retryAt = 0;
        gate.replay = outcome.route == Route.RECOVERY_REPLAY;
      }
      if (outcome.route != Route.RECOVERY_REPLAY) {
        gates.remove(key, gate);
      }
      return new Result(outcome.route, pid, epoch, 0, outcome.holdPatrol, outcome.process);
    } catch (RuntimeException failure) {
      PersistenceFailureReporter.record(PersistenceFailureReporter.Phase.STATEMENT, failure);
      long delay;
      synchronized (gate) {
        delay = TimeUnit.SECONDS.toMillis(Math.min(300, 30L << Math.min(gate.failures++, 4)));
        gate.retryAt = clock.getAsLong() + delay;
      }
      scheduler.wakeUp(envelope, TimeUnit.MILLISECONDS.toNanos(delay));
      return new Result(Route.RETRY, pid, epoch, delay);
    } finally {
      synchronized (gate) {
        gate.running = false;
      }
    }
  }

  private boolean normalizeOrphanedPlanningWithoutProcess(
      TableControlEnvelope envelope, long tableId, long epoch, DefaultTableRuntime sorterView) {
    if (sorterView != null && sorterView.getOptimizingStatus() != OptimizingStatus.PLANNING) {
      return false;
    }
    TableRuntimeMeta dbRuntime =
        getAs(TableRuntimeMapper.class, mapper -> mapper.selectRuntime(tableId));
    if (dbRuntime != null
        && Objects.equals(dbRuntime.getStatusCode(), OptimizingStatus.PLANNING.getCode())) {
      finalizer.normalizePlanningWithoutProcess(envelope, epoch);
      return true;
    }
    return false;
  }

  private Outcome recoverOwned(
      TableControlEnvelope envelope,
      long epoch,
      long generation,
      String group,
      ManagedReadyProcessRing.Group registration,
      long pid,
      TableRuntimeState state,
      FormatLifecyclePlugin plugin,
      QuotaLedger quota,
      boolean allowPartial,
      CapabilityTag capability,
      DefaultTableRuntime sorterView,
      Function<byte[], TaskCompletion> decode,
      ToLongFunction<TaskRuntime<?>> retainedBytes,
      Runnable wakeup,
      Supplier<ManagedOptimizingProcess.CommitReadiness> commitReadiness) {
    long tableId = envelope.getTableId();
    TableProcessMeta process =
        getAs(TableProcessMapper.class, mapper -> mapper.getOptimizingRecoveryMeta(pid));
    if (!owns(envelope, epoch, generation, group)) {
      return Outcome.of(Route.NONE, false);
    }
    receipts.evictCache(tableId);
    CommitReceipt receipt = receipts.loadOrGetReceipt(tableId);
    TableRuntimeMeta dbRuntime =
        getAs(TableRuntimeMapper.class, mapper -> mapper.selectRuntime(tableId));
    if (process == null) {
      if (receipt.isInFlight()) {
        return Outcome.of(Route.PROBE, false);
      }
      if (state != null
          && (TableTransitions.persistedPhase(state) == ControlPhase.IDLE
              || (TableTransitions.persistedPhase(state) == ControlPhase.PLANNING
                  && TableTransitions.persistedAction(state) != null))
          && !receipt.isBound()) {
        return Outcome.of(Route.NONE, false);
      }
      boolean holdPatrol = !isInterruptedPlanWithoutProcess(state, dbRuntime);
      CommitOutcome settled =
          finalizer.settleMissingProcess(envelope, pid, epoch, () -> ring.remove(pid, epoch));
      return Outcome.of(
          settled == CommitOutcome.RECONCILE_REQUIRED ? Route.PROBE : Route.CLOSED,
          settled != CommitOutcome.RECONCILE_REQUIRED && holdPatrol);
    }
    if (process.getTableId() != tableId) {
      return Outcome.of(Route.NONE, false);
    }
    if (receipt.isInFlight()) {
      return Outcome.of(Route.PROBE, false);
    }
    ProcessChannelResolver.Resolution channel =
        ProcessChannelResolver.resolve(
            process,
            sorterView == null ? null : sorterView.getFormat(),
            state == null
                ? ProcessRecoveryEvidence.none()
                : LifecycleCheckpoint.decode(state).toRecoveryEvidence(process.getRetryNumber()));
    OptimizingType type = optimizingType(process);
    if (channel.getOutcome() != ProcessChannelResolver.Outcome.RECOVER_OPTIMIZER_TASKS
        || !OptimizingProjectionPolicy.allowStatusProjection(channel.getActionClass())
        || type == null) {
      return Outcome.of(Route.NONE, false);
    }
    boolean orphanedPlanning =
        (dbRuntime != null
                && Objects.equals(dbRuntime.getStatusCode(), OptimizingStatus.PLANNING.getCode()))
            || (state != null && TableTransitions.persistedPhase(state) == ControlPhase.PLANNING);
    ControlPhase previous =
        state == null
            ? (dbRuntime != null
                    && Objects.equals(
                        dbRuntime.getStatusCode(), OptimizingStatus.COMMITTING.getCode())
                ? ControlPhase.COMMITTING
                : ControlPhase.EXECUTING)
            : TableTransitions.persistedPhase(state);
    if (previous == ControlPhase.COMMITTING
        && dbRuntime != null
        && dbRuntime.getStatusCode() != null) {
      OptimizingStatus dbStatus = OptimizingStatus.ofCode(dbRuntime.getStatusCode());
      if (dbStatus.isProcessing() && dbStatus != OptimizingStatus.COMMITTING) {
        previous = ControlPhase.EXECUTING;
      }
    }
    boolean canceled = state != null && TableTransitions.persistedCancellation(state);
    boolean commitOnCancel =
        allowPartial && (!canceled || TableTransitions.persistedCommitOnCancel(state));
    ActionDescriptor action = state == null ? null : TableTransitions.persistedAction(state);
    if (!OwnerReconciler.isActive(process.getStatus())) {
      boolean pendingManagedCompletion =
          sorterView != null
              && state != null
              && TableTransitions.persistedPhase(state) != ControlPhase.IDLE
              && TableTransitions.persistedProcessId(state) == pid;
      long committingSince =
          pendingManagedCompletion
                  && sorterView.getOptimizingStatus() == OptimizingStatus.COMMITTING
                  && sorterView.store() instanceof DefaultTableRuntimeStore
              ? ((DefaultTableRuntimeStore) sorterView.store()).getStatusCodeUpdateTime()
              : -1L;
      long settleStart = System.nanoTime();
      finalizer.settle(
          envelope,
          pid,
          epoch,
          process.getStatus(),
          null,
          pendingManagedCompletion
              ? session ->
                  persistTerminalManagedCompletion(session, tableId, pid, process, sorterView)
              : null,
          () -> {});
      if (pendingManagedCompletion) {
        recordRecoveredCommitCompletion(
            sorterView,
            pid,
            type,
            settleStart,
            process.getStatus().name(),
            committingSince,
            process.getStatus() == ProcessStatus.SUCCESS);
      }
      return Outcome.of(Route.CLOSED, true);
    }
    if (orphanedPlanning) {
      if (!owns(envelope, epoch, generation, group)) {
        return Outcome.of(Route.NONE, false);
      }
      return Outcome.of(
          drain(envelope, epoch, pid, state, ProcessStatus.CLOSED, "Orphaned planning process"),
          true);
    }
    if (previous != ControlPhase.COMMITTING
        && previous != ControlPhase.RECONCILING_COMMIT
        && previous != ControlPhase.DRAINING
        && isExplicitlyIneligible(sorterView, plugin)) {
      if (!owns(envelope, epoch, generation, group)) {
        return Outcome.of(Route.NONE, false);
      }
      return Outcome.of(
          drain(
              envelope,
              epoch,
              pid,
              state,
              ProcessStatus.CLOSED,
              "Table is ineligible for optimizing"),
          true);
    }
    boolean replan =
        sorterView == null
            ? plugin.supportsReplanOnRecovery(type)
            : plugin.supportsReplanOnRecovery(sorterView::loadTable, type);
    boolean replay =
        previous == ControlPhase.COMMITTING
            && plugin.supportsRecoveryCommitReplay()
            && (!receipt.isBound()
                || (state != null && TableTransitions.persistedRecoveryReplay(state)));
    boolean unstartedCommit =
        !receipt.isBound()
            || (!plugin.supportsRecoveryCommitReplay()
                && receipt.getState() == CommitReceipt.State.EMPTY
                && receipt.getShardEpoch() == epoch
                && CommitReceipt.defaultCommitToken(pid).equals(receipt.getCommitToken()));
    if (previous == ControlPhase.DRAINING
        || receipt.getState() == CommitReceipt.State.SEALED
        || (previous == ControlPhase.COMMITTING && unstartedCommit && !replay)
        || (replan && !replay && previous != ControlPhase.COMMITTING)
        || (canceled && (!commitOnCancel || replan))) {
      ProcessStatus status =
          previous == ControlPhase.DRAINING && state != null
              ? TableTransitions.persistedOutcome(state)
              : ProcessStatus.CLOSED;
      if (previous != ControlPhase.DRAINING
          && !finalizer.checkpointRecoveryDrain(envelope, pid, epoch, type, status)) {
        return Outcome.of(Route.PROBE, false);
      }
      return Outcome.of(
          drain(envelope, epoch, pid, status, "Optimizing work must be replanned"), true);
    }
    List<TaskRuntime<?>> tasks;
    try {
      tasks = loader.load(tableId, pid);
    } catch (RuntimeException failure) {
      if (isCorrupted(failure)) {
        if (!owns(envelope, epoch, generation, group)) {
          return Outcome.of(Route.NONE, false);
        }
        return Outcome.of(
            drain(
                envelope,
                epoch,
                pid,
                state,
                ProcessStatus.CLOSED,
                "Persisted optimizing payload is unreadable"),
            true);
      }
      throw failure;
    }
    RecoveryTasks recovered = new RecoveryTasks(tasks, retainedBytes);
    ControlPhase phase = recovered.phase(previous, canceled, commitOnCancel && !replan);
    ProcessStatus outcome = recovered.outcome(phase, previous, canceled);
    if (!owns(envelope, epoch, generation, group)) {
      return Outcome.of(Route.NONE, false);
    }
    if (phase == ControlPhase.DRAINING) {
      if (!finalizer.checkpointRecoveryDrain(envelope, pid, epoch, type, outcome)) {
        return Outcome.of(Route.PROBE, false);
      }
      return Outcome.of(
          drain(envelope, epoch, pid, outcome, "Recovered tasks cannot be committed"), true);
    }

    if (phase == ControlPhase.EXECUTING && loadPersistedInputs) {
      try {
        byte[] blob = TaskFilesPersistence.readTaskInputs(pid);
        long estimate = OptimizingPayloadCodec.uncompressedSize(blob);
        if (!budget.reservePayload(tableId, generation, estimate)) {
          throw new IllegalStateException("Recovery payload exceeds available planning memory");
        }
        recovered.restoreInputs(blob, pid, sorterView == null ? null : sorterView.getFormat());
      } catch (RuntimeException failure) {
        budget.detach(tableId, generation);
        if (isCorrupted(failure)) {
          if (!owns(envelope, epoch, generation, group)) {
            return Outcome.of(Route.NONE, false);
          }
          String reason =
              failure.getMessage() != null
                      && failure.getMessage().contains("Persisted optimizing payload is unreadable")
                  ? "Persisted optimizing payload is unreadable"
                  : "Persisted task input is unreadable";
          return Outcome.of(drain(envelope, epoch, pid, state, ProcessStatus.CLOSED, reason), true);
        }
        throw failure;
      }
    }
    boolean registered = false;
    try {
      long bytes = phase == ControlPhase.EXECUTING ? recovered.retainedBytes() : 0;
      if (!budget.reservePayload(tableId, generation, bytes)) {
        if (!owns(envelope, epoch, generation, group)) {
          return Outcome.of(Route.NONE, false);
        }
        throw new IllegalStateException("Recovery payload exceeds available planning memory");
      }
      if (!owns(envelope, epoch, generation, group)) {
        return Outcome.of(Route.NONE, false);
      }
      ManagedOptimizingProcess adopted =
          transaction.execute(
              tableId,
              epoch,
              session -> {
                if (!owns(envelope, epoch, generation, group)) {
                  return null;
                }
                validateOwner(session, tableId, pid, state);
                OptimizingProcessMapper mapper = getMapper(session, OptimizingProcessMapper.class);
                List<ManagedTask> adoptedTasks =
                    recovered.adopt(mapper, tableId, pid, phase, clock.getAsLong());
                ManagedOptimizingProcess managed =
                    new ManagedOptimizingProcess(
                        envelope,
                        pid,
                        action == null ? channel.getActionClass() : action.getActionClass(),
                        type,
                        action == null ? capability : action.getRequiredCapability(),
                        commitOnCancel,
                        replan,
                        quota,
                        budget,
                        adoptedTasks,
                        decode,
                        commitReadiness);
                receipts.evictCache(tableId);
                CommitReceipt current = receipts.loadOrGetReceipt(tableId);
                if (current.isBound()) {
                  if (current.getState() != CommitReceipt.State.EMPTY
                      || current.getProcessId() != pid) {
                    throw new RuntimeStateConflictException(tableId, CommitReceiptStore.STATE_KEY);
                  }
                  receipts.adoptEmpty(tableId, pid, epoch, clock.getAsLong());
                }
                if (!owns(envelope, epoch, generation, group)) {
                  throw new RuntimeStateConflictException(tableId, TableTransitions.STATE_KEY);
                }
                TableTransitions.writeManagedPhase(
                    session, managed, phase, canceled, outcome, replay);
                return managed;
              });
      if (adopted == null || !owns(envelope, epoch, generation, group)) {
        return Outcome.of(Route.NONE, false);
      }
      registered = ring.register(registration, adopted, phase, canceled, sorterView, wakeup);
      return new Outcome(registered ? routeFor(phase, replay) : Route.NONE, false, process);
    } finally {
      if (!registered) {
        budget.detach(tableId, generation);
      }
    }
  }

  private static void recordRecoveredCommitCompletion(
      DefaultTableRuntime runtime,
      long processId,
      OptimizingType type,
      long startNanos,
      String outcome,
      long committingSince,
      boolean completed) {
    try {
      OptimizingCommitObservation.record(
          LoggerFactory.getLogger(OptimizingRecoveryCoordinator.class),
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

  private static void persistTerminalManagedCompletion(
      NestedSqlSession session,
      long tableId,
      long pid,
      TableProcessMeta process,
      DefaultTableRuntime sorterView) {
    OptimizingType type = optimizingType(process);
    if (type == null) {
      return;
    }
    if (process.getRecoveryTargetSnapshotId() == null) {
      return;
    }
    sorterView.persistManagedCompletion(
        session,
        pid,
        type,
        process.getCreateTime(),
        process.getRecoveryTargetSnapshotId(),
        process.getRecoveryTargetChangeSnapshotId(),
        process.getStatus() == ProcessStatus.SUCCESS,
        FullCompactionCompletion.isSkipped(process) ? process.getFinishTime() : 0L);
  }

  private static boolean owns(
      TableControlEnvelope envelope, long epoch, long generation, String group) {
    return envelope.getSpecGeneration() == generation
        && envelope.getShardEpoch() == epoch
        && !envelope.isDetached()
        && Objects.equals(group, envelope.getGroupName());
  }

  private static void validateOwner(
      NestedSqlSession session, long tableId, long pid, TableRuntimeState state) {
    TableRuntimeMapper mapper = getMapper(session, TableRuntimeMapper.class);
    TableRuntimeState current = mapper.getCurrentState(tableId, TableTransitions.STATE_KEY);
    if (state == null
        ? current != null
            || OwnerReconciler.ownerId(mapper.getCurrentState(tableId, OwnerReconciler.OWNER_KEY))
                != pid
        : current == null || current.getStateVersion() != state.getStateVersion()) {
      throw new RuntimeStateConflictException(tableId, TableTransitions.STATE_KEY);
    }
  }

  private Route drain(
      TableControlEnvelope envelope, long epoch, long pid, ProcessStatus status, String reason) {
    CommitOutcome outcome =
        finalizer.settle(
            envelope,
            pid,
            epoch,
            status == null ? ProcessStatus.CLOSED : status,
            reason,
            () -> ring.remove(pid, epoch));
    return outcome == CommitOutcome.RECONCILE_REQUIRED ? Route.PROBE : Route.CLOSED;
  }

  private Route drain(
      TableControlEnvelope envelope,
      long epoch,
      long pid,
      TableRuntimeState state,
      ProcessStatus status,
      String reason) {
    long tableId = envelope.getTableId();
    CommitOutcome outcome =
        finalizer.settleWithOwnerGuard(
            envelope,
            pid,
            epoch,
            status == null ? ProcessStatus.CLOSED : status,
            reason,
            session -> validateOwner(session, tableId, pid, state),
            () -> ring.remove(pid, epoch));
    return outcome == CommitOutcome.RECONCILE_REQUIRED ? Route.PROBE : Route.CLOSED;
  }

  boolean isReplay(long tableId, long pid, long epoch) {
    RecoveryGate gate = gates.get(new RecoveryGate.Key(tableId, pid, epoch));
    return gate != null && gate.replay;
  }

  void forget(long tableId, long pid, long epoch) {
    gates.remove(new RecoveryGate.Key(tableId, pid, epoch));
  }

  void forgetTable(long tableId, long generation) {
    gates
        .entrySet()
        .removeIf(
            entry ->
                entry.getKey().tableId == tableId && entry.getValue().generation <= generation);
  }

  private static boolean isInterruptedPlanWithoutProcess(
      TableRuntimeState state, TableRuntimeMeta dbRuntime) {
    if (state == null) {
      return false;
    }
    ControlPhase previous = TableTransitions.persistedPhase(state);
    if (previous != ControlPhase.IDLE && previous != ControlPhase.PLANNING) {
      return false;
    }
    OptimizingStatus dbStatus =
        dbRuntime == null || dbRuntime.getStatusCode() == null
            ? null
            : OptimizingStatus.ofCode(dbRuntime.getStatusCode());
    return dbStatus == null || !dbStatus.isProcessing() || dbStatus == OptimizingStatus.PLANNING;
  }

  private static boolean isExplicitlyIneligible(
      DefaultTableRuntime runtime, FormatLifecyclePlugin plugin) {
    if (runtime == null || plugin == null) {
      return false;
    }
    if (!runtime.getOptimizingConfig().isEnabled()) {
      return true;
    }
    try {
      return !plugin.isOptimizingEligible(runtime);
    } catch (RuntimeException unavailable) {
      return false;
    }
  }

  private static boolean isCorrupted(Throwable failure) {
    for (Throwable cause = failure;
        cause != null && cause != cause.getCause();
        cause = cause.getCause()) {
      if (cause instanceof OptimizingPayloadException
          || cause instanceof PayloadLimitException
          || cause instanceof ClassCastException) {
        return true;
      }
    }
    return false;
  }

  private static Route routeFor(ControlPhase phase, boolean replay) {
    switch (phase) {
      case RECONCILING_COMMIT:
        return Route.PROBE;
      case COMMITTING:
        return replay ? Route.RECOVERY_REPLAY : Route.COMMIT;
      case EXECUTING:
        return Route.RUNNING;
      case DRAINING:
        return Route.DRAIN;
      default:
        return Route.NONE;
    }
  }

  public static final class Result {
    public final Route route;
    public final long processId;
    public final long shardEpoch;
    public final long retryAfterMs;
    public final boolean holdPatrol;
    public final long targetSnapshotId;
    public final long targetChangeSnapshotId;
    public final long createTime;

    public boolean hasProcessState() {
      return createTime >= 0;
    }

    private Result(Route route, long processId, long shardEpoch, long retryAfterMs) {
      this(route, processId, shardEpoch, retryAfterMs, false);
    }

    private Result(
        Route route, long processId, long shardEpoch, long retryAfterMs, boolean holdPatrol) {
      this(route, processId, shardEpoch, retryAfterMs, holdPatrol, null);
    }

    private Result(
        Route route,
        long processId,
        long shardEpoch,
        long retryAfterMs,
        boolean holdPatrol,
        TableProcessMeta process) {
      this.route = route;
      this.processId = processId;
      boolean hasState = process != null && process.getRecoveryTargetSnapshotId() != null;
      this.targetSnapshotId = hasState ? process.getRecoveryTargetSnapshotId() : -1L;
      this.targetChangeSnapshotId = hasState ? process.getRecoveryTargetChangeSnapshotId() : -1L;
      this.createTime = hasState ? process.getCreateTime() : -1L;
      this.shardEpoch = shardEpoch;
      this.retryAfterMs = retryAfterMs;
      this.holdPatrol = holdPatrol;
    }
  }

  private static final class Outcome {
    private final Route route;
    private final boolean holdPatrol;

    private final TableProcessMeta process;

    private Outcome(Route route, boolean holdPatrol, TableProcessMeta process) {
      this.process = process;
      this.route = route;
      this.holdPatrol = holdPatrol;
    }

    private static Outcome of(Route route, boolean holdPatrol) {
      return new Outcome(route, holdPatrol, null);
    }
  }

  interface TaskLoader {
    List<TaskRuntime<?>> load(long tableId, long pid);
  }

  /** Only recognized optimizing rows have an OptimizingType. Maintenance names are arbitrary. */
  public static OptimizingType optimizingType(TableProcessMeta process) {
    if (process != null
        && process
            .resolveActionClassOptional()
            .map(TableActionClass::isOptimizingLane)
            .orElse(false)) {
      for (OptimizingType type : OptimizingType.values()) {
        if (type.name().equalsIgnoreCase(process.getProcessType())) {
          return type;
        }
      }
    }
    return null;
  }

  public static boolean isTerminal(ProcessStatus status) {
    return status == ProcessStatus.SUCCESS
        || status == ProcessStatus.FAILED
        || status == ProcessStatus.CLOSED
        || status == ProcessStatus.CANCELED
        || status == ProcessStatus.KILLED;
  }

  public static void projectStatusCode(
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

  public static void updateCheckpoint(
      TableRuntimeMapper mapper, long id, TableRuntimeState saved, LifecycleCheckpoint next) {
    if (saved == null) {
      mapper.saveState(id, TableTransitions.STATE_KEY, next.encode());
    } else if (mapper.setStateValueIfVersion(
            id, TableTransitions.STATE_KEY, saved.getStateVersion(), next.encode())
        != 1) {
      throw new RuntimeStateConflictException(id, TableTransitions.STATE_KEY);
    }
  }

  public static ActionCommitContext commitContext(
      AmoroTable<?> target,
      LifecycleCheckpoint current,
      long epoch,
      String token,
      OptimizingProcessState state,
      List<StagedTaskDescriptor<?, ?, ?>> tasks) {
    return ActionCommitContext.builder(target, current.getAction())
        .processId(current.getProcessId())
        .shardEpoch(epoch)
        .commitToken(token)
        .targetVersionId(state.getTargetSnapshotId())
        .targetChangeVersionId(state.getTargetChangeSnapshotId())
        .successTasks(tasks)
        .fromSequence(state.getFromSequence())
        .toSequence(state.getToSequence())
        .build();
  }

  @SuppressWarnings("unchecked")
  public static List<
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
              new OptimizingTaskId(current.getProcessId(), nextTaskId++),
              (StagedTaskDescriptor<? extends BaseOptimizingInput, ?, ?>) descriptor));
    }
    return tasks;
  }

  public static long scheduleIntervalMillis(
      FormatLifecyclePlugin plugin, TableRuntime runtime, @Nullable ActionDescriptor action) {
    return action == null ? 0L : scheduleIntervalMillis(plugin, runtime, action.getActionName());
  }

  public static long scheduleIntervalMillis(
      FormatLifecyclePlugin plugin, TableRuntime runtime, @Nullable String actionName) {
    if (plugin == null || actionName == null || actionName.trim().isEmpty()) {
      return 0L;
    }
    Optional<Duration> interval = plugin.scheduleInterval(runtime.getFormat(), runtime, actionName);
    return interval == null
        ? 0L
        : interval.map(Duration::toMillis).filter(millis -> millis > 0L).orElse(0L);
  }

  public static long effectiveEligibleAtMs(
      FormatLifecyclePlugin plugin,
      TableRuntime runtime,
      @Nullable String actionName,
      @Nullable ActionScheduleState state) {
    if (state == null) {
      return 0L;
    }
    long eligibleAt = ActionArbiter.eligibleAtMs(state);
    if (eligibleAt == 0L && state.getLastSuccessAtMs() > 0L) {
      long intervalMs = scheduleIntervalMillis(plugin, runtime, actionName);
      if (intervalMs > 0L) {
        return state.getLastSuccessAtMs() + intervalMs;
      }
    }
    return eligibleAt;
  }

  public static long scheduleWaitUntilMs(
      FormatLifecyclePlugin plugin,
      TableRuntime runtime,
      @Nullable String actionName,
      @Nullable ActionScheduleState state) {
    if (state == null) {
      return 0L;
    }
    long eligibleAt = effectiveEligibleAtMs(plugin, runtime, actionName, state);
    return Math.max(eligibleAt, Math.max(0L, state.getBackoffUntilMs()));
  }

  public static long nextScheduleWakeupAtMs(
      boolean unifiedMaintenanceEnabled,
      FormatLifecyclePlugin plugin,
      TableRuntime runtime,
      @Nullable Map<String, ActionScheduleState> schedules) {
    if (!unifiedMaintenanceEnabled || plugin == null || schedules == null || schedules.isEmpty()) {
      return 0L;
    }
    Set<TableActionClass> supportedClasses = plugin.supportedActionClasses(runtime.getFormat());
    if (supportedClasses == null || supportedClasses.isEmpty()) {
      return 0L;
    }
    long earliest = Long.MAX_VALUE;
    for (Map.Entry<String, ActionScheduleState> entry : schedules.entrySet()) {
      String key = entry.getKey();
      TableActionClass actionClass = parseActionClass(key);
      if (actionClass == null
          || actionClass.isOptimizingLane()
          || !supportedClasses.contains(actionClass)) {
        continue;
      }
      String actionName = extractActionName(key);
      List<String> names = plugin.supportedActionNames(runtime.getFormat(), actionClass);
      if (names != null && !names.isEmpty() && !names.contains(actionName)) {
        continue;
      }
      long eligible = effectiveEligibleAtMs(plugin, runtime, actionName, entry.getValue());
      if (eligible > 0L && eligible < earliest) {
        earliest = eligible;
      }
    }
    return earliest == Long.MAX_VALUE ? 0L : earliest;
  }

  public static Map<TableActionClass, List<String>> collectEnabledActions(
      FormatLifecyclePlugin plugin,
      TableRuntime runtime,
      boolean optimizingAllowed,
      boolean unifiedMaintenanceEnabled,
      Set<String> enabledKeys,
      Set<TableActionClass> classOnlyActions) {
    Set<TableActionClass> supportedClasses = plugin.supportedActionClasses(runtime.getFormat());
    if (supportedClasses == null || supportedClasses.isEmpty()) {
      return Collections.emptyMap();
    }
    Map<TableActionClass, List<String>> enabled = new LinkedHashMap<>();
    for (TableActionClass actionClass : supportedClasses) {
      if (actionClass == null) {
        continue;
      }
      boolean optimizing = actionClass.isOptimizingLane();
      if (optimizing ? !optimizingAllowed : !unifiedMaintenanceEnabled) {
        continue;
      }
      if (optimizing) {
        enabled.put(actionClass, Collections.emptyList());
        continue;
      }
      List<String> names = plugin.supportedActionNames(runtime.getFormat(), actionClass);
      if (names == null || names.isEmpty()) {
        enabled.put(actionClass, Collections.emptyList());
        classOnlyActions.add(actionClass);
        enabledKeys.add(actionClass.name() + ":" + actionClass.defaultActionName());
      } else {
        List<String> sanitized = new ArrayList<>(names.size());
        for (String name : names) {
          if (name != null && !name.trim().isEmpty()) {
            sanitized.add(name);
            enabledKeys.add(actionClass.name() + ":" + name);
          }
        }
        if (!sanitized.isEmpty()) {
          enabled.put(actionClass, sanitized);
        }
      }
    }
    return enabled;
  }

  public static Map<String, ActionScheduleState> pruneSchedules(
      @Nullable Map<String, ActionScheduleState> currentSchedules,
      Set<String> enabledKeys,
      Set<TableActionClass> classOnlyActions) {
    Map<String, ActionScheduleState> pruned = new LinkedHashMap<>();
    if (currentSchedules == null || currentSchedules.isEmpty()) {
      return pruned;
    }
    for (Map.Entry<String, ActionScheduleState> entry : currentSchedules.entrySet()) {
      String key = entry.getKey();
      if (enabledKeys.contains(key)) {
        pruned.put(key, entry.getValue());
        continue;
      }
      if (!classOnlyActions.isEmpty()) {
        TableActionClass parsed = parseActionClass(key);
        if (parsed != null && classOnlyActions.contains(parsed)) {
          pruned.put(key, entry.getValue());
        }
      }
    }
    return pruned;
  }

  @Nullable
  public static TableActionClass parseActionClass(@Nullable String actionKey) {
    if (actionKey == null) {
      return null;
    }
    int colon = actionKey.indexOf(':');
    if (colon <= 0) {
      return null;
    }
    try {
      return TableActionClass.valueOf(actionKey.substring(0, colon));
    } catch (IllegalArgumentException unknown) {
      return null;
    }
  }

  @Nullable
  public static String extractActionName(@Nullable String actionKey) {
    if (actionKey == null) {
      return null;
    }
    int colon = actionKey.indexOf(':');
    return colon < 0 || colon + 1 >= actionKey.length() ? null : actionKey.substring(colon + 1);
  }

  public static long updateEvaluatedSchedule(
      FormatLifecyclePlugin plugin,
      TableRuntime runtime,
      Map<String, ActionScheduleState> schedules,
      String actionKey,
      @Nullable String effectiveName,
      TableActionEvaluation evaluation,
      long now) {
    long check = evaluation.getNextCheckDelayMillis();
    ActionDescriptor descriptor = evaluation.getDescriptor();
    ActionScheduleState old = schedules.get(actionKey);
    if (evaluation.isNecessary()) {
      long due = old != null && old.getNextDueAtMs() > 0 ? old.getNextDueAtMs() : now;
      if (old != null && old.getNextDueAtMs() <= 0L && old.getLastSuccessAtMs() > 0L) {
        long intervalMs =
            scheduleIntervalMillis(
                plugin, runtime, descriptor == null ? effectiveName : descriptor.getActionName());
        if (intervalMs > 0L && old.getLastSuccessAtMs() + intervalMs <= now) {
          due = old.getLastSuccessAtMs() + intervalMs;
        }
      }
      schedules.put(actionKey, ActionArbiter.onEvaluatedNecessary(old, due, now));
    } else if (evaluation.isRetryable()) {
      schedules.put(actionKey, ActionArbiter.onExecutionBackedOff(old, now + check));
    } else {
      if (check == 0L) {
        check =
            scheduleIntervalMillis(
                plugin, runtime, descriptor == null ? effectiveName : descriptor.getActionName());
      }
      schedules.put(
          actionKey, ActionArbiter.onEvaluatedNotNecessary(old, check > 0L ? now + check : 0L));
    }
    return check;
  }

  public static LifecycleCheckpoint recordMaintenanceAttemptSchedule(
      FormatLifecyclePlugin plugin,
      TableRuntime runtime,
      LifecycleCheckpoint checkpoint,
      ActionDescriptor action,
      ProcessStatus terminalStatus,
      boolean canceled,
      boolean skipped,
      long retryDelayMs,
      long now) {
    String key = LifecycleCheckpoint.actionKey(action);
    ActionScheduleState prior = checkpoint.getActionSchedules().get(key);
    if (terminalStatus == ProcessStatus.SUCCESS) {
      long intervalMs = scheduleIntervalMillis(plugin, runtime, action);
      long nextDueAtMs = intervalMs > 0L ? now + intervalMs : 0L;
      return checkpoint.withActionSchedule(
          key, ActionArbiter.onExecutionSucceeded(prior, now, nextDueAtMs));
    }
    if (!canceled && !skipped) {
      return checkpoint.withActionSchedule(
          key, ActionArbiter.onExecutionBackedOff(prior, now + Math.max(0L, retryDelayMs)));
    }
    return checkpoint;
  }

  public static LifecycleCheckpoint recordEmptyPlanSchedule(
      FormatLifecyclePlugin plugin,
      TableRuntime runtime,
      LifecycleCheckpoint checkpoint,
      ActionDescriptor action,
      long now) {
    long intervalMs = scheduleIntervalMillis(plugin, runtime, action);
    String key = LifecycleCheckpoint.actionKey(action);
    ActionScheduleState prior = checkpoint.getActionSchedules().get(key);
    return checkpoint.withActionSchedule(
        key, ActionArbiter.onEvaluatedNotNecessary(prior, intervalMs > 0L ? now + intervalMs : 0L));
  }

  public static boolean hasNonIdleOptimizingState(
      TableControlEnvelope envelope, TableRuntime runtime, LifecycleCheckpoint checkpoint) {
    if (checkpoint.getAction() != null
        && checkpoint.getAction().getActionClass().isOptimizingLane()) {
      return true;
    }
    if (envelope.getProjectedStatus() != null
        && envelope.getProjectedStatus() != OptimizingStatus.IDLE) {
      return true;
    }
    if (runtime instanceof DefaultTableRuntime) {
      OptimizingStatus status = ((DefaultTableRuntime) runtime).getOptimizingStatus();
      return status != null && status != OptimizingStatus.IDLE;
    }
    return false;
  }

  public static void clearOptimizingProjection(
      TableControlEnvelope envelope, TableRuntime runtime, long epoch, NestedSqlSession session) {
    projectStatusCode(
        session,
        getMapper(session, TableRuntimeMapper.class),
        envelope.getTableId(),
        epoch,
        ControlPhase.IDLE,
        null,
        0,
        envelope);
    NestedSqlSession.registerAfterCommit(
        () -> {
          envelope.setActiveProcessId(0L, 0L);
          envelope.setActiveExecutionMode(null);
          envelope.projectOptimizingState(ControlPhase.IDLE, null, 0);
          clearOptimizingDemandState(runtime);
        });
  }

  public static void clearOptimizingDemandState(TableRuntime runtime) {
    if (runtime instanceof DefaultTableRuntime) {
      DefaultTableRuntime managed = (DefaultTableRuntime) runtime;
      managed.setLatestEvaluatedNeedOptimizing(false);
      managed.refreshManagedLifecycle();
    }
  }

  public static boolean isPendingSummaryCleared(DefaultTableRuntime runtime) {
    try {
      TableSummary summary = runtime.getCurrentTableSummary();
      return summary == null
          || (summary.getPendingFileCount() == 0 && summary.getPendingFileSize() == 0L);
    } catch (RuntimeException unavailable) {
      return true;
    }
  }

  public static void projectActionMasks(
      TableControlEnvelope envelope, @Nullable ActionDescriptor action, TableVersionStamp pin) {
    for (TableActionClass actionClass : TableActionClass.values()) {
      if (action != null && action.getActionClass() == actionClass) {
        envelope.markActionActive(actionClass);
      } else {
        envelope.clearActionActive(actionClass);
      }
    }
    envelope.setMinPinnedVersionId(
        pin.getDomainVersions().values().stream()
            .mapToLong(Long::longValue)
            .min()
            .orElse(Long.MAX_VALUE));
  }

  public static TableVersionStamp stamp(long base, long change) {
    Map<String, Long> versions = new HashMap<>();
    if (base >= 0) {
      versions.put(TableVersionStamp.BASE_DOMAIN, base);
    }
    if (change >= 0) {
      versions.put(TableVersionStamp.CHANGE_DOMAIN, change);
    }
    return TableVersionStamp.of(versions, TableVersionStamp.UNKNOWN_ORDER, null);
  }

  public static long baseVersion(TableVersionStamp stamp) {
    return stamp
        .versionOf(TableVersionStamp.BASE_DOMAIN)
        .orElse(stamp.versionOf(TableVersionStamp.DEFAULT_DOMAIN).orElse(-1L));
  }

  public static long changeVersion(TableVersionStamp stamp) {
    return stamp.versionOf(TableVersionStamp.CHANGE_DOMAIN).orElse(-1L);
  }

  public static long committingStartTime(TableRuntime tableRuntime) {
    try {
      if (tableRuntime instanceof DefaultTableRuntime) {
        DefaultTableRuntime runtime = (DefaultTableRuntime) tableRuntime;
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

  public static void recordCommitStage(
      Logger log,
      TableRuntime runtime,
      long processId,
      @Nullable OptimizingType optimizingType,
      boolean recoveryReplay,
      @Nullable TableActionClass transitionActionClass,
      String stage,
      long startNanos,
      String outcome,
      long committingSince,
      boolean completed,
      long entryMillis) {
    if (!OptimizingProjectionPolicy.allowPendingAndMetricsUpdate(transitionActionClass)) {
      return;
    }
    try {
      OptimizingCommitObservation.record(
          log,
          runtime.getTableIdentifier(),
          processId,
          optimizingType,
          recoveryReplay
              ? TableOptimizingCommitter.CommitMode.RECOVERY_REPLAY
              : TableOptimizingCommitter.CommitMode.NORMAL,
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

  public static AmoroTable<?> loadProbeTable(
      Supplier<AmoroTable<?>> tableSupplier,
      CommitReceipt receipt,
      BooleanSupplier cancelRequested,
      long reconcileTimeoutMillis,
      Predicate<Throwable> fencingCheck) {
    try {
      return tableSupplier.get();
    } catch (VirtualMachineError | ThreadDeath fatal) {
      throw fatal;
    } catch (RuntimeException | Error failure) {
      if (!receipt.isInFlight()
          || (!cancelRequested.getAsBoolean()
              && (receipt.getUpdatedAt() <= 0L
                  || System.currentTimeMillis() - receipt.getUpdatedAt() < reconcileTimeoutMillis))
          || ExceptionUtils.getThrowableList(failure).stream()
              .anyMatch(cause -> fencingCheck.test(cause) || isPersistenceFailure(cause))) {
        throw failure;
      }
      return null;
    }
  }

  public static boolean isDeterministicCommitPreparationFailure(
      RuntimeException failure, Predicate<Throwable> fencingCheck) {
    List<Throwable> causes = ExceptionUtils.getThrowableList(failure);
    if (causes.stream().anyMatch(fencingCheck)) {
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

  private static boolean isPersistenceFailure(Throwable failure) {
    return failure instanceof PersistenceException
        || failure instanceof org.apache.ibatis.exceptions.PersistenceException;
  }

  public static void persistOptimizerProcessPublication(
      NestedSqlSession session,
      long tableId,
      long processId,
      ActionDescriptor action,
      @Nullable OptimizingType type,
      TableVersionStamp effectivePin,
      TableActionPlan plan,
      List<TaskRuntime<? extends StagedTaskDescriptor<? extends BaseOptimizingInput, ?, ?>>> tasks,
      byte[] encodedInputs,
      long now) {
    getMapper(session, TableProcessMapper.class)
        .insertProcessWithActionClass(
            tableId,
            processId,
            "",
            ProcessStatus.RUNNING,
            type == null ? action.getActionName() : type.name(),
            "executing",
            ActionArbiter.OPTIMIZER_ENGINE,
            0,
            now,
            Collections.emptyMap(),
            Collections.emptyMap(),
            action.getActionClass().name());
    OptimizingProcessMapper mapper = getMapper(session, OptimizingProcessMapper.class);
    mapper.insertInternalProcessState(
        tableId,
        processId,
        baseVersion(effectivePin),
        changeVersion(effectivePin),
        plan.getFromSequence(),
        plan.getToSequence());
    mapper.insertTaskRuntimes(tasks);
    TaskFilesPersistence.persistEncodedTaskInputs(processId, encodedInputs);
  }

  public static void admitManagedOptimizingProcess(
      OptimizingGroupCoordinator group,
      TableControlEnvelope envelope,
      DefaultTableRuntime runtime,
      long processId,
      ActionDescriptor action,
      @Nullable OptimizingType type,
      TableVersionStamp effectivePin,
      boolean replanOnRecovery,
      List<ManagedTask> managed,
      boolean optimizing,
      Supplier<ManagedOptimizingProcess.CommitReadiness> commitReadiness,
      Runnable wakeUp,
      Runnable requireOwnership,
      boolean canceled,
      long now) {
    ManagedOptimizingProcess process =
        group.createProcess(
            envelope,
            processId,
            action.getActionClass(),
            type,
            action.getRequiredCapability(),
            runtime.isAllowPartialCommit(),
            replanOnRecovery,
            managed,
            optimizing ? commitReadiness : () -> ManagedOptimizingProcess.CommitReadiness.READY);
    ManagedOptimizingProcessView view =
        !optimizing
            ? null
            : new ManagedOptimizingProcessView(
                process, baseVersion(effectivePin), changeVersion(effectivePin), now, wakeUp);
    if (optimizing) {
      runtime.publishManagedProcess(view);
    }
    try {
      requireOwnership.run();
    } catch (RuntimeException lost) {
      if (optimizing) {
        runtime.detachOptimizingProcess(view);
      }
      process.detach();
      throw lost;
    }
    if (!group.admit(process, runtime, wakeUp, canceled)) {
      if (optimizing) {
        runtime.detachOptimizingProcess(view);
      }
      process.detach();
    } else if (canceled) {
      process.requestCancel(false);
      wakeUp.run();
    }
  }

  public static Map<CapabilityTag, List<TaskRuntime<?>>> groupPlannedTasksByCapability(
      List<? extends TaskRuntime<?>> tasks,
      CapabilityTag fallbackCapability,
      Runnable onTaskComplete) {
    Map<CapabilityTag, List<TaskRuntime<?>>> byCapability =
        tasks.stream()
            .filter(task -> task.getStatus() == TaskRuntime.Status.PLANNED)
            .collect(
                Collectors.groupingBy(
                    task -> {
                      Map<String, String> properties = task.getProperties();
                      String property =
                          properties == null ? null : properties.get(TaskProperties.CAPABILITY_TAG);
                      return property == null ? fallbackCapability : CapabilityTag.of(property);
                    }));
    byCapability
        .values()
        .forEach(
            batch ->
                batch.forEach(task -> task.getCompletedFuture().whenCompleted(onTaskComplete)));
    return byCapability;
  }

  public static void addPins(
      VersionPinStore pins,
      long tableId,
      long epoch,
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
                    tableId,
                    VersionPin.of(
                        processId, action.getActionClass(), domain, version, orderMillis, now),
                    epoch));
  }

  /** A diagnostic snapshot. Recheck termination independently before releasing protection. */
  public static final class RecoveryAnomaly {
    public enum Reason {
      MISSING_PROCESS_ROW,
      ENGINE_UNAVAILABLE,
      UNRESOLVED_LEGACY_ROW,
      ORPHANED_OPTIMIZER_ROW,
      ORPHANED_LOCAL_ROW,
      FOREIGN_LOCAL_HANDOFF
    }

    private final long tableId;
    private final long processId;
    private final Reason reason;

    private RecoveryAnomaly(long tableId, long processId, Reason reason) {
      this.tableId = tableId;
      this.processId = processId;
      this.reason = reason;
    }

    public long getTableId() {
      return tableId;
    }

    public long getProcessId() {
      return processId;
    }

    public Reason getReason() {
      return reason;
    }
  }

  /** Shared fenced recovery of persisted lifecycle evidence and remote attempts. */
  public static final class ProcessRecovery extends PersistentBase {
    private static final Logger LOG = LoggerFactory.getLogger(ProcessRecovery.class);
    private final VersionPinStore pins;
    private final ActionLaneStore lanes;
    private final CommitReceiptStore receipts;
    private final AsyncExternalActionTracker external;
    private final Function<String, ExecuteEngine> engines;
    private final Supplier<Configurations> config;
    private final BiPredicate<Long, Long> liveLocalWorker;

    public ProcessRecovery(
        VersionPinStore pins,
        ActionLaneStore lanes,
        CommitReceiptStore receipts,
        AsyncExternalActionTracker external,
        Function<String, ExecuteEngine> engines,
        Supplier<Configurations> config) {
      this(pins, lanes, receipts, external, engines, config, (id, pid) -> false);
    }

    /** The local worker lookup runs under the table fence and must not wait for worker exit. */
    public ProcessRecovery(
        VersionPinStore pins,
        ActionLaneStore lanes,
        CommitReceiptStore receipts,
        AsyncExternalActionTracker external,
        Function<String, ExecuteEngine> engines,
        Supplier<Configurations> config,
        BiPredicate<Long, Long> liveLocalWorker) {
      this.pins = pins;
      this.lanes = lanes;
      this.receipts = receipts;
      this.external = external;
      this.engines = engines;
      this.config = config;
      this.liveLocalWorker = Objects.requireNonNull(liveLocalWorker, "liveLocalWorker");
    }

    private static final int RECOVERY_PAGE_SIZE = 128;

    /** Inspect durable blockers without adopting attempts, loading task payloads or making RPCs. */
    public List<RecoveryAnomaly> inspectRecoveryAnomalies(
        long tableId,
        TableFormat format,
        @Nullable String localNodeKey,
        @Nullable String localIncarnationId) {
      TableRuntimeState saved =
          getAs(
              TableRuntimeMapper.class,
              mapper -> mapper.getCurrentState(tableId, TableTransitions.STATE_KEY));
      LifecycleCheckpoint current = saved == null ? null : TableTransitions.restoredCursor(saved);
      if (current == null || current.getProcessId() == 0) {
        // Use the same durable ownership evidence as restore, including checkpoint-less lanes.
        lanes.evictCache(tableId);
        pins.evictCache(tableId);
        receipts.evictCache(tableId);
        current = recoverCheckpoint(new TableControlEnvelope(tableId, (byte) 1));
      }
      long pid = current.getProcessId();
      List<RecoveryAnomaly> anomalies = new ArrayList<>();
      if (isActiveMaintenance(current)
          && getAs(TableProcessMapper.class, mapper -> mapper.getProcessMeta(pid)) == null) {
        anomalies.add(new RecoveryAnomaly(tableId, pid, Reason.MISSING_PROCESS_ROW));
      }
      long after = Long.MIN_VALUE;
      while (true) {
        long cursor = after;
        List<TableProcessMeta> page =
            getAs(
                TableProcessMapper.class,
                mapper ->
                    mapper.selectNonTerminalProcesses(
                        Collections.singletonList(tableId), tableId, cursor, RECOVERY_PAGE_SIZE));
        for (TableProcessMeta row : page) {
          after = row.getProcessId();
          ProcessChannelResolver.Resolution resolution = resolve(format, current, row);
          Reason reason = null;
          if (resolution.getOutcome() == ProcessChannelResolver.Outcome.UNRESOLVED) {
            reason = Reason.UNRESOLVED_LEGACY_ROW;
          } else if (resolution.getExecutionMode() == ExecutionMode.EXTERNAL_ASYNC_ENGINE) {
            if (!external.isTracked(tableId, after)
                && (external.isClosed() || lookupEngine(row.getExecutionEngine()) == null)) {
              reason = Reason.ENGINE_UNAVAILABLE;
            }
          } else if (resolution.getExecutionMode() == ExecutionMode.OPTIMIZER_TASKS) {
            if (after != pid) {
              reason = Reason.ORPHANED_OPTIMIZER_ROW;
            }
          } else if (resolution.getExecutionMode() == ExecutionMode.LOCAL_AMS_MAINTENANCE) {
            if (after != pid) {
              reason = Reason.ORPHANED_LOCAL_ROW;
            } else if (!current.isLocalGracefulReleased()
                && (!Objects.equals(localNodeKey, current.getLocalOwnerNodeKey())
                    || !Objects.equals(localIncarnationId, current.getLocalOwnerIncarnationId()))) {
              reason = Reason.FOREIGN_LOCAL_HANDOFF;
            }
          }
          if (reason != null) {
            anomalies.add(new RecoveryAnomaly(tableId, after, reason));
          }
        }
        if (page.size() < RECOVERY_PAGE_SIZE) {
          return Collections.unmodifiableList(anomalies);
        }
      }
    }

    /**
     * Operator override after independent verification that the worker cannot publish. The runtime
     * fence serializes this decision with recovery, cancellation and publication. Returns false
     * when the PID no longer owns any evidence on this table.
     */
    public boolean forceClearRecoveryAnomaly(
        long tableId, long expectedEpoch, long processId, String operatorReason) {
      if (operatorReason == null || operatorReason.codePoints().allMatch(Character::isWhitespace)) {
        throw new IllegalArgumentException("operatorReason must not be blank");
      }
      if (processId <= 0) {
        throw new IllegalArgumentException("processId must be positive");
      }
      if (NestedSqlSession.hasActiveSession()) {
        throw new IllegalStateException("Recovery override requires an independent transaction");
      }
      return new FencedTableTransaction()
          .execute(
              tableId,
              expectedEpoch,
              session ->
                  clearAnomalyOwned(session, tableId, expectedEpoch, processId, operatorReason));
    }

    private boolean clearAnomalyOwned(
        NestedSqlSession session,
        long tableId,
        long expectedEpoch,
        long processId,
        String operatorReason) {
      receipts.evictCache(tableId);
      CommitReceipt receipt = receipts.loadOrGetReceipt(tableId);
      boolean ownsReceipt = receipt.isBound() && receipt.getProcessId() == processId;
      if (ownsReceipt && receipt.isInFlight()) {
        throw new IllegalStateException(
            "Resolve IN_FLIGHT via FencedCommitCoordinator.forceResolveInFlightCommit");
      }
      TableProcessMapper processes = getMapper(session, TableProcessMapper.class);
      TableProcessMeta row = processes.getProcessMeta(processId);
      if (row != null && row.getTableId() != tableId) {
        return false;
      }
      TableRuntimeMapper runtime = getMapper(session, TableRuntimeMapper.class);
      TableRuntimeState saved = runtime.getCurrentState(tableId, TableTransitions.STATE_KEY);
      LifecycleCheckpoint current = saved == null ? null : TableTransitions.restoredCursor(saved);
      boolean ownsCursor = current != null && current.getProcessId() == processId;
      if (liveLocalWorker.test(tableId, processId)) {
        throw new IllegalStateException("Cannot force-clear a live local worker");
      }
      if (external != null && external.isTracked(tableId, processId)) {
        boolean cancelLatched =
            (row != null && row.getStatus() == ProcessStatus.CANCELING)
                || (ownsCursor && current.isCancelRequested());
        if (!cancelLatched) {
          throw new IllegalStateException("Cancel the tracked external process before force-clear");
        }
        session.afterCommit(() -> external.retireProcess(tableId, processId));
      }
      boolean active = row != null && !isTerminal(row.getStatus());
      pins.evictCache(tableId);
      lanes.evictCache(tableId);
      if (!active && !ownsCursor && !ownsReceipt && !hasProtection(tableId, processId)) {
        return false;
      }
      long now = System.currentTimeMillis();
      String message = "Recovery anomaly force-cleared by operator: " + operatorReason;
      if (active) {
        OwnerReconciler.updateProcess(session, row, ProcessStatus.CLOSED, now, message);
      }
      getMapper(session, OptimizingProcessMapper.class)
          .cancelUnfinishedTasksFenced(tableId, processId, now, message);
      if (ownsReceipt) {
        if (receipt.getState() == CommitReceipt.State.EMPTY) {
          receipts.markSealed(
              tableId,
              processId,
              receipt.getShardEpoch(),
              receipt.getCommitToken(),
              now,
              expectedEpoch);
        }
        receipts.clearTerminalReceipt(tableId, processId, receipt.getShardEpoch(), expectedEpoch);
      }
      releaseResources(tableId, processId, expectedEpoch);
      boolean clearedOwner = clearBindings(session, runtime, tableId, processId, expectedEpoch);
      boolean resetCursor =
          ownsCursor
              || (current != null
                  && current.getProcessId() == 0
                  && current.isLegacyRecoveryBarrierActive());
      // A legacy optimizing owner may predate the cursor. Never project over a sibling's cursor.
      boolean ownerWithoutCursor = clearedOwner && (current == null || current.getProcessId() == 0);
      if (resetCursor || ownerWithoutCursor) {
        boolean remaining =
            !processes
                .selectNonTerminalProcesses(
                    Collections.singletonList(tableId), tableId, Long.MIN_VALUE, 1)
                .isEmpty();
        if (resetCursor) {
          updateCheckpoint(
              runtime,
              tableId,
              saved,
              TableTransitions.recoveryPhase(current, ControlPhase.IDLE)
                  .withLegacyRecoveryBarrierActive(remaining));
        }
        if ((ownsCursor || (ownerWithoutCursor && !remaining))
            && OptimizingProjectionPolicy.allowStatusProjection(
                TableTransitions.actionClass(current, row))) {
          projectStatusCode(
              session, runtime, tableId, expectedEpoch, ControlPhase.IDLE, null, 0, null);
        }
      }
      session.afterCommit(
          () ->
              LOG.warn(
                  "Recovery anomaly force-cleared tableId={} processId={} epoch={} reason={}",
                  tableId,
                  processId,
                  expectedEpoch,
                  operatorReason.replace('\n', ' ').replace('\r', ' ')));
      return true;
    }

    private static boolean clearBindings(
        NestedSqlSession session,
        TableRuntimeMapper runtime,
        long tableId,
        long processId,
        long expectedEpoch) {
      boolean ownsOptimizingBinding =
          OwnerReconciler.ownerId(runtime.getCurrentState(tableId, OwnerReconciler.OWNER_KEY))
              == processId;
      if (ownsOptimizingBinding) {
        OwnerReconciler.clearOwner(session, tableId, processId);
      }
      // clearLocalWorkerBinding also deletes the table's exit receipt. Preserve a
      // sibling's exit.
      TableRuntimeState binding =
          runtime.getCurrentState(tableId, EpochShardCoordinator.LOCAL_WORKER_KEY);
      if (binding == null
          || EpochShardCoordinator.LocalExitReceipt.decode(binding.getStateValue()).processId
              == processId) {
        EpochShardCoordinator.clearLocalWorkerBinding(session, tableId, processId, expectedEpoch);
      }
      return ownsOptimizingBinding;
    }

    private static boolean isActiveMaintenance(LifecycleCheckpoint current) {
      return current.getProcessId() > 0
          && current.getMode() != ExecutionMode.OPTIMIZER_TASKS
          && TableTransitions.isMaintenance(current)
          && (current.getPhase() == ControlPhase.EXECUTING
              || current.getPhase() == ControlPhase.DRAINING);
    }

    private boolean hasProtection(long id, long pid) {
      return lanes.loadOrGetActiveLanes(id).stream().anyMatch(lane -> lane.getProcessId() == pid)
          || pins.loadOrGetActivePins(id).stream().anyMatch(pin -> pin.getProcessId() == pid);
    }

    /**
     * Scan every status even when the cursor is absent or idle. Only the barrier bit is durable.
     */
    public LifecycleCheckpoint restore(RecoveryContext table) {
      List<TableProcessMeta> remote = new ArrayList<>();
      LifecycleCheckpoint checkpoint =
          table.owned(session -> recoverUnified(table, session, remote));
      if (!checkpoint.getPhase().isCommitPhase()) {
        for (TableProcessMeta meta : remote) {
          recoverExternal(table, checkpoint, meta);
        }
      }
      return checkpoint;
    }

    private LifecycleCheckpoint recoverUnified(
        RecoveryContext table, NestedSqlSession session, List<TableProcessMeta> remote) {
      long id = table.envelope().getTableId();
      long epoch = table.envelope().getShardEpoch();
      // Invalidate again after acquiring the table fence. A previous attempt may have
      // completed while this controller was waiting for the row lock.
      lanes.evictCache(id);
      pins.evictCache(id);
      receipts.evictCache(id);
      TableRuntimeMapper runtime = getMapper(session, TableRuntimeMapper.class);
      TableProcessMapper processes = getMapper(session, TableProcessMapper.class);
      TableRuntimeState saved = runtime.getCurrentState(id, TableTransitions.STATE_KEY);
      LifecycleCheckpoint original =
          saved == null
              ? LifecycleCheckpoint.initial(table.envelope())
              : TableTransitions.restoredCursor(saved);
      LifecycleCheckpoint current = original;
      CommitReceipt receipt = receipts.loadOrGetReceipt(id);
      List<VersionPin> protectedVersions = pins.loadOrGetActivePins(id);
      long after = Long.MIN_VALUE;
      TableProcessMeta first = null;
      int count = 0;
      boolean unresolved = false;
      while (true) {
        List<TableProcessMeta> page =
            processes.selectNonTerminalProcesses(
                Collections.singletonList(id), id, after, RECOVERY_PAGE_SIZE);
        for (TableProcessMeta meta : page) {
          after = meta.getProcessId();
          count++;
          ProcessChannelResolver.Resolution resolution = resolve(table, original, meta);
          if (resolution.getOutcome() == ProcessChannelResolver.Outcome.UNRESOLVED) {
            unresolved = true;
            LOG.warn("Unresolved lifecycle process {} on table {}", after, id);
            continue;
          }
          if (resolution.getExecutionMode() == ExecutionMode.EXTERNAL_ASYNC_ENGINE) {
            remote.add(meta);
          }
          // A single owner with durable attempt evidence takes precedence over legacy rows.
          if (first == null
              || after == original.getProcessId()
              || (first.getProcessId() != original.getProcessId()
                  && resolution.getExecutionMode() != ExecutionMode.EXTERNAL_ASYNC_ENGINE)) {
            first = meta;
          }
        }
        if (page.size() < RECOVERY_PAGE_SIZE) {
          break;
        }
      }
      if (receipt.isInFlight()) {
        current =
            current.getProcessId() == receipt.getProcessId()
                    && current.getMode() == ExecutionMode.OPTIMIZER_TASKS
                ? TableTransitions.recoveryPhase(current, ControlPhase.RECONCILING_COMMIT)
                : recoverCheckpoint(table.envelope());
      } else {
        if (current.getPhase() == ControlPhase.PLANNING
            || (current.getPhase() == ControlPhase.IDLE && current.getProcessId() > 0)) {
          TableProcessMeta owner = processes.getProcessMeta(current.getProcessId());
          if (owner == null
              && (!receipt.isBound() || receipt.getProcessId() != current.getProcessId())) {
            releaseResources(table, current.getProcessId());
            table.reevaluate();
          }
          current = TableTransitions.recoveryPhase(current, ControlPhase.IDLE);
        }
        if (current.getProcessId() > 0 && TableTransitions.isMaintenance(current)) {
          TableProcessMeta owner = processes.getProcessMeta(current.getProcessId());
          boolean missingOwner =
              owner == null
                  && (!receipt.isBound() || receipt.getProcessId() != current.getProcessId());
          if (missingOwner
              && isActiveMaintenance(current)
              && hasProtection(id, current.getProcessId())) {
            // A lost process row is not evidence of worker exit. Keep the PID across restarts.
            current = TableTransitions.recoveryPhase(current, ControlPhase.DRAINING);
            unresolved = true;
          } else if (isTerminalOwner(id, owner)
              || (missingOwner && current.getMode() != ExecutionMode.OPTIMIZER_TASKS)) {
            releaseResources(table, current.getProcessId());
            if (missingOwner) {
              table.reevaluate();
            }
            current = TableTransitions.recoveryPhase(current, ControlPhase.IDLE);
          }
        }
        if (current.getProcessId() == 0
            && (receipt.isBound() || !lanes.loadOrGetActiveLanes(id).isEmpty())) {
          current = recoverCheckpoint(table.envelope());
          TableProcessMeta owner = processes.getProcessMeta(current.getProcessId());
          if (!receipt.isBound() && owner == null && isActiveMaintenance(current)) {
            current = TableTransitions.recoveryPhase(current, ControlPhase.DRAINING);
            unresolved = true;
          } else if (!receipt.isBound()
              && (isTerminalOwner(id, owner)
                  || (owner == null && current.getMode() != ExecutionMode.OPTIMIZER_TASKS))) {
            releaseResources(table, current.getProcessId());
            if (owner == null) {
              table.reevaluate();
            }
            current = TableTransitions.recoveryPhase(original, ControlPhase.IDLE);
          }
        }
        if (current.getProcessId() == 0 && first != null) {
          if (resolve(table, current, first).getExecutionMode() == ExecutionMode.OPTIMIZER_TASKS) {
            // An orphaned process row or pin alone is not an optimizer ownership grant.
            // Keep the barrier until the managed owner provides evidence or terminates.
            unresolved = true;
          } else {
            current = recoveredProcess(table, current, first, protectedVersions);
          }
        }
        if (current.getProcessId() > 0
            && current.getMode() == ExecutionMode.OPTIMIZER_TASKS
            && current.getPhase() == ControlPhase.EXECUTING
            && table.missingManagedProcess(current.getProcessId())) {
          current = TableTransitions.recoveryPhase(current, ControlPhase.DRAINING);
        }
      }
      // Pins are retention evidence, not permission to finalize an unknown owner.
      Set<Long> verified = new HashSet<>();
      for (VersionPin pin : protectedVersions) {
        long pid = pin.getProcessId();
        if (pid != current.getProcessId() && verified.add(pid)) {
          TableProcessMeta owner = processes.getProcessMeta(pid);
          if (isTerminalOwner(id, owner) && (!receipt.isBound() || receipt.getProcessId() != pid)) {
            pins.removePin(id, pid, epoch);
          }
        }
      }
      boolean barrier =
          unresolved
              || count > 1
              || (count > 0
                  && (original.isLegacyRecoveryBarrierActive()
                      || current.getProcessId() == 0
                      || (first != null && first.getProcessId() != current.getProcessId())));
      if (current.isLegacyRecoveryBarrierActive() != barrier) {
        current = current.withLegacyRecoveryBarrierActive(barrier);
      }
      if (current == original) {
        return original;
      }
      current = current.withActionSchedules(original.getActionSchedules());
      if (current.encode().equals(original.encode())) {
        return original;
      }
      updateCheckpoint(runtime, id, saved, current);
      if (original.getPhase() == ControlPhase.PLANNING
          && current.getPhase() == ControlPhase.IDLE
          && original.getAction() != null
          && OptimizingProjectionPolicy.allowStatusProjection(
              original.getAction().getActionClass())) {
        TableControlEnvelope envelope = table.envelope();
        projectStatusCode(session, runtime, id, epoch, ControlPhase.IDLE, null, 0, envelope);
        session.afterCommit(() -> envelope.projectOptimizingState(ControlPhase.IDLE, null, 0));
      }
      return LifecycleCheckpoint.decode(runtime.getCurrentState(id, TableTransitions.STATE_KEY));
    }

    private boolean isTerminalOwner(long tableId, TableProcessMeta row) {
      return row != null && row.getTableId() == tableId && isTerminal(row.getStatus());
    }

    private static ProcessChannelResolver.Resolution resolve(
        RecoveryContext table, LifecycleCheckpoint checkpoint, TableProcessMeta meta) {
      return resolve(table.runtime().getFormat(), checkpoint, meta);
    }

    private static ProcessChannelResolver.Resolution resolve(
        TableFormat format, LifecycleCheckpoint checkpoint, TableProcessMeta meta) {
      return ProcessChannelResolver.resolve(
          meta,
          format,
          checkpoint.getProcessId() == meta.getProcessId()
              ? checkpoint.toRecoveryEvidence(meta.getRetryNumber())
              : ProcessRecoveryEvidence.none());
    }

    private static LifecycleCheckpoint recoveredProcess(
        RecoveryContext table,
        LifecycleCheckpoint base,
        TableProcessMeta meta,
        List<VersionPin> protectedVersions) {
      ProcessChannelResolver.Resolution resolution = resolve(table, base, meta);
      ExecutionMode mode = resolution.getExecutionMode();
      TableActionClass actionClass = resolution.getActionClass();
      ActionDescriptor action =
          ActionDescriptor.builder(
                  actionClass,
                  meta.getProcessType(),
                  actionClass.isOptimizingLane()
                      ? ActionUrgency.REWRITE
                      : ActionUrgency.NORMAL_MAINTENANCE)
              .build();
      long pid = meta.getProcessId();
      LifecycleCheckpoint recovered =
          TableTransitions.recoveredCursor(
              base,
              mode == ExecutionMode.EXTERNAL_ASYNC_ENGINE
                  ? ControlPhase.EXECUTING
                  : ControlPhase.DRAINING,
              pid,
              action,
              recoverPinnedVersion(protectedVersions, pid),
              mode);
      return recovered.withCancelRequested(meta.getStatus() == ProcessStatus.CANCELING);
    }

    private void releaseResources(RecoveryContext table, long pid) {
      releaseResources(table.envelope().getTableId(), pid, table.envelope().getShardEpoch());
    }

    private void releaseResources(long id, long pid, long epoch) {
      if (lanes.loadOrGetActiveLanes(id).stream().anyMatch(lane -> lane.getProcessId() == pid)) {
        lanes.removeLane(id, pid, epoch);
      }
      if (pins.loadOrGetActivePins(id).stream().anyMatch(pin -> pin.getProcessId() == pid)) {
        pins.removePin(id, pid, epoch);
      }
    }

    /**
     * Legacy runtime initialization can delete unknown state keys. Rebuild the cursor from the
     * control rows it preserves, using drain for work whose planning details were lost.
     */
    public LifecycleCheckpoint recoverCheckpoint(TableControlEnvelope envelope) {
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
        return TableTransitions.recoveredCursor(
            initial,
            recovery,
            processId,
            descriptor(lane),
            recoverPinnedVersion(activePins, processId),
            ExecutionMode.OPTIMIZER_TASKS);
      }
      if (!activeLanes.isEmpty()) {
        ActionLaneEntry lane = activeLanes.get(0);
        long processId = lane.getProcessId();
        String engine = lane.getExecutionEngine();
        ExecutionMode mode =
            ActionArbiter.OPTIMIZER_ENGINE.equalsIgnoreCase(engine)
                ? ExecutionMode.OPTIMIZER_TASKS
                : ActionArbiter.LOCAL_AMS_ENGINE.equalsIgnoreCase(engine)
                        || "local".equalsIgnoreCase(engine)
                    ? ExecutionMode.LOCAL_AMS_MAINTENANCE
                    : ExecutionMode.EXTERNAL_ASYNC_ENGINE;
        return TableTransitions.recoveredCursor(
            initial,
            mode == ExecutionMode.EXTERNAL_ASYNC_ENGINE
                ? ControlPhase.EXECUTING
                : ControlPhase.DRAINING,
            processId,
            descriptor(lane),
            recoverPinnedVersion(activePins, processId),
            mode);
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

    public ExecuteEngine lookupEngine(String name) {
      try {
        return engines.apply(name);
      } catch (RuntimeException unavailable) {
        LOG.warn("Execution engine {} unavailable", name, unavailable);
        return null;
      }
    }

    public void recoverExternal(
        RecoveryContext table, LifecycleCheckpoint checkpoint, TableProcessMeta meta) {
      recoverExternalHandle(table, checkpoint, meta);
    }

    @Nullable
    public Reason recoverExternalHandle(
        RecoveryContext table, LifecycleCheckpoint checkpoint, TableProcessMeta meta) {
      if (external.isTracked(meta.getTableId(), meta.getProcessId())) {
        return null;
      }
      ProcessChannelResolver.Resolution resolution = resolve(table, checkpoint, meta);
      if (resolution.getExecutionMode() != ExecutionMode.EXTERNAL_ASYNC_ENGINE
          || resolution.getOutcome() == ProcessChannelResolver.Outcome.UNRESOLVED) {
        return Reason.UNRESOLVED_LEGACY_ROW;
      }
      ExecuteEngine engine = lookupEngine(meta.getExecutionEngine());
      if (engine == null) {
        return Reason.ENGINE_UNAVAILABLE;
      }
      // A concurrent adopter may win registration. A closed or saturated tracker can refuse it.
      return registerExternal(table, checkpoint, meta, engine, true)
              || external.isTracked(meta.getTableId(), meta.getProcessId())
          ? null
          : Reason.ENGINE_UNAVAILABLE;
    }

    /** No plugin construction, plan re-evaluation or completion hook is needed for polling. */
    public void trackExternal(
        RecoveryContext table,
        LifecycleCheckpoint checkpoint,
        TableProcessMeta meta,
        ExecuteEngine engine,
        boolean adopt) {
      registerExternal(table, checkpoint, meta, engine, adopt);
    }

    private boolean registerExternal(
        RecoveryContext table,
        LifecycleCheckpoint checkpoint,
        TableProcessMeta meta,
        ExecuteEngine engine,
        boolean adopt) {
      table.requireOwnership();
      long id = table.envelope().getTableId();
      long pid = meta.getProcessId();
      Action action = Action.register(meta.getProcessType());
      DefaultTableProcessStore store =
          new DefaultTableProcessStore(
              pid,
              table.runtime(),
              meta,
              action,
              config.get().get(AmoroManagementConf.LIFECYCLE_REMOTE_MAINTENANCE_MAX_RETRY_COUNT));
      TableProcess proxy =
          new TableProcess(table.runtime(), engine) {
            @Override
            public Action getAction() {
              return action;
            }

            @Override
            public Map<String, String> getProcessParameters() {
              return store.getProcessParameters();
            }

            @Override
            public Map<String, String> getSummary() {
              return store.getSummary();
            }
          };
      ExternalAttempt delegate = new ExternalAttempt(table, checkpoint, store);
      AsyncExternalActionTracker.CompletionCallback completion =
          (tableId, processId, status) -> table.wakeUp();
      return adopt
          ? external.adoptRecovered(id, pid, proxy, store, engine, delegate, completion)
          : external.trackAndSubmit(id, pid, proxy, store, engine, delegate, completion);
    }

    /**
     * A handle owns exactly one PID. A sibling can never consume the cursor owner's submit intent.
     */
    private final class ExternalAttempt
        implements AsyncExternalActionTracker.FencedAttemptDelegate {
      private final RecoveryContext table;
      private final DefaultTableProcessStore store;
      private final long id;
      private final long pid;
      private LifecycleCheckpoint snapshot;

      private ExternalAttempt(
          RecoveryContext table, LifecycleCheckpoint checkpoint, DefaultTableProcessStore store) {
        this.table = table;
        this.store = store;
        this.id = store.getTableId();
        this.pid = store.getProcessId();
        this.snapshot = checkpoint;
      }

      private boolean canRetry(TableProcessMeta row) {
        try {
          return table.enabled(row);
        } catch (RuntimeException unavailable) {
          // An unloaded handler must not prevent a durable remote result from settling.
          LOG.warn("Cannot verify retry eligibility for process {}", pid, unavailable);
          return false;
        }
      }

      @Override
      public LifecycleCheckpoint checkpoint() {
        return snapshot;
      }

      private long scheduleIntervalMillis(ActionDescriptor action) {
        if (action == null) {
          return 0L;
        }
        try {
          return table.scheduleIntervalMillis(action);
        } catch (RuntimeException unavailable) {
          LOG.warn("Cannot resolve schedule interval for process {}", pid, unavailable);
          return 0L;
        }
      }

      @Override
      public AttemptUpdate commit(
          int expectedRetryNumber, Function<AttemptGuard, AttemptUpdate> decide) {
        return table.owned(
            session -> {
              TableProcessMapper mapper = getMapper(session, TableProcessMapper.class);
              TableRuntimeMapper runtime = getMapper(session, TableRuntimeMapper.class);
              TableRuntimeState saved = runtime.getCurrentState(id, TableTransitions.STATE_KEY);
              if (saved == null) {
                return null;
              }
              LifecycleCheckpoint locked = LifecycleCheckpoint.decode(saved);
              boolean owner =
                  locked.getProcessId() == pid
                      && locked.getMode() == ExecutionMode.EXTERNAL_ASYNC_ENGINE;
              TableProcessMeta row = mapper.getProcessMeta(pid);
              if (row == null
                  || row.getTableId() != id
                  || row.getRetryNumber() != expectedRetryNumber) {
                return null;
              }
              // A concurrent cancel can settle the cursor and release ownership in the same commit.
              if (isTerminal(row.getStatus())) {
                session.afterCommit(() -> store.syncFromPersisted(row));
                return null;
              }
              if ((!owner && !locked.isLegacyRecoveryBarrierActive())
                  || resolve(table, locked, row).getExecutionMode()
                      != ExecutionMode.EXTERNAL_ASYNC_ENGINE) {
                return null;
              }
              store.syncFromPersisted(row);
              snapshot = locked;
              boolean cancel =
                  row.getStatus() == ProcessStatus.CANCELING
                      || table.canceled(pid)
                      || (owner
                          && (locked.isCancelRequested()
                              || (!locked.isLegacyRecoveryBarrierActive()
                                  && locked.getPhase() == ControlPhase.DRAINING)));
              boolean enabled = owner && !locked.isLegacyRecoveryBarrierActive() && canRetry(row);
              AttemptUpdate update =
                  decide.apply(
                      new AttemptGuard(
                          cancel,
                          enabled,
                          table.dropping(),
                          config
                              .get()
                              .get(
                                  AmoroManagementConf.LIFECYCLE_REMOTE_MAINTENANCE_MAX_RETRY_COUNT),
                          config
                              .get()
                              .get(AmoroManagementConf.LIFECYCLE_REMOTE_MAINTENANCE_RETRY_DELAY)
                              .toMillis()));
              if (update == null) {
                return null;
              }
              boolean terminal = isTerminal(update.getStatus());
              long now = System.currentTimeMillis();
              if (mapper.updateProcessIfVersion(
                      id,
                      pid,
                      update.getExternalId(),
                      update.getStatus(),
                      update.getProcessStage(),
                      update.getRetryNumber(),
                      terminal ? now : 0L,
                      update.getMessage(),
                      row.getProcessParameters(),
                      update.getSummary(),
                      row.getStateVersion())
                  != 1) {
                throw new RuntimeStateConflictException(id, "table_process");
              }
              if (terminal) {
                writeCleanupWatermark(table, session, update);
                lanes.evictCache(id);
                pins.evictCache(id);
                releaseResources(table, pid);
              }
              LifecycleCheckpoint next = owner ? update.applyTo(locked) : locked;
              if (owner && locked.isLegacyRecoveryBarrierActive() && !locked.isCancelRequested()) {
                next = next.withCancelRequested(false);
              }
              if (owner && terminal) {
                boolean success = update.getStatus() == ProcessStatus.SUCCESS;
                boolean canceledTerminal =
                    cancel
                        || update.getStatus() == ProcessStatus.CANCELED
                        || update.getStatus() == ProcessStatus.KILLED;
                next = TableTransitions.settleAttempt(locked, success || canceledTerminal);
                if (locked.getAction() != null) {
                  String key = LifecycleCheckpoint.actionKey(locked.getAction());
                  ActionScheduleState prior = locked.getActionSchedules().get(key);
                  if (success) {
                    long intervalMs = scheduleIntervalMillis(locked.getAction());
                    long nextDueAtMs = intervalMs > 0L ? now + intervalMs : 0L;
                    next =
                        next.withActionSchedule(
                            key, ActionArbiter.onExecutionSucceeded(prior, now, nextDueAtMs));
                  } else if (!canceledTerminal) {
                    next =
                        next.withActionSchedule(
                            key,
                            ActionArbiter.onExecutionBackedOff(
                                prior,
                                now
                                    + config
                                        .get()
                                        .get(
                                            AmoroManagementConf
                                                .LIFECYCLE_REMOTE_MAINTENANCE_RETRY_DELAY)
                                        .toMillis()));
                  }
                }
              }
              if (terminal
                  && (owner || locked.getProcessId() == 0)
                  && locked.isLegacyRecoveryBarrierActive()
                  && mapper
                      .selectNonTerminalProcesses(
                          Collections.singletonList(id), id, Long.MIN_VALUE, 1)
                      .isEmpty()) {
                next = next.withLegacyRecoveryBarrierActive(false);
              }
              if (next != locked) {
                updateCheckpoint(runtime, id, saved, next);
              }
              LifecycleCheckpoint committed = next;
              TableProcessMeta persisted = mapper.getProcessMeta(pid);
              session.afterCommit(
                  () -> {
                    snapshot = committed;
                    store.syncFromPersisted(persisted);
                  });
              return update;
            });
      }
    }

    private static void writeCleanupWatermark(
        RecoveryContext table, NestedSqlSession session, AttemptUpdate update) {
      Long timestamp = update.getEffectiveTimestampMillis();
      if (timestamp == null) {
        return;
      }
      Function<TableCleanupState, TableCleanupState> advance =
          previous -> {
            TableCleanupState next =
                new TableCleanupState()
                    .setLastSnapshotsExpiringTime(previous.getLastSnapshotsExpiringTime())
                    .setLastOrphanFilesCleanTime(previous.getLastOrphanFilesCleanTime())
                    .setLastDanglingDeleteFilesCleanTime(
                        previous.getLastDanglingDeleteFilesCleanTime())
                    .setLastDataExpiringTime(previous.getLastDataExpiringTime());
            switch (update.getCleanupTimestampField()) {
              case LAST_SNAPSHOTS_EXPIRING_TIME:
                return next.setLastSnapshotsExpiringTime(
                    Math.max(timestamp, previous.getLastSnapshotsExpiringTime()));
              case LAST_ORPHAN_FILES_CLEAN_TIME:
                return next.setLastOrphanFilesCleanTime(
                    Math.max(timestamp, previous.getLastOrphanFilesCleanTime()));
              case LAST_DANGLING_DELETE_FILES_CLEAN_TIME:
                return next.setLastDanglingDeleteFilesCleanTime(
                    Math.max(timestamp, previous.getLastDanglingDeleteFilesCleanTime()));
              case LAST_DATA_EXPIRING_TIME:
                return next.setLastDataExpiringTime(
                    Math.max(timestamp, previous.getLastDataExpiringTime()));
              default:
                throw new IllegalArgumentException("Unknown cleanup directive");
            }
          };
      if (table.runtime() instanceof DefaultTableRuntime
          && ((DefaultTableRuntime) table.runtime()).store() instanceof DefaultTableRuntimeStore) {
        ((DefaultTableRuntime) table.runtime())
            .writeManagedState(session, TableCleanupState.KEY, advance);
        return;
      }
      long id = table.envelope().getTableId();
      String key = TableCleanupState.KEY.getKey();
      TableRuntimeMapper mapper = getMapper(session, TableRuntimeMapper.class);
      TableRuntimeState state = mapper.getCurrentState(id, key);
      TableCleanupState previous =
          state == null
              ? new TableCleanupState()
              : TableCleanupState.KEY.deserialize(state.getStateValue());
      String value = TableCleanupState.KEY.serialize(advance.apply(previous));
      if (state == null) {
        mapper.saveState(id, key, value);
      } else if (mapper.setStateValueIfVersion(id, key, state.getStateVersion(), value) != 1) {
        throw new RuntimeStateConflictException(id, key);
      }
    }

    public List<TaskRuntime<? extends StagedTaskDescriptor<? extends BaseOptimizingInput, ?, ?>>>
        loadTasks(long tableId, long processId) {
      List<TaskRuntime<? extends StagedTaskDescriptor<? extends BaseOptimizingInput, ?, ?>>> tasks =
          getAs(
              OptimizingProcessMapper.class,
              mapper -> mapper.selectTaskRuntimes(tableId, processId));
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

    public List<StagedTaskDescriptor<?, ?, ?>> successfulCommitTasks(long tableId, long processId) {
      return loadTasks(tableId, processId).stream()
          .filter(task -> task.getStatus() == TaskRuntime.Status.SUCCESS)
          .map(TaskRuntime::getTaskDescriptor)
          .collect(Collectors.toList());
    }

    public Optional<TableOptimizingCommitter> loadRecoveryCommitter(
        FormatLifecyclePlugin plugin,
        TableControlEnvelope envelope,
        LifecycleCheckpoint current,
        TableProcessMeta process,
        AmoroTable<?> target,
        CommitReceipt receipt,
        boolean requiresCommit,
        OptimizingType optimizingType) {
      if (!plugin.supportsRecoveryCommitReplay()
          || current.getAction() == null
          || !requiresCommit
          || process == null) {
        return Optional.empty();
      }
      OptimizingType type = optimizingType != null ? optimizingType : optimizingType(process);
      if (type == null || plugin.supportsReplanOnRecovery(() -> target, type)) {
        return Optional.empty();
      }
      OptimizingProcessState state =
          getAs(
              OptimizingProcessMapper.class,
              mapper -> mapper.getProcessState(current.getProcessId()));
      if (state == null) {
        return Optional.empty();
      }
      List<StagedTaskDescriptor<?, ?, ?>> tasks =
          successfulCommitTasks(envelope.getTableId(), current.getProcessId());
      if (tasks.isEmpty()
          || tasks.stream().anyMatch(task -> task.getInput() == null || task.getOutput() == null)) {
        return Optional.empty();
      }
      String token = receipt.getCommitToken();
      if (!plugin.recoveryCommitToken(tasks).map(token::equals).orElse(true)) {
        return Optional.empty();
      }
      return plugin.createCommitter(
          commitContext(target, current, envelope.getShardEpoch(), token, state, tasks));
    }
  }
}
