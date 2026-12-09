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

import org.apache.amoro.controlplane.spi.ActionDescriptor;
import org.apache.amoro.controlplane.spi.CapabilityTag;
import org.apache.amoro.controlplane.spi.CommitReceipt;
import org.apache.amoro.controlplane.spi.FormatLifecyclePlugin;
import org.apache.amoro.controlplane.spi.LegacyProcessFactoryBridge;
import org.apache.amoro.controlplane.spi.TableActionClass;
import org.apache.amoro.exception.RuntimeStateConflictException;
import org.apache.amoro.optimizing.OptimizingType;
import org.apache.amoro.process.ProcessStatus;
import org.apache.amoro.server.controlplane.commit.FencedCommitCoordinator.CommitOutcome;
import org.apache.amoro.server.controlplane.envelope.ControlPhase;
import org.apache.amoro.server.controlplane.envelope.TableControlEnvelope;
import org.apache.amoro.server.controlplane.persistence.CommitReceiptStore;
import org.apache.amoro.server.controlplane.reconcile.TableTransitions;
import org.apache.amoro.server.controlplane.scheduler.SingleFlightMailBoxScheduler;
import org.apache.amoro.server.optimizing.OptimizingStatus;
import org.apache.amoro.server.optimizing.TaskRuntime;
import org.apache.amoro.server.persistence.NestedSqlSession;
import org.apache.amoro.server.persistence.OptimizingPayloadCodec;
import org.apache.amoro.server.persistence.OptimizingPayloadCodec.PayloadLimitException;
import org.apache.amoro.server.persistence.OptimizingPayloadException;
import org.apache.amoro.server.persistence.PersistenceFailureReporter;
import org.apache.amoro.server.persistence.PersistentBase;
import org.apache.amoro.server.persistence.TableRuntimeMeta;
import org.apache.amoro.server.persistence.TableRuntimeState;
import org.apache.amoro.server.persistence.TaskFilesPersistence;
import org.apache.amoro.server.persistence.mapper.OptimizingProcessMapper;
import org.apache.amoro.server.persistence.mapper.TableProcessMapper;
import org.apache.amoro.server.persistence.mapper.TableRuntimeMapper;
import org.apache.amoro.server.process.TableProcessMeta;
import org.apache.amoro.server.table.DefaultTableRuntime;
import org.apache.amoro.server.table.DefaultTableRuntimeStore;
import org.apache.amoro.server.table.FullCompactionCompletion;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import java.util.function.LongSupplier;
import java.util.function.Supplier;
import java.util.function.ToLongFunction;

/** Adopts durable optimizing work before making its attempts visible to optimizers. */
public final class OptimizingRecoveryCoordinator extends PersistentBase {
  public enum Route {
    NONE,
    RUNNING,
    COMMIT,
    RECOVERY_REPLAY,
    PROBE,
    DRAIN,
    LEGACY,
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
        OptimizingType resolvedType = null;
        try {
          resolvedType = OptimizingType.valueOf(process.getProcessType());
        } catch (IllegalArgumentException ignored) {
        }
        TableTransitions.recordRecoveredCommitCompletion(
            sorterView,
            pid,
            resolvedType,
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
    OptimizingType type;
    try {
      type = OptimizingType.valueOf(process.getProcessType());
    } catch (IllegalArgumentException unknownType) {
      if (plugin instanceof LegacyProcessFactoryBridge) {
        return Outcome.of(Route.LEGACY, false);
      }
      throw unknownType;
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
                        action == null ? TableActionClass.REWRITE_DATA : action.getActionClass(),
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

  private static void persistTerminalManagedCompletion(
      NestedSqlSession session,
      long tableId,
      long pid,
      TableProcessMeta process,
      DefaultTableRuntime sorterView) {
    OptimizingType type;
    try {
      type = OptimizingType.valueOf(process.getProcessType());
    } catch (IllegalArgumentException unknown) {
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
}
