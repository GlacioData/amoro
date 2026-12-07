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
import org.apache.amoro.server.persistence.OptimizingPayloadCodec.PayloadLimitException;
import org.apache.amoro.server.persistence.OptimizingPayloadException;
import org.apache.amoro.server.persistence.PersistentBase;
import org.apache.amoro.server.persistence.TableRuntimeState;
import org.apache.amoro.server.persistence.mapper.OptimizingProcessMapper;
import org.apache.amoro.server.persistence.mapper.TableProcessMapper;
import org.apache.amoro.server.persistence.mapper.TableRuntimeMapper;
import org.apache.amoro.server.process.TableProcessMeta;
import org.apache.amoro.server.table.DefaultTableRuntime;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import java.util.function.LongSupplier;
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
    TableRuntimeState state =
        getAs(
            TableRuntimeMapper.class,
            mapper -> mapper.getState(tableId, TableTransitions.STATE_KEY));
    long pid =
        state == null
            ? getAs(
                TableRuntimeMapper.class,
                mapper ->
                    OwnerReconciler.ownerId(mapper.getState(tableId, OwnerReconciler.OWNER_KEY)))
            : TableTransitions.persistedProcessId(state);
    if (pid == 0 || envelope.isDetached()) {
      return new Result(Route.NONE, 0, epoch, 0);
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
      Route route =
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
              () -> scheduler.wakeUp(envelope, 0));
      synchronized (gate) {
        gate.failures = 0;
        gate.retryAt = 0;
        gate.replay = route == Route.RECOVERY_REPLAY;
      }
      if (route != Route.RECOVERY_REPLAY) {
        gates.remove(key, gate);
      }
      return new Result(route, pid, epoch, 0);
    } catch (RuntimeException failure) {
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

  private Route recoverOwned(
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
      Runnable wakeup) {
    long tableId = envelope.getTableId();
    TableProcessMeta process =
        getAs(TableProcessMapper.class, mapper -> mapper.getProcessMeta(pid));
    if (process == null
        || process.getTableId() != tableId
        || !owns(envelope, epoch, generation, group)) {
      return Route.NONE;
    }
    ControlPhase previous =
        state == null
            ? getAs(
                TableRuntimeMapper.class,
                mapper ->
                    OptimizingStatus.COMMITTING.getCode()
                            == mapper.selectRuntime(tableId).getStatusCode()
                        ? ControlPhase.COMMITTING
                        : ControlPhase.EXECUTING)
            : TableTransitions.persistedPhase(state);
    boolean canceled = state != null && TableTransitions.persistedCancellation(state);
    receipts.evictCache(tableId);
    CommitReceipt receipt = receipts.loadOrGetReceipt(tableId);
    if (!OwnerReconciler.isActive(process.getStatus())) {
      finalizer.settle(envelope, pid, epoch, process.getStatus(), null, () -> {});
      return Route.CLOSED;
    }
    if (receipt.isInFlight()) {
      return Route.PROBE;
    }
    OptimizingType type;
    try {
      type = OptimizingType.valueOf(process.getProcessType());
    } catch (IllegalArgumentException unknownType) {
      if (plugin instanceof LegacyProcessFactoryBridge) {
        return Route.LEGACY;
      }
      throw unknownType;
    }
    boolean replan = plugin.supportsReplanOnRecovery(type);
    boolean replay =
        previous == ControlPhase.COMMITTING
            && plugin.supportsRecoveryCommitReplay()
            && (state == null
                ? !receipt.isBound()
                : TableTransitions.persistedRecoveryReplay(state));
    if (previous == ControlPhase.DRAINING
        || (replan && !replay)
        || (canceled && (!allowPartial || replan))) {
      ProcessStatus status =
          previous == ControlPhase.DRAINING && state != null
              ? TableTransitions.persistedOutcome(state)
              : ProcessStatus.CLOSED;
      if (previous != ControlPhase.DRAINING
          && !finalizer.checkpointRecoveryDrain(envelope, pid, epoch, type, status)) {
        return Route.PROBE;
      }
      return drain(envelope, epoch, pid, status, "Optimizing work must be replanned");
    }
    List<TaskRuntime<?>> tasks;
    try {
      tasks = loader.load(tableId, pid);
    } catch (RuntimeException failure) {
      if (isCorrupted(failure)) {
        return drain(
            envelope,
            epoch,
            pid,
            ProcessStatus.CLOSED,
            "Persisted optimizing payload is unreadable");
      }
      throw failure;
    }
    RecoveryTasks recovered = new RecoveryTasks(tasks, retainedBytes);
    ControlPhase phase = recovered.phase(previous, canceled, allowPartial && !replan);
    ProcessStatus outcome = recovered.outcome(phase, previous, canceled);
    if (!owns(envelope, epoch, generation, group)) {
      return Route.NONE;
    }
    if (phase == ControlPhase.DRAINING) {
      if (!finalizer.checkpointRecoveryDrain(envelope, pid, epoch, type, outcome)) {
        return Route.PROBE;
      }
      return drain(envelope, epoch, pid, outcome, "Recovered tasks cannot be committed");
    }

    if (phase == ControlPhase.EXECUTING && loadPersistedInputs) {
      try {
        recovered.restoreInputs(pid);
      } catch (RuntimeException failure) {
        if (isCorrupted(failure)) {
          return drain(
              envelope, epoch, pid, ProcessStatus.CLOSED, "Persisted task input is unreadable");
        }
        throw failure;
      }
    }
    long bytes = phase == ControlPhase.EXECUTING ? recovered.retainedBytes() : 0;
    if (!budget.reservePayload(tableId, generation, bytes)) {
      if (!owns(envelope, epoch, generation, group)) {
        return Route.NONE;
      }
      throw new IllegalStateException("Recovery payload exceeds available planning memory");
    }
    boolean registered = false;
    try {
      if (!owns(envelope, epoch, generation, group)) {
        return Route.NONE;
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
                        TableActionClass.REWRITE_DATA,
                        type,
                        capability,
                        allowPartial,
                        replan,
                        quota,
                        budget,
                        adoptedTasks,
                        decode);
                if (phase == ControlPhase.COMMITTING) {
                  receipts.evictCache(tableId);
                  CommitReceipt current = receipts.loadOrGetReceipt(tableId);
                  if (!current.isBound()) {
                    receipts.bindEmpty(
                        tableId, CommitReceipt.empty(pid, epoch, clock.getAsLong()), epoch);
                  } else if (current.isInFlight()
                      || current.getProcessId() != pid
                      || current.getState() != CommitReceipt.State.EMPTY) {
                    throw new RuntimeStateConflictException(tableId, CommitReceiptStore.STATE_KEY);
                  }
                }
                if (!owns(envelope, epoch, generation, group)) {
                  throw new RuntimeStateConflictException(tableId, TableTransitions.STATE_KEY);
                }
                TableTransitions.writeManagedPhase(
                    session, managed, phase, canceled, outcome, replay);
                return managed;
              });
      if (adopted == null || !owns(envelope, epoch, generation, group)) {
        return Route.NONE;
      }
      registered = ring.register(registration, adopted, phase, canceled, sorterView, wakeup);
      return registered ? routeFor(phase, replay) : Route.NONE;
    } finally {
      if (!registered) {
        budget.detach(tableId, generation);
      }
    }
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

    private Result(Route route, long processId, long shardEpoch, long retryAfterMs) {
      this.route = route;
      this.processId = processId;
      this.shardEpoch = shardEpoch;
      this.retryAfterMs = retryAfterMs;
    }
  }

  interface TaskLoader {
    List<TaskRuntime<?>> load(long tableId, long pid);
  }
}
