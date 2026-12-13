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

import org.apache.amoro.AmoroTable;
import org.apache.amoro.TableRuntime;
import org.apache.amoro.controlplane.ControlFailure;
import org.apache.amoro.controlplane.Controller;
import org.apache.amoro.controlplane.Either;
import org.apache.amoro.controlplane.TerminalState;
import org.apache.amoro.controlplane.TransitionResult;
import org.apache.amoro.controlplane.spi.ExecutionMode;
import org.apache.amoro.controlplane.spi.FormatLifecyclePlugin;
import org.apache.amoro.exception.RuntimeStateConflictException;
import org.apache.amoro.server.controlplane.commit.FencedTableTransaction;
import org.apache.amoro.server.controlplane.envelope.ControlPhase;
import org.apache.amoro.server.controlplane.envelope.TableControlEnvelope;
import org.apache.amoro.server.controlplane.optimizing.ManagedOptimizingProcess;
import org.apache.amoro.server.controlplane.optimizing.OptimizingGroupCoordinator;
import org.apache.amoro.server.controlplane.optimizing.OptimizingRecoveryCoordinator;
import org.apache.amoro.server.controlplane.optimizing.OptimizingRecoveryCoordinator.Route;
import org.apache.amoro.server.controlplane.scheduler.SingleFlightMailBoxScheduler.ReconcileResult;
import org.apache.amoro.server.optimizing.OptimizingOwnership;

import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.LongSupplier;
import java.util.function.Predicate;
import java.util.function.Supplier;

/** Single-table controller. Bind {@link #reconcile} to the owning mailbox scheduler. */
public final class TableLifecycleController implements Controller {
  final TableControlEnvelope envelope;
  final TableRuntime runtime;
  final FormatLifecyclePlugin plugin;
  final Supplier<AmoroTable<?>> table;
  final BooleanSupplier maintenanceDue;

  private final TableTransitions transitions;
  private final LongSupplier localShardEpoch;
  private Supplier<OptimizingOwnership> tableOwnership;
  private volatile OptimizingOwnership lastOwnership = OptimizingOwnership.UNKNOWN;
  private final long shardEpoch;
  private final Predicate<TableControlEnvelope> wakeUp;
  private final AtomicBoolean invoking = new AtomicBoolean();
  private final AtomicLong cancelProcessId = new AtomicLong();
  private final AtomicLong reconcileCount = new AtomicLong();
  private final AtomicLong casConflictCount = new AtomicLong();
  private final AtomicLong commitProbeResolutions = new AtomicLong();
  private final AtomicLong zeroWriteIdleChecks = new AtomicLong();
  private final Object evaluationMonitor = new Object();
  private long evaluationRequestVersion;
  private long evaluationSettledVersion;

  // Owned by the mailbox, or by its single pending asynchronous transition.
  LifecycleCheckpoint checkpoint;
  long evaluateAfterMs = Long.MAX_VALUE;
  OptimizingGroupCoordinator group;
  private Supplier<OptimizingRecoveryCoordinator.Result> recovery;
  BooleanSupplier optimizingAllowed = () -> true;
  Supplier<ManagedOptimizingProcess.CommitReadiness> commitReadiness =
      () -> ManagedOptimizingProcess.CommitReadiness.READY;

  public void bindOwnership(Supplier<OptimizingOwnership> ownership) {
    this.tableOwnership = Objects.requireNonNull(ownership, "ownership");
  }

  public void bindOptimizingGroup(
      OptimizingGroupCoordinator coordinator,
      Supplier<OptimizingRecoveryCoordinator.Result> recovery,
      BooleanSupplier optimizingAllowed) {
    bindOptimizingGroup(
        coordinator,
        recovery,
        optimizingAllowed,
        () ->
            optimizingAllowed.getAsBoolean()
                ? ManagedOptimizingProcess.CommitReadiness.READY
                : ManagedOptimizingProcess.CommitReadiness.INELIGIBLE);
  }

  public void bindOptimizingGroup(
      OptimizingGroupCoordinator coordinator,
      Supplier<OptimizingRecoveryCoordinator.Result> recovery,
      BooleanSupplier optimizingAllowed,
      Supplier<ManagedOptimizingProcess.CommitReadiness> commitReadiness) {
    this.group = Objects.requireNonNull(coordinator, "coordinator");
    this.recovery = recovery;
    this.optimizingAllowed = optimizingAllowed;
    this.commitReadiness = Objects.requireNonNull(commitReadiness, "commitReadiness");
  }

  private volatile CompletableFuture<ReconcileResult> pending;
  private volatile boolean terminated;
  volatile boolean retiring;
  BooleanSupplier optimizingBlocked = () -> false;

  public void bindOptimizingBlocker(BooleanSupplier blocked) {
    this.optimizingBlocked = Objects.requireNonNull(blocked, "blocked");
  }

  public void retire() {
    retiring = true;
    withdrawPendingPlanning();
    settleAllEvaluationRequests();
    wakeUp();
  }

  public boolean isRetiring() {
    return retiring;
  }

  public boolean cancelUnmanagedProcess(long processId) {
    return transitions.cancelUnmanagedProcess(this, processId);
  }

  public TableLifecycleController(
      TableControlEnvelope envelope,
      TableRuntime runtime,
      FormatLifecyclePlugin plugin,
      Supplier<AmoroTable<?>> table,
      LongSupplier localShardEpoch,
      BooleanSupplier maintenanceDue,
      Consumer<TableControlEnvelope> wakeUp,
      TableTransitions transitions) {
    this(
        envelope,
        runtime,
        plugin,
        table,
        localShardEpoch,
        () -> true,
        maintenanceDue,
        wakeUp,
        transitions);
  }

  public TableLifecycleController(
      TableControlEnvelope envelope,
      TableRuntime runtime,
      FormatLifecyclePlugin plugin,
      Supplier<AmoroTable<?>> table,
      LongSupplier localShardEpoch,
      BooleanSupplier tableOwned,
      BooleanSupplier maintenanceDue,
      Consumer<TableControlEnvelope> wakeUp,
      TableTransitions transitions) {
    this(
        envelope,
        runtime,
        plugin,
        table,
        localShardEpoch,
        () -> tableOwned.getAsBoolean() ? OptimizingOwnership.OWNED : OptimizingOwnership.NOT_OWNED,
        maintenanceDue,
        reportingWakeUp(wakeUp),
        transitions);
    Objects.requireNonNull(tableOwned, "tableOwned");
  }

  public TableLifecycleController(
      TableControlEnvelope envelope,
      TableRuntime runtime,
      FormatLifecyclePlugin plugin,
      Supplier<AmoroTable<?>> table,
      LongSupplier localShardEpoch,
      Supplier<OptimizingOwnership> tableOwnership,
      BooleanSupplier maintenanceDue,
      Predicate<TableControlEnvelope> wakeUp,
      TableTransitions transitions) {
    this.envelope = Objects.requireNonNull(envelope, "envelope");
    this.runtime = Objects.requireNonNull(runtime, "runtime");
    this.plugin = Objects.requireNonNull(plugin, "plugin");
    this.table = Objects.requireNonNull(table, "table");
    this.localShardEpoch = Objects.requireNonNull(localShardEpoch, "localShardEpoch");
    this.tableOwnership = Objects.requireNonNull(tableOwnership, "tableOwnership");
    this.shardEpoch = envelope.getShardEpoch();
    this.maintenanceDue = Objects.requireNonNull(maintenanceDue, "maintenanceDue");
    this.wakeUp = Objects.requireNonNull(wakeUp, "wakeUp");
    this.transitions = Objects.requireNonNull(transitions, "transitions");
  }

  private static Predicate<TableControlEnvelope> reportingWakeUp(
      Consumer<TableControlEnvelope> wakeUp) {
    Objects.requireNonNull(wakeUp, "wakeUp");
    return envelope -> {
      wakeUp.accept(envelope);
      return true;
    };
  }

  @Override
  public TransitionResult invoke() {
    Either<ControlFailure, ReconcileResult> result = reconcile();
    return result.isRight() ? result.getRight().transition() : TransitionResult.UNCOMPLETED;
  }

  public Either<ControlFailure, ReconcileResult> reconcile(TableControlEnvelope scheduled) {
    if (scheduled != envelope) {
      throw TerminalState.INSTANCE;
    }
    return reconcile();
  }

  public Either<ControlFailure, ReconcileResult> reconcile() {
    if (!hasLocalEpoch()) {
      terminated = true;
      withdrawPendingPlanning();
      settleAllEvaluationRequests();
      throw TerminalState.INSTANCE;
    }
    OptimizingOwnership ownership;
    try {
      ownership = checkOwnership();
    } catch (RuntimeException failure) {
      withdrawPendingPlanning();
      throw failure;
    }
    if (ownership == OptimizingOwnership.UNKNOWN) {
      withdrawPendingPlanning();
      settleAllEvaluationRequests();
      return Either.left(ControlFailure.recoverable("ownership-unknown", "Retry table ownership"));
    }
    if (ownership == OptimizingOwnership.NOT_OWNED) {
      if (pending == null
          && envelope.getPhase() == ControlPhase.EXECUTING
          && envelope.getActiveProcessId() > 0
          && (checkpoint == null || checkpoint.mode == ExecutionMode.OPTIMIZER_TASKS)) {
        settleAllEvaluationRequests();
        return Either.right(
            ReconcileResult.after(TransitionResult.COMPLETED, TimeUnit.SECONDS.toNanos(1)));
      }
      terminated = true;
      withdrawPendingPlanning();
      settleAllEvaluationRequests();
      throw TerminalState.INSTANCE;
    }
    if (!invoking.compareAndSet(false, true)) {
      return Either.right(ReconcileResult.asyncPending());
    }
    try {
      if (pending != null) {
        if (!pending.isDone()) {
          if (envelope.getPhase() != ControlPhase.EVALUATING) {
            settleAllEvaluationRequests();
          }
          return Either.right(ReconcileResult.asyncPending());
        }
        CompletableFuture<ReconcileResult> completed = pending;
        pending = null;
        ReconcileResult completedResult = completed.join();
        if (completedResult.nextDelayNanos() > 0L
            && checkpoint != null
            && checkpoint.phase == ControlPhase.IDLE
            && (hasUnsettledEvaluationRequest()
                || (group != null && group.hasPlanningGrant(envelope, checkpoint.processId)))) {
          return Either.right(ReconcileResult.of(TransitionResult.UNCOMPLETED));
        }
        return Either.right(completedResult);
      }
      reconcileCount.incrementAndGet();
      if (checkpoint == null) {
        if (recovery != null) {
          OptimizingRecoveryCoordinator.Result result = recovery.get();
          if (result.route == Route.RETRY) {
            settleAllEvaluationRequests();
            return Either.right(
                ReconcileResult.after(
                    TransitionResult.COMPLETED,
                    TimeUnit.MILLISECONDS.toNanos(result.retryAfterMs)));
          }
          recovery = null;
        }
        transitions.restore(this);
      }
      ControlPhase phase = envelope.getPhase();
      Executor executor = transitions.stageExecutor(phase);
      if (executor == null) {
        return Either.right(transitions.step(this));
      }
      pending = CompletableFuture.supplyAsync(() -> transitions.step(this), executor);
      pending.whenComplete((result, failure) -> wakeUp());
      return Either.right(ReconcileResult.asyncPending());
    } catch (CompletionException failure) {
      return failure(failure.getCause());
    } catch (RuntimeStateConflictException
        | TableTransitions.RetryCommitProbe
        | OwnershipUnknown failure) {
      return failure(failure);
    } catch (Error failure) {
      return failure(failure);
    } catch (RuntimeException failure) {
      withdrawPendingPlanning();
      throw failure;
    } finally {
      invoking.set(false);
    }
  }

  /**
   * Synchronously executes startup recovery and restores checkpoint projection before the mailbox
   * starts driving transitions. Returns the retry delay in nanoseconds if recovery must back off.
   */
  public long recoverAtStartup() {
    requireShardOwnership();
    if (checkOwnership() == OptimizingOwnership.UNKNOWN) {
      return TimeUnit.SECONDS.toNanos(1);
    }
    if (!invoking.compareAndSet(false, true)) {
      return 0L;
    }
    try {
      requireOwnership();
      long retryDelayNanos = 0L;
      boolean settledToIdle = false;
      if (checkpoint == null) {
        if (recovery != null) {
          OptimizingRecoveryCoordinator.Result result = recovery.get();
          if (result.route == Route.RETRY) {
            retryDelayNanos = TimeUnit.MILLISECONDS.toNanos(result.retryAfterMs);
          } else {
            settledToIdle = result.holdPatrol;
            recovery = null;
          }
        }
        if (retryDelayNanos == 0L) {
          transitions.restore(this);
          if (settledToIdle && checkpoint != null && checkpoint.phase == ControlPhase.IDLE) {
            retryDelayNanos = transitions.coldPatrolNanos();
          }
        }
      }
      return retryDelayNanos;
    } catch (OwnershipUnknown unknown) {
      return TimeUnit.SECONDS.toNanos(1);
    } finally {
      invoking.set(false);
    }
  }

  public boolean isIdleAndSettled() {
    return pending == null
        && envelope.getPhase() == ControlPhase.IDLE
        && envelope.getActiveProcessId() == 0
        && (checkpoint == null || checkpoint.phase == ControlPhase.IDLE);
  }

  public boolean hasLiveProgressingState() {
    CompletableFuture<ReconcileResult> inflight = pending;
    return !terminated && (inflight == null || !inflight.isCompletedExceptionally());
  }

  public boolean isTransitionActive() {
    CompletableFuture<ReconcileResult> inflight = pending;
    return invoking.get() || (inflight != null && !inflight.isDone());
  }

  void withdrawPendingPlanning() {
    if (group != null) {
      group.withdrawPending(envelope);
    }
  }

  private Either<ControlFailure, ReconcileResult> failure(Throwable failure) {
    if (failure instanceof VirtualMachineError || failure instanceof ThreadDeath) {
      throw (Error) failure;
    }
    withdrawPendingPlanning();
    if (failure instanceof TerminalState) {
      terminated = true;
      settleAllEvaluationRequests();
      throw TerminalState.INSTANCE;
    }
    if (failure instanceof OwnershipUnknown) {
      settleAllEvaluationRequests();
      return Either.left(ControlFailure.recoverable("ownership-unknown", "Retry table ownership"));
    }
    if (failure instanceof RuntimeStateConflictException) {
      requireShardOwnership();
      if (checkOwnership() == OptimizingOwnership.NOT_OWNED) {
        terminated = true;
        settleAllEvaluationRequests();
        throw TerminalState.INSTANCE;
      }
      casConflictCount.incrementAndGet();
      checkpoint = null;
      return Either.left(
          ControlFailure.recoverable("state-conflict", "Reload control state", failure));
    }
    if (failure instanceof TableTransitions.RetryCommitProbe) {
      LifecycleCheckpoint current = checkpoint;
      if (current != null
          && current.phase.isCommitPhase()
          && !current.discardsCommit()
          && TableTransitions.discardRequested(this, current.processId)) {
        return Either.right(ReconcileResult.of(TransitionResult.UNCOMPLETED));
      }
      return Either.left(
          ControlFailure.recoverable("commit-uncertain", "Publication is still uncertain"));
    }
    return Either.left(
        ControlFailure.recoverable("reconcile-step", "Retry lifecycle transition", failure));
  }

  /** Wakes this table only when the requested process still owns its active action. */
  public boolean requestCancel(long tableId, long processId) {
    if (tableId != envelope.getTableId()
        || processId <= 0
        || envelope.getActiveProcessId() != processId
        || !hasLocalEpoch()) {
      return false;
    }
    cancelProcessId.accumulateAndGet(processId, Math::max);
    withdrawPendingPlanning();
    wakeUp();
    return true;
  }

  boolean cancelRequested(long processId) {
    return processId > 0 && cancelProcessId.get() == processId;
  }

  void clearCancel(long processId) {
    cancelProcessId.compareAndSet(processId, 0);
  }

  boolean isTableOwned() {
    return checkOwnership() == OptimizingOwnership.OWNED;
  }

  /** The task completion path already holds the runtime row and cannot read the bucket. */
  public boolean isLocallyOwned() {
    return lastOwnership == OptimizingOwnership.OWNED && hasLocalEpoch();
  }

  private boolean hasLocalEpoch() {
    return !envelope.isDetached()
        && envelope.getShardEpoch() == shardEpoch
        && localShardEpoch.getAsLong() == shardEpoch;
  }

  private OptimizingOwnership checkOwnership() {
    if (FencedTableTransaction.hasRuntimeLock()) {
      throw new IllegalStateException(
          "Bucket ownership must be checked before locking the runtime");
    }
    try {
      OptimizingOwnership ownership = tableOwnership.get();
      lastOwnership = ownership;
      return ownership;
    } catch (RuntimeException failure) {
      lastOwnership = OptimizingOwnership.UNKNOWN;
      throw failure;
    }
  }

  /** Planning uses the same predicate before publication and again inside its transaction. */
  boolean checkPlanningOwnership() {
    if (FencedTableTransaction.hasRuntimeLock()) {
      requireShardOwnership();
    } else {
      requireOwnership();
    }
    return true;
  }

  void requireShardOwnership() {
    if (!hasLocalEpoch()) {
      throw TerminalState.INSTANCE;
    }
  }

  void requireOwnership() {
    requireShardOwnership();
    OptimizingOwnership ownership = checkOwnership();
    if (ownership == OptimizingOwnership.UNKNOWN) {
      throw OwnershipUnknown.INSTANCE;
    }
    if (ownership == OptimizingOwnership.NOT_OWNED) {
      throw TerminalState.INSTANCE;
    }
  }

  static final class OwnershipUnknown extends RuntimeException {
    private static final OwnershipUnknown INSTANCE = new OwnershipUnknown();

    private OwnershipUnknown() {
      super(null, null, false, false);
    }
  }

  long shardEpoch() {
    return shardEpoch;
  }

  boolean wakeUp() {
    return wakeUp.test(envelope);
  }

  void recordProbeResolution() {
    commitProbeResolutions.incrementAndGet();
  }

  void recordIdleCheck() {
    zeroWriteIdleChecks.incrementAndGet();
  }

  public long reconcileCount() {
    return reconcileCount.get();
  }

  public long casConflictCount() {
    return casConflictCount.get();
  }

  public long commitProbeResolutions() {
    return commitProbeResolutions.get();
  }

  public long zeroWriteIdleChecks() {
    return zeroWriteIdleChecks.get();
  }

  public long beginEvaluationRequest() {
    synchronized (evaluationMonitor) {
      return ++evaluationRequestVersion;
    }
  }

  long observedEvaluationRequestVersion() {
    synchronized (evaluationMonitor) {
      return evaluationRequestVersion;
    }
  }

  boolean hasUnsettledEvaluationRequest() {
    synchronized (evaluationMonitor) {
      return evaluationRequestVersion > evaluationSettledVersion;
    }
  }

  void settleEvaluationRequest(long version) {
    if (version <= 0L) {
      return;
    }
    synchronized (evaluationMonitor) {
      if (version > evaluationSettledVersion) {
        evaluationSettledVersion = version;
        evaluationMonitor.notifyAll();
      }
    }
  }

  public void settleAllEvaluationRequests() {
    synchronized (evaluationMonitor) {
      if (evaluationRequestVersion > evaluationSettledVersion) {
        evaluationSettledVersion = evaluationRequestVersion;
        evaluationMonitor.notifyAll();
      }
    }
  }

  public boolean awaitEvaluationRequest(long targetVersion, long timeoutMillis) {
    if (targetVersion <= 0L || timeoutMillis <= 0L) {
      synchronized (evaluationMonitor) {
        return evaluationSettledVersion >= targetVersion;
      }
    }
    long deadlineNanos = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMillis);
    boolean interrupted = false;
    try {
      synchronized (evaluationMonitor) {
        while (evaluationSettledVersion < targetVersion && !retiring && !envelope.isDetached()) {
          long remainingNanos = deadlineNanos - System.nanoTime();
          if (remainingNanos <= 0L) {
            return false;
          }
          long millis = TimeUnit.NANOSECONDS.toMillis(remainingNanos);
          int nanos = (int) (remainingNanos - TimeUnit.MILLISECONDS.toNanos(millis));
          try {
            evaluationMonitor.wait(millis, nanos);
          } catch (InterruptedException e) {
            interrupted = true;
            return evaluationSettledVersion >= targetVersion;
          }
        }
        return evaluationSettledVersion >= targetVersion;
      }
    } finally {
      if (interrupted) {
        Thread.currentThread().interrupt();
      }
    }
  }
}
