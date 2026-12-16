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

import javax.annotation.Nullable;

import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.Executor;
import java.util.concurrent.RejectedExecutionException;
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
  private static final String MAILBOX_THREAD_PREFIX = "ams-mailbox-";

  final TableControlEnvelope envelope;
  final TableRuntime runtime;
  final FormatLifecyclePlugin plugin;
  final Supplier<AmoroTable<?>> table;
  final BooleanSupplier maintenanceDue;

  private final TableTransitions transitions;
  private final LongSupplier localShardEpoch;
  private Supplier<OptimizingOwnership> tableOwnership;
  private volatile boolean requiresOwnershipProbe;
  private volatile OptimizingOwnership lastOwnership;
  private final AtomicLong ownershipEpoch = new AtomicLong();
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

  @Nullable private volatile BooleanSupplier mailboxWorkerThread;
  @Nullable private volatile Executor recoveryOffloadExecutor;
  @Nullable private volatile Executor ownershipOffloadExecutor;
  private volatile CompletableFuture<OptimizingOwnership> pendingOwnership;
  private volatile boolean pendingInitialRecovery;
  @Nullable private volatile OptimizingOwnership mailboxVerifiedOwnership;

  public void bindOwnership(Supplier<OptimizingOwnership> ownership) {
    this.tableOwnership = Objects.requireNonNull(ownership, "ownership");
    this.requiresOwnershipProbe = true;
    this.ownershipEpoch.incrementAndGet();
    this.pendingOwnership = null;
    this.lastOwnership = OptimizingOwnership.UNKNOWN;
  }

  /** Seeds cached ownership from an out-of-band startup probe without blocking future probes. */
  public void seedOwnership(OptimizingOwnership ownership) {
    this.lastOwnership = Objects.requireNonNull(ownership, "ownership");
  }

  /**
   * Binds the mailbox worker thread predicate used to enforce zero synchronous I/O on mailboxes.
   */
  public void bindMailboxThreadPredicate(@Nullable BooleanSupplier mailboxThreadPredicate) {
    this.mailboxWorkerThread = mailboxThreadPredicate;
  }

  /** Binds a single bounded async executor for both initial recovery and ownership offloading. */
  public void bindAsyncOffloadExecutor(@Nullable Executor executor) {
    bindAsyncOffloadExecutors(executor, executor);
  }

  /**
   * Binds bounded async executors isolating initial/retry recovery reads from fast ownership
   * probes.
   */
  public void bindAsyncOffloadExecutors(
      @Nullable Executor recoveryExecutor, @Nullable Executor ownershipExecutor) {
    this.recoveryOffloadExecutor = recoveryExecutor;
    this.ownershipOffloadExecutor = ownershipExecutor;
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
  // project() can publish IDLE before the dispatched evaluation finishes registering demand.
  private ControlPhase pendingStagePhase;
  private long asyncStepExecutionVersion;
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
        () -> OptimizingOwnership.OWNED,
        maintenanceDue,
        reportingWakeUp(wakeUp),
        transitions,
        false);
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
        transitions,
        true);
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
    this(
        envelope,
        runtime,
        plugin,
        table,
        localShardEpoch,
        tableOwnership,
        maintenanceDue,
        wakeUp,
        transitions,
        true);
  }

  private TableLifecycleController(
      TableControlEnvelope envelope,
      TableRuntime runtime,
      FormatLifecyclePlugin plugin,
      Supplier<AmoroTable<?>> table,
      LongSupplier localShardEpoch,
      Supplier<OptimizingOwnership> tableOwnership,
      BooleanSupplier maintenanceDue,
      Predicate<TableControlEnvelope> wakeUp,
      TableTransitions transitions,
      boolean requiresOwnershipProbe) {
    this.envelope = Objects.requireNonNull(envelope, "envelope");
    this.runtime = Objects.requireNonNull(runtime, "runtime");
    this.plugin = Objects.requireNonNull(plugin, "plugin");
    this.table = Objects.requireNonNull(table, "table");
    this.localShardEpoch = Objects.requireNonNull(localShardEpoch, "localShardEpoch");
    this.tableOwnership = Objects.requireNonNull(tableOwnership, "tableOwnership");
    this.requiresOwnershipProbe = requiresOwnershipProbe;
    this.lastOwnership =
        requiresOwnershipProbe ? OptimizingOwnership.UNKNOWN : OptimizingOwnership.OWNED;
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
    if (!invoking.compareAndSet(false, true)) {
      return Either.right(ReconcileResult.asyncPending());
    }
    boolean mailboxThread = isMailboxWorkerThread();
    try {
      if (pending != null) {
        if (!pending.isDone()) {
          // IDLE can hand the request to EVALUATING. Both stages settle their own requests.
          if (checkpoint != null
              && !pendingInitialRecovery
              && pendingStagePhase != ControlPhase.IDLE
              && pendingStagePhase != ControlPhase.EVALUATING) {
            settleAllEvaluationRequests();
          }
          return Either.right(ReconcileResult.asyncPending());
        }
        CompletableFuture<ReconcileResult> completed = pending;
        boolean completedInitialRecovery = pendingInitialRecovery;
        pending = null;
        pendingInitialRecovery = false;
        pendingStagePhase = null;
        try {
          ReconcileResult result = completed.join();
          if (completedInitialRecovery) {
            if (checkpoint == null) {
              settleAllEvaluationRequests();
            }
          } else if (shouldResumeAfterAsyncStep(result)) {
            return Either.right(ReconcileResult.of(TransitionResult.UNCOMPLETED));
          }
          return Either.right(result);
        } finally {
          asyncStepExecutionVersion = 0L;
        }
      }

      ControlPhase phase = envelope.getPhase();
      Executor executor = transitions.stageExecutor(this, phase);
      if (mailboxThread && checkpoint == null) {
        Executor recoveryExecutor = resolveRecoveryOffloadExecutor();
        if (recoveryExecutor != null) {
          return dispatchAsyncInitialRecovery(recoveryExecutor);
        }
      }
      Either<ControlFailure, ReconcileResult> precheck =
          checkPreTransitionOwnership(mailboxThread, executor);
      if (precheck != null) {
        return precheck;
      }
      if (checkpoint == null) {
        ReconcileResult recoveryRetry = restoreMissingCheckpoint();
        if (recoveryRetry != null) {
          settleAllEvaluationRequests();
          return Either.right(recoveryRetry);
        }
      }

      reconcileCount.incrementAndGet();
      if (executor == null) {
        return Either.right(transitions.step(this));
      }
      pendingInitialRecovery = false;
      long preStepExecutionVersion = currentExecutionProgressVersion();
      CompletableFuture<ReconcileResult> stepFuture =
          CompletableFuture.supplyAsync(() -> transitions.step(this), executor);
      asyncStepExecutionVersion = preStepExecutionVersion;
      pendingStagePhase = phase;
      pending = stepFuture;
      stepFuture.whenComplete((result, failure) -> wakeUp());
      return Either.right(ReconcileResult.asyncPending());
    } catch (RejectedExecutionException saturated) {
      pendingInitialRecovery = false;
      pendingStagePhase = null;
      pending = null;
      withdrawPendingPlanning();
      return Either.left(
          ControlFailure.recoverable(
              "async-stage-saturated", "Retry offloaded lifecycle stage", saturated));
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
      mailboxVerifiedOwnership = null;
      invoking.set(false);
    }
  }

  private long currentExecutionProgressVersion() {
    if (checkpoint == null || checkpoint.phase != ControlPhase.EXECUTING || group == null) {
      return 0L;
    }
    ManagedOptimizingProcess process = group.process(checkpoint.processId);
    return process == null ? 0L : process.executionProgressVersion();
  }

  // A poll, task completion or cancellation may share the async step's mailbox wakeup.
  private boolean shouldResumeAfterAsyncStep(ReconcileResult result) {
    if (checkpoint == null) {
      return false;
    }
    if (retiring && result.nextDelayNanos() < 0L && !isIdleAndSettled()) {
      return true;
    }
    if (checkpoint.phase == ControlPhase.IDLE && result.nextDelayNanos() > 0L) {
      return hasUnsettledEvaluationRequest()
          || (group != null && group.hasPlanningGrantForCheckpoint(envelope, checkpoint.processId));
    }
    if (checkpoint.phase == ControlPhase.EXECUTING
        && result.nextDelayNanos() < 0L
        && group != null) {
      ManagedOptimizingProcess process = group.process(checkpoint.processId);
      return envelope.getPhase() != checkpoint.phase
          || cancelRequested(checkpoint.processId)
          || process == null
          || process.isCancelRequested()
          || process.isCommitDeferred()
          || process.executionProgressVersion() != asyncStepExecutionVersion;
    }
    return false;
  }

  @Nullable
  private Either<ControlFailure, ReconcileResult> checkPreTransitionOwnership(
      boolean mailboxThread, @Nullable Executor stageExecutor) {
    // Offloaded stages execute transitions.step() on a stage worker thread where
    // TableTransitions.step() immediately checks synchronous ownership; avoid an extra
    // pre-stage ownership probe hop through commitProbeExecutor on the mailbox.
    if (mailboxThread
        && (!requiresOwnershipProbe || (checkpoint != null && stageExecutor != null))) {
      return null;
    }
    OptimizingOwnership ownership;
    try {
      ownership = mailboxThread ? handleAsyncMailboxOwnership() : checkOwnershipSync();
    } catch (RuntimeException failure) {
      withdrawPendingPlanning();
      throw failure;
    }
    if (ownership == null) {
      return Either.right(ReconcileResult.asyncPending());
    }
    if (ownership == OptimizingOwnership.UNKNOWN) {
      withdrawPendingPlanning();
      settleAllEvaluationRequests();
      return Either.left(ControlFailure.recoverable("ownership-unknown", "Retry table ownership"));
    }
    if (ownership == OptimizingOwnership.NOT_OWNED) {
      return handleNotOwned();
    }
    if (mailboxThread) {
      mailboxVerifiedOwnership = ownership;
    }
    return null;
  }

  private Either<ControlFailure, ReconcileResult> handleNotOwned() {
    if (pending == null && isExecutingOptimizerTasksWithActiveProcess()) {
      settleAllEvaluationRequests();
      return Either.right(
          ReconcileResult.after(TransitionResult.COMPLETED, TimeUnit.SECONDS.toNanos(1)));
    }
    terminated = true;
    withdrawPendingPlanning();
    settleAllEvaluationRequests();
    throw TerminalState.INSTANCE;
  }

  private boolean isExecutingOptimizerTasksWithActiveProcess() {
    return envelope.getPhase() == ControlPhase.EXECUTING
        && envelope.getActiveProcessId() > 0
        && (checkpoint == null || checkpoint.mode == ExecutionMode.OPTIMIZER_TASKS);
  }

  private boolean isMailboxWorkerThread() {
    BooleanSupplier predicate = this.mailboxWorkerThread;
    if (predicate != null && predicate.getAsBoolean()) {
      return true;
    }
    return Thread.currentThread().getName().startsWith(MAILBOX_THREAD_PREFIX);
  }

  @Nullable
  private Executor resolveRecoveryOffloadExecutor() {
    Executor executor = this.recoveryOffloadExecutor;
    return executor != null ? executor : transitions.stageExecutor(ControlPhase.EVALUATING);
  }

  @Nullable
  private Executor resolveOwnershipOffloadExecutor() {
    Executor executor = this.ownershipOffloadExecutor;
    if (executor != null) {
      return executor;
    }
    Executor commitExecutor = transitions.stageExecutor(ControlPhase.COMMITTING);
    return commitExecutor != null
        ? commitExecutor
        : transitions.stageExecutor(ControlPhase.EVALUATING);
  }

  @Nullable
  private OptimizingOwnership handleAsyncMailboxOwnership() {
    CompletableFuture<OptimizingOwnership> probe = pendingOwnership;
    if (probe == null) {
      Executor executor = resolveOwnershipOffloadExecutor();
      if (executor == null) {
        return checkOwnershipSync();
      }
      long expectedEpoch = ownershipEpoch.get();
      CompletableFuture<OptimizingOwnership> submitted =
          CompletableFuture.supplyAsync(() -> probeOwnershipOffloaded(expectedEpoch), executor);
      pendingOwnership = submitted;
      submitted.whenComplete((result, failure) -> wakeUp());
      return null;
    }
    if (!probe.isDone()) {
      return null;
    }
    pendingOwnership = null;
    try {
      return probe.join();
    } catch (CompletionException failure) {
      Throwable cause = failure.getCause();
      if (cause instanceof Error) {
        throw (Error) cause;
      }
      if (cause instanceof RuntimeException) {
        throw (RuntimeException) cause;
      }
      throw new IllegalStateException("Unexpected ownership probe failure", cause);
    }
  }

  private OptimizingOwnership probeOwnershipOffloaded(long expectedEpoch) {
    try {
      OptimizingOwnership result = tableOwnership.get();
      if (result == null) {
        result = OptimizingOwnership.UNKNOWN;
      }
      if (ownershipEpoch.get() == expectedEpoch) {
        lastOwnership = result;
      }
      return result;
    } catch (RuntimeException failure) {
      if (ownershipEpoch.get() == expectedEpoch) {
        lastOwnership = OptimizingOwnership.UNKNOWN;
      }
      throw failure;
    }
  }

  private Either<ControlFailure, ReconcileResult> dispatchAsyncInitialRecovery(Executor executor) {
    pendingInitialRecovery = true;
    pendingStagePhase = null;
    try {
      CompletableFuture<ReconcileResult> recoveryTask =
          CompletableFuture.supplyAsync(this::restoreAtMailboxOffload, executor);
      pending = recoveryTask;
      recoveryTask.whenComplete((result, failure) -> wakeUp());
      return Either.right(ReconcileResult.asyncPending());
    } catch (RuntimeException | Error failure) {
      pendingInitialRecovery = false;
      pendingStagePhase = null;
      pending = null;
      throw failure;
    }
  }

  private ReconcileResult restoreAtMailboxOffload() {
    requireShardOwnership();
    OptimizingOwnership ownership = checkOwnershipSync();
    if (ownership == OptimizingOwnership.UNKNOWN) {
      throw OwnershipUnknown.INSTANCE;
    }
    if (ownership == OptimizingOwnership.NOT_OWNED) {
      if (isExecutingOptimizerTasksWithActiveProcess()) {
        return ReconcileResult.after(TransitionResult.COMPLETED, TimeUnit.SECONDS.toNanos(1));
      }
      throw TerminalState.INSTANCE;
    }
    ReconcileResult retry = restoreMissingCheckpoint();
    return retry != null ? retry : ReconcileResult.of(TransitionResult.UNCOMPLETED);
  }

  @Nullable
  private ReconcileResult restoreMissingCheckpoint() {
    if (checkpoint != null) {
      return null;
    }
    if (recovery != null) {
      OptimizingRecoveryCoordinator.Result result = recovery.get();
      if (result.route == Route.RETRY) {
        return ReconcileResult.after(
            TransitionResult.COMPLETED, TimeUnit.MILLISECONDS.toNanos(result.retryAfterMs));
      }
      recovery = null;
    }
    transitions.restore(this);
    return null;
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
      if (pending != null && !pending.isDone()) {
        return 0L;
      }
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
        && pendingOwnership == null
        && envelope.getPhase() == ControlPhase.IDLE
        && envelope.getActiveProcessId() == 0
        && (checkpoint == null || checkpoint.phase == ControlPhase.IDLE);
  }

  public boolean hasLiveProgressingState() {
    CompletableFuture<ReconcileResult> inflight = pending;
    CompletableFuture<OptimizingOwnership> ownershipProbe = pendingOwnership;
    return !terminated
        && (inflight == null || !inflight.isCompletedExceptionally())
        && (ownershipProbe == null || !ownershipProbe.isCompletedExceptionally());
  }

  public boolean isTransitionActive() {
    CompletableFuture<ReconcileResult> inflight = pending;
    CompletableFuture<OptimizingOwnership> ownershipProbe = pendingOwnership;
    return invoking.get()
        || (inflight != null && !inflight.isDone())
        || (ownershipProbe != null && !ownershipProbe.isDone());
  }

  void withdrawPendingPlanning() {
    if (group != null) {
      group.withdrawPending(envelope);
    }
  }

  private Either<ControlFailure, ReconcileResult> failure(Throwable failure) {
    pending = null;
    pendingInitialRecovery = false;
    pendingStagePhase = null;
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
      if (requiresOwnershipProbe && isMailboxWorkerThread()) {
        lastOwnership = OptimizingOwnership.UNKNOWN;
      }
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
    if (!requiresOwnershipProbe) {
      lastOwnership = OptimizingOwnership.OWNED;
      return OptimizingOwnership.OWNED;
    }
    if (isMailboxWorkerThread()) {
      OptimizingOwnership verified = mailboxVerifiedOwnership;
      if (verified != null) {
        return verified;
      }
      if (resolveOwnershipOffloadExecutor() != null) {
        return lastOwnership;
      }
    }
    return checkOwnershipSync();
  }

  private OptimizingOwnership checkOwnershipSync() {
    if (FencedTableTransaction.hasRuntimeLock()) {
      throw new IllegalStateException(
          "Bucket ownership must be checked before locking the runtime");
    }
    if (!requiresOwnershipProbe) {
      lastOwnership = OptimizingOwnership.OWNED;
      return OptimizingOwnership.OWNED;
    }
    try {
      OptimizingOwnership ownership = tableOwnership.get();
      if (ownership == null) {
        ownership = OptimizingOwnership.UNKNOWN;
      }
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
