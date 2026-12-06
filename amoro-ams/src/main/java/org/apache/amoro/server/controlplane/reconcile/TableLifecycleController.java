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
import org.apache.amoro.controlplane.spi.FormatLifecyclePlugin;
import org.apache.amoro.exception.RuntimeStateConflictException;
import org.apache.amoro.server.controlplane.envelope.ControlPhase;
import org.apache.amoro.server.controlplane.envelope.TableControlEnvelope;
import org.apache.amoro.server.controlplane.scheduler.SingleFlightMailBoxScheduler.ReconcileResult;

import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.LongSupplier;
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
  private final long shardEpoch;
  private final Consumer<TableControlEnvelope> wakeUp;
  private final AtomicBoolean invoking = new AtomicBoolean();
  private final AtomicLong cancelProcessId = new AtomicLong();
  private final AtomicLong reconcileCount = new AtomicLong();
  private final AtomicLong casConflictCount = new AtomicLong();
  private final AtomicLong commitProbeResolutions = new AtomicLong();
  private final AtomicLong zeroWriteIdleChecks = new AtomicLong();

  // Owned by the mailbox, or by its single pending asynchronous transition.
  LifecycleCheckpoint checkpoint;
  private CompletableFuture<ReconcileResult> pending;

  public TableLifecycleController(
      TableControlEnvelope envelope,
      TableRuntime runtime,
      FormatLifecyclePlugin plugin,
      Supplier<AmoroTable<?>> table,
      LongSupplier localShardEpoch,
      BooleanSupplier maintenanceDue,
      Consumer<TableControlEnvelope> wakeUp,
      TableTransitions transitions) {
    this.envelope = Objects.requireNonNull(envelope, "envelope");
    this.runtime = Objects.requireNonNull(runtime, "runtime");
    this.plugin = Objects.requireNonNull(plugin, "plugin");
    this.table = Objects.requireNonNull(table, "table");
    this.localShardEpoch = Objects.requireNonNull(localShardEpoch, "localShardEpoch");
    this.shardEpoch = envelope.getShardEpoch();
    this.maintenanceDue = Objects.requireNonNull(maintenanceDue, "maintenanceDue");
    this.wakeUp = Objects.requireNonNull(wakeUp, "wakeUp");
    this.transitions = Objects.requireNonNull(transitions, "transitions");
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
    requireOwnership();
    if (!invoking.compareAndSet(false, true)) {
      return Either.right(ReconcileResult.of(TransitionResult.COMPLETED));
    }
    try {
      if (pending != null) {
        if (!pending.isDone()) {
          return Either.right(ReconcileResult.of(TransitionResult.COMPLETED));
        }
        CompletableFuture<ReconcileResult> completed = pending;
        pending = null;
        return Either.right(completed.join());
      }
      reconcileCount.incrementAndGet();
      if (checkpoint == null) {
        transitions.restore(this);
      }
      ControlPhase phase = envelope.getPhase();
      Executor executor = transitions.stageExecutor(phase);
      if (executor == null) {
        return Either.right(transitions.step(this));
      }
      pending = CompletableFuture.supplyAsync(() -> transitions.step(this), executor);
      pending.whenComplete((result, failure) -> wakeUp());
      return Either.right(ReconcileResult.of(TransitionResult.COMPLETED));
    } catch (CompletionException failure) {
      return failure(failure.getCause());
    } catch (RuntimeStateConflictException | TableTransitions.RetryCommitProbe failure) {
      return failure(failure);
    } finally {
      invoking.set(false);
    }
  }

  private Either<ControlFailure, ReconcileResult> failure(Throwable failure) {
    if (failure instanceof TerminalState) {
      throw TerminalState.INSTANCE;
    }
    if (failure instanceof RuntimeStateConflictException) {
      requireOwnership();
      casConflictCount.incrementAndGet();
      checkpoint = null;
      return Either.left(
          ControlFailure.recoverable("state-conflict", "Reload control state", failure));
    }
    if (failure instanceof TableTransitions.RetryCommitProbe) {
      return Either.left(
          ControlFailure.recoverable("commit-uncertain", "Publication is still uncertain"));
    }
    if (failure instanceof Error) {
      throw (Error) failure;
    }
    return Either.left(
        ControlFailure.recoverable("reconcile-step", "Retry lifecycle transition", failure));
  }

  /** Wakes this table only when the requested process still owns its active action. */
  public boolean requestCancel(long tableId, long processId) {
    if (tableId != envelope.getTableId()
        || processId <= 0
        || envelope.getActiveProcessId() != processId
        || envelope.isDetached()
        || localShardEpoch.getAsLong() != shardEpoch) {
      return false;
    }
    cancelProcessId.accumulateAndGet(processId, Math::max);
    envelope.incrementSpecGeneration();
    wakeUp();
    return true;
  }

  boolean cancelRequested(long processId) {
    return processId > 0 && cancelProcessId.get() == processId;
  }

  void clearCancel(long processId) {
    cancelProcessId.compareAndSet(processId, 0);
  }

  void requireOwnership() {
    if (envelope.isDetached()
        || envelope.getShardEpoch() != shardEpoch
        || localShardEpoch.getAsLong() != shardEpoch) {
      throw TerminalState.INSTANCE;
    }
  }

  long shardEpoch() {
    return shardEpoch;
  }

  void wakeUp() {
    wakeUp.accept(envelope);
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
}
