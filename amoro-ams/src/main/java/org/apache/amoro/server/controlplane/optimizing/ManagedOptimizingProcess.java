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

import org.apache.amoro.api.OptimizingTask;
import org.apache.amoro.api.OptimizingTaskId;
import org.apache.amoro.api.OptimizingTaskResult;
import org.apache.amoro.controlplane.spi.CapabilityTag;
import org.apache.amoro.controlplane.spi.TableActionClass;
import org.apache.amoro.exception.RuntimeStateConflictException;
import org.apache.amoro.optimizing.OptimizingType;
import org.apache.amoro.process.ProcessStatus;
import org.apache.amoro.server.controlplane.commit.FencedCommitCoordinator;
import org.apache.amoro.server.controlplane.commit.FencedCommitCoordinator.CommitOutcome;
import org.apache.amoro.server.controlplane.envelope.ControlPhase;
import org.apache.amoro.server.controlplane.envelope.TableControlEnvelope;
import org.apache.amoro.server.controlplane.reconcile.TableTransitions;
import org.apache.amoro.server.optimizing.TaskRuntime.Status;
import org.apache.amoro.server.persistence.NestedSqlSession;
import org.apache.amoro.server.persistence.PersistentBase;
import org.apache.amoro.server.persistence.mapper.OptimizingProcessMapper;

import java.util.Collection;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Function;

/** Owns one table's task attempts. SQL and projection use the same per-process ordering. */
public final class ManagedOptimizingProcess extends PersistentBase {
  private static final long IMPLICIT_ACK_ATTEMPT = Long.MIN_VALUE;
  private final long processId;
  private final long tableId;
  private final long shardEpoch;
  private final TableControlEnvelope envelope;
  private final TableActionClass actionClass;
  private final OptimizingType optimizingType;
  private final CapabilityTag capabilityTag;
  private final boolean allowPartialCommit;
  private final boolean replanOnRecovery;
  private final QuotaLedger quota;
  private final Function<byte[], TaskCompletion> decodeOutput;
  private final FencedOptimizingTransaction transaction = new FencedOptimizingTransaction();
  private final ReentrantLock lock = new ReentrantLock();
  private final ManagedTasks tasks;
  private volatile boolean ready;
  private volatile boolean cancelRequested;
  private boolean detached;
  private boolean active;
  private boolean transactionChanged;
  private volatile Runnable onChange = () -> {};

  public ManagedOptimizingProcess(
      TableControlEnvelope envelope,
      long processId,
      TableActionClass actionClass,
      OptimizingType optimizingType,
      CapabilityTag capabilityTag,
      boolean allowPartialCommit,
      boolean replanOnRecovery,
      QuotaLedger quota,
      PlanningMemoryBudget budget,
      Collection<ManagedTask> tasks,
      Function<byte[], TaskCompletion> decodeOutput) {
    this.envelope = Objects.requireNonNull(envelope, "envelope");
    this.processId = processId;
    this.tableId = envelope.getTableId();
    this.shardEpoch = envelope.getShardEpoch();
    this.actionClass = Objects.requireNonNull(actionClass, "actionClass");
    this.optimizingType = Objects.requireNonNull(optimizingType, "optimizingType");
    this.capabilityTag = Objects.requireNonNull(capabilityTag, "capabilityTag");
    this.allowPartialCommit = allowPartialCommit;
    this.replanOnRecovery = replanOnRecovery;
    this.quota = Objects.requireNonNull(quota, "quota");
    this.decodeOutput = Objects.requireNonNull(decodeOutput, "decodeOutput");
    this.tasks =
        new ManagedTasks(
            tableId, processId, envelope.useManagedSpecGeneration(), quota, budget, tasks);
  }

  /** Call after publishing the durable process or completing its recovery transaction. */
  public void activate(ControlPhase initialPhase, boolean canceled, Runnable listener) {
    lock.lock();
    try {
      if (active
          || detached
          || !envelope.projectManagedProcess(
              tasks.generation(), shardEpoch, processId, initialPhase, optimizingType)) {
        throw new IllegalStateException("Process activation no longer owns its table");
      }
      cancelRequested = canceled;
      onChange = Objects.requireNonNull(listener, "listener");
      tasks.recomputeQuota();
      active = true;
      updateReady();
    } finally {
      lock.unlock();
    }
  }

  public OptimizingTask poll(String token, int threadId, long now, int quotaLimit) {
    if (NestedSqlSession.hasActiveSession()) {
      throw new IllegalStateException("A dispatched task requires its own committed transaction");
    }
    if (!ready) {
      return null;
    }
    return mutate(
        session -> {
          ManagedTask task = tasks.peek();
          if (!ready || task == null || quota.getInFlightCount(tableId) >= quotaLimit) {
            return null;
          }
          OptimizingTask protocol =
              task.schedule(mapper(session), token, threadId, now, capabilityTag);
          if (protocol != null) {
            afterCommit(
                () -> tasks.scheduled(task, token, threadId, now, protocol.getProperties()));
          }
          return protocol;
        });
  }

  public boolean ackLegacy(OptimizingTaskId id, String token, int threadId) {
    return ack(id, token, threadId, IMPLICIT_ACK_ATTEMPT);
  }

  public boolean ack(OptimizingTaskId id, String token, int threadId, long attempt) {
    return Boolean.TRUE.equals(
        mutate(
            session -> {
              ManagedTask task = task(id);
              long expected =
                  task != null && attempt == IMPLICIT_ACK_ATTEMPT ? task.attempt : attempt;
              if (!matches(task, Status.SCHEDULED, token, threadId, expected)
                  || mapper(session).ackTaskFenced(processId, task.id(), token, threadId, expected)
                      != 1) {
                return false;
              }
              afterCommit(() -> task.runtime.setStatus(Status.ACKED));
              return true;
            }));
  }

  public boolean complete(String token, OptimizingTaskResult result, long now, int maxRetries) {
    OptimizingTaskId id = result.getTaskId();
    long reported = ManagedTask.attemptId(result.getSummary());
    long attempt;
    lock.lock();
    try {
      ManagedTask task = task(id);
      attempt = reported == ManagedTask.MISSING_ATTEMPT && task != null ? task.attempt : reported;
      if (!matches(task, Status.ACKED, token, result.getThreadId(), attempt)) {
        return false;
      }
    } finally {
      lock.unlock();
    }
    TaskCompletion completion = TaskCompletion.decode(result, decodeOutput);
    return Boolean.TRUE.equals(
        mutate(
            session -> {
              ManagedTask task = task(id);
              if (!matches(task, Status.ACKED, token, result.getThreadId(), attempt)) {
                return false;
              }
              long cost = Math.max(0, task.cost) + Math.max(0, now - task.start);
              int retry = Math.addExact(task.retry, 1);
              Status status = completion.reason == null ? Status.SUCCESS : Status.FAILED;
              boolean retrying =
                  status == Status.FAILED && task.retry < maxRetries && !cancelRequested;
              if (!task.complete(mapper(session), completion, status, now, cost, retry, retrying)) {
                return false;
              }
              afterCommit(
                  () -> {
                    task.cost = cost;
                    task.retry = retry;
                    quota.onCompletedOrFailed(tableId);
                    if (retrying) {
                      tasks.reset(task);
                    } else {
                      tasks.terminal(task, status);
                    }
                  });
              if (!retrying) {
                prepareCommit(session, status, now, false);
              }
              return true;
            }));
  }

  public boolean timeoutReset(
      OptimizingTaskId id, Status expectedStatus, long attempt, long now, int maxRetries) {
    return Boolean.TRUE.equals(
        mutate(
            session -> {
              ManagedTask task = task(id);
              if (getPhase() != ControlPhase.EXECUTING
                  || task == null
                  || task.status() != expectedStatus
                  || !QuotaLedger.isInFlight(expectedStatus)
                  || task.attempt != attempt) {
                return false;
              }
              boolean retry = task.timeoutRetries < maxRetries && !cancelRequested;
              if (!task.timeout(mapper(session), now, retry)) {
                return false;
              }
              afterCommit(
                  () -> {
                    task.timeoutRetries++;
                    quota.onReset(tableId);
                    if (retry) {
                      tasks.reset(task);
                    } else {
                      tasks.terminal(task, Status.FAILED);
                    }
                  });
              if (!retry) {
                prepareCommit(session, Status.FAILED, now, false);
              }
              return true;
            }));
  }

  /** Persists user intent first; the table mailbox calls reconcileCancellation to converge it. */
  public boolean requestCancel() {
    return Boolean.TRUE.equals(
        mutate(
            session -> {
              if (!cancelRequested) {
                TableTransitions.writeManagedPhase(session, this, getPhase(), true, null);
                afterCommit(() -> cancelRequested = true);
              }
              return true;
            }));
  }

  boolean reconcileCancellation(long now, FencedCommitCoordinator commits) {
    if (!cancelRequested) {
      return false;
    }
    return Boolean.TRUE.equals(
        mutate(
            session -> {
              if (getPhase() == ControlPhase.EXECUTING) {
                prepareCommit(session, null, now, true);
              } else if (commits != null
                  && getPhase() == ControlPhase.COMMITTING
                  && !canCommitCanceled()) {
                CommitOutcome outcome = commits.sealOnDrain(tableId, processId, shardEpoch, null);
                if (outcome != CommitOutcome.COMMITTED) {
                  ControlPhase next =
                      outcome == CommitOutcome.RECONCILE_REQUIRED
                          ? ControlPhase.RECONCILING_COMMIT
                          : ControlPhase.DRAINING;
                  persistPhase(
                      session,
                      next,
                      true,
                      outcome == CommitOutcome.RECONCILE_REQUIRED ? null : ProcessStatus.CLOSED);
                }
              } else {
                return false;
              }
              return true;
            }));
  }

  private void prepareCommit(NestedSqlSession session, Status completed, long now, boolean cancel) {
    int remaining = tasks.unfinished() - (completed == null ? 0 : 1);
    if (!cancel && completed == Status.SUCCESS && remaining > 0) {
      return;
    }
    int successes = tasks.successes() + (completed == Status.SUCCESS ? 1 : 0);
    boolean canceled = cancel || cancelRequested;
    boolean publish =
        ManagedTasks.canPublish(tasks.size(), successes, canceled, canCommitCanceled());
    ControlPhase next = publish ? ControlPhase.COMMITTING : ControlPhase.DRAINING;
    ProcessStatus outcome = ManagedTasks.outcome(tasks.size(), successes, canceled, publish);
    if (remaining > 0) {
      int changed =
          mapper(session)
              .cancelUnfinishedTasksFenced(tableId, processId, now, "Process is finishing");
      if (changed != remaining) {
        throw new RuntimeStateConflictException(tableId, "task_runtime");
      }
      afterCommit(tasks::cancelUnfinished);
    }
    persistPhase(session, next, canceled, outcome);
  }

  private void persistPhase(
      NestedSqlSession session, ControlPhase next, boolean cancel, ProcessStatus outcome) {
    TableTransitions.writeManagedPhase(session, this, next, cancel, outcome);
    transactionChanged = true;
  }

  public void detach() {
    lock.lock();
    try {
      if (!detached) {
        detached = true;
        ready = false;
        tasks.detach(active);
      }
    } finally {
      lock.unlock();
    }
  }

  public List<ManagedTask.Attempt> inFlightTasks() {
    lock.lock();
    try {
      return tasks.inFlight();
    } finally {
      lock.unlock();
    }
  }

  private boolean matches(ManagedTask task, Status state, String token, int thread, long attempt) {
    return getPhase() == ControlPhase.EXECUTING
        && task != null
        && task.matches(state, token, thread, attempt);
  }

  private ManagedTask task(OptimizingTaskId id) {
    return id != null && id.getProcessId() == processId ? tasks.get(id.getTaskId()) : null;
  }

  private <T> T mutate(Function<NestedSqlSession, T> change) {
    return transaction.execute(
        tableId,
        shardEpoch,
        session -> {
          if (lock.isHeldByCurrentThread()) {
            throw new IllegalStateException(
                "Only one pending mutation per process and transaction");
          }
          lock.lock();
          if (detached || !active || !ownsEnvelope()) {
            lock.unlock();
            return null;
          }
          transactionChanged = false;
          NestedSqlSession.registerAfterRollback(lock::unlock);
          T result = change.apply(session);
          NestedSqlSession.registerAfterCommit(
              () -> {
                boolean changed = transactionChanged;
                try {
                  if (changed) {
                    updateReady();
                  }
                } finally {
                  lock.unlock();
                }
                if (changed) {
                  onChange.run();
                }
              });
          return result;
        });
  }

  private void updateReady() {
    ready = getPhase() == ControlPhase.EXECUTING && !cancelRequested && tasks.peek() != null;
  }

  private void afterCommit(Runnable callback) {
    transactionChanged = true;
    NestedSqlSession.registerAfterCommit(callback);
  }

  private static OptimizingProcessMapper mapper(NestedSqlSession session) {
    return getMapper(session, OptimizingProcessMapper.class);
  }

  boolean ownsEnvelope() {
    return !envelope.isDetached()
        && tasks.generation() == envelope.getSpecGeneration()
        && envelope.getShardEpoch() == shardEpoch
        && envelope.getActiveProcessId() == processId;
  }

  public long getProcessId() {
    return processId;
  }

  public long getSpecGeneration() {
    return tasks.generation();
  }

  public long getShardEpoch() {
    return shardEpoch;
  }

  public TableControlEnvelope getEnvelope() {
    return envelope;
  }

  public TableActionClass getActionClass() {
    return actionClass;
  }

  public OptimizingType getOptimizingType() {
    return optimizingType;
  }

  public CapabilityTag getCapabilityTag() {
    return capabilityTag;
  }

  public boolean hasReadyTasks() {
    return ready;
  }

  public int inFlightCount() {
    return quota.getInFlightCount(tableId);
  }

  public ControlPhase getPhase() {
    return envelope.getPhase();
  }

  public boolean isCancelRequested() {
    return cancelRequested;
  }

  public boolean canCommitCanceled() {
    return allowPartialCommit && !replanOnRecovery;
  }
}
