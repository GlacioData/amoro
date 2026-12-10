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
import org.apache.amoro.process.StagedTaskDescriptor;
import org.apache.amoro.server.controlplane.commit.FencedCommitCoordinator;
import org.apache.amoro.server.controlplane.commit.FencedCommitCoordinator.CommitOutcome;
import org.apache.amoro.server.controlplane.envelope.ControlPhase;
import org.apache.amoro.server.controlplane.envelope.TableControlEnvelope;
import org.apache.amoro.server.controlplane.optimizing.TaskAssignments.Worker;
import org.apache.amoro.server.controlplane.reconcile.TableTransitions;
import org.apache.amoro.server.optimizing.TaskRuntime;
import org.apache.amoro.server.optimizing.TaskRuntime.Status;
import org.apache.amoro.server.persistence.NestedSqlSession;
import org.apache.amoro.server.persistence.OptimizingPayloadCodec;
import org.apache.amoro.server.persistence.PersistentBase;
import org.apache.amoro.server.persistence.TableRuntimeMeta;
import org.apache.amoro.server.persistence.mapper.OptimizingProcessMapper;
import org.apache.amoro.server.persistence.mapper.TableRuntimeMapper;
import org.apache.amoro.server.table.TableConfigurations;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Supplier;

/** Owns one table's task attempts. SQL and projection use the same per-process ordering. */
public final class ManagedOptimizingProcess extends PersistentBase {
  public enum CommitReadiness {
    READY,
    INELIGIBLE,
    DEFER
  }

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
  private final Supplier<CommitReadiness> commitReadiness;
  private final FencedOptimizingTransaction transaction = new FencedOptimizingTransaction();
  private final ReentrantLock lock = new ReentrantLock();
  private final ManagedTasks tasks;
  private final Map<Worker, Set<ManagedTask>> assignments = new ConcurrentHashMap<>();
  private TaskAssignments assignmentIndex;
  private volatile boolean ready;
  private volatile int pendingTasks;
  private volatile int ackedTasks;
  private volatile boolean cancelRequested;
  private volatile boolean discardOnCancel;
  private volatile boolean detached;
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
    this(
        envelope,
        processId,
        actionClass,
        optimizingType,
        capabilityTag,
        allowPartialCommit,
        replanOnRecovery,
        quota,
        budget,
        tasks,
        decodeOutput,
        (Supplier<CommitReadiness>) null);
  }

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
      Function<byte[], TaskCompletion> decodeOutput,
      Supplier<CommitReadiness> commitReadiness) {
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
    this.decodeOutput =
        decodeOutput == null
            ? bytes ->
                TaskCompletion.decodeOutput(
                    bytes, OptimizingPayloadCodec.defaultMaxUncompressedBytes())
            : decodeOutput;
    this.commitReadiness = commitReadiness;
    this.tasks =
        new ManagedTasks(
            tableId, processId, envelope.useManagedSpecGeneration(), quota, budget, tasks);
  }

  /** Call after publishing the durable process or completing its recovery transaction. */
  public void activate(ControlPhase initialPhase, boolean canceled, Runnable listener) {
    activate(initialPhase, canceled, listener, null);
  }

  void activate(
      ControlPhase initialPhase, boolean canceled, Runnable listener, TaskAssignments index) {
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
      assignmentIndex = index;
      tasks.recomputeQuota();
      tasks.forEachAcked(this::recordAssignment);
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
    if (!ready || envelope.isDispatchBlocked()) {
      return null;
    }
    return mutate(
        session -> {
          ManagedTask task = tasks.peek();
          if (!ready
              || envelope.isDispatchBlocked()
              || task == null
              || quota.getInFlightCount(tableId) >= quotaLimit) {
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
              afterCommit(
                  () -> {
                    tasks.ack(task);
                    recordAssignment(task);
                  });
              return true;
            }));
  }

  public boolean complete(String token, OptimizingTaskResult result, long now, int maxRetries) {
    return complete(token, result, now, maxRetries, ignored -> {});
  }

  boolean complete(
      String token,
      OptimizingTaskResult result,
      long now,
      int maxRetries,
      Consumer<TaskRuntime.TaskQuota> publishQuota) {
    OptimizingTaskId id = result.getTaskId();
    long reported = ManagedTask.attemptId(result.getSummary());
    long attempt;
    StagedTaskDescriptor<?, ?, ?> descriptor;
    lock.lock();
    try {
      ManagedTask task = task(id);
      attempt = reported == ManagedTask.MISSING_ATTEMPT && task != null ? task.attempt : reported;
      if (!matches(task, Status.ACKED, token, result.getThreadId(), attempt)) {
        return false;
      }
      descriptor = task.runtime.getTaskDescriptor();
    } finally {
      lock.unlock();
    }
    TaskCompletion completion =
        TaskCompletion.decode(result, bytes -> decodeOutput.apply(bytes).summarize(descriptor));
    byte[] persistedOutput = OptimizingPayloadCodec.encode(completion.output);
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
              long retainedOutputBytes = status == Status.SUCCESS ? completion.outputBytes : 0L;
              long[] actualReleased = new long[1];
              if (!retrying) {
                if (!tasks.tradeTaskPayload(task.inputBytes, retainedOutputBytes, actualReleased)) {
                  throw new IllegalStateException(
                      "Retained task output exceeds available planning memory");
                }
                NestedSqlSession.registerAfterRollback(
                    () -> tasks.revertTaskPayload(retainedOutputBytes, actualReleased[0]));
              }
              if (!task.complete(
                  mapper(session),
                  completion,
                  persistedOutput,
                  status,
                  now,
                  cost,
                  retry,
                  retrying)) {
                if (!retrying) {
                  tasks.revertTaskPayload(retainedOutputBytes, actualReleased[0]);
                }
                return false;
              }
              TaskRuntime.TaskQuota attemptQuota =
                  task.runtime.completedAttemptQuota(now, retry, completion.reason);
              mapper(session).insertTaskQuota(attemptQuota);
              afterCommit(
                  () -> {
                    task.cost = cost;
                    task.retry = retry;
                    task.runtime.projectCompletedAttempt(
                        now, cost, retry, completion.reason, completion.output, completion.summary);
                    publishQuota.accept(attemptQuota);
                    removeAssignment(task);
                    quota.onCompletedOrFailed(tableId);
                    if (retrying) {
                      tasks.reset(task);
                    } else {
                      tasks.completeTerminal(task, status, retainedOutputBytes);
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
                    removeAssignment(task);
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

  private void recordAssignment(ManagedTask task) {
    if (task.token == null) {
      return;
    }
    Worker worker = new Worker(task.token, task.threadId);
    Set<ManagedTask> assigned = assignments.get(worker);
    if (assigned == null) {
      assigned = new HashSet<>();
      assigned.add(task);
      assignments.put(worker, assigned);
      if (assignmentIndex != null) {
        assignmentIndex.add(worker, this);
      }
    } else {
      assigned.add(task);
    }
  }

  private void removeAssignment(ManagedTask task) {
    if (task.token == null) {
      return;
    }
    Worker worker = new Worker(task.token, task.threadId);
    Set<ManagedTask> assigned = assignments.get(worker);
    if (assigned != null && assigned.remove(task) && assigned.isEmpty()) {
      assignments.remove(worker);
      if (assignmentIndex != null) {
        assignmentIndex.remove(worker, this);
      }
    }
  }

  private void clearAssignments() {
    if (assignmentIndex != null) {
      assignments.keySet().forEach(worker -> assignmentIndex.remove(worker, this));
    }
    assignments.clear();
  }

  boolean resetStaleTasks(Worker worker) {
    if (!assignments.containsKey(worker) || getPhase() != ControlPhase.EXECUTING) {
      return false;
    }
    return Boolean.TRUE.equals(
        mutate(
            session -> {
              Set<ManagedTask> assigned = assignments.get(worker);
              if (assigned == null || getPhase() != ControlPhase.EXECUTING) {
                return false;
              }
              boolean reset = false;
              for (ManagedTask task : new ArrayList<>(assigned)) {
                if (task.status() == Status.ACKED
                    && mapper(session).resetTaskFenced(processId, task.id(), task.attempt, false)
                        == 1) {
                  reset = true;
                  afterCommit(
                      () -> {
                        removeAssignment(task);
                        quota.onReset(tableId);
                        tasks.reset(task);
                      });
                }
              }
              return reset;
            }));
  }

  /** Persists user intent first; the table mailbox calls reconcileCancellation to converge it. */
  public boolean requestCancel() {
    return requestCancel(true);
  }

  public boolean cancelBeforeCommit() {
    if (cancelRequested && discardOnCancel) {
      return !detached && getPhase() == ControlPhase.EXECUTING;
    }
    return Boolean.TRUE.equals(
        mutate(
            session -> {
              if (getPhase() != ControlPhase.EXECUTING) {
                return false;
              }
              if (!cancelRequested || !discardOnCancel) {
                TableTransitions.writeManagedCancellation(session, this, false);
                afterCommit(
                    () -> {
                      cancelRequested = true;
                      discardOnCancel = true;
                    });
              }
              return true;
            }));
  }

  public boolean requestCancel(boolean permitPartialCommit) {
    if (cancelRequested && discardOnCancel) {
      return !detached;
    }
    return Boolean.TRUE.equals(
        mutate(
            session -> {
              boolean commitPartial =
                  permitPartialCommit
                      && getPhase() == ControlPhase.EXECUTING
                      && canCommitCanceled();
              if (!cancelRequested || (!commitPartial && !discardOnCancel)) {
                TableTransitions.writeManagedCancellation(session, this, commitPartial);
                afterCommit(
                    () -> {
                      cancelRequested = true;
                      discardOnCancel |= !commitPartial;
                    });
              }
              return true;
            }));
  }

  boolean reconcileCancellation(long now, FencedCommitCoordinator commits) {
    return reconcileExecution(now, commits, false);
  }

  boolean reconcileExecution(long now, FencedCommitCoordinator commits) {
    return reconcileExecution(now, commits, true);
  }

  private boolean reconcileExecution(
      long now, FencedCommitCoordinator commits, boolean allowPendingCommit) {
    boolean readyToPrepare =
        cancelRequested
            || (allowPendingCommit
                && getPhase() == ControlPhase.EXECUTING
                && pendingTasks == 0
                && ackedTasks == 0);
    if (!readyToPrepare) {
      return false;
    }
    return Boolean.TRUE.equals(
        mutate(
            session -> {
              if (getPhase() == ControlPhase.EXECUTING) {
                if (!cancelRequested && tasks.unfinished() > 0) {
                  return false;
                }
                prepareCommit(session, null, now, cancelRequested);
              } else if (cancelRequested
                  && commits != null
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
    boolean attemptPublish =
        ManagedTasks.canPublish(tasks.size(), successes, canceled, canCommitCanceled());
    CommitReadiness readiness =
        attemptPublish ? evaluateCommitReadiness(session) : CommitReadiness.READY;
    if (attemptPublish && readiness == CommitReadiness.DEFER) {
      return;
    }
    boolean ineligible = attemptPublish && readiness == CommitReadiness.INELIGIBLE;
    boolean publish = attemptPublish && !ineligible;
    ControlPhase next = publish ? ControlPhase.COMMITTING : ControlPhase.DRAINING;
    ProcessStatus outcome =
        ineligible
            ? ProcessStatus.CLOSED
            : ManagedTasks.outcome(tasks.size(), successes, canceled, publish);
    if (remaining > 0) {
      int changed =
          mapper(session)
              .cancelUnfinishedTasksFenced(tableId, processId, now, "Process is finishing");
      if (changed != remaining) {
        throw new RuntimeStateConflictException(tableId, "task_runtime");
      }
      afterCommit(
          () -> {
            clearAssignments();
            tasks.cancelUnfinished();
            if (!publish) {
              tasks.releaseCompletedOutputs();
            }
          });
    } else if (!publish) {
      afterCommit(tasks::releaseCompletedOutputs);
    }
    persistPhase(session, next, canceled, outcome);
  }

  private CommitReadiness evaluateCommitReadiness(NestedSqlSession session) {
    if (commitReadiness == null) {
      return CommitReadiness.READY;
    }
    TableRuntimeMeta runtime = getMapper(session, TableRuntimeMapper.class).selectRuntime(tableId);
    if (runtime != null) {
      if (!Objects.equals(runtime.getGroupName(), envelope.getGroupName())
          || !TableConfigurations.parseTableConfig(runtime.getTableConfig())
              .getOptimizingConfig()
              .isEnabled()) {
        return CommitReadiness.INELIGIBLE;
      }
    }
    CommitReadiness readiness = commitReadiness.get();
    return readiness == null ? CommitReadiness.READY : readiness;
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
        clearAssignments();
        tasks.detach(active);
      }
    } finally {
      lock.unlock();
    }
  }

  public List<TaskRuntime<?>> taskRuntimes() {
    lock.lock();
    try {
      return tasks.runtimes();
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

  public boolean hasTask(OptimizingTaskId id) {
    lock.lock();
    try {
      return task(id) != null;
    } finally {
      lock.unlock();
    }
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
    pendingTasks = tasks.unfinished() - tasks.acked();
    ackedTasks = tasks.acked();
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

  int pendingTasks() {
    return pendingTasks;
  }

  int ackedTasks() {
    return ackedTasks;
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

  public boolean isDetached() {
    return detached;
  }

  public boolean isCancelRequested() {
    return cancelRequested;
  }

  public boolean canCommitCanceled() {
    return allowPartialCommit && !replanOnRecovery && !discardOnCancel;
  }
}
