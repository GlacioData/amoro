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
import org.apache.amoro.controlplane.spi.ExecutionMode;
import org.apache.amoro.controlplane.spi.TableActionClass;
import org.apache.amoro.exception.RuntimeStateConflictException;
import org.apache.amoro.optimizing.OptimizingType;
import org.apache.amoro.process.ProcessStatus;
import org.apache.amoro.process.StagedTaskDescriptor;
import org.apache.amoro.server.AmoroManagementConf;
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

import javax.annotation.Nullable;

import java.lang.ref.ReferenceQueue;
import java.lang.ref.WeakReference;
import java.lang.reflect.Field;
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
import java.util.function.IntSupplier;
import java.util.function.Supplier;

/** Owns one table's task attempts. SQL and projection use the same per-process ordering. */
public final class ManagedOptimizingProcess extends PersistentBase {
  public enum CommitReadiness {
    READY,
    INELIGIBLE,
    DEFER
  }

  public enum ExecutionReconcileOutcome {
    WAITING_TASKS,
    COMMIT_DEFERRED,
    PHASE_CHANGED
  }

  static final int DEFAULT_MAX_TIMEOUT_RETRIES =
      AmoroManagementConf.SELF_OPTIMIZING_MAX_TIMEOUT_RETRY_COUNT.defaultValue();

  private static final long IMPLICIT_ACK_ATTEMPT = Long.MIN_VALUE;
  private static final ReferenceQueue<ManagedOptimizingProcess> QUOTA_REF_QUEUE =
      new ReferenceQueue<>();
  private static final ConcurrentHashMap<ProcessKey, QuotaRef> QUOTA_REFS =
      new ConcurrentHashMap<>();
  private final long processId;
  private final long tableId;
  private final long shardEpoch;
  private final TableControlEnvelope envelope;
  @Nullable private final TableActionClass actionClass;
  @Nullable private final OptimizingType optimizingType;
  private final CapabilityTag capabilityTag;
  private final boolean allowPartialCommit;
  private final boolean replanOnRecovery;
  private final QuotaLedger quota;
  private final PlanningMemoryBudget budget;
  private final Function<byte[], TaskCompletion> decodeOutput;
  private final Supplier<CommitReadiness> commitReadiness;
  private final FencedOptimizingTransaction transaction = new FencedOptimizingTransaction();
  private final ReentrantLock lock = new ReentrantLock();
  private final ManagedTasks tasks;
  private final Map<Worker, Set<ManagedTask>> assignments = new ConcurrentHashMap<>();
  private TaskAssignments assignmentIndex;
  private IntSupplier maxTimeoutRetries;
  private volatile boolean commitDeferred;
  private volatile long executionProgressVersion;
  private volatile boolean ready;
  private volatile int pendingTasks;
  private volatile int ackedTasks;
  private volatile boolean cancelRequested;
  private volatile boolean discardOnCancel;
  private volatile boolean detached;
  private boolean active;
  private boolean transactionChanged;
  private volatile Runnable onChange = () -> {};

  /**
   * Legacy constructor defaulting action classification to {@link TableActionClass#REWRITE_DATA}.
   */
  public ManagedOptimizingProcess(
      TableControlEnvelope envelope,
      long processId,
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
        TableActionClass.REWRITE_DATA,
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

  /**
   * Legacy constructor defaulting action classification to {@link TableActionClass#REWRITE_DATA}.
   */
  public ManagedOptimizingProcess(
      TableControlEnvelope envelope,
      long processId,
      OptimizingType optimizingType,
      CapabilityTag capabilityTag,
      boolean allowPartialCommit,
      boolean replanOnRecovery,
      QuotaLedger quota,
      PlanningMemoryBudget budget,
      Collection<ManagedTask> tasks,
      Function<byte[], TaskCompletion> decodeOutput,
      Supplier<CommitReadiness> commitReadiness) {
    this(
        envelope,
        processId,
        TableActionClass.REWRITE_DATA,
        optimizingType,
        capabilityTag,
        allowPartialCommit,
        replanOnRecovery,
        quota,
        budget,
        tasks,
        decodeOutput,
        commitReadiness);
  }

  public ManagedOptimizingProcess(
      TableControlEnvelope envelope,
      long processId,
      @Nullable TableActionClass actionClass,
      @Nullable OptimizingType optimizingType,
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
      @Nullable TableActionClass actionClass,
      @Nullable OptimizingType optimizingType,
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
    this.actionClass = actionClass;
    this.optimizingType =
        OptimizingProjectionPolicy.allowStatusProjection(actionClass)
            ? Objects.requireNonNull(optimizingType, "optimizingType")
            : optimizingType;
    this.capabilityTag = Objects.requireNonNull(capabilityTag, "capabilityTag");
    this.allowPartialCommit = allowPartialCommit;
    this.replanOnRecovery = replanOnRecovery;
    this.quota = Objects.requireNonNull(quota, "quota");
    this.budget = budget;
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
    registerQuotaVisibility();
  }

  /** Call after publishing the durable process or completing its recovery transaction. */
  public void activate(ControlPhase initialPhase, boolean canceled, Runnable listener) {
    activate(initialPhase, canceled, listener, null, () -> DEFAULT_MAX_TIMEOUT_RETRIES);
  }

  void activate(
      ControlPhase initialPhase,
      boolean canceled,
      Runnable listener,
      TaskAssignments index,
      IntSupplier maxTimeoutRetries) {
    lock.lock();
    try {
      if (active
          || detached
          || !(OptimizingProjectionPolicy.allowStatusProjection(actionClass)
              ? envelope.projectManagedProcess(
                  tasks.generation(), shardEpoch, processId, initialPhase, optimizingType)
              : envelope.projectManagedNonOptimizingProcess(
                  tasks.generation(),
                  shardEpoch,
                  processId,
                  initialPhase,
                  ExecutionMode.OPTIMIZER_TASKS))) {
        throw new IllegalStateException("Process activation no longer owns its table");
      }
      cancelRequested = canceled;
      onChange = Objects.requireNonNull(listener, "listener");
      assignmentIndex = index;
      this.maxTimeoutRetries = maxTimeoutRetries;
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
      if (reported == ManagedTask.MISSING_ATTEMPT) {
        if (task == null || task.attempt > 1 || task.retry != 0 || task.timeoutRetries != 0) {
          return false;
        }
        attempt = task.attempt;
      } else {
        attempt = reported;
      }
      if (!matches(task, Status.ACKED, token, result.getThreadId(), attempt)) {
        return false;
      }
      descriptor = task.runtime.getTaskDescriptor();
    } finally {
      lock.unlock();
    }
    TaskCompletion decoded =
        TaskCompletion.decode(result, bytes -> decodeOutput.apply(bytes).summarize(descriptor));
    byte[] persistedOutput = OptimizingPayloadCodec.encode(decoded.output);
    return Boolean.TRUE.equals(
        mutate(
            session -> {
              ManagedTask task = task(id);
              if (!matches(task, Status.ACKED, token, result.getThreadId(), attempt)) {
                return false;
              }
              long cost = Math.max(0, task.cost) + Math.max(0, now - task.start);
              int retry = Math.addExact(task.retry, 1);
              long[] actualReleased = new long[1];
              boolean rejected =
                  decoded.reason == null
                      && !tasks.tradeTaskPayload(
                          task.inputBytes, decoded.outputBytes, actualReleased);
              TaskCompletion completion =
                  rejected
                      ? TaskCompletion.failure(
                          "Retained task output ("
                              + decoded.outputBytes
                              + " bytes) exceeds planning memory budget")
                      : decoded;
              Status status = completion.reason == null ? Status.SUCCESS : Status.FAILED;
              boolean retrying =
                  status == Status.FAILED
                      && task.retry < maxRetries
                      && !cancelRequested
                      && (!rejected || !exceedsBudgetLimit(decoded.outputBytes));
              Runnable revertTrade = null;
              if (status == Status.SUCCESS) {
                revertTrade =
                    () -> tasks.revertTaskPayload(completion.outputBytes, actualReleased[0]);
                NestedSqlSession.registerAfterRollback(revertTrade);
              }
              if (!task.complete(
                  mapper(session),
                  completion,
                  status == Status.SUCCESS ? persistedOutput : null,
                  status,
                  now,
                  cost,
                  retry,
                  retrying)) {
                if (revertTrade != null) {
                  // The outer transaction may still roll back. Compensate exactly once.
                  NestedSqlSession.registerAfterCommit(revertTrade);
                }
                return false;
              }
              boolean publishUserQuota =
                  OptimizingProjectionPolicy.allowUserVisibleQuotaPublication(actionClass);
              TaskRuntime.TaskQuota attemptQuota =
                  publishUserQuota
                      ? task.runtime.completedAttemptQuota(now, retry, completion.reason)
                      : null;
              if (publishUserQuota) {
                mapper(session).insertTaskQuota(attemptQuota);
              }
              afterCommit(
                  () -> {
                    task.cost = cost;
                    task.retry = retry;
                    task.runtime.projectCompletedAttempt(
                        now, cost, retry, completion.reason, completion.output, completion.summary);
                    removeAssignment(task);
                    quota.onCompletedOrFailed(tableId);
                    if (retrying) {
                      resetForRetry(task);
                    } else {
                      // Keep failed input reserved until the SQL commit is acknowledged.
                      if (status == Status.FAILED) {
                        tasks.tradeTaskPayload(task.inputBytes, 0L, actualReleased);
                      }
                      tasks.completeTerminal(task, status, completion.outputBytes);
                    }
                    if (publishUserQuota && publishQuota != null) {
                      publishQuota.accept(attemptQuota);
                    }
                  });
              if (!retrying) {
                prepareCommit(session, status, now, false);
              }
              return true;
            }));
  }

  // PlanningMemoryBudget exposes usage but no capacity accessor. Only inspect its immutable limit
  // on rejection. Probing capacity with a reservation would interfere with other tables.
  // https://docs.oracle.com/javase/8/docs/api/java/lang/reflect/Field.html#getLong-java.lang.Object-
  private boolean exceedsBudgetLimit(long bytes) {
    try {
      Field limit = PlanningMemoryBudget.class.getDeclaredField("limit");
      limit.setAccessible(true);
      return bytes > limit.getLong(budget);
    } catch (ReflectiveOperationException | SecurityException unavailable) {
      // If the limit cannot be read, the normal execution retry bound still applies.
      return false;
    }
  }

  private void resetForRetry(ManagedTask task) {
    commitDeferred = false;
    tasks.reset(task);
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
              return timeout(session, task, now, maxRetries) != null;
            }));
  }

  /** Returns the fenced transition's destination, or null if another attempt won. */
  @Nullable
  private Status timeout(NestedSqlSession session, ManagedTask task, long now, int maxRetries) {
    boolean retry = task.timeoutRetries < maxRetries && !cancelRequested;
    if (!task.timeout(mapper(session), now, retry)) {
      return null;
    }
    afterCommit(
        () -> {
          removeAssignment(task);
          task.timeoutRetries++;
          quota.onReset(tableId);
          if (retry) {
            resetForRetry(task);
          } else {
            tasks.terminal(task, Status.FAILED);
          }
        });
    if (!retry) {
      prepareCommit(session, Status.FAILED, now, false);
    }
    return retry ? Status.PLANNED : Status.FAILED;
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
              int maxRetries = maxTimeoutRetries.getAsInt();
              long now = System.currentTimeMillis();
              boolean reset = false;
              // Assignment removal runs after commit, under this same process lock.
              for (ManagedTask task : assigned) {
                if (task.status() == Status.ACKED) {
                  Status next = timeout(session, task, now, maxRetries);
                  if (next == Status.FAILED) {
                    // prepareCommit owns cancellation of the remaining siblings.
                    return true;
                  }
                  reset |= next == Status.PLANNED;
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
    return cancelRequested && reconcileExecution(now, commits);
  }

  public boolean reconcileExecution(long now) {
    return reconcileExecutionOutcome(now) == ExecutionReconcileOutcome.PHASE_CHANGED;
  }

  boolean reconcileExecution(long now, FencedCommitCoordinator commits) {
    // Legacy callers ask whether there was work to perform in this invocation.
    return (getPhase() == ControlPhase.EXECUTING || shouldSealOnDrain(commits))
        && reconcileExecutionOutcome(now, commits) == ExecutionReconcileOutcome.PHASE_CHANGED;
  }

  private boolean shouldSealOnDrain(FencedCommitCoordinator commits) {
    return cancelRequested
        && commits != null
        && getPhase() == ControlPhase.COMMITTING
        && !canCommitCanceled();
  }

  /** An execution step can observe a phase change already committed by the final task. */
  public ExecutionReconcileOutcome reconcileExecutionOutcome(long now) {
    return reconcileExecutionOutcome(now, null);
  }

  ExecutionReconcileOutcome reconcileExecutionOutcome(long now, FencedCommitCoordinator commits) {
    if (getPhase() != ControlPhase.EXECUTING && !shouldSealOnDrain(commits)) {
      return ExecutionReconcileOutcome.PHASE_CHANGED;
    }
    if (!cancelRequested && !commitDeferred && (pendingTasks != 0 || ackedTasks != 0)) {
      return ExecutionReconcileOutcome.WAITING_TASKS;
    }
    ExecutionReconcileOutcome result =
        mutate(
            session -> {
              if (getPhase() == ControlPhase.EXECUTING) {
                if (!cancelRequested && !commitDeferred && tasks.unfinished() > 0) {
                  return ExecutionReconcileOutcome.WAITING_TASKS;
                }
                return prepareCommit(session, null, now, cancelRequested);
              }
              if (shouldSealOnDrain(commits)) {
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
              }
              return ExecutionReconcileOutcome.PHASE_CHANGED;
            });
    return result == null ? ExecutionReconcileOutcome.WAITING_TASKS : result;
  }

  /** Changes once per committed mutation, including a change in commit readiness. */
  public long executionProgressVersion() {
    return executionProgressVersion;
  }

  public boolean isCommitDeferred() {
    return commitDeferred && !detached && getPhase() == ControlPhase.EXECUTING;
  }

  private ExecutionReconcileOutcome prepareCommit(
      NestedSqlSession session, Status completed, long now, boolean cancel) {
    int remaining = tasks.unfinished() - (completed == null ? 0 : 1);
    if (!cancel && completed == Status.SUCCESS && remaining > 0) {
      return ExecutionReconcileOutcome.WAITING_TASKS;
    }
    int successes = tasks.successes() + (completed == Status.SUCCESS ? 1 : 0);
    boolean canceled = cancel || cancelRequested;
    boolean attemptPublish =
        ManagedTasks.canPublish(tasks.size(), successes, canceled, canCommitCanceled());
    CommitReadiness readiness =
        attemptPublish ? evaluateCommitReadiness(session) : CommitReadiness.READY;
    if (attemptPublish && readiness == CommitReadiness.DEFER) {
      if (!commitDeferred) {
        afterCommit(() -> commitDeferred = true);
      }
      return ExecutionReconcileOutcome.COMMIT_DEFERRED;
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
    return ExecutionReconcileOutcome.PHASE_CHANGED;
  }

  private CommitReadiness evaluateCommitReadiness(NestedSqlSession session) {
    if (commitReadiness == null) {
      return CommitReadiness.READY;
    }
    TableRuntimeMeta runtime = getMapper(session, TableRuntimeMapper.class).selectRuntime(tableId);
    if (runtime != null) {
      if (!Objects.equals(runtime.getGroupName(), envelope.getGroupName())
          || (OptimizingProjectionPolicy.allowStatusProjection(actionClass)
              && !TableConfigurations.parseTableConfig(runtime.getTableConfig())
                  .getOptimizingConfig()
                  .isEnabled())) {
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
          T result;
          try {
            result = change.apply(session);
          } finally {
            // Rollback hooks run in registration order. Restore the payload before unlocking.
            NestedSqlSession.registerAfterRollback(lock::unlock);
          }
          NestedSqlSession.registerAfterCommit(
              () -> {
                boolean changed = transactionChanged;
                try {
                  if (changed) {
                    updateReady();
                    // Publish all committed projections before waking lock-free observers.
                    executionProgressVersion++;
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
    boolean executing = getPhase() == ControlPhase.EXECUTING;
    if (!executing) {
      commitDeferred = false;
    }
    pendingTasks = tasks.unfinished() - tasks.acked();
    ackedTasks = tasks.acked();
    ready = executing && !cancelRequested && tasks.peek() != null;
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

  @Nullable
  public TableActionClass getActionClass() {
    return actionClass;
  }

  @Nullable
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

  /**
   * Returns user-visible running optimizing quota time in {@code [start, end]}, suppressing
   * non-optimizing maintenance actions even when executed via optimizer tasks.
   */
  public long getRunningQuotaTime(long start, long end) {
    if (!OptimizingProjectionPolicy.allowUserVisibleQuotaPublication(actionClass)) {
      return 0L;
    }
    return taskRuntimes().stream()
        .filter(task -> !task.finished())
        .mapToLong(task -> task.getQuotaTime(start, end))
        .sum();
  }

  /**
   * Returns whether a managed optimizing process for {@code (tableId, processId)} is permitted to
   * contribute to user-visible optimizing quota windows.
   */
  public static boolean allowsUserVisibleQuota(long tableId, long processId) {
    drainQuotaRefQueue();
    QuotaRef ref = QUOTA_REFS.get(new ProcessKey(tableId, processId));
    if (ref == null) {
      return true;
    }
    ManagedOptimizingProcess process = ref.get();
    if (process == null) {
      QUOTA_REFS.remove(ref.key, ref);
      return true;
    }
    return OptimizingProjectionPolicy.allowUserVisibleQuotaPublication(process.actionClass);
  }

  private void registerQuotaVisibility() {
    drainQuotaRefQueue();
    ProcessKey key = new ProcessKey(tableId, processId);
    QUOTA_REFS.put(key, new QuotaRef(key, this, QUOTA_REF_QUEUE));
  }

  private static void drainQuotaRefQueue() {
    QuotaRef stale;
    while ((stale = (QuotaRef) QUOTA_REF_QUEUE.poll()) != null) {
      QUOTA_REFS.remove(stale.key, stale);
    }
  }

  private static final class ProcessKey {
    private final long tableId;
    private final long processId;

    private ProcessKey(long tableId, long processId) {
      this.tableId = tableId;
      this.processId = processId;
    }

    @Override
    public boolean equals(Object other) {
      if (this == other) {
        return true;
      }
      if (!(other instanceof ProcessKey)) {
        return false;
      }
      ProcessKey that = (ProcessKey) other;
      return tableId == that.tableId && processId == that.processId;
    }

    @Override
    public int hashCode() {
      return Objects.hash(tableId, processId);
    }
  }

  private static final class QuotaRef extends WeakReference<ManagedOptimizingProcess> {
    private final ProcessKey key;

    private QuotaRef(
        ProcessKey key,
        ManagedOptimizingProcess referent,
        ReferenceQueue<ManagedOptimizingProcess> queue) {
      super(referent, queue);
      this.key = key;
    }
  }
}
