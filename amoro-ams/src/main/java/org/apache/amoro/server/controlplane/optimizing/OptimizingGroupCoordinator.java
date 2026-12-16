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

import org.apache.amoro.AmoroTable;
import org.apache.amoro.api.OptimizingTask;
import org.apache.amoro.api.OptimizingTaskId;
import org.apache.amoro.api.OptimizingTaskResult;
import org.apache.amoro.controlplane.spi.CapabilityTag;
import org.apache.amoro.controlplane.spi.CommitPublicationProbe;
import org.apache.amoro.controlplane.spi.CommitReceipt;
import org.apache.amoro.controlplane.spi.FormatLifecyclePlugin;
import org.apache.amoro.controlplane.spi.TableActionClass;
import org.apache.amoro.optimizing.OptimizingType;
import org.apache.amoro.optimizing.TableOptimizingCommitter;
import org.apache.amoro.optimizing.TableOptimizingCommitter.CommitMode;
import org.apache.amoro.process.ProcessStatus;
import org.apache.amoro.server.controlplane.commit.FencedCommitCoordinator;
import org.apache.amoro.server.controlplane.commit.FencedCommitCoordinator.CommitOutcome;
import org.apache.amoro.server.controlplane.dispatch.TaskTimeoutReaper;
import org.apache.amoro.server.controlplane.envelope.ControlPhase;
import org.apache.amoro.server.controlplane.envelope.TableControlEnvelope;
import org.apache.amoro.server.controlplane.optimizing.ManagedOptimizingProcess.ExecutionReconcileOutcome;
import org.apache.amoro.server.controlplane.reconcile.TableTransitions;
import org.apache.amoro.server.controlplane.scheduler.SingleFlightMailBoxScheduler;
import org.apache.amoro.server.optimizing.OptimizingStatus;
import org.apache.amoro.server.optimizing.TaskRuntime;
import org.apache.amoro.server.optimizing.sorter.SorterFactory;
import org.apache.amoro.server.persistence.OptimizingPayloadCodec;
import org.apache.amoro.server.table.DefaultTableRuntime;

import javax.annotation.Nullable;

import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.BooleanSupplier;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.function.Supplier;
import java.util.function.ToLongFunction;

/** Routes optimizers and table events to the owners of planning, task and publication state. */
public final class OptimizingGroupCoordinator {
  private static final Predicate<TableActionClass> OPTIMIZING_LANE =
      TableActionClass::isOptimizingLane;

  private final String groupName;
  private volatile Config config;
  private Function<byte[], TaskCompletion> decodeOutput =
      bytes ->
          TaskCompletion.decodeOutput(bytes, OptimizingPayloadCodec.defaultMaxUncompressedBytes());
  private final PlanningAdmissionCoordinator planning;
  private final ManagedReadyProcessRing ready;
  private final OwnerReconciler owners;
  private final OptimizingRecoveryCoordinator recovery;
  private final TaskTimeoutReaper timeouts;
  private final FencedCommitCoordinator commits;
  private final ManagedProcessFinalizer finalizer;
  private final QuotaLedger quota = new QuotaLedger();
  private volatile Predicate<TableActionClass> quotaProjectionPolicy = OPTIMIZING_LANE;
  private final ConcurrentHashMap<Long, OptimizingStatus> tables = new ConcurrentHashMap<>();
  private final LongAdder[] statusCounts = new LongAdder[OptimizingStatus.values().length];
  private volatile boolean closed;

  public OptimizingGroupCoordinator(
      String groupName,
      Config config,
      PlanningAdmissionCoordinator planning,
      ManagedReadyProcessRing ready,
      OwnerReconciler owners,
      OptimizingRecoveryCoordinator recovery,
      TaskTimeoutReaper timeouts,
      FencedCommitCoordinator commits,
      ManagedProcessFinalizer finalizer) {
    this.groupName = groupName;
    this.config = config;
    this.planning = planning;
    this.ready = ready;
    this.owners = owners;
    this.recovery = recovery;
    this.timeouts = timeouts;
    this.commits = commits;
    this.finalizer = finalizer;
    for (int index = 0; index < statusCounts.length; index++) {
      statusCounts[index] = new LongAdder();
    }
    configure(config);
  }

  void bindOutputDecoder(Function<byte[], TaskCompletion> decoder) {
    this.decodeOutput = decoder;
  }

  /** Allow a projection policy to narrow, but never widen, the optimizing-only quota scope. */
  public void bindQuotaProjectionPolicy(Predicate<TableActionClass> policy) {
    quotaProjectionPolicy = OPTIMIZING_LANE.and(policy);
  }

  public void configure(Config updated) {
    planning.configure(groupName, updated.planningSlots);
    ready.configure(
        groupName,
        updated.taskQuota,
        updated.sorter,
        updated.availableCores,
        updated.maxTimeoutRetries);
    config = updated;
    ready.pendingChanged(groupName);
  }

  public void close() {
    closed = true;
    planning.removeGroup(groupName);
    ready.removeGroup(groupName);
    tables.clear();
  }

  public boolean isClosed() {
    return closed;
  }

  public String groupName() {
    return groupName;
  }

  public ManagedOptimizingProcess createProcess(
      TableControlEnvelope envelope,
      long processId,
      TableActionClass action,
      OptimizingType type,
      CapabilityTag capability,
      boolean allowPartial,
      boolean replan,
      Collection<ManagedTask> tasks) {
    return createProcess(
        envelope,
        processId,
        action,
        type,
        capability,
        allowPartial,
        replan,
        tasks,
        (Supplier<ManagedOptimizingProcess.CommitReadiness>) null);
  }

  public ManagedOptimizingProcess createProcess(
      TableControlEnvelope envelope,
      long processId,
      TableActionClass action,
      OptimizingType type,
      CapabilityTag capability,
      boolean allowPartial,
      boolean replan,
      Collection<ManagedTask> tasks,
      Supplier<ManagedOptimizingProcess.CommitReadiness> commitReadiness) {
    return new ManagedOptimizingProcess(
        envelope,
        processId,
        action,
        type,
        capability,
        allowPartial,
        replan,
        quota,
        planning.budget(),
        tasks,
        decodeOutput,
        commitReadiness);
  }

  public void coresChanged() {
    ready.coresChanged(groupName);
  }

  public long availableCores() {
    return Math.max(1L, onlineCores());
  }

  public long onlineCores() {
    return Math.max(0L, config.availableCores.getAsLong());
  }

  public void registerPending(
      TableControlEnvelope envelope,
      DefaultTableRuntime runtime,
      CapabilityTag capability,
      BooleanSupplier eligible,
      BooleanSupplier wakeUp) {
    registerPending(envelope, runtime, capability, envelope.getPendingUrgency(), eligible, wakeUp);
  }

  public void registerPending(
      TableControlEnvelope envelope,
      DefaultTableRuntime runtime,
      CapabilityTag capability,
      int urgency,
      BooleanSupplier eligible,
      BooleanSupplier wakeUp) {
    registerPendingCapabilities(
        envelope, runtime, Collections.singleton(capability), urgency, eligible, wakeUp);
  }

  public void registerPendingCapabilities(
      TableControlEnvelope envelope,
      DefaultTableRuntime runtime,
      @Nullable Set<CapabilityTag> capabilities,
      int urgency,
      BooleanSupplier eligible,
      BooleanSupplier wakeUp) {
    if (groupName.equals(envelope.getGroupName())) {
      planning.registerPendingCapabilities(
          envelope, runtime, capabilities, urgency, eligible, wakeUp);
    }
  }

  public void registerPending(
      TableControlEnvelope envelope,
      long processId,
      DefaultTableRuntime runtime,
      CapabilityTag capability,
      BooleanSupplier eligible,
      BooleanSupplier wakeUp) {
    if (groupName.equals(envelope.getGroupName())) {
      planning.registerPending(envelope, processId, runtime, capability, eligible, wakeUp);
    }
  }

  public boolean hasPlanningGrant(TableControlEnvelope envelope, long processId) {
    return groupName.equals(envelope.getGroupName()) && planning.hasGrant(envelope, processId);
  }

  public boolean hasPlanningGrantForCheckpoint(TableControlEnvelope envelope, long processId) {
    // Pending table demand has no checkpoint PID yet. Grant ID zero is reserved for direct plans.
    return hasPlanningGrant(
        envelope, processId == 0L ? PlanningAdmissionCoordinator.TABLE_DEMAND : processId);
  }

  public boolean hasPlanningGrant(long tableId, long processId) {
    return planning.hasPlanningGrant(tableId, processId, groupName);
  }

  public boolean hasPlanningGrant(long tableId) {
    return hasPlanningGrant(tableId, PlanningAdmissionCoordinator.TABLE_DEMAND);
  }

  @Nullable
  public CapabilityTag grantedCapability(long tableId) {
    return planning.grantedCapability(tableId, groupName);
  }

  public boolean consumePlanningGrant(long tableId) {
    return planning.consumePlanningGrant(tableId, groupName);
  }

  public boolean releaseUnusedGrant(long tableId) {
    return withdrawPending(tableId);
  }

  public boolean withdrawPending(long tableId) {
    return planning.withdrawPending(tableId, groupName, null);
  }

  public void withdrawPending(TableControlEnvelope envelope) {
    planning.withdrawPending(envelope, groupName);
  }

  public int pendingTaskCount() {
    return ready.pendingTasks(groupName);
  }

  public int executingTaskCount() {
    return ready.ackedTasks(groupName);
  }

  public List<TaskRuntime<?>> tasks() {
    return ready.processes(groupName).stream()
        .flatMap(process -> process.taskRuntimes().stream())
        .collect(java.util.stream.Collectors.toList());
  }

  public void reap(long now, Predicate<String> deadToken) {
    ready
        .processes(groupName)
        .forEach(process -> timeouts.reap(process, now, config.maxTimeoutRetries, deadToken));
  }

  public void evict(long now, String token) {
    ready
        .processes(groupName)
        .forEach(process -> timeouts.evict(process, now, config.maxTimeoutRetries, token));
  }

  public boolean reconcileCancellation(long pid) {
    ManagedOptimizingProcess process = process(pid);
    return process != null && process.reconcileCancellation(System.currentTimeMillis(), commits);
  }

  public boolean reconcileExecution(long pid) {
    ManagedOptimizingProcess process = process(pid);
    return process != null && process.reconcileExecution(System.currentTimeMillis(), commits);
  }

  public ExecutionReconcileOutcome reconcileExecutionOutcome(long processId, long now) {
    ManagedOptimizingProcess process = process(processId);
    return process == null
        ? ExecutionReconcileOutcome.WAITING_TASKS
        : process.reconcileExecutionOutcome(now, commits);
  }

  public void finished(TableControlEnvelope envelope, long pid) {
    ready.remove(pid, envelope.getShardEpoch());
    recovery.forget(envelope.getTableId(), pid, envelope.getShardEpoch());
    onTableChanged(envelope);
  }

  public boolean reserveAnalysis(TableControlEnvelope envelope, long bytes) {
    return planning.reserveAnalysis(envelope, bytes) == bytes;
  }

  public void releaseAnalysis(TableControlEnvelope envelope) {
    planning.budget().releaseAnalysis(envelope.getTableId(), envelope.getSpecGeneration());
  }

  public QuotaLedger quota() {
    return quota;
  }

  public OptimizingTask pollTask(
      Set<CapabilityTag> capabilities, String token, int threadId, long waitNanos)
      throws InterruptedException {
    ready.resetStaleTasks(groupName, token, threadId);
    return ready.poll(
        groupName,
        capabilities,
        config.breakQuotaLimit,
        token,
        threadId,
        waitNanos,
        (supported, start) ->
            planning.requestPlanning(
                groupName, config.sorter, this::onlineCores, supported, start));
  }

  public boolean ackTask(String token, int threadId, OptimizingTaskId taskId) {
    ManagedOptimizingProcess process = process(taskId.getProcessId());
    return process != null && process.ackLegacy(taskId, token, threadId);
  }

  public boolean completeTask(String token, OptimizingTaskResult result) {
    long pid = result.getTaskId().getProcessId();
    ManagedOptimizingProcess process = process(pid);
    if (process == null) {
      return false;
    }
    DefaultTableRuntime runtime = ready.runtime(pid);
    int maxRetries =
        runtime == null
            ? config.maxExecuteRetries
            : Math.max(0, runtime.getOptimizingConfig().getMaxExecuteRetryCount());
    // The process always accounts for the attempt in its internal QuotaLedger.
    boolean publishTaskQuota =
        runtime != null && quotaProjectionPolicy.test(process.getActionClass());
    return process.complete(
        token,
        result,
        System.currentTimeMillis(),
        maxRetries,
        publishTaskQuota ? runtime::publishTaskQuota : ignored -> {});
  }

  public boolean cancelProcess(long pid) {
    ManagedOptimizingProcess process = process(pid);
    return process != null && process.requestCancel();
  }

  public boolean cancelPlanning(TableControlEnvelope envelope, long pid, Runnable wakeup) {
    if (!TableTransitions.requestPlanningCancellation(envelope, pid)) {
      return false;
    }
    withdrawPending(envelope);
    wakeup.run();
    return true;
  }

  public boolean plan(
      TableControlEnvelope envelope,
      BooleanSupplier eligible,
      BooleanSupplier owned,
      Supplier<PlanningAdmissionCoordinator.PlannedWork> work) {
    return groupName.equals(envelope.getGroupName())
        && planning.plan(
            envelope,
            eligible,
            owned,
            () ->
                owners.normalize(envelope.getTableId(), envelope.getShardEpoch())
                    ? work.get()
                    : null);
  }

  public boolean planGranted(
      TableControlEnvelope envelope,
      BooleanSupplier eligible,
      BooleanSupplier owned,
      Supplier<PlanningAdmissionCoordinator.PlannedWork> work) {
    return planGranted(envelope, PlanningAdmissionCoordinator.TABLE_DEMAND, eligible, owned, work);
  }

  public boolean planGranted(
      TableControlEnvelope envelope,
      long processId,
      BooleanSupplier eligible,
      BooleanSupplier owned,
      Supplier<PlanningAdmissionCoordinator.PlannedWork> work) {
    return groupName.equals(envelope.getGroupName())
        && planning.planGranted(
            envelope,
            processId,
            () -> onlineCores() > 0 && eligible.getAsBoolean(),
            owned,
            () ->
                owners.normalize(envelope.getTableId(), envelope.getShardEpoch())
                    ? work.get()
                    : null);
  }

  public boolean admit(
      ManagedOptimizingProcess process, DefaultTableRuntime sorterView, Runnable wakeup) {
    return admit(process, sorterView, wakeup, false);
  }

  public boolean admit(
      ManagedOptimizingProcess process,
      DefaultTableRuntime sorterView,
      Runnable wakeup,
      boolean canceled) {
    TableControlEnvelope envelope = process.getEnvelope();
    boolean admitted =
        groupName.equals(envelope.getGroupName())
            && ready.register(
                groupName,
                process,
                ControlPhase.EXECUTING,
                canceled,
                sorterView,
                () -> {
                  onTableChanged(envelope);
                  wakeup.run();
                });
    if (admitted) {
      onTableChanged(envelope);
    }
    return admitted;
  }

  public OptimizingRecoveryCoordinator.Result recover(
      TableControlEnvelope envelope,
      FormatLifecyclePlugin plugin,
      boolean allowPartial,
      CapabilityTag capability,
      DefaultTableRuntime sorterView,
      Function<byte[], TaskCompletion> decode,
      ToLongFunction<TaskRuntime<?>> retainedBytes,
      SingleFlightMailBoxScheduler scheduler) {
    return recover(
        envelope,
        plugin,
        allowPartial,
        capability,
        sorterView,
        decode,
        retainedBytes,
        scheduler,
        null);
  }

  public OptimizingRecoveryCoordinator.Result recover(
      TableControlEnvelope envelope,
      FormatLifecyclePlugin plugin,
      boolean allowPartial,
      CapabilityTag capability,
      DefaultTableRuntime sorterView,
      Function<byte[], TaskCompletion> decode,
      ToLongFunction<TaskRuntime<?>> retainedBytes,
      SingleFlightMailBoxScheduler scheduler,
      Supplier<ManagedOptimizingProcess.CommitReadiness> commitReadiness) {
    OptimizingRecoveryCoordinator.Result result =
        recovery.recover(
            envelope,
            plugin,
            quota,
            allowPartial,
            capability,
            sorterView,
            decode,
            retainedBytes,
            scheduler,
            commitReadiness);
    onTableChanged(envelope);
    return result;
  }

  public void reap(long pid, long now, Predicate<String> deadToken) {
    ManagedOptimizingProcess process = process(pid);
    if (process != null) {
      timeouts.reap(process, now, config.maxTimeoutRetries, deadToken);
    }
  }

  /** Called by the table mailbox. The committer and publication probe run outside SQL. */
  public CommitOutcome reconcile(
      long pid,
      AmoroTable<?> table,
      TableOptimizingCommitter committer,
      CommitPublicationProbe probe,
      boolean probeOnly) {
    ManagedOptimizingProcess process = process(pid);
    if (process == null) {
      return CommitOutcome.INDETERMINATE_RETRY;
    }
    process.reconcileCancellation(System.currentTimeMillis(), commits);
    TableControlEnvelope envelope = process.getEnvelope();
    long epoch = process.getShardEpoch();
    long tableId = envelope.getTableId();
    ControlPhase phase = process.getPhase();
    CommitOutcome outcome;
    if (probeOnly || phase == ControlPhase.RECONCILING_COMMIT) {
      outcome = commits.reconcileInFlightCommit(tableId, pid, epoch, table, probe);
    } else if (phase == ControlPhase.DRAINING) {
      outcome = CommitOutcome.SEALED_ABORTED;
    } else if (phase == ControlPhase.COMMITTING) {
      outcome =
          commits.commit(
              tableId,
              pid,
              epoch,
              CommitReceipt.defaultCommitToken(pid),
              table,
              () -> process.isCancelRequested() && !process.canCommitCanceled(),
              () ->
                  committer.commit(
                      recovery.isReplay(tableId, pid, epoch)
                          ? CommitMode.RECOVERY_REPLAY
                          : CommitMode.NORMAL),
              probe);
    } else {
      return CommitOutcome.INDETERMINATE_RETRY;
    }
    if (outcome == CommitOutcome.RECONCILE_REQUIRED) {
      return reconcilePublication(envelope, pid, epoch, table, probe);
    }
    return settle(
        envelope,
        pid,
        epoch,
        outcome,
        process.isCancelRequested() ? ProcessStatus.CLOSED : ProcessStatus.FAILED);
  }

  public CommitOutcome reconcilePublication(
      TableControlEnvelope envelope,
      long pid,
      long epoch,
      AmoroTable<?> table,
      CommitPublicationProbe probe) {
    CommitOutcome outcome =
        commits.reconcileInFlightCommit(envelope.getTableId(), pid, epoch, table, probe);
    return settle(envelope, pid, epoch, outcome, ProcessStatus.FAILED);
  }

  private CommitOutcome settle(
      TableControlEnvelope envelope,
      long pid,
      long epoch,
      CommitOutcome outcome,
      ProcessStatus status) {
    return finalizer.settleOutcome(
        envelope,
        pid,
        epoch,
        outcome,
        status,
        () -> {
          ready.remove(pid, epoch);
          recovery.forget(envelope.getTableId(), pid, epoch);
          onTableChanged(envelope);
        });
  }

  public void dispatchPriorityChanged(TableControlEnvelope envelope) {
    if (envelope.getActiveProcessId() > 0) {
      if (envelope.getPhase() == ControlPhase.IDLE) {
        ready.pendingChanged(groupName);
      } else {
        ready.rankChanged(envelope.getActiveProcessId());
      }
    }
  }

  public void onTableChanged(TableControlEnvelope envelope) {
    tables.compute(
        envelope.getTableId(),
        (id, previous) -> {
          OptimizingStatus status =
              groupName.equals(envelope.getGroupName()) && !envelope.isDetached()
                  ? envelope.getProjectedStatus()
                  : null;
          if (previous != status) {
            if (previous != null) {
              statusCounts[previous.ordinal()].decrement();
            }
            if (status != null) {
              statusCounts[status.ordinal()].increment();
            }
          }
          return status;
        });
  }

  public void detach(TableControlEnvelope envelope) {
    long generation = planning.detach(envelope);
    ready.removeTable(envelope.getTableId(), generation);
    recovery.forgetTable(envelope.getTableId(), generation);
    tables.computeIfPresent(
        envelope.getTableId(),
        (id, previous) -> {
          statusCounts[previous.ordinal()].decrement();
          return null;
        });
  }

  public long tableCount(OptimizingStatus status) {
    return statusCounts[status.ordinal()].sum();
  }

  public ManagedOptimizingProcess process(long pid) {
    ManagedOptimizingProcess process = ready.get(pid);
    return process != null && groupName.equals(process.getEnvelope().getGroupName())
        ? process
        : null;
  }

  public static final class Config {
    private final int planningSlots;
    private final int taskQuota;
    private final int maxExecuteRetries;
    private final int maxTimeoutRetries;
    private final boolean breakQuotaLimit;
    private final SorterFactory sorter;
    private final java.util.function.LongSupplier availableCores;

    public Config(
        int planningSlots,
        int taskQuota,
        int maxExecuteRetries,
        int maxTimeoutRetries,
        boolean breakQuotaLimit,
        SorterFactory sorter) {
      this(
          planningSlots,
          taskQuota,
          maxExecuteRetries,
          maxTimeoutRetries,
          breakQuotaLimit,
          sorter,
          () -> 1);
    }

    public Config(
        int planningSlots,
        int taskQuota,
        int maxExecuteRetries,
        int maxTimeoutRetries,
        boolean breakQuotaLimit,
        SorterFactory sorter,
        java.util.function.LongSupplier availableCores) {
      if (planningSlots <= 0 || taskQuota <= 0 || maxExecuteRetries < 0 || maxTimeoutRetries < 0) {
        throw new IllegalArgumentException("Invalid optimizing group limits");
      }
      this.planningSlots = planningSlots;
      this.taskQuota = taskQuota;
      this.maxExecuteRetries = maxExecuteRetries;
      this.maxTimeoutRetries = maxTimeoutRetries;
      this.breakQuotaLimit = breakQuotaLimit;
      this.sorter = sorter;
      this.availableCores = availableCores;
    }
  }
}
