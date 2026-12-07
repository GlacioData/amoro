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
import org.apache.amoro.optimizing.TableOptimizingCommitter;
import org.apache.amoro.optimizing.TableOptimizingCommitter.CommitMode;
import org.apache.amoro.process.ProcessStatus;
import org.apache.amoro.server.controlplane.commit.FencedCommitCoordinator;
import org.apache.amoro.server.controlplane.commit.FencedCommitCoordinator.CommitOutcome;
import org.apache.amoro.server.controlplane.dispatch.TaskTimeoutReaper;
import org.apache.amoro.server.controlplane.envelope.ControlPhase;
import org.apache.amoro.server.controlplane.envelope.TableControlEnvelope;
import org.apache.amoro.server.controlplane.reconcile.TableTransitions;
import org.apache.amoro.server.controlplane.scheduler.SingleFlightMailBoxScheduler;
import org.apache.amoro.server.optimizing.OptimizingStatus;
import org.apache.amoro.server.optimizing.TaskRuntime;
import org.apache.amoro.server.optimizing.sorter.SorterFactory;
import org.apache.amoro.server.table.DefaultTableRuntime;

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
  private final String groupName;
  private final Config config;
  private final PlanningAdmissionCoordinator planning;
  private final ManagedReadyProcessRing ready;
  private final OwnerReconciler owners;
  private final OptimizingRecoveryCoordinator recovery;
  private final TaskTimeoutReaper timeouts;
  private final FencedCommitCoordinator commits;
  private final ManagedProcessFinalizer finalizer;
  private final QuotaLedger quota = new QuotaLedger();
  private final ConcurrentHashMap<Long, OptimizingStatus> tables = new ConcurrentHashMap<>();
  private final LongAdder[] statusCounts = new LongAdder[OptimizingStatus.values().length];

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
    planning.configure(groupName, config.planningSlots);
    ready.configure(groupName, config.taskQuota, config.sorter);
  }

  public QuotaLedger quota() {
    return quota;
  }

  public OptimizingTask pollTask(
      Set<CapabilityTag> capabilities, String token, int threadId, long waitNanos)
      throws InterruptedException {
    return ready.poll(groupName, capabilities, config.breakQuotaLimit, token, threadId, waitNanos);
  }

  public boolean ackTask(String token, int threadId, OptimizingTaskId taskId) {
    ManagedOptimizingProcess process = process(taskId.getProcessId());
    return process != null && process.ackLegacy(taskId, token, threadId);
  }

  public boolean completeTask(String token, OptimizingTaskResult result) {
    ManagedOptimizingProcess process = process(result.getTaskId().getProcessId());
    return process != null
        && process.complete(token, result, System.currentTimeMillis(), config.maxExecuteRetries);
  }

  public boolean cancelProcess(long pid) {
    ManagedOptimizingProcess process = process(pid);
    return process != null && process.requestCancel();
  }

  public boolean cancelPlanning(TableControlEnvelope envelope, long pid, Runnable wakeup) {
    if (!TableTransitions.requestPlanningCancellation(envelope, pid)) {
      return false;
    }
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

  public boolean admit(
      ManagedOptimizingProcess process, DefaultTableRuntime sorterView, Runnable wakeup) {
    TableControlEnvelope envelope = process.getEnvelope();
    boolean admitted =
        groupName.equals(envelope.getGroupName())
            && ready.register(
                groupName,
                process,
                ControlPhase.EXECUTING,
                false,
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
            scheduler);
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

  private ManagedOptimizingProcess process(long pid) {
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

    public Config(
        int planningSlots,
        int taskQuota,
        int maxExecuteRetries,
        int maxTimeoutRetries,
        boolean breakQuotaLimit,
        SorterFactory sorter) {
      if (planningSlots <= 0 || taskQuota <= 0 || maxExecuteRetries < 0 || maxTimeoutRetries < 0) {
        throw new IllegalArgumentException("Invalid optimizing group limits");
      }
      this.planningSlots = planningSlots;
      this.taskQuota = taskQuota;
      this.maxExecuteRetries = maxExecuteRetries;
      this.maxTimeoutRetries = maxTimeoutRetries;
      this.breakQuotaLimit = breakQuotaLimit;
      this.sorter = sorter;
    }
  }
}
