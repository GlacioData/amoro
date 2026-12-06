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

package org.apache.amoro.server.optimizing;

import org.apache.amoro.AmoroTable;
import org.apache.amoro.OptimizerProperties;
import org.apache.amoro.ServerTableIdentifier;
import org.apache.amoro.TableFormat;
import org.apache.amoro.api.BlockableOperation;
import org.apache.amoro.api.OptimizingTaskId;
import org.apache.amoro.api.OptimizingTaskResult;
import org.apache.amoro.exception.OptimizingClosedException;
import org.apache.amoro.exception.OptimizingCommitSkippedException;
import org.apache.amoro.exception.PersistenceException;
import org.apache.amoro.exception.TaskNotFoundException;
import org.apache.amoro.optimizing.BaseOptimizingInput;
import org.apache.amoro.optimizing.FormatTableAnalysis;
import org.apache.amoro.optimizing.MetricsSummary;
import org.apache.amoro.optimizing.OptimizingPlanResult;
import org.apache.amoro.optimizing.OptimizingType;
import org.apache.amoro.optimizing.TableOptimizingCommitter;
import org.apache.amoro.optimizing.TableOptimizingCommitter.CommitMode;
import org.apache.amoro.optimizing.TableOptimizingPlanner;
import org.apache.amoro.optimizing.TaskMetricsSummary;
import org.apache.amoro.optimizing.TaskProperties;
import org.apache.amoro.process.ProcessFactory;
import org.apache.amoro.process.ProcessStatus;
import org.apache.amoro.process.StagedTaskDescriptor;
import org.apache.amoro.resource.ResourceGroup;
import org.apache.amoro.server.AmoroServiceConstants;
import org.apache.amoro.server.catalog.CatalogManager;
import org.apache.amoro.server.manager.MetricManager;
import org.apache.amoro.server.optimizing.TaskRuntime.Status;
import org.apache.amoro.server.persistence.NestedSqlSession;
import org.apache.amoro.server.persistence.OptimizingPayloadException;
import org.apache.amoro.server.persistence.OptimizingProcessState;
import org.apache.amoro.server.persistence.PersistenceFailureReporter;
import org.apache.amoro.server.persistence.PersistentBase;
import org.apache.amoro.server.persistence.TaskFilesPersistence;
import org.apache.amoro.server.persistence.converter.TaskDescriptorRecoveryTypes;
import org.apache.amoro.server.persistence.mapper.OptimizingProcessMapper;
import org.apache.amoro.server.persistence.mapper.TableBlockerMapper;
import org.apache.amoro.server.persistence.mapper.TableProcessMapper;
import org.apache.amoro.server.process.ProcessFactoryRouter;
import org.apache.amoro.server.process.TableProcessMeta;
import org.apache.amoro.server.resource.OptimizerInstance;
import org.apache.amoro.server.resource.OptimizerThread;
import org.apache.amoro.server.resource.QuotaProvider;
import org.apache.amoro.server.table.DefaultTableRuntime;
import org.apache.amoro.server.table.DefaultTableRuntimeStore;
import org.apache.amoro.server.table.FullCompactionCompletion;
import org.apache.amoro.server.table.OptimizingCommitGuard;
import org.apache.amoro.server.table.OptimizingOwnerConflictException;
import org.apache.amoro.server.table.blocker.TableBlocker;
import org.apache.amoro.shade.guava32.com.google.common.annotations.VisibleForTesting;
import org.apache.amoro.shade.guava32.com.google.common.base.Preconditions;
import org.apache.amoro.shade.guava32.com.google.common.collect.Lists;
import org.apache.amoro.shade.guava32.com.google.common.collect.Maps;
import org.apache.amoro.table.TableIdentifier;
import org.apache.amoro.table.health.TableAnalysisKey;
import org.apache.amoro.utils.CompatiblePropertyUtil;
import org.apache.amoro.utils.ExceptionUtil;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.EnumSet;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Queue;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executor;
import java.util.concurrent.LinkedTransferQueue;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.stream.Collectors;

public class OptimizingQueue extends PersistentBase {

  private static final Logger LOG = LoggerFactory.getLogger(OptimizingQueue.class);
  private static final long STALE_OWNER_RECYCLE_MILLIS = TimeUnit.MINUTES.toMillis(15);
  private static final long RECOVERY_RETRY_INITIAL_MILLIS = TimeUnit.SECONDS.toMillis(30);
  private static final long RECOVERY_RETRY_MAX_MILLIS = TimeUnit.MINUTES.toMillis(5);
  private static final Set<ProcessStatus> ACTIVE_PROCESS_STATUSES =
      EnumSet.of(
          ProcessStatus.PENDING,
          ProcessStatus.SUBMITTED,
          ProcessStatus.RUNNING,
          ProcessStatus.CANCELING);

  private final QuotaProvider quotaProvider;
  private final Queue<TableOptimizingProcess> tableQueue = new LinkedTransferQueue<>();
  private final SchedulingPolicy scheduler;
  private final CatalogManager catalogManager;
  private final Executor planExecutor;
  // Keep all planning table identifiers
  private final Set<ServerTableIdentifier> planningTables = ConcurrentHashMap.newKeySet();
  private final Lock scheduleLock = new ReentrantLock();
  private final Condition planningCompleted = scheduleLock.newCondition();
  private final int maxPlanningParallelism;
  private final Semaphore planningSlots;
  private final OptimizerGroupMetrics metrics;
  private volatile ResourceGroup optimizerGroup;
  private final ProcessFactoryRouter router;
  private final Function<DefaultTableRuntime, OptimizingOwnership> ownershipGuard;
  private final Map<ServerTableIdentifier, AtomicInteger> optimizingTasksMap =
      new ConcurrentHashMap<>();
  private final Map<Long, PendingRecovery> pendingRecoveries = new ConcurrentHashMap<>();
  private final RecoveryGate recoveryGate = new RecoveryGate();

  public OptimizingQueue(
      CatalogManager catalogManager,
      ResourceGroup optimizerGroup,
      QuotaProvider quotaProvider,
      Executor planExecutor,
      List<DefaultTableRuntime> tableRuntimeList,
      int maxPlanningParallelism,
      ProcessFactoryRouter router) {
    this(
        catalogManager,
        optimizerGroup,
        quotaProvider,
        planExecutor,
        tableRuntimeList,
        maxPlanningParallelism,
        router,
        ignored -> OptimizingOwnership.OWNED);
  }

  public OptimizingQueue(
      CatalogManager catalogManager,
      ResourceGroup optimizerGroup,
      QuotaProvider quotaProvider,
      Executor planExecutor,
      List<DefaultTableRuntime> tableRuntimeList,
      int maxPlanningParallelism,
      ProcessFactoryRouter router,
      Function<DefaultTableRuntime, OptimizingOwnership> ownershipGuard) {
    Preconditions.checkNotNull(optimizerGroup, "Optimizer group can not be null");
    this.planExecutor = planExecutor;
    this.optimizerGroup = optimizerGroup;
    this.quotaProvider = quotaProvider;
    this.scheduler = new SchedulingPolicy(optimizerGroup);
    this.catalogManager = catalogManager;
    Preconditions.checkArgument(
        maxPlanningParallelism >= 0, "Max planning parallelism can not be negative");
    this.maxPlanningParallelism = maxPlanningParallelism;
    this.planningSlots = new Semaphore(this.maxPlanningParallelism);
    this.router = router;
    this.ownershipGuard = Preconditions.checkNotNull(ownershipGuard, "Ownership guard is null");
    this.metrics =
        new OptimizerGroupMetrics(
            optimizerGroup.getName(), MetricManager.getInstance().getGlobalRegistry(), this);
    this.metrics.register();
    try {
      PersistenceFailureReporter.throwIfStartupFailed();
      for (DefaultTableRuntime tableRuntime : tableRuntimeList) {
        PersistenceFailureReporter.throwIfStartupFailed();
        recoverOwnedTable(tableRuntime, "STARTUP");
        // The last table can have a cleanup failure consumed by MyBatis or the pool.
        PersistenceFailureReporter.throwIfStartupFailed();
      }
    } catch (RuntimeException | Error failure) {
      dispose();
      throw failure;
    }
  }

  public void recoverOwnedTable(DefaultTableRuntime tableRuntime) {
    recoverOwnedTable(tableRuntime, "OWNERSHIP_GAINED");
  }

  private void recoverOwnedTable(DefaultTableRuntime tableRuntime, String trigger) {
    long tableId = tableRuntime.getTableIdentifier().getId();
    PendingRecovery pending = pendingRecoveries.get(tableId);
    if (pending != null && pending.tableRuntime != tableRuntime) {
      pendingRecoveries.remove(tableId, pending);
      pending = null;
    }
    if (pending != null && pending.fullSkip) {
      retryFullSkipCompletion(tableId, pending);
      return;
    }
    long expectedProcessId = -1L;
    RecoveryKey recoveryKey = null;
    try {
      expectedProcessId = tableRuntime.getProcessId();
      recoveryKey = recoveryGate.tryEnter(tableId, expectedProcessId);
      if (recoveryKey == null) {
        LOG.debug(
            "Skip concurrent optimizing recovery for table {} processId={} trigger={}",
            tableRuntime.getTableIdentifier(),
            expectedProcessId,
            trigger);
        return;
      }
      recoverOwnedTableInternal(tableRuntime, expectedProcessId, trigger);
      if (pending != null) {
        pendingRecoveries.remove(tableId, pending);
      }
    } catch (RuntimeException e) {
      if ("STARTUP".equals(trigger)) {
        PersistenceFailureReporter.record(PersistenceFailureReporter.Phase.STATEMENT, e);
        PersistenceFailureReporter.throwIfStartupFailed();
      }
      PendingRecovery registered = pendingRecoveries.get(tableId);
      if (registered == null || !registered.fullSkip) {
        handleRecoveryFailure(tableRuntime, expectedProcessId, trigger, e);
      }
    } finally {
      if (recoveryKey != null) {
        recoveryGate.exit(recoveryKey);
      }
    }
  }

  private static long tableId(DefaultTableRuntime runtime) {
    return runtime.getTableIdentifier().getId();
  }

  private boolean requiresReplan(DefaultTableRuntime runtime, OptimizingType type) {
    if (type != OptimizingType.FULL) {
      return false;
    }
    return router
        .forFormat(runtime.getFormat())
        .replanOnRecovery(
            () -> catalogManager.loadTable(runtime.getTableIdentifier().getIdentifier()), type);
  }

  private void recoverOwnedTableInternal(
      DefaultTableRuntime tableRuntime, long expectedProcessId, String trigger) {
    OptimizingOwnership ownership = ownershipGuard.apply(tableRuntime);
    if (ownership != OptimizingOwnership.OWNED) {
      if (ownership == OptimizingOwnership.UNKNOWN) {
        registerPendingRecovery(tableRuntime, expectedProcessId, trigger, null);
      }
      LOG.debug(
          "Optimizing reconciliation trigger={} table={} processId={} eligibility=NOT_EVALUATED"
              + " ownership={} action=SKIP result=OWNERSHIP_CHANGED",
          trigger,
          tableRuntime.getTableIdentifier(),
          expectedProcessId,
          ownership);
      return;
    }
    long currentProcessId = tableRuntime.getProcessId();
    if (currentProcessId != expectedProcessId) {
      LOG.info(
          "Discard stale optimizing recovery for table {} expectedProcessId={} currentProcessId={}"
              + " trigger={}",
          tableRuntime.getTableIdentifier(),
          expectedProcessId,
          currentProcessId,
          trigger);
      return;
    }

    TableProcessMeta recoveryMeta = loadProcessMeta(expectedProcessId);
    if (recoveryMeta != null
        && recoveryMeta.getStatus() == ProcessStatus.RUNNING
        && requiresReplan(tableRuntime, OptimizingType.valueOf(recoveryMeta.getProcessType()))) {
      try {
        OptimizingProcess attached = tableRuntime.getOptimizingProcess();
        if (attached instanceof TableOptimizingProcess
            && ((TableOptimizingProcess) attached).belongsTo(this)) {
          ((TableOptimizingProcess) attached).closeForReplan();
        } else {
          // Fence the old commit before decoding payloads; decoding failures must not resume old
          // tasks.
          OptimizingCommitGuard.seal(tableId(tableRuntime), expectedProcessId);
          OptimizingProcessState state =
              getAs(
                  OptimizingProcessMapper.class,
                  mapper -> mapper.getProcessState(expectedProcessId));
          TableOptimizingProcess recovered =
              new TableOptimizingProcess(
                  tableRuntime,
                  recoveryMeta,
                  state,
                  tableRuntime.getOptimizingStatus() == OptimizingStatus.COMMITTING,
                  false);
          recovered.closeForReplan();
        }
      } catch (RuntimeException failure) {
        registerPendingRecovery(tableRuntime, expectedProcessId, "FULL_SKIP_COMPLETION", failure);
        throw failure;
      }
      return;
    }

    OptimizingProcess localProcess = tableRuntime.getOptimizingProcess();
    if (localProcess instanceof TableOptimizingProcess
        && ((TableOptimizingProcess) localProcess).belongsTo(this)) {
      TableOptimizingProcess process = (TableOptimizingProcess) localProcess;
      if (process.fullSkipDecision != null) {
        process.reconcileSkippedFull();
        return;
      }
      if (localProcess.getStatus() == ProcessStatus.RUNNING) {
        EligibilityReconciliationResult reconciliation = process.reconcileEligibility(trigger);
        if (reconciliation == EligibilityReconciliationResult.ELIGIBLE) {
          resumeOwnedTable(tableRuntime, process, trigger);
        } else if (reconciliation == EligibilityReconciliationResult.UNKNOWN) {
          registerPendingRecovery(tableRuntime, expectedProcessId, trigger, null);
        }
      }
      return;
    }

    TableProcessMeta processMeta = loadProcessMeta(expectedProcessId);
    if (FullCompactionCompletion.isSkipped(processMeta)
        || (processMeta != null
            && FullCompactionCompletion.isTerminal(processMeta)
            && requiresReplan(
                tableRuntime, OptimizingType.valueOf(processMeta.getProcessType())))) {
      tableRuntime.completeSkippedFull(expectedProcessId, null, null);
      return;
    }
    TableOptimizingProcess process = null;
    if (isPersistedPaimonCommitReplay(tableRuntime, processMeta)) {
      process = loadProcess(tableRuntime, processMeta);
      if (canReplayPaimonCommittingProcess(process)) {
        LOG.info(
            "Paimon process {} on table {} is already COMMITTING with completed tasks during"
                + " recovery, keeping it for commit replay",
            process.getProcessId(),
            tableRuntime.getTableIdentifier());
        return;
      }
    }

    Optional<Boolean> eligibility = optimizingEligibility(tableRuntime);
    if (!eligibility.isPresent()) {
      throw new IllegalStateException(
          "Failed to evaluate optimizing eligibility for " + tableRuntime.getTableIdentifier());
    }

    if (process == null) {
      process = loadProcess(tableRuntime, processMeta);
    }
    if (!eligibility.get()) {
      EligibilityReconciliationResult reconciliation =
          process == null
              ? reconcileEligibilityWithoutProcess(tableRuntime, trigger)
              : reconcileProcessIfRunning(process, trigger);
      if (reconciliation != EligibilityReconciliationResult.ELIGIBLE) {
        if (reconciliation == EligibilityReconciliationResult.UNKNOWN) {
          registerPendingRecovery(tableRuntime, expectedProcessId, trigger, null);
        }
        return;
      }
    }

    tableRuntime.resetTaskQuotas(
        System.currentTimeMillis() - AmoroServiceConstants.QUOTA_LOOK_BACK_TIME);
    resumeOwnedTable(tableRuntime, process, trigger);
  }

  private void handleRecoveryFailure(
      DefaultTableRuntime tableRuntime,
      long expectedProcessId,
      String trigger,
      RuntimeException failure) {
    Throwable permanentFailure = permanentRecoveryFailure(failure);
    if (permanentFailure != null) {
      try {
        closeCorruptedProcess(tableRuntime, expectedProcessId, trigger, permanentFailure);
        pendingRecoveries.remove(tableRuntime.getTableIdentifier().getId());
      } catch (RuntimeException closeFailure) {
        if (containsCause(closeFailure, OptimizingOwnerConflictException.class)) {
          pendingRecoveries.remove(tableRuntime.getTableIdentifier().getId());
          LOG.warn(
              "Optimizing reconciliation trigger={} table={} processId={} eligibility=UNKNOWN"
                  + " ownership=OWNED action=CLOSE_AND_REPLAN result=CAS_CONFLICT",
              trigger,
              tableRuntime.getTableIdentifier(),
              expectedProcessId,
              closeFailure);
        } else {
          registerPendingRecovery(tableRuntime, expectedProcessId, trigger, closeFailure);
        }
      }
      return;
    }
    registerPendingRecovery(tableRuntime, expectedProcessId, trigger, failure);
  }

  private void closeCorruptedProcess(
      DefaultTableRuntime tableRuntime, long expectedProcessId, String trigger, Throwable failure) {
    long currentProcessId = tableRuntime.getProcessId();
    if (currentProcessId != expectedProcessId) {
      throw new OptimizingOwnerConflictException(
          "close corrupted process",
          tableRuntime.getTableIdentifier(),
          expectedProcessId,
          currentProcessId);
    }
    // This payload-free closer must never be published as an executable canonical process.
    // Reservation excludes normal recovery attachment while the durable close runs outside the
    // runtime monitor.
    if (!tableRuntime.reserveCorruptedProcessClose(expectedProcessId)) {
      LOG.info(
          "Skip closing corrupted recovery candidate for table {} processId={} because a"
              + " canonical local process is already published",
          tableRuntime.getTableIdentifier(),
          expectedProcessId);
      return;
    }
    try {
      TableProcessMeta processMeta = loadProcessMeta(expectedProcessId);
      if (processMeta == null) {
        throw new IllegalStateException(
            "No process metadata found while closing corrupted optimizing process");
      }
      OptimizingProcessState processState =
          getAs(
              OptimizingProcessMapper.class,
              mapper -> mapper.getProcessState(processMeta.getProcessId()));
      TableOptimizingProcess process =
          new TableOptimizingProcess(tableRuntime, processMeta, processState, false);
      String failureCategory =
          failure instanceof OptimizingPayloadException
              ? ((OptimizingPayloadException) failure).getReason().name()
              : "DESCRIPTOR_INCOMPATIBLE";
      process.failedReason =
          "RECOVERY_PAYLOAD_CORRUPTED["
              + failureCategory
              + "]: "
              + ExceptionUtil.getErrorMessage(failure);
      process.closeStrict(trigger, OptimizingOwnership.OWNED, "NOT_EVALUATED");
    } finally {
      tableRuntime.releaseCorruptedProcessClose(expectedProcessId);
    }
    refreshTable(tableRuntime);
    LOG.warn(
        "Optimizing reconciliation trigger={} table={} processId={} eligibility=NOT_EVALUATED"
            + " ownership=OWNED action=CLOSE_AND_REPLAN result=SUCCESS reason={}",
        trigger,
        tableRuntime.getTableIdentifier(),
        expectedProcessId,
        failure.getClass().getSimpleName());
  }

  @VisibleForTesting
  static Throwable permanentRecoveryFailure(Throwable failure) {
    OptimizingPayloadException payloadFailure =
        findCause(failure, OptimizingPayloadException.class);
    if (payloadFailure != null) {
      return payloadFailure;
    }
    return findCause(failure, CorruptedRecoveryDataException.class);
  }

  private void registerPendingRecovery(
      DefaultTableRuntime tableRuntime,
      long expectedProcessId,
      String trigger,
      RuntimeException failure) {
    long tableId = tableRuntime.getTableIdentifier().getId();
    PendingRecovery pending =
        pendingRecoveries.compute(
            tableId,
            (ignored, current) -> {
              if (current == null
                  || current.tableRuntime != tableRuntime
                  || current.expectedProcessId != expectedProcessId) {
                return PendingRecovery.first(
                    tableRuntime, expectedProcessId, "FULL_SKIP_COMPLETION".equals(trigger));
              }
              return current.nextAttempt("FULL_SKIP_COMPLETION".equals(trigger));
            });
    if (shouldLogRecoveryAttempt(pending.attempts)) {
      LOG.warn(
          "Optimizing reconciliation trigger={} table={} processId={}"
              + " action=RETRY result=ERROR attempt={} nextRetryMs={}",
          trigger,
          tableRuntime.getTableIdentifier(),
          expectedProcessId,
          pending.attempts,
          Math.max(0L, pending.nextRetryAt - System.currentTimeMillis()),
          failure);
    } else {
      LOG.debug(
          "Optimizing recovery remains pending for table {} processId={} attempt={}",
          tableRuntime.getTableIdentifier(),
          expectedProcessId,
          pending.attempts,
          failure);
    }
  }

  public void retryPendingRecoveries(long now) {
    pendingRecoveries.forEach(
        (tableId, pending) -> {
          if (pending.nextRetryAt > now) {
            return;
          }
          if (pending.fullSkip) {
            retryFullSkipCompletion(tableId, pending);
            return;
          }
          if (pending.expectedProcessId >= 0L) {
            try {
              long currentProcessId = pending.tableRuntime.getProcessId();
              if (currentProcessId != pending.expectedProcessId) {
                pendingRecoveries.remove(tableId, pending);
                LOG.info(
                    "Discard stale optimizing recovery for table {} expectedProcessId={}"
                        + " currentProcessId={}",
                    pending.tableRuntime.getTableIdentifier(),
                    pending.expectedProcessId,
                    currentProcessId);
                return;
              }
            } catch (RuntimeException e) {
              LOG.debug(
                  "Failed to verify pending recovery owner for table {}",
                  pending.tableRuntime.getTableIdentifier(),
                  e);
            }
          }
          recoverOwnedTable(pending.tableRuntime, "PERIODIC_RETRY");
        });
  }

  private void retryFullSkipCompletion(long tableId, PendingRecovery pending) {
    OptimizingOwnership ownership = ownershipGuard.apply(pending.tableRuntime);
    if (ownership != OptimizingOwnership.OWNED) {
      if (ownership == OptimizingOwnership.NOT_OWNED) {
        pendingRecoveries.remove(tableId, pending);
      } else {
        pendingRecoveries.replace(tableId, pending, pending.nextAttempt(true));
      }
      return;
    }
    RecoveryKey key = recoveryGate.tryEnter(tableId, pending.expectedProcessId);
    if (key == null) {
      return;
    }
    try {
      OptimizingProcess local = pending.tableRuntime.getOptimizingProcess();
      if (local instanceof TableOptimizingProcess
          && local.getProcessId() == pending.expectedProcessId
          && ((TableOptimizingProcess) local).belongsTo(this)
          && ((TableOptimizingProcess) local).fullSkipDecision != null) {
        ((TableOptimizingProcess) local).reconcileSkippedFull();
      } else {
        // The released owner is expected after a successful DB commit with a lost response.
        // Keep the old process id instead of dropping this recovery as an owner mismatch.
        TableProcessMeta meta = loadProcessMeta(pending.expectedProcessId);
        if (meta != null
            && meta.getStatus() == ProcessStatus.RUNNING
            && pending.tableRuntime.getProcessId() == pending.expectedProcessId) {
          // The old in-memory decision was lost before commit. Restore the original process;
          // its normal commit replay reconstructs the skip from persisted task outputs.
          recoverOwnedTableInternal(
              pending.tableRuntime, pending.expectedProcessId, "FULL_SKIP_RELOAD");
        } else {
          pending.tableRuntime.completeSkippedFull(pending.expectedProcessId, null, null);
          tableQueue.removeIf(
              process ->
                  process.getTableId() == tableId
                      && process.getProcessId() == pending.expectedProcessId);
        }
      }
      pendingRecoveries.remove(tableId, pending);
    } catch (RuntimeException failure) {
      // persistSkippedFull already registers a local failure. Do not double the retry attempt.
      if (pendingRecoveries.get(tableId) == pending) {
        registerPendingRecovery(
            pending.tableRuntime, pending.expectedProcessId, "FULL_SKIP_COMPLETION", failure);
      }
    } finally {
      recoveryGate.exit(key);
    }
  }

  @VisibleForTesting
  int pendingRecoveryCount() {
    return pendingRecoveries.size();
  }

  @VisibleForTesting
  static long recoveryRetryDelayMillis(int attempts) {
    int shift = Math.max(0, Math.min(attempts - 1, 4));
    return Math.min(RECOVERY_RETRY_INITIAL_MILLIS << shift, RECOVERY_RETRY_MAX_MILLIS);
  }

  private static boolean shouldLogRecoveryAttempt(int attempts) {
    return attempts > 0 && (attempts & (attempts - 1)) == 0;
  }

  private TableProcessMeta loadProcessMeta(DefaultTableRuntime tableRuntime) {
    return loadProcessMeta(tableRuntime.getProcessId());
  }

  private TableProcessMeta loadProcessMeta(long expectedProcessId) {
    if (expectedProcessId == 0) {
      return null;
    }
    return getAs(TableProcessMapper.class, mapper -> mapper.getProcessMeta(expectedProcessId));
  }

  private TableOptimizingProcess loadProcess(
      DefaultTableRuntime tableRuntime, TableProcessMeta processMeta) {
    if (processMeta == null) {
      return null;
    }
    OptimizingProcessState state =
        getAs(
            OptimizingProcessMapper.class,
            mapper -> mapper.getProcessState(processMeta.getProcessId()));
    if (state == null) {
      LOG.warn(
          "No optimizing process state found for process {} on table {}, skipping process recovery",
          processMeta.getProcessId(),
          tableRuntime.getTableIdentifier());
      return null;
    }
    TableOptimizingProcess candidate = new TableOptimizingProcess(tableRuntime, processMeta, state);
    TableOptimizingProcess canonical = candidate.publishRecovered();
    if (canonical.processId != processMeta.getProcessId() || !canonical.belongsTo(this)) {
      throw new IllegalStateException(
          "Recovered optimizing process conflicts with the canonical local owner for process "
              + processMeta.getProcessId());
    }
    return canonical;
  }

  private boolean isPersistedPaimonCommitReplay(
      DefaultTableRuntime tableRuntime, TableProcessMeta processMeta) {
    if (tableRuntime.getFormat() != TableFormat.PAIMON
        || tableRuntime.getOptimizingStatus() != OptimizingStatus.COMMITTING
        || processMeta == null
        || processMeta.getStatus() != ProcessStatus.RUNNING) {
      return false;
    }
    int unfinishedTasks =
        getAs(
            OptimizingProcessMapper.class,
            mapper ->
                mapper.countUnfinishedTasks(
                    tableRuntime.getTableIdentifier().getId(), processMeta.getProcessId()));
    return unfinishedTasks == 0;
  }

  private Optional<Boolean> optimizingEligibility(DefaultTableRuntime tableRuntime) {
    try {
      if (!tableRuntime.getOptimizingConfig().isEnabled() || !isFormatSupported(tableRuntime)) {
        return Optional.of(false);
      }
      return Optional.of(router.isOptimizingEligible(tableRuntime));
    } catch (RuntimeException e) {
      LOG.warn(
          "Failed to evaluate optimizing eligibility for table {}",
          tableRuntime.getTableIdentifier(),
          e);
      return Optional.empty();
    }
  }

  private boolean canResumeProcess(
      TableOptimizingProcess process, DefaultTableRuntime tableRuntime) {
    return process != null
        && process.getStatus() == ProcessStatus.RUNNING
        && tableRuntime.getOptimizingStatus().isProcessing()
        && tableRuntime.getOptimizingStatus() != OptimizingStatus.COMMITTING;
  }

  private boolean canReplayPaimonCommittingProcess(TableOptimizingProcess process) {
    return process != null && process.getCommitMode() == CommitMode.RECOVERY_REPLAY;
  }

  @VisibleForTesting
  static CommitMode resolveRecoveryCommitMode(
      TableFormat format,
      OptimizingStatus recoveredOptimizingStatus,
      ProcessStatus processStatus,
      boolean allTasksPrepared) {
    // Apache Paimon release-1.4.2 (ac223f47d916f4c8e9c07fd1745db448e4e7d0d8)
    // TableCommitImpl#filterAndCommit first calls FileStoreCommitImpl#filterCommitted. Therefore a
    // fully restored COMMITTING Paimon process alone may enter RECOVERY_REPLAY; the format
    // committer must retain persisted commitUser/processId and use filterAndCommit for idempotency.
    return format == TableFormat.PAIMON
            && recoveredOptimizingStatus == OptimizingStatus.COMMITTING
            && processStatus == ProcessStatus.RUNNING
            && allTasksPrepared
        ? CommitMode.RECOVERY_REPLAY
        : CommitMode.NORMAL;
  }

  private void resetTableForRecovery(
      TableOptimizingProcess process, DefaultTableRuntime tableRuntime, String trigger) {
    if (process != null && process.getStatus() == ProcessStatus.RUNNING) {
      process.closeStrict(trigger, OptimizingOwnership.OWNED, "NOT_EVALUATED");
    }
    if (tableRuntime.getOptimizingStatus() != OptimizingStatus.IDLE
        && tableRuntime.getOptimizingStatus() != OptimizingStatus.PENDING) {
      LOG.warn(
          "Resetting table {} from {} to IDLE during recovery (process: {})",
          tableRuntime.getTableIdentifier(),
          tableRuntime.getOptimizingStatus(),
          process != null ? process.getStatus() : "null");
      tableRuntime.completeEmptyProcess();
    }
  }

  private EligibilityReconciliationResult reconcileProcessIfRunning(
      TableOptimizingProcess process, String trigger) {
    if (process != null && process.getStatus() == ProcessStatus.RUNNING) {
      return process.reconcileEligibility(trigger);
    }
    return EligibilityReconciliationResult.UNKNOWN;
  }

  private void offerRecoveredProcess(
      DefaultTableRuntime tableRuntime, TableOptimizingProcess process, String trigger) {
    PlanningFenceResult fence = process.offerIfEligibleAndOwned(trigger);
    if (fence == PlanningFenceResult.UNKNOWN) {
      registerPendingRecovery(tableRuntime, process.getProcessId(), trigger, null);
    } else if (fence != PlanningFenceResult.ALLOW) {
      scheduler.removeTable(tableRuntime);
    }
  }

  private void resumeOwnedTable(
      DefaultTableRuntime tableRuntime, TableOptimizingProcess process, String trigger) {
    if (canResumeProcess(process, tableRuntime)) {
      if (process.allTasksPrepared()) {
        LOG.info(
            "All tasks already completed for process {} on table {} during reconciliation,"
                + " triggering commit",
            process.getProcessId(),
            tableRuntime.getTableIdentifier());
        if (!process.beginCommittingIfEligible(trigger)
            && process.getStatus() == ProcessStatus.RUNNING) {
          offerRecoveredProcess(tableRuntime, process, trigger);
        }
      } else {
        offerRecoveredProcess(tableRuntime, process, trigger);
      }
      return;
    }

    OptimizingOwnership resetOwnership = ownershipGuard.apply(tableRuntime);
    if (resetOwnership == OptimizingOwnership.UNKNOWN) {
      registerPendingRecovery(tableRuntime, tableRuntime.getProcessId(), trigger, null);
      return;
    }
    if (resetOwnership != OptimizingOwnership.OWNED) {
      scheduler.removeTable(tableRuntime);
      // Recovery also visits idle tables with no process. Ownership loss is a normal skip;
      // do not manufacture a failed recovery by dereferencing that absent local process.
      if (process != null) {
        process.detachLocalProcess();
      }
      LOG.debug(
          "Optimizing reconciliation trigger={} table={} processId={}"
              + " eligibility=NOT_EVALUATED ownership={} action=SKIP"
              + " result=OWNERSHIP_CHANGED",
          trigger,
          tableRuntime.getTableIdentifier(),
          tableRuntime.getProcessId(),
          resetOwnership);
      return;
    }
    resetTableForRecovery(process, tableRuntime, trigger);
    scheduler.addTable(tableRuntime);
  }

  public String getContainerName() {
    return optimizerGroup.getContainer();
  }

  public void refreshTable(DefaultTableRuntime tableRuntime) {
    if (!isFormatSupported(tableRuntime)) {
      return;
    }
    if (tableRuntime.getOptimizingConfig().isEnabled()
        && !tableRuntime.getOptimizingStatus().isProcessing()) {
      LOG.debug(
          "Bind queue {} success with table {}",
          optimizerGroup.getName(),
          tableRuntime.getTableIdentifier());
      tableRuntime.resetTaskQuotas(
          System.currentTimeMillis() - AmoroServiceConstants.QUOTA_LOOK_BACK_TIME);
      scheduler.addTable(tableRuntime);
    }
  }

  public void reconcileTableConfig(DefaultTableRuntime tableRuntime) {
    try {
      OptimizingOwnership ownership = ownershipGuard.apply(tableRuntime);
      if (ownership != OptimizingOwnership.OWNED) {
        LOG.info(
            "Skip reconciling config for table {} in queue {} because ownership is {}",
            tableRuntime.getTableIdentifier(),
            optimizerGroup.getName(),
            ownership);
        return;
      }

      boolean recoverTaskQuotas =
          tableRuntime.getOptimizingProcess() == null && tableRuntime.getProcessId() != 0L;
      if (recoverTaskQuotas) {
        TableProcessMeta meta = loadProcessMeta(tableRuntime);
        if (meta != null
            && requiresReplan(tableRuntime, OptimizingType.valueOf(meta.getProcessType()))) {
          recoverOwnedTable(tableRuntime, "CONFIG_CHANGED");
          return;
        }
      }
      TableOptimizingProcess process = localRunningProcess(tableRuntime);
      EligibilityReconciliationResult result =
          process == null
              ? reconcileEligibilityWithoutProcess(tableRuntime, "CONFIG_CHANGED")
              : process.reconcileEligibility("CONFIG_CHANGED");
      if (result == EligibilityReconciliationResult.ELIGIBLE) {
        if (process == null) {
          refreshTable(tableRuntime);
        } else {
          if (recoverTaskQuotas) {
            tableRuntime.resetTaskQuotas(
                System.currentTimeMillis() - AmoroServiceConstants.QUOTA_LOOK_BACK_TIME);
          }
          resumeOwnedTable(tableRuntime, process, "CONFIG_CHANGED");
        }
      } else if (result == EligibilityReconciliationResult.CLOSED) {
        scheduler.removeTable(tableRuntime);
      }
    } catch (Exception e) {
      LOG.error(
          "Failed to reconcile optimizing config for table {} in queue {}",
          tableRuntime.getTableIdentifier(),
          optimizerGroup.getName(),
          e);
    }
  }

  private TableOptimizingProcess localRunningProcess(DefaultTableRuntime tableRuntime) {
    OptimizingProcess localProcess = tableRuntime.getOptimizingProcess();
    if (localProcess instanceof TableOptimizingProcess
        && ((TableOptimizingProcess) localProcess).belongsTo(this)
        && localProcess.getStatus() == ProcessStatus.RUNNING) {
      return (TableOptimizingProcess) localProcess;
    }
    if (localProcess != null || tableRuntime.getProcessId() == 0L) {
      return null;
    }
    TableProcessMeta processMeta = loadProcessMeta(tableRuntime);
    if (processMeta == null || processMeta.getStatus() != ProcessStatus.RUNNING) {
      return null;
    }
    return loadProcess(tableRuntime, processMeta);
  }

  private EligibilityReconciliationResult reconcileEligibilityWithoutProcess(
      DefaultTableRuntime tableRuntime, String trigger) {
    AtomicReference<EligibilityReconciliationResult> result =
        new AtomicReference<>(EligibilityReconciliationResult.UNKNOWN);
    tableRuntime
        .store()
        .synchronizedInvoke(
            () -> {
              if (tableRuntime.getOptimizingStatus() == OptimizingStatus.COMMITTING) {
                LOG.info(
                    "Optimizing reconciliation trigger={} table={} processId={}"
                        + " eligibility=NOT_EVALUATED ownership=OWNED"
                        + " action=KEEP_COMMITTING result=SUCCESS",
                    trigger,
                    tableRuntime.getTableIdentifier(),
                    tableRuntime.getProcessId());
                result.set(EligibilityReconciliationResult.KEEP_COMMITTING);
                return;
              }
              PlanningFenceResult fence = evaluateOptimizingFence(tableRuntime, trigger);
              if (fence == PlanningFenceResult.ALLOW) {
                result.set(EligibilityReconciliationResult.ELIGIBLE);
                return;
              }
              if (fence != PlanningFenceResult.INELIGIBLE) {
                return;
              }
              if (tableRuntime.getProcessId() != 0L) {
                LOG.warn(
                    "Optimizing reconciliation trigger={} table={} processId={} eligibility=FALSE"
                        + " ownership=OWNED action=SKIP result=PROCESS_NOT_LOADED",
                    trigger,
                    tableRuntime.getTableIdentifier(),
                    tableRuntime.getProcessId());
                return;
              }
              if (tableRuntime.getOptimizingStatus() != OptimizingStatus.IDLE) {
                tableRuntime.completeEmptyProcess();
                LOG.info(
                    "Optimizing reconciliation trigger={} table={} processId=0 eligibility=FALSE"
                        + " ownership=OWNED action=NORMALIZE_IDLE result=SUCCESS",
                    trigger,
                    tableRuntime.getTableIdentifier());
              }
              result.set(EligibilityReconciliationResult.CLOSED);
            });
    return result.get();
  }

  private boolean isFormatSupported(DefaultTableRuntime tableRuntime) {
    TableFormat format = tableRuntime.getFormat();
    if (!router.supportedFormats().contains(format)) {
      LOG.debug(
          "Skip table {} with unsupported format {} for queue {}",
          tableRuntime.getTableIdentifier(),
          format,
          optimizerGroup.getName());
      return false;
    }
    return true;
  }

  private void removePendingRecovery(DefaultTableRuntime runtime) {
    pendingRecoveries.computeIfPresent(
        tableId(runtime), (ignored, pending) -> pending.tableRuntime == runtime ? null : pending);
  }

  public void releaseTable(DefaultTableRuntime tableRuntime) {
    removePendingRecovery(tableRuntime);
    scheduler.removeTable(tableRuntime);
    List<OptimizingProcess> processList =
        tableQueue.stream()
            .filter(process -> process.getTableId() == tableRuntime.getTableIdentifier().getId())
            .collect(Collectors.toList());
    OptimizingProcess attached = tableRuntime.getOptimizingProcess();
    if (attached instanceof TableOptimizingProcess
        && ((TableOptimizingProcess) attached).belongsTo(this)
        && !processList.contains(attached)) {
      processList.add(attached);
    }
    for (OptimizingProcess process : processList) {
      process.close(false);
      clearProcess(process);
    }
    LOG.info(
        "Release queue {} with table {}",
        optimizerGroup.getName(),
        tableRuntime.getTableIdentifier());
  }

  public void detachTable(DefaultTableRuntime tableRuntime) {
    removePendingRecovery(tableRuntime);
    scheduler.removeTable(tableRuntime);
    List<TableOptimizingProcess> localProcesses =
        tableQueue.stream()
            .filter(process -> process.getTableId() == tableRuntime.getTableIdentifier().getId())
            .collect(Collectors.toList());
    localProcesses.forEach(
        process -> {
          process.detach();
        });
    OptimizingProcess attachedProcess = tableRuntime.getOptimizingProcess();
    if (attachedProcess instanceof TableOptimizingProcess
        && ((TableOptimizingProcess) attachedProcess).belongsTo(this)) {
      ((TableOptimizingProcess) attachedProcess).detach();
    }
    LOG.info(
        "Detach table {} from queue {} without changing its persisted optimizing process",
        tableRuntime.getTableIdentifier(),
        optimizerGroup.getName());
  }

  void closeProcessStrict(DefaultTableRuntime tableRuntime) {
    OptimizingProcess process = tableRuntime.getOptimizingProcess();
    Preconditions.checkState(
        process instanceof TableOptimizingProcess,
        "No local optimizing process found for table %s",
        tableRuntime.getTableIdentifier());
    ((TableOptimizingProcess) process).closeStrict();
  }

  private void clearProcess(OptimizingProcess optimizingProcess) {
    // A stale instance must never remove its canonical recovery successor with the same id.
    tableQueue.remove(optimizingProcess);
  }

  public TaskRuntime<?> pollTask(
      OptimizerThread thread, long maxWaitTime, boolean breakQuotaLimit) {
    resetStaleTasksForThread(thread);
    long deadline = calculateDeadline(maxWaitTime);
    TaskRuntime<?> task = fetchScheduledTask(thread, true);
    while (task == null) {
      fillPlanningSlots();
      task = fetchScheduledTask(thread, true);
      if (task != null || !awaitPlanningCompleted(deadline)) {
        break;
      }
      task = fetchScheduledTask(thread, true);
    }
    if (task == null && breakQuotaLimit && planningTables.isEmpty()) {
      task = fetchScheduledTask(thread, false);
    }
    return task;
  }

  public TaskRuntime<?> pollTask(OptimizerThread thread, long maxWaitTime) {
    return pollTask(thread, maxWaitTime, true);
  }

  private long calculateDeadline(long maxWaitTime) {
    long deadline = System.currentTimeMillis() + maxWaitTime;
    return deadline <= 0 ? Long.MAX_VALUE : deadline;
  }

  private boolean awaitPlanningCompleted(long waitDeadline) {
    scheduleLock.lock();
    try {
      long currentTime = System.currentTimeMillis();
      return waitDeadline > currentTime
          && planningCompleted.await(waitDeadline - currentTime, TimeUnit.MILLISECONDS);
    } catch (InterruptedException e) {
      LOG.error("Schedule table interrupted", e);
      Thread.currentThread().interrupt();
      return false;
    } finally {
      scheduleLock.unlock();
    }
  }

  private TaskRuntime<?> fetchScheduledTask(OptimizerThread thread, boolean needQuotaChecking) {
    return tableQueue.stream()
        .map(process -> process.poll(thread, needQuotaChecking))
        .filter(Objects::nonNull)
        .findFirst()
        .orElse(null);
  }

  private void fillPlanningSlots() {
    int availableSlots = planningSlots.availablePermits();
    if (availableSlots <= 0) {
      return;
    }

    Set<ServerTableIdentifier> skipTables = new HashSet<>(planningTables);
    skipBlockedTables(skipTables);

    List<DefaultTableRuntime> candidates = scheduler.scheduleTables(skipTables, availableSlots);
    for (DefaultTableRuntime tableRuntime : candidates) {
      ServerTableIdentifier identifier = tableRuntime.getTableIdentifier();
      if (!planningSlots.tryAcquire()) {
        return;
      }
      if (!planningTables.add(identifier)) {
        planningSlots.release();
        continue;
      }
      skipTables.add(identifier);
      if (!triggerAsyncPlanning(tableRuntime, new HashSet<>(skipTables))) {
        planningTables.remove(identifier);
        planningSlots.release();
        signalPlanningCompleted();
      }
    }
  }

  private void skipBlockedTables(Set<ServerTableIdentifier> skipTables) {
    List<TableBlocker> tableBlockerList =
        getAs(
            TableBlockerMapper.class,
            mapper -> mapper.selectAllBlockers(System.currentTimeMillis()));
    Map<TableIdentifier, ServerTableIdentifier> identifierMap = Maps.newHashMap();
    for (ServerTableIdentifier identifier : scheduler.tableIdentifiersSnapshot()) {
      identifierMap.put(identifier.getIdentifier(), identifier);
    }
    tableBlockerList.stream()
        .filter(blocker -> TableBlocker.conflict(BlockableOperation.OPTIMIZE, blocker))
        .map(
            blocker ->
                TableIdentifier.of(
                    blocker.getCatalog(), blocker.getDatabase(), blocker.getTableName()))
        .map(identifierMap::get)
        .filter(Objects::nonNull)
        .forEach(skipTables::add);
  }

  private boolean triggerAsyncPlanning(
      DefaultTableRuntime tableRuntime, Set<ServerTableIdentifier> skipTables) {
    long startTime = System.currentTimeMillis();
    LOG.info(
        "Trigger planning table {} by policy {}",
        tableRuntime.getTableIdentifier(),
        scheduler.name());
    try {
      CompletableFuture.supplyAsync(() -> planInternal(tableRuntime), planExecutor)
          .whenComplete(
              (process, throwable) ->
                  completePlanning(tableRuntime, process, throwable, skipTables, startTime));
      return true;
    } catch (RuntimeException e) {
      LOG.error("Failed to submit planning table {}", tableRuntime.getTableIdentifier(), e);
      return false;
    }
  }

  private void completePlanning(
      DefaultTableRuntime tableRuntime,
      TableOptimizingProcess process,
      Throwable throwable,
      Set<ServerTableIdentifier> skipTables,
      long startTime) {
    long currentTime = System.currentTimeMillis();
    try {
      if (throwable != null) {
        LOG.error("Failed to plan table {}", tableRuntime.getTableIdentifier(), throwable);
      }
      if (process != null && offerPlannedProcess(tableRuntime, process)) {
        LOG.info(
            "Completed planning on table {} with {} tasks with a total cost of {} ms, skipping {} tables.",
            tableRuntime.getTableIdentifier(),
            process.getTaskMap().size(),
            currentTime - startTime,
            skipTables.size());
        if (LOG.isDebugEnabled()) {
          String skipIds =
              skipTables.stream()
                  .map(ServerTableIdentifier::getId)
                  .sorted()
                  .map(String::valueOf)
                  .collect(Collectors.joining(","));
          LOG.debug("Skipped planning table IDs:{}", skipIds);
        }
      } else if (process != null) {
        LOG.info(
            "Skip offering planned process {} for table {} after final planning fence",
            process.getProcessId(),
            tableRuntime.getTableIdentifier());
      } else if (throwable == null) {
        LOG.info(
            "Skipping planning table {} with a total cost of {} ms.",
            tableRuntime.getTableIdentifier(),
            currentTime - startTime);
      }
      tableRuntime.setLastPlanTime(currentTime);
    } finally {
      planningTables.remove(tableRuntime.getTableIdentifier());
      planningSlots.release();
      try {
        if (needsPostPlanningRecovery(tableRuntime, process)) {
          recoverOwnedTable(tableRuntime, "PLANNING_COMPLETED");
        }
      } finally {
        signalPlanningCompleted();
      }
    }
  }

  private boolean needsPostPlanningRecovery(
      DefaultTableRuntime tableRuntime, TableOptimizingProcess process) {
    if (tableRuntime.getOptimizingStatus() == OptimizingStatus.PLANNING
        && tableRuntime.getProcessId() == 0L) {
      return true;
    }
    return process != null
        && process.getStatus() == ProcessStatus.RUNNING
        && tableRuntime.getProcessId() == process.getProcessId()
        && tableRuntime.getOptimizingProcess() == null;
  }

  private void signalPlanningCompleted() {
    scheduleLock.lock();
    try {
      planningCompleted.signalAll();
    } finally {
      scheduleLock.unlock();
    }
  }

  private boolean prepareOwnerForPlanning(DefaultTableRuntime tableRuntime) {
    for (int attempts = 0; attempts < 3; attempts++) {
      long ownerProcessId = tableRuntime.getProcessId();
      if (ownerProcessId == 0L) {
        return true;
      }

      TableProcessMeta processMeta =
          getAs(TableProcessMapper.class, mapper -> mapper.getProcessMeta(ownerProcessId));
      if (processMeta != null
          && requiresReplan(tableRuntime, OptimizingType.valueOf(processMeta.getProcessType()))) {
        recoverOwnedTable(tableRuntime, "BEFORE_PLANNING");
        return false;
      }
      if (processMeta == null && requiresReplan(tableRuntime, OptimizingType.FULL)) {
        // Missing process metadata does not prove that the old native call has stopped.
        return false;
      }
      if (processMeta == null || !isActiveProcess(processMeta.getStatus())) {
        if (tableRuntime.normalizeProcessOwner(ownerProcessId)) {
          LOG.info(
              "Normalized owner process {} for table {} before planning",
              ownerProcessId,
              tableRuntime.getTableIdentifier());
          return true;
        }
        continue;
      }

      if (shouldRecycleStaleOwner(processMeta)
          && recycleStaleOwner(tableRuntime, processMeta, ownerProcessId)) {
        continue;
      }

      LOG.info(
          "Skip planning table {} because owner process {} is still active with status {}",
          tableRuntime.getTableIdentifier(),
          ownerProcessId,
          processMeta.getStatus());
      return false;
    }

    if (tableRuntime.getProcessId() == 0L) {
      return true;
    }
    LOG.warn(
        "Skip planning table {} because owner normalization exceeded retry budget",
        tableRuntime.getTableIdentifier());
    return false;
  }

  private boolean shouldRecycleStaleOwner(TableProcessMeta processMeta) {
    return System.currentTimeMillis() - processMeta.getCreateTime() > STALE_OWNER_RECYCLE_MILLIS;
  }

  private boolean recycleStaleOwner(
      DefaultTableRuntime tableRuntime, TableProcessMeta processMeta, long ownerProcessId) {
    int unfinishedTasks =
        getAs(
            OptimizingProcessMapper.class,
            mapper ->
                mapper.countUnfinishedTasks(
                    tableRuntime.getTableIdentifier().getId(), ownerProcessId));
    if (unfinishedTasks > 0) {
      return false;
    }

    String staleReason =
        String.format(
            "recycled stale optimizing owner process %d after %d ms without unfinished tasks",
            ownerProcessId, System.currentTimeMillis() - processMeta.getCreateTime());
    doAsTransaction(
        () ->
            doAs(
                TableProcessMapper.class,
                mapper ->
                    mapper.updateProcess(
                        tableRuntime.getTableIdentifier().getId(),
                        ownerProcessId,
                        processMeta.getExternalProcessIdentifier(),
                        ProcessStatus.FAILED,
                        tableRuntime.getOptimizingStatus().name().toLowerCase(),
                        processMeta.getRetryNumber(),
                        System.currentTimeMillis(),
                        staleReason,
                        processMeta.getProcessParameters() == null
                            ? new HashMap<>()
                            : processMeta.getProcessParameters(),
                        processMeta.getSummary() == null
                            ? new HashMap<>()
                            : processMeta.getSummary())),
        () -> {
          if (!tableRuntime.normalizeProcessOwner(ownerProcessId)) {
            throw new IllegalStateException(
                String.format(
                    "failed to clear stale owner process %d for table %s",
                    ownerProcessId, tableRuntime.getTableIdentifier()));
          }
        },
        () ->
            tableRuntime
                .store()
                .begin()
                .updateStatusCode(code -> OptimizingStatus.PENDING.getCode())
                .commit());
    LOG.warn(
        "Recycled stale owner process {} for table {}",
        ownerProcessId,
        tableRuntime.getTableIdentifier());
    return true;
  }

  private boolean isActiveProcess(ProcessStatus status) {
    return ACTIVE_PROCESS_STATUSES.contains(status);
  }

  private TableOptimizingProcess planInternal(DefaultTableRuntime tableRuntime) {
    if (!passPlanningFence(tableRuntime, "CANDIDATE_START")) {
      return null;
    }
    if (!prepareOwnerForPlanning(tableRuntime)) {
      return null;
    }
    tableRuntime.beginPlanning();
    try {
      ServerTableIdentifier identifier = tableRuntime.getTableIdentifier();
      AmoroTable<?> table = catalogManager.loadTable(identifier.getIdentifier());
      tableRuntime.refresh(table);

      if (!passPlanningFence(tableRuntime, "AFTER_TABLE_REFRESH")) {
        return null;
      }

      if (!isFormatSupported(tableRuntime)) {
        tableRuntime.completeEmptyProcess();
        return null;
      }

      ProcessFactory processFactory = router.forFormat(tableRuntime.getFormat());
      Optional<TableAnalysisKey> currentAnalysisKey = tableRuntime.getCurrentAnalysisKey();
      TableOptimizingPlanner planner;
      if (currentAnalysisKey.isPresent()) {
        Optional<FormatTableAnalysis> tableAnalysis =
            tableRuntime.takeTableAnalysis(currentAnalysisKey.get());
        planner =
            processFactory.createPlanner(
                tableRuntime, table, getAvailableCore(), getMaxInputSizePerThread(), tableAnalysis);
      } else {
        // Keep the legacy overload as the no-key path. Existing Iceberg/Mixed factories do not
        // opt in to keyed one-shot analysis and third-party factories can continue implementing
        // only the original ProcessFactory contract.
        planner =
            processFactory.createPlanner(
                tableRuntime, table, getAvailableCore(), getMaxInputSizePerThread());
      }

      boolean necessary = planner.isNecessary();
      planner
          .tableAnalysis()
          .ifPresent(analysis -> tableRuntime.updateTableSummaryIfCurrent(table, analysis));
      if (necessary) {
        OptimizingPlanResult planResult = planner.plan();
        if (planResult.getTasks() == null || planResult.getTasks().isEmpty()) {
          LOG.info(
              "Planner {} returned empty tasks despite isNecessary=true; skip creating empty process for {}",
              planner.getClass().getSimpleName(),
              tableRuntime.getTableIdentifier());
          tableRuntime.completeEmptyProcess();
          return null;
        }
        if (!passPlanningFence(tableRuntime, "BEFORE_PROCESS_PERSIST")) {
          return null;
        }
        org.apache.amoro.server.table.TableHealthComparisonService.instance()
            .capture(tableRuntime, table, planResult, planner.tableAnalysis().orElse(null));
        return new TableOptimizingProcess(planResult, tableRuntime, table);
      } else {
        tableRuntime.completeEmptyProcess();
        return null;
      }
    } catch (Throwable throwable) {
      if (containsCause(throwable, OptimizingOwnerConflictException.class)) {
        long currentOwner = tableRuntime.getProcessId();
        if (currentOwner == 0L) {
          // Defensive fallback for rare races where owner changed after beginPlanning but before
          // exception handling. Keep the table schedulable instead of leaving it in PLANNING.
          tableRuntime.planFailed();
          LOG.warn(
              "Owner conflict observed for table {} but owner is already cleared, reset status to PENDING",
              tableRuntime.getTableIdentifier());
        } else {
          LOG.info(
              "Skip planning table {} because optimizing owner {} is already held by another process",
              tableRuntime.getTableIdentifier(),
              currentOwner);
        }
        return null;
      }
      tableRuntime.planFailed();
      LOG.error("Planning table {} failed", tableRuntime.getTableIdentifier(), throwable);
      throw throwable;
    }
  }

  private boolean passPlanningFence(DefaultTableRuntime tableRuntime, String stage) {
    PlanningFenceResult fence = evaluateOptimizingFence(tableRuntime, stage);
    if (fence == PlanningFenceResult.ALLOW) {
      return true;
    }
    if (fence == PlanningFenceResult.UNKNOWN) {
      registerPendingRecovery(tableRuntime, tableRuntime.getProcessId(), stage, null);
      return false;
    }
    scheduler.removeTable(tableRuntime);
    if (fence != PlanningFenceResult.INELIGIBLE) {
      return false;
    }
    EligibilityReconciliationResult reconciliation =
        reconcileEligibilityWithoutProcess(tableRuntime, stage);
    return reconciliation == EligibilityReconciliationResult.ELIGIBLE;
  }

  private boolean offerPlannedProcess(
      DefaultTableRuntime tableRuntime, TableOptimizingProcess process) {
    String trigger = "BEFORE_LOCAL_QUEUE_OFFER";
    PlanningFenceResult fence = evaluateOptimizingFence(tableRuntime, trigger);
    if (fence == PlanningFenceResult.ALLOW || fence == PlanningFenceResult.INELIGIBLE) {
      try {
        fence = process.offerIfEligibleAndOwned(trigger);
        if (fence == PlanningFenceResult.ALLOW) {
          return true;
        }
      } catch (RuntimeException e) {
        LOG.warn(
            "Failed to reconcile process {} for table {} before local queue offer",
            process.getProcessId(),
            tableRuntime.getTableIdentifier(),
            e);
      }
    }
    if (fence == PlanningFenceResult.UNKNOWN) {
      registerPendingRecovery(tableRuntime, process.getProcessId(), trigger, null);
    } else {
      scheduler.removeTable(tableRuntime);
    }
    process.detachLocalProcess();
    return false;
  }

  private PlanningFenceResult evaluateOptimizingFence(
      DefaultTableRuntime tableRuntime, String stage) {
    OptimizingOwnership ownership;
    try {
      ownership = ownershipGuard.apply(tableRuntime);
    } catch (Exception e) {
      LOG.warn(
          "Optimizing fence table={} trigger={} eligibility=NOT_EVALUATED ownership=UNKNOWN"
              + " action=SKIP result=ERROR",
          tableRuntime.getTableIdentifier(),
          stage,
          e);
      return PlanningFenceResult.UNKNOWN;
    }
    if (ownership == OptimizingOwnership.NOT_OWNED) {
      LOG.info(
          "Optimizing fence table={} trigger={} eligibility=NOT_EVALUATED ownership=NOT_OWNED"
              + " action=SKIP result=OWNERSHIP_CHANGED",
          tableRuntime.getTableIdentifier(),
          stage);
      return PlanningFenceResult.NOT_OWNED;
    }
    if (ownership != OptimizingOwnership.OWNED) {
      LOG.warn(
          "Optimizing fence table={} trigger={} eligibility=NOT_EVALUATED ownership={}"
              + " action=SKIP result=ERROR",
          tableRuntime.getTableIdentifier(),
          stage,
          ownership);
      return PlanningFenceResult.UNKNOWN;
    }
    Optional<Boolean> eligibility = optimizingEligibility(tableRuntime);
    if (!eligibility.isPresent()) {
      LOG.warn(
          "Optimizing fence table={} trigger={} eligibility=UNKNOWN ownership=OWNED action=SKIP"
              + " result=ERROR",
          tableRuntime.getTableIdentifier(),
          stage);
      return PlanningFenceResult.UNKNOWN;
    }
    if (!eligibility.get()) {
      LOG.info(
          "Optimizing fence table={} trigger={} eligibility=FALSE ownership=OWNED action=SKIP"
              + " result=SUCCESS",
          tableRuntime.getTableIdentifier(),
          stage);
      return PlanningFenceResult.INELIGIBLE;
    }
    LOG.debug(
        "Optimizing fence table={} trigger={} eligibility=TRUE ownership=OWNED action=ALLOW"
            + " result=SUCCESS",
        tableRuntime.getTableIdentifier(),
        stage);
    return PlanningFenceResult.ALLOW;
  }

  private boolean containsCause(Throwable throwable, Class<? extends Throwable> causeClass) {
    return findCause(throwable, causeClass) != null;
  }

  private static <T extends Throwable> T findCause(Throwable throwable, Class<T> causeClass) {
    Throwable current = throwable;
    while (current != null) {
      if (causeClass.isInstance(current)) {
        return causeClass.cast(current);
      }
      current = current.getCause();
    }
    return null;
  }

  public void ackTask(OptimizingTaskId taskId, OptimizerThread thread) {
    findProcess(taskId).ackTask(taskId, thread);
  }

  public void completeTask(OptimizerThread thread, OptimizingTaskResult result) {
    findProcess(result.getTaskId()).completeTask(thread, result);
  }

  public List<TaskRuntime<?>> collectTasks() {
    return tableQueue.stream()
        .flatMap(p -> p.getTaskMap().values().stream())
        .collect(Collectors.toList());
  }

  public List<TaskRuntime<?>> collectTasks(Predicate<TaskRuntime<?>> predicate) {
    return tableQueue.stream()
        .flatMap(p -> p.getTaskMap().values().stream())
        .filter(predicate)
        .collect(Collectors.toList());
  }

  public long countTasks(Predicate<TaskRuntime<?>> predicate) {
    return tableQueue.stream()
        .flatMap(p -> p.getTaskMap().values().stream())
        .filter(predicate)
        .count();
  }

  public void retryTask(TaskRuntime<?> taskRuntime) {
    findProcess(taskRuntime.getTaskId()).resetTask(taskRuntime);
  }

  private void resetStaleTasksForThread(OptimizerThread thread) {
    // Only reset ACKED tasks: if the same (token, threadId) is polling again,
    // the executor must have finished execution (poll → ack → execute → complete → poll).
    // SCHEDULED tasks are NOT reset because the executor can still ack them normally,
    // even after AMS restart.
    collectTasks(
            task ->
                task.getStatus() == TaskRuntime.Status.ACKED
                    && Objects.equals(task.getToken(), thread.getToken())
                    && task.getThreadId() == thread.getThreadId())
        .forEach(
            task -> {
              LOG.warn(
                  "Resetting stale ACKED task {} because optimizer thread {} is polling new task",
                  task.getTaskId(),
                  thread);
              retryTask(task);
            });
  }

  public ResourceGroup getOptimizerGroup() {
    return optimizerGroup;
  }

  public void updateOptimizerGroup(ResourceGroup optimizerGroup) {
    Preconditions.checkArgument(
        this.optimizerGroup.getName().equals(optimizerGroup.getName()),
        "optimizer group name mismatch");
    this.optimizerGroup = optimizerGroup;
    scheduler.setTableSorterIfNeeded(optimizerGroup);
  }

  public void addOptimizer(OptimizerInstance optimizerInstance) {
    this.metrics.addOptimizer(optimizerInstance);
  }

  public void removeOptimizer(OptimizerInstance optimizerInstance) {
    this.metrics.removeOptimizer(optimizerInstance);
  }

  public void dispose() {
    pendingRecoveries.clear();
    recoveryGate.clear();
    this.metrics.unregister();
  }

  private TableOptimizingProcess findProcess(OptimizingTaskId taskId) {
    return tableQueue.stream()
        .filter(p -> p.getProcessId() == taskId.getProcessId())
        .findFirst()
        .orElseThrow(() -> new TaskNotFoundException(taskId));
  }

  private double getAvailableCore() {
    // the available core should be at least 1
    return Math.max(quotaProvider.getTotalQuota(optimizerGroup.getName()), 1);
  }

  public long getMaxInputSizePerThread() {
    return CompatiblePropertyUtil.propertyAsLong(
        optimizerGroup.getProperties(),
        OptimizerProperties.MAX_INPUT_FILE_SIZE_PER_THREAD,
        OptimizerProperties.MAX_INPUT_FILE_SIZE_PER_THREAD_DEFAULT);
  }

  @VisibleForTesting
  SchedulingPolicy getSchedulingPolicy() {
    return scheduler;
  }

  private static final class PendingRecovery {
    private final DefaultTableRuntime tableRuntime;
    private final long expectedProcessId;
    private final int attempts;
    private final long nextRetryAt;
    private final boolean fullSkip;

    private PendingRecovery(
        DefaultTableRuntime tableRuntime,
        long expectedProcessId,
        int attempts,
        long nextRetryAt,
        boolean fullSkip) {
      this.tableRuntime = tableRuntime;
      this.expectedProcessId = expectedProcessId;
      this.attempts = attempts;
      this.nextRetryAt = nextRetryAt;
      this.fullSkip = fullSkip;
    }

    private static PendingRecovery first(
        DefaultTableRuntime tableRuntime, long expectedProcessId, boolean fullSkip) {
      return new PendingRecovery(
          tableRuntime,
          expectedProcessId,
          1,
          System.currentTimeMillis() + recoveryRetryDelayMillis(1),
          fullSkip);
    }

    private PendingRecovery nextAttempt(boolean skipped) {
      int nextAttempts = attempts == Integer.MAX_VALUE ? attempts : attempts + 1;
      return new PendingRecovery(
          tableRuntime,
          expectedProcessId,
          nextAttempts,
          System.currentTimeMillis() + recoveryRetryDelayMillis(nextAttempts),
          fullSkip || skipped);
    }
  }

  /** Marks descriptor rows that were read successfully but cannot be reconstructed safely. */
  @VisibleForTesting
  static final class CorruptedRecoveryDataException extends RuntimeException {
    CorruptedRecoveryDataException(String message, Throwable cause) {
      super(message, cause);
    }
  }

  @VisibleForTesting
  static final class RecoveryKey {
    private final long tableId;
    private final long processId;

    private RecoveryKey(long tableId, long processId) {
      this.tableId = tableId;
      this.processId = processId;
    }

    @Override
    public boolean equals(Object other) {
      if (this == other) {
        return true;
      }
      if (!(other instanceof RecoveryKey)) {
        return false;
      }
      RecoveryKey that = (RecoveryKey) other;
      return tableId == that.tableId && processId == that.processId;
    }

    @Override
    public int hashCode() {
      return Objects.hash(tableId, processId);
    }
  }

  @VisibleForTesting
  static final class RecoveryGate {
    private final Set<RecoveryKey> inProgress = ConcurrentHashMap.newKeySet();

    RecoveryKey tryEnter(long tableId, long processId) {
      RecoveryKey key = new RecoveryKey(tableId, processId);
      return inProgress.add(key) ? key : null;
    }

    void exit(RecoveryKey key) {
      inProgress.remove(key);
    }

    private void clear() {
      inProgress.clear();
    }
  }

  private class TableOptimizingProcess implements OptimizingProcess {

    private final Lock lock = new ReentrantLock();
    private final long processId;
    private final TableFormat format;
    private final OptimizingType optimizingType;
    private final DefaultTableRuntime tableRuntime;
    private final long planTime;
    private final long targetSnapshotId;
    private final long targetChangeSnapshotId;
    private final CommitMode commitMode;
    private final boolean replanOnRecovery;
    private volatile boolean detached;
    // Widened to StagedTaskDescriptor<?,?,?> so non-Iceberg formats (Paimon today, Mixed-Hive
    // tomorrow) share the same process/queue machinery without unchecked downcasts.
    private final Map<OptimizingTaskId, TaskRuntime<? extends StagedTaskDescriptor<?, ?, ?>>>
        taskMap = Maps.newHashMap();
    private final Queue<TaskRuntime<? extends StagedTaskDescriptor<?, ?, ?>>> taskQueue =
        new LinkedList<>();
    private volatile ProcessStatus status = ProcessStatus.RUNNING;
    private volatile String failedReason;
    private long endTime = AmoroServiceConstants.INVALID_TIME;
    private Map<String, Long> fromSequence = Maps.newHashMap();
    private Map<String, Long> toSequence = Maps.newHashMap();
    private final Map<String, String> persistedSummaryOverride;
    private boolean hasCommitted = false;
    private boolean completionPending;
    private volatile FullCompactionCompletion.Decision fullSkipDecision;

    public TaskRuntime<?> poll(OptimizerThread thread, boolean needQuotaChecking) {
      try {
        // Wait 10ms here for some light operation like poll/ack
        if (lock.tryLock(10, TimeUnit.MILLISECONDS)) {
          try {
            TaskRuntime<?> task = null;
            if (!detached && status == ProcessStatus.RUNNING) {
              int actualQuota = getActualQuota();
              int quotaLimit = getQuotaLimit();
              if (!needQuotaChecking || actualQuota < quotaLimit) {
                task = taskQueue.peek();
              }
            }
            if (task != null) {
              task.schedule(thread);
              taskQueue.remove();
              optimizingTasksMap
                  .computeIfAbsent(tableRuntime.getTableIdentifier(), k -> new AtomicInteger(0))
                  .incrementAndGet();
            }
            return task;
          } finally {
            lock.unlock();
          }
        }
      } catch (InterruptedException e) {
        // ignore it.
      }
      return null;
    }

    public TableOptimizingProcess(
        OptimizingPlanResult planResult, DefaultTableRuntime tableRuntime, AmoroTable<?> table) {
      processId = planResult.getProcessId();
      this.tableRuntime = tableRuntime;
      this.format = tableRuntime.getFormat();
      optimizingType = planResult.getOptimizingType();
      replanOnRecovery =
          optimizingType == OptimizingType.FULL
              && router.forFormat(format).replanOnRecovery(() -> table, optimizingType);
      planTime = planResult.getPlanTime();
      targetSnapshotId = planResult.getTargetSnapshotId();
      targetChangeSnapshotId = planResult.getTargetChangeSnapshotId();
      commitMode = CommitMode.NORMAL;
      persistedSummaryOverride = null;
      loadTaskRuntimes(planResult.getTasks());
      fromSequence = planResult.getFromSequence();
      toSequence = planResult.getToSequence();
      beginAndPersistProcess();
    }

    public TableOptimizingProcess(
        DefaultTableRuntime tableRuntime,
        TableProcessMeta processMeta,
        OptimizingProcessState processState) {
      this(tableRuntime, processMeta, processState, true);
    }

    private TableOptimizingProcess(
        DefaultTableRuntime tableRuntime,
        TableProcessMeta processMeta,
        OptimizingProcessState processState,
        boolean loadPayloads) {
      this(tableRuntime, processMeta, processState, loadPayloads, true);
    }

    private TableOptimizingProcess(
        DefaultTableRuntime tableRuntime,
        TableProcessMeta processMeta,
        OptimizingProcessState processState,
        boolean loadPayloads,
        boolean resume) {
      this.tableRuntime = tableRuntime;
      this.format = tableRuntime.getFormat();
      processId = processMeta.getProcessId();
      optimizingType = OptimizingType.valueOf(processMeta.getProcessType());
      replanOnRecovery = requiresReplan(tableRuntime, optimizingType);
      targetSnapshotId = processState == null ? -1L : processState.getTargetSnapshotId();
      targetChangeSnapshotId =
          processState == null ? -1L : processState.getTargetChangeSnapshotId();
      planTime = processMeta.getCreateTime();
      OptimizingStatus recoveredOptimizingStatus = tableRuntime.getOptimizingStatus();
      if (processState != null && processState.getFromSequence() != null) {
        fromSequence = processState.getFromSequence();
      }
      if (processState != null && processState.getToSequence() != null) {
        toSequence = processState.getToSequence();
      }
      this.status = processMeta.getStatus();
      persistedSummaryOverride =
          loadPayloads || processMeta.getSummary() == null
              ? null
              : new HashMap<>(processMeta.getSummary());
      if (loadPayloads) {
        // Only the canonical process can activate callbacks, retries and queue publication.
        // A sealed Paimon FULL process can recover exact publication evidence without task output.
        boolean reconcileFull =
            !resume
                && format == TableFormat.PAIMON
                && replanOnRecovery
                && recoveredOptimizingStatus == OptimizingStatus.COMMITTING;
        loadTaskRuntimes(reconcileFull);
        commitMode =
            resolveRecoveryCommitMode(
                format, recoveredOptimizingStatus, status, allTasksPrepared());
      } else {
        loadTaskRuntimesWithoutPayload();
        commitMode = CommitMode.NORMAL;
      }
    }

    private TableOptimizingProcess publishRecovered() {
      lock.lock();
      boolean publishedHere = false;
      try {
        // This is Amoro's local process-object identity only. Paimon publication idempotency stays
        // at the native boundary: ac223f47 Snapshot.java:332-338 uses commitUser and
        // commitIdentifier.
        OptimizingProcess published = tableRuntime.attachRecoveredProcess(this);
        if (published != this) {
          if (!(published instanceof TableOptimizingProcess)) {
            throw new IllegalStateException("Canonical optimizing process has an invalid type");
          }
          return (TableOptimizingProcess) published;
        }
        publishedHere = true;
        if (status == ProcessStatus.SUCCESS) {
          tableRuntime.recover(this);
        } else if (status == ProcessStatus.RUNNING) {
          activateRecoveredTasks();
        }
        return this;
      } catch (RuntimeException | Error failure) {
        if (publishedHere) {
          tableRuntime.detachOptimizingProcess(this);
        }
        throw failure;
      } finally {
        lock.unlock();
      }
    }

    private void activateRecoveredTasks() {
      for (TaskRuntime<? extends StagedTaskDescriptor<?, ?, ?>> taskRuntime : taskMap.values()) {
        taskRuntime.getCompletedFuture().whenCompleted(() -> acceptResult(taskRuntime));
        if (taskRuntime.getStatus() == TaskRuntime.Status.PLANNED) {
          taskQueue.offer(taskRuntime);
        } else if (taskRuntime.getStatus() == TaskRuntime.Status.SCHEDULED
            || taskRuntime.getStatus() == TaskRuntime.Status.ACKED) {
          LOG.debug(
              "Keeping task {} in {} during recovery, waiting for optimizer to complete",
              taskRuntime.getTaskId(),
              taskRuntime.getStatus());
        } else if (taskRuntime.getStatus() == TaskRuntime.Status.FAILED) {
          resetTask(taskRuntime);
        }
      }
    }

    private int getQuotaLimit() {
      double targetQuota = tableRuntime.getOptimizingConfig().getTargetQuota();
      return targetQuota > 1
          ? (int) targetQuota
          : (int) Math.ceil(targetQuota * getAvailableCore());
    }

    @Override
    public long getTableId() {
      return tableRuntime.getTableIdentifier().getId();
    }

    @Override
    public long getProcessId() {
      return processId;
    }

    TableFormat getFormat() {
      return format;
    }

    CommitMode getCommitMode() {
      return commitMode;
    }

    private boolean belongsTo(OptimizingQueue queue) {
      return OptimizingQueue.this == queue;
    }

    @Override
    public OptimizingType getOptimizingType() {
      return optimizingType;
    }

    @Override
    public ProcessStatus getStatus() {
      return status;
    }

    @Override
    public void close(boolean needCommit) {
      lock.lock();
      try {
        if (replanOnRecovery && !needCommit) {
          if (status != ProcessStatus.RUNNING && fullSkipDecision == null) {
            return;
          }
          closeForReplan();
          return;
        }
        if (this.status != ProcessStatus.RUNNING || detached) {
          return;
        }
        if (tableRuntime.isAllowPartialCommit() && needCommit) {
          beginCommittingIfEligible("PARTIAL_CLOSE");
        } else {
          this.status = ProcessStatus.CLOSED;
          this.endTime = System.currentTimeMillis();
          persistAndSetCompleted(false);
        }
      } finally {
        lock.unlock();
      }
    }

    private void closeStrict() {
      closeStrict("STRICT_CLOSE", OptimizingOwnership.UNKNOWN, "UNKNOWN");
    }

    private void closeStrict(String trigger, OptimizingOwnership ownership, String eligibility) {
      long startTime = System.currentTimeMillis();
      lock.lock();
      try {
        if (replanOnRecovery) {
          closeForReplan();
          return;
        }
        if (this.status != ProcessStatus.RUNNING) {
          LOG.debug(
              "Optimizing reconciliation trigger={} table={} processId={} eligibility={}"
                  + " ownership={} action=SKIP result=ALREADY_TERMINAL elapsedMs={}",
              trigger,
              tableRuntime.getTableIdentifier(),
              processId,
              eligibility,
              ownership,
              System.currentTimeMillis() - startTime);
          return;
        }
        this.status = ProcessStatus.CLOSED;
        this.endTime = System.currentTimeMillis();
        try {
          persistAndSetCompleted(false, true);
        } catch (RuntimeException e) {
          clearProcess(this);
          tableRuntime.detachOptimizingProcess(this);
          String result =
              containsCause(e, OptimizingOwnerConflictException.class) ? "CAS_CONFLICT" : "ERROR";
          if ("CAS_CONFLICT".equals(result)) {
            LOG.warn(
                "Optimizing reconciliation trigger={} table={} processId={} eligibility={}"
                    + " ownership={} action=CLOSE_FALSE result={} elapsedMs={}",
                trigger,
                tableRuntime.getTableIdentifier(),
                processId,
                eligibility,
                ownership,
                result,
                System.currentTimeMillis() - startTime,
                e);
          } else {
            LOG.error(
                "Optimizing reconciliation trigger={} table={} processId={} eligibility={}"
                    + " ownership={} action=CLOSE_FALSE result={} elapsedMs={}",
                trigger,
                tableRuntime.getTableIdentifier(),
                processId,
                eligibility,
                ownership,
                result,
                System.currentTimeMillis() - startTime,
                e);
          }
          throw e;
        }
        LOG.info(
            "Optimizing reconciliation trigger={} table={} processId={} eligibility={} ownership={}"
                + " action=CLOSE_FALSE result=SUCCESS elapsedMs={}",
            trigger,
            tableRuntime.getTableIdentifier(),
            processId,
            eligibility,
            ownership,
            System.currentTimeMillis() - startTime);
      } finally {
        lock.unlock();
      }
    }

    private void ackTask(OptimizingTaskId taskId, OptimizerThread thread) {
      TaskRuntime<?> taskRuntime = getTaskRuntime(taskId);
      lock.lock();
      try {
        if (detached || status != ProcessStatus.RUNNING) {
          throw new OptimizingClosedException(processId);
        }
        taskRuntime.ack(thread);
      } finally {
        lock.unlock();
      }
    }

    private void completeTask(OptimizerThread thread, OptimizingTaskResult result) {
      TaskRuntime<?> taskRuntime = getTaskRuntime(result.getTaskId());
      lock.lock();
      try {
        if (detached || status != ProcessStatus.RUNNING) {
          throw new OptimizingClosedException(processId);
        }
        taskRuntime.complete(thread, result);
      } finally {
        lock.unlock();
      }
    }

    private TaskRuntime<?> getTaskRuntime(OptimizingTaskId taskId) {
      TaskRuntime<?> taskRuntime = getTaskMap().get(taskId);
      if (taskRuntime == null) {
        throw new TaskNotFoundException(taskId);
      }
      return taskRuntime;
    }

    private void acceptResult(TaskRuntime<?> taskRuntime) {
      lock.lock();
      try {
        optimizingTasksMap.computeIfPresent(
            tableRuntime.getTableIdentifier(),
            (k, v) -> {
              if (v.get() > 0) {
                v.decrementAndGet();
              }
              return v;
            });
        // Late callbacks only release local counters; they must not change the new owner or a
        // closed process.
        if (detached || status != ProcessStatus.RUNNING) {
          return;
        }
        // task cancel means persistAndSetCompleted has been called and start/end may be absent.
        if (taskRuntime.getStatus() == TaskRuntime.Status.CANCELED) {
          return;
        }
        try {
          tableRuntime.addTaskQuota(taskRuntime.getCurrentQuota());
        } catch (Throwable throwable) {
          LOG.warn(
              "{} failed to add task quota {}, ignore it",
              tableRuntime.getTableIdentifier(),
              taskRuntime.getTaskId(),
              throwable);
        }
        if (isClosed()) {
          throw new OptimizingClosedException(processId);
        }
        if (taskRuntime.getStatus() == TaskRuntime.Status.SUCCESS) {
          // the lock of TableOptimizingProcess makes it thread-safe
          if (allTasksPrepared()
              && tableRuntime.getOptimizingStatus().isProcessing()
              && tableRuntime.getOptimizingStatus() != OptimizingStatus.COMMITTING) {
            beginCommittingIfEligible("ALL_TASKS_SUCCESS");
          }
        } else if (taskRuntime.getStatus() == TaskRuntime.Status.FAILED) {
          if (taskRuntime.getRetry()
              < tableRuntime.getOptimizingConfig().getMaxExecuteRetryCount()) {
            LOG.info(
                "Put task {} to retry queue after failure (errorCharacters={})",
                taskRuntime.getTaskId(),
                taskRuntime.getFailReason() == null ? 0 : taskRuntime.getFailReason().length());
            retryTask(taskRuntime);
          } else {
            if (tableRuntime.isAllowPartialCommit()
                && tableRuntime.getOptimizingStatus().isProcessing()
                && tableRuntime.getOptimizingStatus() != OptimizingStatus.COMMITTING) {
              LOG.info(
                  "Task {} has reached the max execute retry count. Process {} cancels unfinished tasks and commits SUCCESS tasks.",
                  taskRuntime.getTaskId(),
                  processId);
              failedReason = taskRuntime.getFailReason();
              beginCommittingIfEligible("FAILED_TASK_PARTIAL_COMMIT");
            } else {
              LOG.info(
                  "Task {} has reached the max execute retry count. Process {} failed.",
                  taskRuntime.getTaskId(),
                  processId);
              this.failedReason = taskRuntime.getFailReason();
              if (replanOnRecovery) {
                closeForReplan();
                return;
              }
              this.status = ProcessStatus.FAILED;
              this.endTime = taskRuntime.getEndTime();
              persistAndSetCompleted(false);
            }
          }
        }
      } finally {
        lock.unlock();
      }
    }

    private boolean beginCommittingIfEligible(String trigger) {
      lock.lock();
      try {
        if (detached || status != ProcessStatus.RUNNING) {
          return false;
        }
        AtomicReference<PlanningFenceResult> fenceResult =
            new AtomicReference<>(PlanningFenceResult.UNKNOWN);
        tableRuntime
            .store()
            .synchronizedInvoke(
                () -> {
                  if (tableRuntime.getOptimizingStatus() == OptimizingStatus.COMMITTING) {
                    fenceResult.set(PlanningFenceResult.ALLOW);
                    LOG.info(
                        "Optimizing reconciliation trigger={} table={} processId={}"
                            + " eligibility=NOT_EVALUATED"
                            + " ownership=OWNED action=KEEP_COMMITTING result=SUCCESS",
                        trigger,
                        tableRuntime.getTableIdentifier(),
                        processId);
                    return;
                  }
                  PlanningFenceResult fence = evaluateOptimizingFence(tableRuntime, trigger);
                  fenceResult.set(fence);
                  if (fence == PlanningFenceResult.ALLOW) {
                    tableRuntime.beginCommitting();
                    LOG.info(
                        "Optimizing reconciliation trigger={} table={} processId={} eligibility=TRUE"
                            + " ownership=OWNED action=ENTER_COMMITTING result=SUCCESS",
                        trigger,
                        tableRuntime.getTableIdentifier(),
                        processId);
                  } else if (fence == PlanningFenceResult.INELIGIBLE) {
                    closeStrict(trigger, OptimizingOwnership.OWNED, "FALSE");
                  }
                });
        return fenceResult.get() == PlanningFenceResult.ALLOW
            && tableRuntime.getOptimizingStatus() == OptimizingStatus.COMMITTING;
      } finally {
        lock.unlock();
      }
    }

    private EligibilityReconciliationResult reconcileEligibility(String trigger) {
      lock.lock();
      try {
        AtomicReference<EligibilityReconciliationResult> result =
            new AtomicReference<>(EligibilityReconciliationResult.UNKNOWN);
        tableRuntime
            .store()
            .synchronizedInvoke(
                () -> {
                  if (tableRuntime.getOptimizingStatus() == OptimizingStatus.COMMITTING) {
                    LOG.info(
                        "Optimizing reconciliation trigger={} table={} processId={}"
                            + " eligibility=NOT_EVALUATED"
                            + " ownership=OWNED action=KEEP_COMMITTING result=SUCCESS",
                        trigger,
                        tableRuntime.getTableIdentifier(),
                        processId);
                    result.set(EligibilityReconciliationResult.KEEP_COMMITTING);
                    return;
                  }
                  PlanningFenceResult fence = evaluateOptimizingFence(tableRuntime, trigger);
                  if (fence == PlanningFenceResult.ALLOW) {
                    result.set(EligibilityReconciliationResult.ELIGIBLE);
                  } else if (fence == PlanningFenceResult.INELIGIBLE) {
                    closeStrict(trigger, OptimizingOwnership.OWNED, "FALSE");
                    result.set(EligibilityReconciliationResult.CLOSED);
                  }
                });
        return result.get();
      } finally {
        lock.unlock();
      }
    }

    private PlanningFenceResult offerIfEligibleAndOwned(String trigger) {
      lock.lock();
      AtomicReference<PlanningFenceResult> result =
          new AtomicReference<>(PlanningFenceResult.NOT_OWNED);
      try {
        tableRuntime
            .store()
            .synchronizedInvoke(
                () -> {
                  if (detached
                      || status != ProcessStatus.RUNNING
                      || tableRuntime.getOptimizingProcess() != this
                      || tableRuntime.getProcessId() != processId) {
                    return;
                  }
                  PlanningFenceResult fence = evaluateOptimizingFence(tableRuntime, trigger);
                  if (fence == PlanningFenceResult.ALLOW) {
                    if (tableQueue.stream().noneMatch(process -> process.processId == processId)) {
                      tableQueue.offer(this);
                    }
                  } else if (fence == PlanningFenceResult.INELIGIBLE) {
                    closeStrict(trigger, OptimizingOwnership.OWNED, "FALSE");
                  }
                  result.set(fence);
                });
        return result.get();
      } finally {
        // Reject and detach under the same process lock as publication. A delayed planning
        // callback must not re-offer P after recovery has attached another instance Q.
        if (result.get() != PlanningFenceResult.ALLOW) {
          detachLocalProcess();
        }
        lock.unlock();
      }
    }

    private void resetTask(TaskRuntime<?> taskRuntime) {
      lock.lock();
      try {
        if (detached || status != ProcessStatus.RUNNING) {
          throw new OptimizingClosedException(processId);
        }
        taskRuntime.reset();
        // Cast is safe: only descriptors that already entered the widened taskMap end up here; the
        // public retryTask(TaskRuntime<?>) entry point forwards whatever pollTask previously
        // returned, and pollTask only hands out entries sourced from taskMap itself.
        @SuppressWarnings("unchecked")
        TaskRuntime<? extends StagedTaskDescriptor<?, ?, ?>> widened =
            (TaskRuntime<? extends StagedTaskDescriptor<?, ?, ?>>) taskRuntime;
        taskQueue.add(widened);
      } finally {
        lock.unlock();
      }
    }

    @Override
    public boolean isClosed() {
      // close() sets CLOSED (KILLED is reserved for kill flows); checking only KILLED made
      // this predicate permanently false, so the acceptResult guard against late results on a
      // closed process could never fire.
      return status == ProcessStatus.CLOSED || status == ProcessStatus.KILLED;
    }

    @Override
    public long getPlanTime() {
      return planTime;
    }

    @Override
    public long getDuration() {
      long dur =
          endTime == AmoroServiceConstants.INVALID_TIME
              ? System.currentTimeMillis() - planTime
              : endTime - planTime;
      return Math.max(0, dur);
    }

    @Override
    public long getTargetSnapshotId() {
      return targetSnapshotId;
    }

    @Override
    public long getTargetChangeSnapshotId() {
      return targetChangeSnapshotId;
    }

    public String getFailedReason() {
      return failedReason;
    }

    private Map<OptimizingTaskId, TaskRuntime<? extends StagedTaskDescriptor<?, ?, ?>>>
        getTaskMap() {
      return taskMap;
    }

    /**
     * if all tasks are Prepared
     *
     * @return true if tasks is not empty and all Prepared
     */
    private boolean allTasksPrepared() {
      if (!taskMap.isEmpty()) {
        return taskMap.values().stream().allMatch(t -> t.getStatus() == TaskRuntime.Status.SUCCESS);
      }
      return false;
    }

    /**
     * Get optimizeRuntime.
     *
     * @return -
     */
    @Override
    public long getRunningQuotaTime(long calculatingStartTime, long calculatingEndTime) {
      return taskMap.values().stream()
          .filter(t -> !t.finished())
          .mapToLong(task -> task.getQuotaTime(calculatingStartTime, calculatingEndTime))
          .sum();
    }

    public int getActualQuota() {
      AtomicInteger current = optimizingTasksMap.get(tableRuntime.getTableIdentifier());
      return current == null ? 0 : current.get();
    }

    @Override
    public void commit() {
      long committingSince = committingStartTime();
      long entryMillis = System.currentTimeMillis();
      long invocationStart = System.nanoTime();
      lock.lock();
      try {
        recordCommitStage(
            "process_lock_wait", invocationStart, "acquired", committingSince, false, entryMillis);
        if (detached) {
          if (hasCommitted) {
            throw new IllegalStateException("Optimizing process already committed: " + processId);
          }
          return;
        }
        if (replanOnRecovery) {
          commitWithGuard();
          return;
        }
        if (fullSkipDecision != null) {
          persistSkippedFull();
          return;
        }
        if (status != ProcessStatus.RUNNING || hasCommitted) {
          if (completionPending) {
            persistCommitCompletion();
          }
          return;
        }
        try {
          // Decide from the task set under the same lock as task completion.
          boolean hasSuccessfulTask =
              taskMap.values().stream().anyMatch(task -> task.getStatus() == Status.SUCCESS);
          if (!hasSuccessfulTask) {
            status = ProcessStatus.FAILED;
            failedReason =
                "No successful task is available for commit, stop building committer to avoid"
                    + " invalid commit identity.";
          } else {
            buildCommit().commit(commitMode);
            hasCommitted = true;
            if (allTasksPrepared()) {
              status = ProcessStatus.SUCCESS;
            } else if (taskMap.values().stream()
                .anyMatch(task -> task.getStatus() == Status.FAILED)) {
              status = ProcessStatus.FAILED;
            } else {
              status = ProcessStatus.CLOSED;
            }
          }
        } catch (OptimizingCommitSkippedException skipped) {
          if (skipped.getReason() != OptimizingCommitSkippedException.Reason.STALE_FULL
              || optimizingType != OptimizingType.FULL) {
            status = ProcessStatus.FAILED;
            failedReason = "Unsupported commit skip: " + skipped.getMessage();
            endTime = System.currentTimeMillis();
            persistCommitCompletion();
            return;
          }
          endTime = System.currentTimeMillis();
          fullSkipDecision =
              new FullCompactionCompletion.Decision(
                  endTime,
                  tableRuntime.getOptimizingConfig().getFullSkipRetryInitialDelayMs(),
                  tableRuntime.getOptimizingConfig().getFullSkipRetryMaxDelayMs());
          status = ProcessStatus.CLOSED;
          failedReason = FullCompactionCompletion.REASON;
          persistSkippedFull();
          return;
        } catch (PersistenceException e) {
          LOG.warn(
              "{} could not execute lakehouse commit, will retry",
              tableRuntime.getTableIdentifier(),
              e);
          return;
        } catch (Throwable t) {
          LOG.error("{} Commit optimizing failed ", tableRuntime.getTableIdentifier(), t);
          status = ProcessStatus.FAILED;
          failedReason = ExceptionUtil.getErrorMessage(t);
        }
        endTime = System.currentTimeMillis();
        persistCommitCompletion();
      } finally {
        lock.unlock();
        recordCommitStage("commit_invocation", invocationStart, "exited", committingSince, false);
      }
    }

    private void persistCommitCompletion() {
      try {
        persistAndSetCompleted(status == ProcessStatus.SUCCESS);
      } catch (PersistenceException e) {
        LOG.warn(
            "{} failed to persist process completed, will retry next commit",
            tableRuntime.getTableIdentifier(),
            e);
      }
    }

    private void detach() {
      lock.lock();
      try {
        detachLocalProcess();
        removePendingRecovery(tableRuntime);
      } finally {
        lock.unlock();
      }
    }

    private void detachLocalProcess() {
      lock.lock();
      try {
        detached = true;
        clearProcess(this);
        tableRuntime.detachOptimizingProcess(this);
      } finally {
        lock.unlock();
      }
    }

    private void commitWithGuard() {
      if (ownershipGuard.apply(tableRuntime) != OptimizingOwnership.OWNED) {
        return;
      }
      if (fullSkipDecision != null) {
        persistSkippedFull();
        return;
      }
      if (status != ProcessStatus.RUNNING
          || ownershipGuard.apply(tableRuntime) != OptimizingOwnership.OWNED) {
        return;
      }
      try {
        if (taskMap.values().stream().noneMatch(task -> task.getStatus() == Status.SUCCESS)) {
          closeForReplan();
          return;
        }
        TableOptimizingCommitter committer = buildCommit();
        OptimizingCommitGuard.commit(
            getTableId(), processId, () -> committer.commit(CommitMode.NORMAL));
        status =
            allTasksPrepared()
                ? ProcessStatus.SUCCESS
                : taskMap.values().stream().anyMatch(task -> task.getStatus() == Status.FAILED)
                    ? ProcessStatus.FAILED
                    : ProcessStatus.CLOSED;
        endTime = System.currentTimeMillis();
        persistAndSetCompleted(status == ProcessStatus.SUCCESS, true);
      } catch (OptimizingCommitSkippedException skipped) {
        if (skipped.isPublicationUncertain()) {
          deferCommitRecovery(skipped);
          return;
        }
        if (skipped.getReason() != OptimizingCommitSkippedException.Reason.STALE_FULL) {
          throw new IllegalStateException("Unsupported FULL commit skip", skipped);
        }
        endTime = System.currentTimeMillis();
        fullSkipDecision =
            new FullCompactionCompletion.Decision(
                endTime,
                tableRuntime.getOptimizingConfig().getFullSkipRetryInitialDelayMs(),
                tableRuntime.getOptimizingConfig().getFullSkipRetryMaxDelayMs());
        status = ProcessStatus.CLOSED;
        persistSkippedFull();
      } catch (Exception failure) {
        deferCommitRecovery(failure);
      }
    }

    private void deferCommitRecovery(Exception failure) {
      // Retain the durable owner and prevent executors holding old references from publishing
      // again.
      detached = true;
      registerPendingRecovery(
          tableRuntime,
          processId,
          "FULL_SKIP_COMPLETION",
          failure instanceof RuntimeException
              ? (RuntimeException) failure
              : new IllegalStateException(failure));
      clearProcess(this);
      tableRuntime.detachOptimizingProcess(this);
    }

    private void closeForReplan() {
      lock.lock();
      try {
        if (detached) {
          return;
        }
        if (NestedSqlSession.hasActiveSession()) {
          throw new PersistenceException("FULL replan requires a top-level transaction");
        }
        if (FullCompactionCompletion.isSkipped(loadProcessMeta(processId))) {
          tableRuntime.completeSkippedFull(processId, null, null);
          detach();
          return;
        }
        OptimizingCommitGuard.seal(getTableId(), processId);
        if (fullSkipDecision == null) {
          boolean published = false;
          if (tableRuntime.getOptimizingStatus() == OptimizingStatus.COMMITTING
              && taskMap.values().stream().anyMatch(task -> task.getStatus() == Status.SUCCESS)) {
            published =
                buildCommit().reconcile()
                    == TableOptimizingCommitter.ReconciliationResult.PUBLISHED;
          }
          endTime = System.currentTimeMillis();
          fullSkipDecision = FullCompactionCompletion.Decision.replan(endTime, published);
        }
        status = ProcessStatus.CLOSED;
        persistSkippedFull();
      } catch (Exception failure) {
        RuntimeException cause =
            failure instanceof RuntimeException
                ? (RuntimeException) failure
                : new IllegalStateException(failure);
        registerPendingRecovery(tableRuntime, processId, "FULL_SKIP_COMPLETION", cause);
        throw cause;
      } finally {
        lock.unlock();
      }
    }

    private void persistSkippedFull() {
      long start = System.nanoTime();
      long committingSince = committingStartTime();
      boolean persisted = false;
      try {
        tableRuntime.completeSkippedFull(processId, fullSkipDecision, summaryForPersistence());
        persisted = true;
        // Tasks may be partial at close. Cancel only after the terminal decision is durable.
        cancelTasks();
        clearProcess(this);
        tableRuntime.detachOptimizingProcess(this);
        detached = true;
      } catch (RuntimeException failure) {
        registerPendingRecovery(tableRuntime, processId, "FULL_SKIP_COMPLETION", failure);
        throw failure;
      } finally {
        recordCommitStage(
            "persist_completion",
            start,
            persisted ? "skipped" : "persistence_failed",
            committingSince,
            persisted);
      }
    }

    private void reconcileSkippedFull() {
      lock.lock();
      try {
        if (detached) {
          return;
        }
        persistSkippedFull();
      } finally {
        lock.unlock();
      }
    }

    @Override
    public MetricsSummary getSummary() {
      // Route through StagedTaskDescriptor.toMetricsSummary() so non-Iceberg descriptors (e.g.
      // PaimonCompactionTask) contribute to the aggregate without OptimizingQueue needing to know
      // their concrete type. MetricsSummary#aggregate handles the mixed list.
      List<TaskMetricsSummary> taskSummaries =
          taskMap.values().stream()
              .map(TaskRuntime::getTaskDescriptor)
              .map(StagedTaskDescriptor::toMetricsSummary)
              .collect(Collectors.toList());

      return MetricsSummary.aggregate(taskSummaries);
    }

    private long committingStartTime() {
      try {
        if (tableRuntime.getOptimizingStatus() == OptimizingStatus.COMMITTING
            && tableRuntime.store() instanceof DefaultTableRuntimeStore) {
          return ((DefaultTableRuntimeStore) tableRuntime.store()).getStatusCodeUpdateTime();
        }
      } catch (RuntimeException ignored) {
        // Missing observation context is not a process failure.
      }
      return -1L;
    }

    private void recordCommitStage(
        String stage, long start, String outcome, long committingSince, boolean completed) {
      recordCommitStage(stage, start, outcome, committingSince, completed, -1L);
    }

    private void recordCommitStage(
        String stage,
        long start,
        String outcome,
        long committingSince,
        boolean completed,
        long entryMillis) {
      try {
        OptimizingCommitObservation.record(
            LOG,
            tableRuntime.getTableIdentifier(),
            processId,
            optimizingType,
            commitMode,
            stage,
            start,
            outcome,
            committingSince,
            completed,
            entryMillis);
      } catch (RuntimeException ignored) {
        // Even obtaining diagnostic context must not change SQL completion or publication.
      }
    }

    private TableOptimizingCommitter buildCommit() {
      long start = System.nanoTime();
      long committingSince = committingStartTime();
      boolean built = false;
      try {
        AmoroTable<?> table =
            catalogManager.loadTable(tableRuntime.getTableIdentifier().getIdentifier());
        List<? extends StagedTaskDescriptor<?, ?, ?>> taskDescriptors =
            taskMap.values().stream()
                .filter(task -> task.getStatus() == Status.SUCCESS)
                .map(TaskRuntime::getTaskDescriptor)
                .collect(Collectors.toList());
        TableOptimizingCommitter committer =
            router
                .forFormat(format)
                .createCommitter(
                    table,
                    targetSnapshotId,
                    targetChangeSnapshotId,
                    taskDescriptors,
                    fromSequence,
                    toSequence);
        built = true;
        return committer;
      } finally {
        recordCommitStage(
            "committer_build", start, built ? "returned" : "failed", committingSince, false);
      }
    }

    private void beginAndPersistProcess() {
      // Amoro publishes the runtime reference inside this outer SQL transaction. Keep recovery
      // behind the process lock until the owner and tasks are durable, not merely visible in
      // memory. Paimon ac223f47 Snapshot.java:332-338 defines native commit identity only; it
      // cannot repair two AMS instances created from an uncommitted owner read.
      lock.lock();
      try {
        List<TaskRuntime<? extends StagedTaskDescriptor<? extends BaseOptimizingInput, ?, ?>>>
            persistableTaskRuntimes = typedTaskRuntimes();
        doAsTransaction(
            () ->
                doAs(
                    TableProcessMapper.class,
                    mapper ->
                        mapper.insertProcess(
                            tableRuntime.getTableIdentifier().getId(),
                            processId,
                            "",
                            status,
                            optimizingType.name().toUpperCase(),
                            tableRuntime.getOptimizingStatus().name().toLowerCase(),
                            "AMORO",
                            0,
                            planTime,
                            new HashMap<>(),
                            summaryForPersistence())),
            () ->
                doAs(
                    OptimizingProcessMapper.class,
                    mapper ->
                        mapper.insertInternalProcessState(
                            tableRuntime.getTableIdentifier().getId(),
                            processId,
                            targetSnapshotId,
                            targetChangeSnapshotId,
                            fromSequence,
                            toSequence)),
            () ->
                doAs(
                    OptimizingProcessMapper.class,
                    mapper -> mapper.insertTaskRuntimes(persistableTaskRuntimes)),
            () -> TaskFilesPersistence.persistTaskInputs(processId, persistableTaskRuntimes),
            () -> tableRuntime.beginProcess(this));
      } catch (RuntimeException | Error failure) {
        // The SQL transaction has rolled back. Do not issue a second durable close/cancel;
        // only discard this local candidate before the normal planning failure path retries.
        status = ProcessStatus.CLOSED;
        detachLocalProcess();
        throw failure;
      } finally {
        lock.unlock();
      }
    }

    private void persistAndSetCompleted(boolean success) {
      persistAndSetCompleted(success, false);
    }

    private void persistAndSetCompleted(boolean success, boolean strictOwner) {
      completionPending = true;
      long start = System.nanoTime();
      long committingSince = committingStartTime();
      boolean topLevel = !NestedSqlSession.hasActiveSession();
      boolean persisted = false;
      String outcome = "persistence_failed";
      try {
        doAsTransaction(
            () -> {
              if (!success) {
                cancelTasks();
              }
            },
            () ->
                doAs(
                    TableProcessMapper.class,
                    mapper ->
                        mapper.updateProcess(
                            tableRuntime.getTableIdentifier().getId(),
                            processId,
                            "",
                            status,
                            tableRuntime.getOptimizingStatus().name().toLowerCase(),
                            0,
                            System.currentTimeMillis(),
                            getFailedReason(),
                            new HashMap<>(),
                            summaryForPersistence())),
            () -> {
              if (strictOwner) {
                tableRuntime.completeProcessStrict(this, success);
              } else {
                tableRuntime.completeProcess(this, success);
              }
            },
            () ->
                NestedSqlSession.registerAfterCommit(
                    () -> {
                      detached = true;
                      completionPending = false;
                      clearProcess(this);
                    }));
        persisted = true;
        // NestedSqlSession only commits JDBC at the outermost transaction boundary.
        outcome = topLevel ? status.name() : "pending_outer_commit";
      } finally {
        recordCommitStage(
            "persist_completion", start, outcome, committingSince, persisted && topLevel);
      }
    }

    private void cancelTasks() {
      taskMap.values().forEach(TaskRuntime::tryCanceling);
    }

    private Map<String, String> summaryForPersistence() {
      return persistedSummaryOverride == null
          ? getSummary().summaryAsMap(false)
          : new HashMap<>(persistedSummaryOverride);
    }

    /**
     * Narrow the task-map values to the bound expected by {@code insertTaskRuntimes} and {@code
     * TaskFilesPersistence}. Every descriptor that enters {@code taskMap} extends {@code
     * StagedTaskDescriptor<I,?,?>} where {@code I extends BaseOptimizingInput}, so the unchecked
     * cast is safe.
     */
    @SuppressWarnings({"unchecked", "rawtypes"})
    private List<TaskRuntime<? extends StagedTaskDescriptor<? extends BaseOptimizingInput, ?, ?>>>
        typedTaskRuntimes() {
      return (List) Lists.newArrayList(taskMap.values());
    }

    /**
     * Bind a loaded {@link BaseOptimizingInput} back into its descriptor. The helper exists solely
     * to "capture" the descriptor's {@code I} type parameter so we can pass the polymorphic input
     * through {@link StagedTaskDescriptor#setInput} without the caller knowing the concrete
     * subclass. Type safety is guaranteed by {@code TaskDescriptorTypeConverter} pairing the
     * descriptor class with the input written by {@code TaskFilesPersistence#persistTaskInputs}.
     *
     * <p>A null {@code input} is passed through unchanged (preserving the pre-C4 behaviour where a
     * missing entry in the loaded map would null out the descriptor's input — each {@code
     * calculateSummary} override tolerates this).
     */
    private <I extends BaseOptimizingInput> void bindLoadedInput(
        StagedTaskDescriptor<I, ?, ?> descriptor, BaseOptimizingInput input) {
      @SuppressWarnings("unchecked")
      I typedInput = (I) input;
      descriptor.setInput(typedInput);
    }

    /**
     * Back-fill {@link TaskProperties#TASK_EXECUTOR_FACTORY_IMPL} on descriptors restored from
     * pre-0.9 Iceberg rows whose {@code properties} column predates the multi-format refactor.
     *
     * <p>The injection is format-driven via {@link LegacyExecutorFactoryDefaults}: Iceberg /
     * Mixed-Iceberg / Mixed-Hive get their canonical executor factory class name; Paimon and
     * unknown formats are logged and skipped (Paimon planners always emit the key, so a missing
     * entry for Paimon indicates a corrupted row the optimizer cannot safely resume).
     *
     * <p>Idempotent: rows that already carry the key are untouched, so new-format rows co-located
     * with legacy Iceberg rows in the same process still work.
     */
    private void injectLegacyExecutorFactoryDefaults(
        List<TaskRuntime<? extends StagedTaskDescriptor<? extends BaseOptimizingInput, ?, ?>>>
            taskRuntimes) {
      for (TaskRuntime<? extends StagedTaskDescriptor<? extends BaseOptimizingInput, ?, ?>>
          taskRuntime : taskRuntimes) {
        StagedTaskDescriptor<? extends BaseOptimizingInput, ?, ?> descriptor =
            taskRuntime.getTaskDescriptor();
        if (descriptor == null) {
          continue;
        }
        Map<String, String> props = descriptor.getProperties();
        if (props != null && props.containsKey(TaskProperties.TASK_EXECUTOR_FACTORY_IMPL)) {
          continue;
        }
        String defaultImpl =
            LegacyExecutorFactoryDefaults.resolveDefaultExecutorFactoryImpl(
                tableRuntime.getFormat());
        if (defaultImpl == null) {
          continue;
        }
        if (descriptor.ensureExecutorFactoryImpl(defaultImpl)) {
          LOG.info(
              "Restored legacy task {} with default {}={} (format={})",
              taskRuntime.getTaskId(),
              TaskProperties.TASK_EXECUTOR_FACTORY_IMPL,
              defaultImpl,
              tableRuntime.getFormat());
        }
      }
    }

    private void loadTaskRuntimes(boolean reconcileFull) {
      // Recovery is format-agnostic: descriptor and payload runtime types are restored first, and
      // no process is published until every row has passed validation.
      List<TaskRuntime<? extends StagedTaskDescriptor<? extends BaseOptimizingInput, ?, ?>>>
          taskRuntimes;
      try {
        taskRuntimes =
            getAs(
                OptimizingProcessMapper.class,
                mapper ->
                    reconcileFull
                        ? mapper.selectTaskRuntimesForFullReconciliation(
                            tableId(tableRuntime), processId)
                        : mapper.selectTaskRuntimes(tableId(tableRuntime), processId));
      } catch (RuntimeException failure) {
        if (findCause(failure, OptimizingPayloadException.class) != null) {
          throw failure;
        }
        Throwable descriptorFailure = findCause(failure, IllegalArgumentException.class);
        if (descriptorFailure == null) {
          descriptorFailure = findCause(failure, ClassCastException.class);
        }
        if (descriptorFailure != null) {
          throw new CorruptedRecoveryDataException(
              "Failed to materialize optimizing task descriptors for processId=" + processId,
              descriptorFailure);
        }
        throw failure;
      }
      Map<Integer, BaseOptimizingInput> inputs = TaskFilesPersistence.loadTaskInputs(processId);
      injectLegacyExecutorFactoryDefaults(taskRuntimes);

      for (TaskRuntime<? extends StagedTaskDescriptor<? extends BaseOptimizingInput, ?, ?>>
          taskRuntime : taskRuntimes) {
        BaseOptimizingInput input = inputs.get(taskRuntime.getTaskId().getTaskId());
        try {
          TaskDescriptorRecoveryTypes.validateRecoveredTask(
              taskRuntime.getTaskDescriptor(),
              input,
              tableRuntime.getFormat(),
              reconcileFull ? null : taskRuntime.getStatus());
          bindLoadedInput(taskRuntime.getTaskDescriptor(), input);
        } catch (IllegalArgumentException | ClassCastException failure) {
          throw new CorruptedRecoveryDataException(
              "Invalid optimizing task descriptor for processId="
                  + processId
                  + ", taskId="
                  + taskRuntime.getTaskId().getTaskId(),
              failure);
        }
      }

      taskRuntimes.forEach(taskRuntime -> taskMap.put(taskRuntime.getTaskId(), taskRuntime));
    }

    private void loadTaskRuntimesWithoutPayload() {
      List<TaskRuntime<? extends StagedTaskDescriptor<? extends BaseOptimizingInput, ?, ?>>>
          taskRuntimes =
              getAs(
                  OptimizingProcessMapper.class,
                  mapper ->
                      mapper.selectTaskRuntimesWithoutPayload(
                          tableRuntime.getTableIdentifier().getId(), processId));
      injectLegacyExecutorFactoryDefaults(taskRuntimes);
      taskRuntimes.forEach(taskRuntime -> taskMap.put(taskRuntime.getTaskId(), taskRuntime));
    }

    private <T extends StagedTaskDescriptor<?, ?, ?>> void loadTaskRuntimes(
        List<T> taskDescriptors) {
      int taskId = 1;
      for (T taskDescriptor : taskDescriptors) {
        TaskRuntime<T> taskRuntime =
            new TaskRuntime<>(new OptimizingTaskId(processId, taskId++), taskDescriptor);
        LOG.debug(
            "{} plan new task {}, summary {}",
            tableRuntime.getTableIdentifier(),
            taskRuntime.getTaskId(),
            taskRuntime.getSummary());
        taskRuntime.getCompletedFuture().whenCompleted(() -> acceptResult(taskRuntime));
        taskMap.put(taskRuntime.getTaskId(), taskRuntime);
        taskQueue.offer(taskRuntime);
      }
    }
  }
}
