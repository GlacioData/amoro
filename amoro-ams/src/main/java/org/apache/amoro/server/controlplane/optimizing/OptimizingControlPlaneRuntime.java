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

import org.apache.amoro.Action;
import org.apache.amoro.ServerTableIdentifier;
import org.apache.amoro.TableFormat;
import org.apache.amoro.api.BlockableOperation;
import org.apache.amoro.config.Configurations;
import org.apache.amoro.controlplane.ControlFailure;
import org.apache.amoro.controlplane.Either;
import org.apache.amoro.controlplane.TerminalState;
import org.apache.amoro.controlplane.spi.ActionCommitContext;
import org.apache.amoro.controlplane.spi.ActionDescriptor;
import org.apache.amoro.controlplane.spi.ActionEvalContext;
import org.apache.amoro.controlplane.spi.ActionPlanContext;
import org.apache.amoro.controlplane.spi.CapabilityTag;
import org.apache.amoro.controlplane.spi.ExecutionMode;
import org.apache.amoro.controlplane.spi.FormatLifecyclePlugin;
import org.apache.amoro.controlplane.spi.TableActionClass;
import org.apache.amoro.controlplane.spi.TableActionEvaluation;
import org.apache.amoro.controlplane.spi.TableActionPlan;
import org.apache.amoro.optimizing.TableOptimizingCommitter;
import org.apache.amoro.optimizing.TaskMetricsSummary;
import org.apache.amoro.process.ExecuteEngine;
import org.apache.amoro.process.ProcessStatus;
import org.apache.amoro.process.ProcessStatusInfo;
import org.apache.amoro.process.TableProcessStore;
import org.apache.amoro.server.AmoroManagementConf;
import org.apache.amoro.server.controlplane.commit.FencedCommitCoordinator;
import org.apache.amoro.server.controlplane.dispatch.TaskTimeoutReaper;
import org.apache.amoro.server.controlplane.envelope.ConfigProfilePool;
import org.apache.amoro.server.controlplane.envelope.ControlPhase;
import org.apache.amoro.server.controlplane.envelope.FormatCodeRegistry;
import org.apache.amoro.server.controlplane.envelope.TableControlEnvelope;
import org.apache.amoro.server.controlplane.persistence.ActionLaneStore;
import org.apache.amoro.server.controlplane.persistence.CommitReceiptStore;
import org.apache.amoro.server.controlplane.persistence.ProcessChannelResolver;
import org.apache.amoro.server.controlplane.persistence.ProcessRecoveryEvidence;
import org.apache.amoro.server.controlplane.persistence.VersionPinStore;
import org.apache.amoro.server.controlplane.reconcile.ActionArbiter;
import org.apache.amoro.server.controlplane.reconcile.LifecycleCheckpoint;
import org.apache.amoro.server.controlplane.reconcile.LifecycleMetrics;
import org.apache.amoro.server.controlplane.reconcile.TableLifecycleController;
import org.apache.amoro.server.controlplane.reconcile.TableTransitions;
import org.apache.amoro.server.controlplane.reconcile.UnifiedProcessCancelService;
import org.apache.amoro.server.controlplane.scheduler.AsyncExternalActionTracker;
import org.apache.amoro.server.controlplane.scheduler.AsyncExternalActionTracker.ExternalStatusReportResult;
import org.apache.amoro.server.controlplane.scheduler.BoundedAsyncStagePools;
import org.apache.amoro.server.controlplane.scheduler.LocalMaintenanceExecutor;
import org.apache.amoro.server.controlplane.scheduler.SingleFlightMailBoxScheduler;
import org.apache.amoro.server.controlplane.scheduler.SingleFlightMailBoxScheduler.ReconcileResult;
import org.apache.amoro.server.manager.FormatLifecyclePluginManager;
import org.apache.amoro.server.manager.MetricManager;
import org.apache.amoro.server.optimizing.OptimizingOwnership;
import org.apache.amoro.server.optimizing.OptimizingProcess;
import org.apache.amoro.server.optimizing.TaskRuntime;
import org.apache.amoro.server.persistence.OptimizingPayloadCodec;
import org.apache.amoro.server.persistence.PersistentBase;
import org.apache.amoro.server.persistence.TableRuntimeState;
import org.apache.amoro.server.persistence.mapper.TableProcessMapper;
import org.apache.amoro.server.persistence.mapper.TableRuntimeMapper;
import org.apache.amoro.server.process.ExecuteEngineManager;
import org.apache.amoro.server.process.TableProcessMeta;
import org.apache.amoro.server.table.DefaultTableRuntime;
import org.apache.amoro.server.table.DefaultTableRuntimeStore;
import org.apache.amoro.server.table.DefaultTableService;
import org.apache.amoro.server.table.blocker.ActiveBlockerCache;
import org.apache.amoro.server.table.blocker.ActiveBlockerCache.BlockerLookupResult;
import org.apache.amoro.table.TableIdentifier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.function.Supplier;

/** Shared optimizing services and the mailbox registrations for locally owned tables. */
public final class OptimizingControlPlaneRuntime extends PersistentBase implements AutoCloseable {
  private static final Logger LOG = LoggerFactory.getLogger(OptimizingControlPlaneRuntime.class);
  private static final int EXTERNAL_PROCESS_SCAN_PAGE_SIZE = 64;
  private static final long BLOCKER_RECHECK_NANOS = TimeUnit.SECONDS.toNanos(5);

  private final Map<TableFormat, FormatLifecyclePlugin> plugins = new HashMap<>();
  private final Map<Long, Registration> tables = new ConcurrentHashMap<>();
  private final ConfigProfilePool profiles = new ConfigProfilePool();
  private final FormatCodeRegistry formats = new FormatCodeRegistry();
  private final ActiveBlockerCache blockers = new ActiveBlockerCache();
  private final VersionPinStore pins = new VersionPinStore();
  private final CommitReceiptStore receipts = new CommitReceiptStore();
  private final ActionLaneStore lanes = new ActionLaneStore();
  private final FencedCommitCoordinator commits;
  private final ManagedReadyProcessRing ready = new ManagedReadyProcessRing();
  private final OwnerReconciler owners = new OwnerReconciler(receipts, System::currentTimeMillis);
  private final ManagedProcessFinalizer finalizer;
  private final PlanningAdmissionCoordinator planning;
  private final OptimizingRecoveryCoordinator recovery;
  private final TaskTimeoutReaper timeouts;
  private final long maxPayloadBytes;
  private final BoundedAsyncStagePools pools;
  private final BoundedAsyncStagePools.TimerSlot blockerRetryTimer;
  private final BoundedAsyncStagePools.TimerSlot retirementRetryTimer;
  private final LifecycleMetrics lifecycleMetrics = new LifecycleMetrics();
  private final AsyncExternalActionTracker external;
  @Nullable private final LocalMaintenanceExecutor localMaintenanceExecutor;
  @Nullable private final DefaultTableService defaultTableService;
  private final UnifiedProcessCancelService cancelService;
  private final TableTransitions transitions;
  private final SingleFlightMailBoxScheduler mailbox;
  private final Function<DefaultTableRuntime, OptimizingOwnership> ownership;
  private final Predicate<DefaultTableRuntime> localOwnership;
  private final Set<Long> blockerRefreshWaiters = ConcurrentHashMap.newKeySet();
  private final Set<TableControlEnvelope> blockedTables = ConcurrentHashMap.newKeySet();
  // Guarded by blockerRetryTimer. Short cache-miss retries can preempt the slower expiry sweep.
  private boolean blockerRetryScheduled;
  private long blockerExpiryDeadline;
  private final Set<DefaultTableRuntime> retiredRefreshPending = ConcurrentHashMap.newKeySet();
  private final AtomicBoolean retirementRetryScheduled = new AtomicBoolean();
  private final Runnable blockerRefreshListener = this::onBlockerRefreshCompleted;
  private volatile Function<String, ExecuteEngine> engines = name -> null;
  private volatile boolean admissionStopped;
  private volatile boolean closed;
  private OptimizingGroupCoordinator unassignedGroup;
  private final Set<OptimizingGroupCoordinator> retiringGroups = ConcurrentHashMap.newKeySet();

  /** Production constructor wired from {@link FormatLifecyclePluginManager} without SPI rescans. */
  public OptimizingControlPlaneRuntime(
      Configurations config,
      FormatLifecyclePluginManager pluginManager,
      @Nullable ExecuteEngineManager engineManager,
      @Nullable DefaultTableService tableService,
      @Nullable UnifiedProcessCancelService cancelService,
      TaskTimeoutReaper timeouts,
      Function<DefaultTableRuntime, OptimizingOwnership> ownership,
      Predicate<DefaultTableRuntime> localOwnership) {
    this(
        config,
        pluginManager == null ? Collections.emptyMap() : pluginManager.pluginsByFormat(),
        engineManager == null ? name -> null : engineManager.engineResolver(),
        tableService,
        cancelService,
        timeouts,
        ownership,
        localOwnership);
  }

  /**
   * Convenience constructor for isolated tests using an immutable {@link FormatLifecyclePlugin}
   * map.
   */
  public OptimizingControlPlaneRuntime(
      Configurations config,
      Map<TableFormat, FormatLifecyclePlugin> pluginsByFormat,
      Predicate<DefaultTableRuntime> localOwnership,
      TaskTimeoutReaper timeouts) {
    this(
        config,
        pluginsByFormat,
        name -> null,
        null,
        null,
        timeouts,
        runtime ->
            localOwnership.test(runtime)
                ? OptimizingOwnership.OWNED
                : OptimizingOwnership.NOT_OWNED,
        localOwnership);
  }

  /** Production constructor accepting an immutable plugin registry and engine resolver. */
  public OptimizingControlPlaneRuntime(
      Configurations config,
      Map<TableFormat, FormatLifecyclePlugin> pluginsByFormat,
      Function<String, ExecuteEngine> engineResolver,
      @Nullable DefaultTableService tableService,
      @Nullable UnifiedProcessCancelService cancelService,
      TaskTimeoutReaper timeouts,
      Function<DefaultTableRuntime, OptimizingOwnership> ownership,
      Predicate<DefaultTableRuntime> localOwnership) {
    this.ownership = Objects.requireNonNull(ownership, "ownership");
    this.localOwnership = Objects.requireNonNull(localOwnership, "localOwnership");
    // DefaultOptimizingService.startMaintenance drives each group's reaper once per second.
    this.timeouts = timeouts;
    this.defaultTableService = tableService;
    this.engines = engineResolver == null ? name -> null : engineResolver;
    this.commits =
        new FencedCommitCoordinator(
            receipts,
            pins,
            lanes,
            config.get(AmoroManagementConf.OPTIMIZING_COMMIT_RECONCILE_TIMEOUT).toMillis());
    this.finalizer = new ManagedProcessFinalizer(commits, receipts, pins, lanes);
    this.maxPayloadBytes =
        config.get(AmoroManagementConf.SELF_OPTIMIZING_MAX_PAYLOAD_UNCOMPRESSED_BYTES);
    OptimizingPayloadCodec.configureDefaultMaxUncompressedBytes(maxPayloadBytes);
    if (pluginsByFormat != null) {
      pluginsByFormat.forEach(
          (format, plugin) -> {
            if (format != null && plugin != null) {
              plugins.put(format, plugin);
            }
          });
    }
    long bytes =
        (long)
            (Runtime.getRuntime().maxMemory()
                * config.get(AmoroManagementConf.SELF_OPTIMIZING_MEMORY_BUDGET_RATIO));
    PlanningMemoryBudget budget = new PlanningMemoryBudget(Math.max(1, bytes));
    planning = new PlanningAdmissionCoordinator(budget, ready);
    recovery =
        new OptimizingRecoveryCoordinator(
            ready, budget, receipts, finalizer, System::currentTimeMillis);
    int planningThreads =
        Math.max(1, config.get(AmoroManagementConf.OPTIMIZER_MAX_PLANNING_PARALLELISM));
    int commitThreads = Math.max(1, config.get(AmoroManagementConf.OPTIMIZING_COMMIT_THREAD_COUNT));
    int localMaintenanceThreads =
        config.get(AmoroManagementConf.LIFECYCLE_LOCAL_MAINTENANCE_THREAD_COUNT);
    int localMaintenanceQueueCapacity =
        config.get(AmoroManagementConf.LIFECYCLE_LOCAL_MAINTENANCE_QUEUE_CAPACITY);
    int maintenanceEvalThreads =
        config.get(AmoroManagementConf.LIFECYCLE_LOCAL_MAINTENANCE_EVAL_THREAD_COUNT);
    pools =
        new BoundedAsyncStagePools(
            planningThreads,
            commitThreads,
            4,
            256,
            1,
            4096,
            localMaintenanceThreads,
            localMaintenanceQueueCapacity,
            maintenanceEvalThreads);
    BoundedAsyncStagePools.TimerSlot allocatedTimer = null;
    BoundedAsyncStagePools.TimerSlot allocatedRetirementTimer = null;
    AsyncExternalActionTracker allocatedExternal = null;
    SingleFlightMailBoxScheduler allocatedMailbox = null;
    try {
      allocatedTimer = pools.reserveTimerSlot();
      this.blockerRetryTimer = allocatedTimer;
      allocatedRetirementTimer = pools.reserveTimerSlot();
      this.retirementRetryTimer = allocatedRetirementTimer;
      blockers.bindAsyncRefreshExecutor(pools.maintenanceEvalExecutor());
      blockers.addRefreshListener(blockerRefreshListener);
      allocatedExternal =
          new AsyncExternalActionTracker(
              pools,
              config
                  .get(AmoroManagementConf.LIFECYCLE_REMOTE_MAINTENANCE_UNKNOWN_HOLD_TIMEOUT)
                  .toMillis(),
              lifecycleMetrics);
      this.external = allocatedExternal;
      this.transitions =
          new TableTransitions(
              pins,
              lanes,
              receipts,
              commits,
              external,
              pools,
              name -> engines.apply(name),
              TimeUnit.SECONDS.toNanos(
                  config.get(AmoroManagementConf.OPTIMIZING_COLD_PATROL_SECONDS)));
      this.localMaintenanceExecutor =
          canWireLocalMaintenanceExecutor(tableService)
              ? new LocalMaintenanceExecutor(
                  pools,
                  lifecycleMetrics,
                  lanes,
                  pins,
                  TableTransitions.localCheckpointTransitions(),
                  tableService)
              : null;
      this.cancelService =
          cancelService != null ? cancelService : createDefaultCancelService(config, tableService);
      this.transitions.setAdmissionStopped(
          () -> isAdmissionStopped() || (tableService != null && tableService.isClosing()));
      this.transitions.enableUnifiedMaintenance(
          this.localMaintenanceExecutor,
          this.lifecycleMetrics,
          config,
          tableService != null ? tableService::isTableDropping : id -> false);
      this.transitions.setDynamicCancelRouter(this::routeDynamicCancel);
      if (tableService != null) {
        tableService.setDropCancelHook(
            (tableId, processes) -> {
              for (TableProcessMeta process : processes) {
                if (process != null && process.getProcessId() > 0L) {
                  this.cancelService.cancel(tableId, process.getProcessId());
                }
              }
            });
      }
      allocatedMailbox =
          new SingleFlightMailBoxScheduler(
              Math.max(4, Math.min(16, Runtime.getRuntime().availableProcessors())),
              envelope -> {
                Registration registration = tables.get(envelope.getTableId());
                if (registration == null || registration.envelope != envelope) {
                  throw TerminalState.INSTANCE;
                }
                if (!registration.controller.isTransitionActive()) {
                  applyPendingGroupTransition(registration);
                }
                if (registration.envelope.getActiveProcessId() > 0
                    || registration.envelope.isDispatchBlocked()) {
                  try {
                    refreshDispatchBlockerNonBlocking(registration);
                  } catch (RuntimeException failure) {
                    OptimizingGroupCoordinator currentGroup = registration.group;
                    if (currentGroup != null) {
                      currentGroup.withdrawPending(envelope);
                    }
                    throw failure;
                  }
                }
                Either<ControlFailure, ReconcileResult> result =
                    registration.controller.reconcile(envelope);
                if (registration.controller.isRetiring()
                    && registration.controller.isIdleAndSettled()) {
                  finishRetirement(registration);
                }
                return result;
              });
      this.mailbox = allocatedMailbox;
      lifecycleMetrics.bind(pools);
      lifecycleMetrics.register(MetricManager.getInstance().getGlobalRegistry());
    } catch (RuntimeException | Error failure) {
      cleanupPartialConstruction(
          failure, allocatedTimer, allocatedRetirementTimer, allocatedExternal, allocatedMailbox);
      throw failure;
    }
  }

  private static boolean canWireLocalMaintenanceExecutor(
      @Nullable DefaultTableService tableService) {
    if (tableService == null) {
      return false;
    }
    String nodeKey = tableService.localOwnerNodeKey();
    String incarnationId = tableService.localOwnerIncarnationId();
    return nodeKey != null
        && !nodeKey.trim().isEmpty()
        && incarnationId != null
        && !incarnationId.trim().isEmpty()
        && tableService.ownerLivenessProbe() != null;
  }

  private UnifiedProcessCancelService createDefaultCancelService(
      Configurations config, @Nullable DefaultTableService tableService) {
    int maxRetries =
        Math.max(0, config.get(AmoroManagementConf.LIFECYCLE_REMOTE_MAINTENANCE_MAX_RETRY_COUNT));
    return UnifiedProcessCancelService.builder()
        .maxRetryCount(maxRetries)
        .actionLaneStore(lanes)
        .versionPinStore(pins)
        .shardOwnershipVerifier(tableId -> isLocalShardOwned(tableService, tableId))
        .optimizingCanceller(this::cancelOptimizingProcess)
        .localMaintenanceCanceller(
            (tableId, processId, reason) -> cancelLocalMaintenance(tableId, processId))
        .remoteProcessCanceller(this::cancelExternalProcess)
        .planningProcessMatcher(this::ownsPlanningProcess)
        .processTableLocator(this::findTableIdByPlanningProcess)
        .tableMailboxWaker(this::wakeUp)
        .build();
  }

  private boolean isLocalShardOwned(@Nullable DefaultTableService tableService, long tableId) {
    Registration registration = tables.get(tableId);
    if (registration != null) {
      return ownership.apply(registration.runtime) == OptimizingOwnership.OWNED;
    }
    if (tableService == null || !tableService.isInitialized()) {
      return false;
    }
    org.apache.amoro.TableRuntime runtime = tableService.getRuntime(tableId);
    if (!(runtime instanceof DefaultTableRuntime)) {
      return false;
    }
    return ownership.apply((DefaultTableRuntime) runtime) == OptimizingOwnership.OWNED;
  }

  private void cleanupPartialConstruction(
      Throwable failure,
      @Nullable BoundedAsyncStagePools.TimerSlot timerSlot,
      @Nullable BoundedAsyncStagePools.TimerSlot retirementTimerSlot,
      @Nullable AsyncExternalActionTracker tracker,
      @Nullable SingleFlightMailBoxScheduler scheduler) {
    closeQuietly(failure, () -> blockers.removeRefreshListener(blockerRefreshListener));
    if (scheduler != null) {
      closeQuietly(failure, scheduler::close);
    }
    if (timerSlot != null) {
      closeQuietly(failure, timerSlot::close);
    }
    if (retirementTimerSlot != null) {
      closeQuietly(failure, retirementTimerSlot::close);
    }
    if (tracker != null) {
      closeQuietly(failure, tracker::close);
    }
    closeQuietly(failure, lifecycleMetrics::close);
    closeQuietly(failure, pools::close);
  }

  private static void closeQuietly(Throwable primary, Runnable action) {
    try {
      action.run();
    } catch (RuntimeException | Error cleanupFailure) {
      if (cleanupFailure != primary) {
        primary.addSuppressed(cleanupFailure);
      }
    }
  }

  public void stopAdmission() {
    admissionStopped = true;
  }

  public boolean isAdmissionStopped() {
    return admissionStopped || closed;
  }

  public void bindEngines(Function<String, ExecuteEngine> resolver) {
    engines = resolver;
  }

  public AsyncExternalActionTracker externalTracker() {
    return external;
  }

  public PlanningAdmissionCoordinator planning() {
    return planning;
  }

  public BoundedAsyncStagePools pools() {
    return pools;
  }

  public LifecycleMetrics lifecycleMetrics() {
    return lifecycleMetrics;
  }

  public ActiveBlockerCache blockers() {
    return blockers;
  }

  public OptimizingGroupCoordinator createGroup(
      String name, OptimizingGroupCoordinator.Config config) {
    OptimizingGroupCoordinator group =
        new OptimizingGroupCoordinator(
            name, config, planning, ready, owners, recovery, timeouts, commits, finalizer);
    group.bindOutputDecoder(bytes -> TaskCompletion.decodeOutput(bytes, maxPayloadBytes));
    group.bindQuotaProjectionPolicy(OptimizingProjectionPolicy.quotaPolicy());
    return group;
  }

  public boolean supports(TableFormat format) {
    return plugins.containsKey(format);
  }

  /**
   * Returns whether {@code runtime} requires managed lifecycle attachment, either because its
   * format has an active plugin or because persisted external work still needs tracking.
   */
  public boolean shouldManageRuntime(@Nullable DefaultTableRuntime runtime) {
    if (runtime == null || runtime.getTableIdentifier() == null) {
      return false;
    }
    return supports(runtime.getFormat()) || hasNonTerminalExternalProcesses(runtime);
  }

  private boolean hasNonTerminalExternalProcesses(DefaultTableRuntime runtime) {
    ServerTableIdentifier identifier = runtime.getTableIdentifier();
    if (identifier == null || identifier.getId() == null || identifier.getId() <= 0L) {
      return false;
    }
    long tableId = identifier.getId();
    long afterProcessId = Long.MIN_VALUE;
    while (true) {
      long cursor = afterProcessId;
      List<TableProcessMeta> page =
          getAs(
              TableProcessMapper.class,
              mapper ->
                  mapper.selectNonTerminalProcesses(
                      Collections.singletonList(tableId),
                      tableId,
                      cursor,
                      EXTERNAL_PROCESS_SCAN_PAGE_SIZE));
      if (page == null || page.isEmpty()) {
        return false;
      }
      long nextAfter = afterProcessId;
      for (TableProcessMeta meta : page) {
        if (meta == null) {
          continue;
        }
        if (meta.getProcessId() > nextAfter) {
          nextAfter = meta.getProcessId();
        }
        ProcessChannelResolver.Resolution resolution =
            ProcessChannelResolver.resolve(
                meta, runtime.getFormat(), ProcessRecoveryEvidence.none());
        if (resolution.getOutcome() != ProcessChannelResolver.Outcome.UNRESOLVED
            && resolution.getExecutionMode() == ExecutionMode.EXTERNAL_ASYNC_ENGINE) {
          return true;
        }
      }
      if (page.size() < EXTERNAL_PROCESS_SCAN_PAGE_SIZE || nextAfter <= afterProcessId) {
        return false;
      }
      afterProcessId = nextAfter;
    }
  }

  public synchronized void attach(
      DefaultTableRuntime runtime, @Nullable OptimizingGroupCoordinator group) {
    attachInternal(runtime, group, false);
  }

  public synchronized void attachAndRecover(
      DefaultTableRuntime runtime, @Nullable OptimizingGroupCoordinator group) {
    attachInternal(runtime, group, true);
  }

  public synchronized void refreshGroupBinding(
      DefaultTableRuntime runtime, Supplier<OptimizingGroupCoordinator> groupResolver) {
    OptimizingGroupCoordinator next = groupResolver == null ? null : groupResolver.get();
    if (!settlePreviousConfiguration(runtime, next)
        && (next != null || shouldManageRuntime(runtime))) {
      attach(runtime, next);
    }
  }

  private void attachInternal(
      DefaultTableRuntime runtime,
      @Nullable OptimizingGroupCoordinator group,
      boolean recoverSynchronously) {
    OptimizingOwnership initialOwnership = ownership.apply(runtime);
    if (isAdmissionStopped()
        || !(runtime.store() instanceof DefaultTableRuntimeStore)
        || initialOwnership == OptimizingOwnership.NOT_OWNED) {
      return;
    }
    FormatLifecyclePlugin configuredPlugin = plugins.get(runtime.getFormat());
    boolean trackingOnly = false;
    OptimizingGroupCoordinator effectiveGroup = group;
    if (configuredPlugin == null) {
      if (!hasNonTerminalExternalProcesses(runtime)) {
        return;
      }
      configuredPlugin = new DisabledFormatTrackingPlugin(runtime.getFormat());
      trackingOnly = true;
      effectiveGroup = null;
    }
    final FormatLifecyclePlugin plugin = configuredPlugin;
    ServerTableIdentifier identifier = runtime.getTableIdentifier();
    Registration previous = tables.get(identifier.getId());
    if (previous != null
        && previous.group != null
        && previous.group == effectiveGroup
        && retiringGroups.contains(previous.group)
        && previous.controller.isRetiring()) {
      return;
    }
    if (effectiveGroup != null
        && effectiveGroup != unassignedGroup
        && (retiringGroups.contains(effectiveGroup) || effectiveGroup.isClosed())) {
      effectiveGroup = null;
    }
    if (previous != null
        && previous.runtime == runtime
        && !previous.envelope.isDetached()
        && previous.envelope.getShardEpoch() == runtime.shardEpoch()
        && previous.trackingOnly == trackingOnly) {
      boolean activeEffectiveGroup =
          effectiveGroup == null
              || (!retiringGroups.contains(effectiveGroup) && !effectiveGroup.isClosed());
      if (previous.group == effectiveGroup && activeEffectiveGroup) {
        GroupTransition canceled = previous.clearPendingGroupTransition(effectiveGroup);
        if (canceled != null && canceled.kind == GroupTransitionKind.BIND) {
          closeRetiredGroupIfUnused(canceled.group);
        }
        if (!recoverSynchronously) {
          refresh(runtime);
          return;
        }
        if (isActivelyManaged(previous)) {
          settlePreviousConfiguration(runtime, effectiveGroup);
          refresh(runtime);
          return;
        }
      } else if (previous.group == null
          && effectiveGroup != null
          && !trackingOnly
          && !previous.controller.isRetiring()
          && !retiringGroups.contains(effectiveGroup)
          && !effectiveGroup.isClosed()) {
        previous.scheduleGroupBind(effectiveGroup);
        previous.reevaluate.set(true);
        mailbox.wakeUp(previous.envelope, 0);
        runtime.requestManagedEvaluation();
        return;
      } else if (previous.group != null
          && effectiveGroup == null
          && previous.envelope.getActiveExecutionMode() != ExecutionMode.OPTIMIZER_TASKS) {
        GroupTransition canceled = previous.pendingTransition;
        previous.scheduleGroupUnbind(previous.group);
        if (canceled != null && canceled.kind == GroupTransitionKind.BIND) {
          closeRetiredGroupIfUnused(canceled.group);
        }
        mailbox.wakeUp(previous.envelope, 0);
        return;
      }
    }
    TableControlEnvelope envelope =
        new TableControlEnvelope(identifier.getId(), formats.register(runtime.getFormat().name()));
    envelope.setShardEpoch(runtime.shardEpoch());
    envelope.setGroupName(effectiveGroup != null ? effectiveGroup.groupName() : null);
    envelope.setConfigProfileId(profiles.intern(runtime.getTableConfig()));
    envelope.observeVersions(runtime.getCurrentSnapshotId(), runtime.getCurrentChangeSnapshotId());
    syncDispatchPriority(runtime, envelope, effectiveGroup);
    envelope.bindRuntimeProjection(
        ((DefaultTableRuntimeStore) runtime.store())::publishControlProjection);
    envelope.bindRuntimeProcessProjection(runtime::publishManagedProcessId);
    runtime.enableManagedLifecycle();
    AtomicBoolean reevaluate = new AtomicBoolean(previous != null);
    TableLifecycleController controller =
        new TableLifecycleController(
            envelope,
            runtime,
            plugin,
            runtime::loadTable,
            runtime::shardEpoch,
            () -> ownership.apply(runtime),
            () -> reevaluate.getAndSet(false),
            e -> mailbox.wakeUp(e, 0),
            transitions);
    controller.seedOwnership(initialOwnership);
    controller.bindMailboxThreadPredicate(mailbox::isCurrentWorkerThread);
    controller.bindAsyncOffloadExecutors(pools.evalPlanExecutor(), pools.commitProbeExecutor());
    controller.bindOptimizingBlocker(
        () -> isOptimizingBlockedForController(identifier.getIdentifier(), envelope));
    if (effectiveGroup != null) {
      transitions.clearPendingIdleOptimizingProjectionClear(identifier.getId());
      OptimizingGroupCoordinator boundGroup = effectiveGroup;
      controller.bindOptimizingGroup(
          boundGroup,
          () -> recover(runtime, envelope, boundGroup, plugin),
          () ->
              runtime.getOptimizingConfig().isEnabled()
                  && Objects.equals(boundGroup.groupName(), runtime.getGroupName())
                  && optimizingEligibility(plugin, runtime) == Eligibility.ELIGIBLE,
          () -> commitReadiness(runtime, boundGroup, plugin));
    }
    if (previous != null) {
      detach(previous.runtime, false, previous.runtime == runtime);
    }
    runtime.bindManagedEvaluation(
        () -> {
          reevaluate.set(true);
          controller.beginEvaluationRequest();
          mailbox.wakeUp(envelope, 0);
        },
        timeoutMillis -> {
          reevaluate.set(true);
          long targetVersion = controller.beginEvaluationRequest();
          mailbox.wakeUp(envelope, 0);
          if (timeoutMillis <= 0L || mailbox.isCurrentWorkerThread() || closed) {
            return false;
          }
          return controller.awaitEvaluationRequest(targetVersion, timeoutMillis);
        });
    Registration registration =
        new Registration(
            runtime, envelope, controller, plugin, reevaluate, trackingOnly, effectiveGroup);
    tables.put(identifier.getId(), registration);
    runtime.bindProcessStateReader(() -> activeProcessStates(identifier.getId()));
    try {
      refreshDispatchBlocker(registration);
      if (effectiveGroup != null) {
        effectiveGroup.onTableChanged(envelope);
        if (effectiveGroup == unassignedGroup || retiringGroups.contains(effectiveGroup)) {
          controller.retire();
        }
      }
      long retryDelayNanos = recoverSynchronously ? controller.recoverAtStartup() : 0L;
      if (mailbox.registerAndWake(envelope, retryDelayNanos)) {
        return;
      }
    } catch (TerminalState unowned) {
      // Ownership was revoked during startup recovery.
    } catch (RuntimeException | Error failure) {
      try {
        detach(runtime);
      } catch (RuntimeException | Error cleanupFailure) {
        if (cleanupFailure != failure) {
          failure.addSuppressed(cleanupFailure);
        }
      }
      throw failure;
    }
    detach(runtime);
  }

  private boolean isActivelyManaged(Registration previous) {
    if (previous.envelope.isDetached() || !previous.controller.hasLiveProgressingState()) {
      return false;
    }
    ControlPhase phase = previous.envelope.getPhase();
    if (phase == ControlPhase.PLANNING) {
      // A PLANNING envelope is actively planning only while its admission grant is still held.
      // Once release(grant) removes it, any unwinding worker/mailbox step must not block
      // recoverAtStartup() from normalizing an interrupted or rejected PLANNING state.
      return planning.isPlanning(previous.envelope.getTableId());
    }
    if (previous.controller.isTransitionActive()
        || planning.isPlanning(previous.envelope.getTableId())) {
      return true;
    }
    long pid = previous.envelope.getActiveProcessId();
    if (pid > 0) {
      return (previous.group != null && previous.group.process(pid) != null)
          || external.isTracked(previous.envelope.getTableId(), pid)
          || previous.envelope.getActiveExecutionMode() == ExecutionMode.LOCAL_AMS_MAINTENANCE
          || phase == ControlPhase.DRAINING;
    }
    return true;
  }

  private OptimizingRecoveryCoordinator.Result recover(
      DefaultTableRuntime runtime,
      TableControlEnvelope envelope,
      OptimizingGroupCoordinator group,
      FormatLifecyclePlugin plugin) {
    OptimizingRecoveryCoordinator.Result result =
        group.recover(
            envelope,
            plugin,
            runtime.isAllowPartialCommit(),
            CapabilityTag.CPU_GENERAL,
            runtime,
            bytes -> TaskCompletion.decodeOutput(bytes, maxPayloadBytes),
            null,
            mailbox,
            () -> commitReadiness(runtime, group, plugin));
    ManagedOptimizingProcess process = group.process(result.processId);
    if (process != null && result.hasProcessState()) {
      runtime.publishManagedProcess(
          new ManagedOptimizingProcessView(
              process,
              result.targetSnapshotId,
              result.targetChangeSnapshotId,
              result.createTime,
              () -> mailbox.wakeUp(envelope, 0)));
    }
    return result;
  }

  public static void syncDispatchPriority(
      DefaultTableRuntime runtime,
      TableControlEnvelope envelope,
      @Nullable OptimizingGroupCoordinator group) {
    if (runtime == null || envelope == null || runtime.getOptimizingConfig() == null) {
      return;
    }
    long lastOptimizingTimeMs =
        Math.max(
            runtime.getLastFullOptimizingTime(),
            Math.max(runtime.getLastMinorOptimizingTime(), runtime.getLastMajorOptimizingTime()));
    int threads = group == null ? 1 : (int) Math.max(1L, group.availableCores());
    double quotaOccupancy = runtime.calculateQuotaOccupy(() -> threads);
    envelope.setTargetQuota(runtime.getOptimizingConfig().getTargetQuota());
    envelope.updateDispatchPriority(lastOptimizingTimeMs, quotaOccupancy);
    if (group != null) {
      group.dispatchPriorityChanged(envelope);
    }
  }

  public void refresh(DefaultTableRuntime runtime) {
    Registration registration = tables.get(runtime.getTableIdentifier().getId());
    if (registration != null && registration.runtime == runtime) {
      registration.envelope.observeVersions(
          runtime.getCurrentSnapshotId(), runtime.getCurrentChangeSnapshotId());
      syncDispatchPriority(runtime, registration.envelope, registration.group);
      mailbox.wakeUp(registration.envelope, 0);
    }
  }

  /** Cancels work for the former configuration before moving the table to its new group. */
  public synchronized boolean settlePreviousConfiguration(
      DefaultTableRuntime runtime, @Nullable OptimizingGroupCoordinator nextGroup) {
    long tableId = runtime.getTableIdentifier().getId();
    Registration registration = tables.get(tableId);
    if (registration == null || registration.runtime != runtime) {
      return false;
    }
    OptimizingOwnership currentOwnership = ownership.apply(runtime);
    if (currentOwnership != OptimizingOwnership.OWNED) {
      if (currentOwnership == OptimizingOwnership.NOT_OWNED) {
        detach(runtime);
      }
      return currentOwnership == OptimizingOwnership.UNKNOWN;
    }
    if (registration.trackingOnly) {
      return false;
    }
    OptimizingGroupCoordinator currentGroup = registration.group;
    OptimizingGroupCoordinator targetGroup = nextGroup;
    if (targetGroup != null
        && targetGroup != unassignedGroup
        && (retiringGroups.contains(targetGroup) || targetGroup.isClosed())) {
      targetGroup = null;
    }
    FormatLifecyclePlugin plugin = plugins.get(runtime.getFormat());
    Eligibility eligibility =
        plugin == null ? Eligibility.ELIGIBLE : optimizingEligibility(plugin, runtime);
    if (registration.controller.isRetiring()) {
      return true;
    }
    if (currentGroup == null && targetGroup == null) {
      GroupTransition canceled = registration.clearPendingGroupTransition(null);
      if (canceled != null && canceled.kind == GroupTransitionKind.BIND) {
        closeRetiredGroupIfUnused(canceled.group);
      }
      return false;
    }
    if (currentGroup != null && currentGroup == targetGroup) {
      GroupTransition canceled = registration.clearPendingGroupTransition(currentGroup);
      if (canceled != null && canceled.kind == GroupTransitionKind.BIND) {
        closeRetiredGroupIfUnused(canceled.group);
      }
      if (eligibility != Eligibility.INELIGIBLE) {
        return false;
      }
    }
    long activeId = registration.envelope.getActiveProcessId();
    ExecutionMode activeMode = registration.envelope.getActiveExecutionMode();
    if (activeId == 0) {
      if (targetGroup == null) {
        GroupTransition canceled = registration.pendingTransition;
        registration.scheduleGroupUnbind(currentGroup);
        if (canceled != null && canceled.kind == GroupTransitionKind.BIND) {
          closeRetiredGroupIfUnused(canceled.group);
        }
        mailbox.wakeUp(registration.envelope, 0);
        return false;
      }
      return false;
    }
    if (activeMode != null && activeMode != ExecutionMode.OPTIMIZER_TASKS) {
      // Local and external maintenance can continue without an optimizing group.
      if (targetGroup == null && currentGroup != null) {
        GroupTransition canceled = registration.pendingTransition;
        registration.scheduleGroupUnbind(currentGroup);
        if (canceled != null && canceled.kind == GroupTransitionKind.BIND) {
          closeRetiredGroupIfUnused(canceled.group);
        }
        mailbox.wakeUp(registration.envelope, 0);
      }
      return false;
    }
    ManagedOptimizingProcess process = currentGroup == null ? null : currentGroup.process(activeId);
    if (currentGroup == targetGroup) {
      ControlPhase phase = registration.envelope.getPhase();
      if (phase == ControlPhase.COMMITTING || phase == ControlPhase.RECONCILING_COMMIT) {
        return false;
      }
      return process != null
          ? process.cancelBeforeCommit()
          : registration.controller.requestCancel(tableId, activeId);
    }
    TableActionClass actionClass = process == null ? null : process.getActionClass();
    if (actionClass == null) {
      ActionDescriptor action = TableTransitions.activeAction(registration.controller);
      actionClass = action == null ? null : action.getActionClass();
    }
    // PLANNING has no mode yet. Only optimizer tasks retain a planning grant at this point.
    boolean optimizerTasks =
        activeMode == ExecutionMode.OPTIMIZER_TASKS
            || (activeMode == null && planning.isPlanning(tableId));
    if (optimizerTasks && actionClass != null && !actionClass.isOptimizingLane()) {
      // Only optimizing actions refresh their group on normal drain. Retire this binding so
      // finishRetirement resolves the latest group after the old tasks have settled.
      registration.clearPendingGroupTransition(null);
      registration.controller.retire();
    } else if (process != null) {
      process.requestCancel(false);
    } else {
      registration.controller.requestCancel(tableId, activeId);
    }
    return true;
  }

  private Eligibility optimizingEligibility(
      FormatLifecyclePlugin plugin, DefaultTableRuntime runtime) {
    if (!runtime.getOptimizingConfig().isEnabled()) {
      return Eligibility.INELIGIBLE;
    }
    try {
      return plugin.isOptimizingEligible(runtime) ? Eligibility.ELIGIBLE : Eligibility.INELIGIBLE;
    } catch (RuntimeException unavailable) {
      return Eligibility.UNKNOWN;
    }
  }

  private ManagedOptimizingProcess.CommitReadiness commitReadiness(
      DefaultTableRuntime runtime,
      @Nullable OptimizingGroupCoordinator group,
      FormatLifecyclePlugin plugin) {
    // Task completion holds the runtime row. The mailbox verifies database ownership before
    // publication. Never call the database-backed ownership function from this callback.
    Registration registration = tables.get(runtime.getTableIdentifier().getId());
    if (registration == null
        || registration.runtime != runtime
        || registration.group != group
        || !registration.controller.isLocallyOwned()
        || !localOwnership.test(runtime)) {
      return ManagedOptimizingProcess.CommitReadiness.DEFER;
    }
    if (group == null || !Objects.equals(group.groupName(), runtime.getGroupName())) {
      return ManagedOptimizingProcess.CommitReadiness.INELIGIBLE;
    }
    return optimizingEligibility(plugin, runtime) == Eligibility.INELIGIBLE
        ? ManagedOptimizingProcess.CommitReadiness.INELIGIBLE
        : ManagedOptimizingProcess.CommitReadiness.READY;
  }

  private enum Eligibility {
    ELIGIBLE,
    INELIGIBLE,
    UNKNOWN
  }

  public synchronized void refreshConfiguration(DefaultTableRuntime runtime) {
    Registration registration = tables.get(runtime.getTableIdentifier().getId());
    if (registration != null && registration.runtime == runtime) {
      int previous = registration.envelope.getConfigProfileId();
      int updated = profiles.intern(runtime.getTableConfig());
      registration.envelope.setConfigProfileId(updated);
      profiles.release(previous);
      maybeCancelDisabledActiveAction(registration);
      runtime.requestManagedEvaluation();
    }
  }

  private void maybeCancelDisabledActiveAction(Registration registration) {
    if (closed || registration.trackingOnly) {
      return;
    }
    long tableId = registration.runtime.getTableIdentifier().getId();
    long activeId = registration.envelope.getActiveProcessId();
    ActionDescriptor activeAction = TableTransitions.activeAction(registration.controller);
    ControlPhase activePhase = registration.envelope.getPhase();
    if (activeId <= 0L || activeAction == null) {
      return;
    }
    boolean optimizing = activeAction.getActionClass().isOptimizingLane();
    if (optimizing
        && (activePhase == ControlPhase.COMMITTING
            || activePhase == ControlPhase.RECONCILING_COMMIT)) {
      return;
    }
    if (!isActiveActionDynamicallyDisabled(
        registration.runtime, registration.plugin, activeAction)) {
      return;
    }
    if (ownership.apply(registration.runtime) != OptimizingOwnership.OWNED) {
      return;
    }
    if (optimizing && registration.group != null) {
      ManagedOptimizingProcess process = registration.group.process(activeId);
      if (process != null) {
        // Persist the configuration revocation under the commit fence. A controller cancel
        // would mark this as an operator cancellation and override the CLOSED outcome.
        process.cancelBeforeCommit();
        return;
      }
    }
    routeDynamicCancel(tableId, activeId);
  }

  public static boolean supportsAction(
      @Nullable FormatLifecyclePlugin plugin,
      @Nullable TableFormat format,
      @Nullable ActionDescriptor action) {
    if (plugin == null || format == null || action == null) {
      return false;
    }
    Set<TableActionClass> supported = plugin.supportedActionClasses(format);
    if (supported == null || !supported.contains(action.getActionClass())) {
      return false;
    }
    List<String> names = plugin.supportedActionNames(format, action.getActionClass());
    return names == null || names.isEmpty() || names.contains(action.getActionName());
  }

  private boolean isActiveActionDynamicallyDisabled(
      DefaultTableRuntime runtime, FormatLifecyclePlugin plugin, ActionDescriptor action) {
    if (!supportsAction(plugin, runtime.getFormat(), action)) {
      return true;
    }
    if (action.getActionClass().isOptimizingLane()) {
      Eligibility eligibility = optimizingEligibility(plugin, runtime);
      if (eligibility == Eligibility.INELIGIBLE) {
        return true;
      }
      if (eligibility == Eligibility.UNKNOWN) {
        return false;
      }
    }
    try {
      return !plugin.isActionEnabled(runtime, action);
    } catch (RuntimeException unavailable) {
      return false;
    }
  }

  private void routeDynamicCancel(long tableId, long processId) {
    if (closed || tableId <= 0L || processId <= 0L) {
      return;
    }
    Registration registration = tables.get(tableId);
    if (registration != null) {
      registration.controller.requestCancel(tableId, processId);
    }
    ExecutorService evalPool = pools == null ? null : pools.maintenanceEvalExecutor();
    Runnable cancelTask = () -> cancelService.cancel(tableId, processId);
    if (evalPool != null && !evalPool.isShutdown()) {
      try {
        evalPool.execute(
            () -> {
              try {
                cancelTask.run();
              } catch (RuntimeException failure) {
                LOG.warn(
                    "Async dynamic action-disable cancellation failed for table {} process {}",
                    tableId,
                    processId,
                    failure);
              }
            });
        return;
      } catch (RejectedExecutionException rejected) {
        // Fallback synchronously outside mailbox below when shutdown races.
      }
    }
    if (!mailbox.isCurrentWorkerThread()) {
      try {
        cancelTask.run();
      } catch (RuntimeException failure) {
        LOG.warn(
            "Dynamic action-disable cancellation failed for table {} process {}",
            tableId,
            processId,
            failure);
      }
    }
  }

  public UnifiedProcessCancelService cancelService() {
    return cancelService;
  }

  /** Routes cancellation through the shared {@link UnifiedProcessCancelService}. */
  public boolean cancelProcessViaService(long processId) {
    return cancelService != null && cancelService.cancelByProcessId(processId);
  }

  public boolean cancelOptimizingProcess(long tableId, long processId) {
    ManagedOptimizingProcess process = ready.get(processId);
    if (process != null) {
      return process.requestCancel();
    }
    Registration registration = tables.get(tableId);
    if (registration == null
        || ownership.apply(registration.runtime) != OptimizingOwnership.OWNED) {
      return false;
    }
    OptimizingGroupCoordinator currentGroup = registration.group;
    ManagedOptimizingProcess groupProcess =
        currentGroup == null ? null : currentGroup.process(processId);
    if (groupProcess != null) {
      return groupProcess.requestCancel();
    }
    if (registration.envelope.getActiveProcessId() == processId) {
      return registration.controller.cancelUnmanagedProcess(processId);
    }
    return false;
  }

  public void cancelLocalMaintenance(long tableId, long processId) {
    if (localMaintenanceExecutor != null) {
      localMaintenanceExecutor.cancelLocalExecution(tableId, processId);
    }
  }

  public void cancelExternalProcess(long tableId, long processId, String reason) {
    if (!external.isTracked(tableId, processId)) {
      return;
    }
    // The cancel service commits independently of the tracker's cached process store.
    TableProcessMeta row =
        getAs(TableProcessMapper.class, mapper -> mapper.getProcessMeta(processId));
    if (row != null && row.getTableId() == tableId && row.getStatus() == ProcessStatus.CANCELED) {
      external.retireProcess(tableId, processId);
    } else {
      // A delayed notification may describe the first cancel of an in-flight dispatch.
      external.latchCancel(tableId, processId, reason);
    }
  }

  public ExternalStatusReportResult reportExternalProcessStatus(
      long tableId,
      long processId,
      @Nullable String submitIntentKey,
      @Nullable String externalProcessId,
      ProcessStatusInfo statusInfo) {
    Objects.requireNonNull(statusInfo, "statusInfo");
    if (!isLocalShardOwned(defaultTableService, tableId)) {
      return ExternalStatusReportResult.REJECTED_STALE_OR_MISMATCH;
    }
    ExternalStatusReportResult result =
        external.reportExternalStatus(
            tableId, processId, submitIntentKey, externalProcessId, statusInfo);
    if (result == ExternalStatusReportResult.ACCEPTED_TERMINAL) {
      wakeUp(tableId);
    }
    return result;
  }

  public boolean ownsPlanningProcess(long tableId, long processId) {
    if (processId <= 0L) {
      return false;
    }
    Registration registration = tables.get(tableId);
    if (registration == null
        || ownership.apply(registration.runtime) != OptimizingOwnership.OWNED) {
      return false;
    }
    return registration.envelope.getActiveProcessId() == processId
        && registration.envelope.getPhase() == ControlPhase.PLANNING;
  }

  @Nullable
  public Long findTableIdByPlanningProcess(long processId) {
    if (processId <= 0L) {
      return null;
    }
    for (Registration registration : tables.values()) {
      TableControlEnvelope envelope = registration.envelope;
      if (envelope.getActiveProcessId() == processId
          && envelope.getPhase() == ControlPhase.PLANNING) {
        return envelope.getTableId();
      }
    }
    List<TableRuntimeState> states =
        getAs(TableRuntimeMapper.class, TableRuntimeMapper::selectAllStates);
    if (states != null) {
      for (TableRuntimeState state : states) {
        if (TableTransitions.STATE_KEY.equals(state.getStateKey())) {
          LifecycleCheckpoint checkpoint = LifecycleCheckpoint.decode(state);
          if (checkpoint.getProcessId() == processId
              && (checkpoint.getPhase() == ControlPhase.PLANNING
                  || (checkpoint.getPhase() == ControlPhase.IDLE
                      && checkpoint.getMode() == null))) {
            return state.getTableId();
          }
        }
      }
    }
    return null;
  }

  public void wakeUp(long tableId) {
    Registration registration = tables.get(tableId);
    if (registration != null) {
      mailbox.wakeUp(registration.envelope, 0);
    }
  }

  /** Re-triggers evaluation on locally managed tables configured for {@code groupName}. */
  public void onResourceGroupCreated(@Nullable String groupName) {
    if (closed || groupName == null) {
      return;
    }
    List<DefaultTableRuntime> matches = new ArrayList<>();
    for (Registration registration : tables.values()) {
      if (Objects.equals(groupName, registration.runtime.getGroupName())) {
        matches.add(registration.runtime);
      }
    }
    for (DefaultTableRuntime runtime : matches) {
      runtime.refreshManagedLifecycle();
    }
  }

  public boolean cancelProcess(long pid) {
    ManagedOptimizingProcess process = ready.get(pid);
    if (process != null) {
      return process.requestCancel();
    }
    for (Registration registration : tables.values()) {
      if (registration.envelope.getActiveProcessId() == pid
          && ownership.apply(registration.runtime) == OptimizingOwnership.OWNED) {
        return registration.controller.cancelUnmanagedProcess(pid);
      }
    }
    return false;
  }

  public synchronized void retireUnassigned(DefaultTableRuntime runtime) {
    if (unassignedGroup == null) {
      unassignedGroup =
          createGroup("\u0000", new OptimizingGroupCoordinator.Config(1, 1, 0, 0, false, null));
    }
    attachInternal(runtime, unassignedGroup, true);
  }

  public boolean isRetiringGroup(String name) {
    return retiringGroups.stream().anyMatch(group -> group.groupName().equals(name));
  }

  public synchronized void retireGroup(@Nullable OptimizingGroupCoordinator group) {
    if (group == null) {
      return;
    }
    retiringGroups.add(group);
    for (Registration registration : tables.values()) {
      GroupTransition pending = registration.pendingTransition;
      if (pending != null && pending.kind == GroupTransitionKind.BIND && pending.group == group) {
        registration.clearPendingGroupTransition(registration.group);
      }
      if (registration.group == group) {
        if (group == unassignedGroup
            || registration.envelope.getActiveExecutionMode() == ExecutionMode.OPTIMIZER_TASKS) {
          registration.clearPendingGroupTransition(null);
          registration.controller.retire();
        } else {
          registration.scheduleGroupUnbind(group);
          mailbox.wakeUp(registration.envelope, 0);
        }
      }
    }
    closeRetiredGroupIfUnused(group);
  }

  private void applyPendingGroupTransition(Registration registration) {
    GroupTransition pending = registration.pendingTransition;
    if (pending == null) {
      return;
    }
    boolean wakeMailbox = false;
    synchronized (this) {
      if (tables.get(registration.envelope.getTableId()) != registration
          || registration.pendingTransition != pending) {
        return;
      }
      registration.pendingTransition = null;
      if (pending.version != registration.desiredGroupVersion) {
        closeRetiredGroupIfUnused(pending.group);
        return;
      }
      if (pending.kind == GroupTransitionKind.UNBIND) {
        OptimizingGroupCoordinator oldGroup = registration.group;
        if (oldGroup != null && oldGroup == pending.group && registration.desiredGroup == null) {
          if (registration.envelope.getActiveExecutionMode() == ExecutionMode.OPTIMIZER_TASKS) {
            registration.controller.retire();
          } else {
            transitions.unbindOptimizingGroup(registration.controller);
            oldGroup.detach(registration.envelope);
            registration.group = null;
            closeRetiredGroupIfUnused(oldGroup);
            wakeMailbox = true;
          }
        }
      } else if (pending.kind == GroupTransitionKind.BIND) {
        OptimizingGroupCoordinator nextGroup = pending.group;
        if (nextGroup != null
            && registration.desiredGroup == nextGroup
            && registration.group == null
            && !registration.trackingOnly
            && !registration.controller.isRetiring()
            && !retiringGroups.contains(nextGroup)
            && !nextGroup.isClosed()) {
          FormatLifecyclePlugin plugin = registration.plugin;
          DefaultTableRuntime runtime = registration.runtime;
          TableControlEnvelope envelope = registration.envelope;
          transitions.clearPendingIdleOptimizingProjectionClear(envelope.getTableId());
          registration.controller.bindOptimizingGroup(
              nextGroup,
              () -> recover(runtime, envelope, nextGroup, plugin),
              () ->
                  runtime.getOptimizingConfig().isEnabled()
                      && Objects.equals(nextGroup.groupName(), runtime.getGroupName())
                      && optimizingEligibility(plugin, runtime) == Eligibility.ELIGIBLE,
              () -> commitReadiness(runtime, nextGroup, plugin));
          envelope.setGroupName(nextGroup.groupName());
          registration.group = nextGroup;
          syncDispatchPriority(runtime, envelope, nextGroup);
          nextGroup.onTableChanged(envelope);
          registration.reevaluate.set(true);
        } else {
          closeRetiredGroupIfUnused(nextGroup);
        }
      }
    }
    if (wakeMailbox) {
      mailbox.wakeUp(registration.envelope, 0);
    }
  }

  private void finishRetirement(Registration registration) {
    synchronized (this) {
      if (tables.get(registration.envelope.getTableId()) != registration) {
        return;
      }
      detach(registration.runtime, false, false);
    }
    dispatchRetiredLifecycleRefresh(registration.runtime);
  }

  private void dispatchRetiredLifecycleRefresh(DefaultTableRuntime runtime) {
    if (closed) {
      return;
    }
    ExecutorService stagePool = pools == null ? null : pools.commitProbeExecutor();
    if (stagePool == null) {
      runtime.refreshManagedLifecycle();
      return;
    }
    try {
      stagePool.execute(() -> runRetiredLifecycleRefresh(runtime));
    } catch (RejectedExecutionException rejected) {
      if (!closed && !stagePool.isShutdown()) {
        retiredRefreshPending.add(runtime);
        scheduleRetiredLifecycleRefreshRetry();
      }
    }
  }

  private void runRetiredLifecycleRefresh(DefaultTableRuntime runtime) {
    if (closed) {
      return;
    }
    try {
      runtime.refreshManagedLifecycle();
    } catch (RuntimeException failure) {
      LOG.warn(
          "Failed to refresh lifecycle after retiring table {}",
          runtime.getTableIdentifier(),
          failure);
    }
  }

  private void scheduleRetiredLifecycleRefreshRetry() {
    if (closed || retirementRetryTimer == null) {
      retiredRefreshPending.clear();
      return;
    }
    if (retirementRetryScheduled.compareAndSet(false, true)) {
      try {
        retirementRetryTimer.schedule(
            this::drainRetiredLifecycleRefreshes, TimeUnit.MILLISECONDS.toNanos(50));
      } catch (RuntimeException | Error failure) {
        retirementRetryScheduled.set(false);
        if (!closed) {
          throw failure;
        }
      }
    }
  }

  private void drainRetiredLifecycleRefreshes() {
    retirementRetryScheduled.set(false);
    if (closed) {
      retiredRefreshPending.clear();
      return;
    }
    List<DefaultTableRuntime> batch = new ArrayList<>();
    Iterator<DefaultTableRuntime> iterator = retiredRefreshPending.iterator();
    while (iterator.hasNext()) {
      DefaultTableRuntime runtime = iterator.next();
      iterator.remove();
      if (runtime != null) {
        batch.add(runtime);
      }
    }
    for (DefaultTableRuntime runtime : batch) {
      dispatchRetiredLifecycleRefresh(runtime);
    }
  }

  private void closeRetiredGroupIfUnused(@Nullable OptimizingGroupCoordinator group) {
    if (group == null || !retiringGroups.contains(group)) {
      return;
    }
    boolean inUse =
        tables.values().stream()
            .anyMatch(
                registration -> {
                  if (registration.group == group) {
                    return true;
                  }
                  GroupTransition pending = registration.pendingTransition;
                  return pending != null
                      && pending.kind == GroupTransitionKind.BIND
                      && pending.group == group;
                });
    if (!inUse) {
      group.close();
      retiringGroups.remove(group);
    }
  }

  public void blockerChanged(TableIdentifier identifier) {
    blockers.invalidate(identifier);
    tables.values().stream()
        .filter(
            registration ->
                registration.runtime.getTableIdentifier().getIdentifier().equals(identifier))
        .forEach(
            registration -> {
              try {
                refreshDispatchBlocker(registration);
              } catch (RuntimeException unavailable) {
                updateDispatchBlocker(registration, true);
              } finally {
                mailbox.wakeUp(registration.envelope, 0);
              }
            });
  }

  private void refreshDispatchBlocker(Registration registration) {
    boolean blocked =
        blockers.isBlocked(
            registration.runtime.getTableIdentifier().getIdentifier(), BlockableOperation.OPTIMIZE);
    blockerRefreshWaiters.remove(registration.envelope.getTableId());
    updateDispatchBlocker(registration, blocked);
  }

  private void refreshDispatchBlockerNonBlocking(Registration registration) {
    boolean blocked =
        isOptimizingBlockedNonBlocking(
            registration.runtime.getTableIdentifier().getIdentifier(),
            registration.envelope.getTableId());
    updateDispatchBlocker(registration, blocked);
  }

  private void updateDispatchBlocker(Registration registration, boolean blocked) {
    TableControlEnvelope envelope = registration.envelope;
    if (envelope.isDispatchBlocked() == blocked) {
      return;
    }
    // Keep membership and the dispatch bit together when a push races a mailbox refresh.
    synchronized (blockerRetryTimer) {
      if (closed || envelope.isDetached() || !envelope.setDispatchBlocked(blocked)) {
        return;
      }
      if (blocked) {
        blockedTables.add(envelope);
        if (blockerExpiryDeadline == 0L) {
          blockerExpiryDeadline = System.nanoTime() + BLOCKER_RECHECK_NANOS;
          if (!blockerRetryScheduled) {
            blockerRetryTimer.schedule(this::checkBlockers, BLOCKER_RECHECK_NANOS);
          }
        }
      } else {
        blockedTables.remove(envelope);
        registration.reevaluate.set(true);
        // A refresh can share the completion wakeup of an older IDLE or EVALUATING step.
        // Version this request so the step cannot send the mailbox back to cold patrol.
        registration.controller.beginEvaluationRequest();
      }
    }
    OptimizingGroupCoordinator group = registration.group;
    if (group != null) {
      group.dispatchPriorityChanged(envelope);
    }
  }

  private boolean isOptimizingBlockedForController(
      TableIdentifier identifier, TableControlEnvelope envelope) {
    boolean blocked =
        mailbox.isCurrentWorkerThread()
                || Thread.currentThread().getName().startsWith("ams-mailbox-")
            ? isOptimizingBlockedNonBlocking(identifier, envelope.getTableId())
            : blockers.isBlocked(identifier, BlockableOperation.OPTIMIZE);
    if (blocked) {
      Registration registration = tables.get(envelope.getTableId());
      if (registration != null && registration.envelope == envelope) {
        updateDispatchBlocker(registration, true);
      }
    }
    return blocked;
  }

  private boolean isOptimizingBlockedNonBlocking(TableIdentifier identifier, long tableId) {
    BlockerLookupResult result =
        blockers.lookupNonBlocking(identifier, pools.maintenanceEvalExecutor());
    if (result.isKnownFresh()) {
      blockerRefreshWaiters.remove(tableId);
      return result.isBlockedConservative(BlockableOperation.OPTIMIZE);
    }
    blockerRefreshWaiters.add(tableId);
    if (blockers.hasFreshSnapshot()) {
      BlockerLookupResult rechecked =
          blockers.lookupNonBlocking(identifier, pools.maintenanceEvalExecutor());
      if (rechecked.isKnownFresh()) {
        blockerRefreshWaiters.remove(tableId);
        return rechecked.isBlockedConservative(BlockableOperation.OPTIMIZE);
      }
    }
    if (!result.isRefreshScheduled() || !blockers.isRefreshInFlight()) {
      scheduleBlockerRefreshRetry();
    }
    return result.isBlockedConservative(BlockableOperation.OPTIMIZE);
  }

  private void onBlockerRefreshCompleted() {
    if (closed) {
      blockerRefreshWaiters.clear();
      return;
    }
    if (blockers.hasFreshSnapshot()) {
      wakeBlockerRefreshWaiters();
    } else if (!blockers.isRefreshInFlight() && !blockerRefreshWaiters.isEmpty()) {
      scheduleBlockerRefreshRetry();
    }
  }

  private void scheduleBlockerRefreshRetry() {
    synchronized (blockerRetryTimer) {
      if (!closed && !blockerRetryScheduled) {
        blockerRetryTimer.schedule(this::checkBlockers, TimeUnit.MILLISECONDS.toNanos(50));
        blockerRetryScheduled = true;
      }
    }
  }

  private void checkBlockers() {
    boolean retry;
    boolean checkExpiry;
    synchronized (blockerRetryTimer) {
      if (closed) {
        return;
      }
      retry = blockerRetryScheduled;
      blockerRetryScheduled = false;
      long now = System.nanoTime();
      checkExpiry = blockerExpiryDeadline != 0L && now - blockerExpiryDeadline >= 0L;
      if (blockedTables.isEmpty()) {
        blockerExpiryDeadline = 0L;
      } else {
        if (checkExpiry) {
          blockerExpiryDeadline = now + BLOCKER_RECHECK_NANOS;
        }
        blockerRetryTimer.schedule(this::checkBlockers, blockerExpiryDeadline - now);
      }
    }
    if (retry) {
      wakeBlockerRefreshWaiters();
    }
    if (checkExpiry) {
      // Only wake blocked mailboxes. Their non-blocking lookups share one cache refresh.
      for (TableControlEnvelope envelope : blockedTables) {
        if (envelope.isDetached()) {
          blockedTables.remove(envelope);
        } else if (envelope.isDispatchBlocked()) {
          mailbox.wakeUp(envelope, 0L);
        }
      }
    }
  }

  private void wakeBlockerRefreshWaiters() {
    if (closed) {
      blockerRefreshWaiters.clear();
      return;
    }
    Iterator<Long> waiters = blockerRefreshWaiters.iterator();
    while (waiters.hasNext()) {
      Long tableId = waiters.next();
      if (tableId == null) {
        continue;
      }
      waiters.remove();
      Registration registration = tables.get(tableId);
      if (registration != null) {
        mailbox.wakeUp(registration.envelope, 0);
      }
    }
  }

  public synchronized void detach(DefaultTableRuntime runtime) {
    detach(runtime, true, false);
  }

  private void detach(
      DefaultTableRuntime runtime, boolean detachMaintenance, boolean preserveProcessStateReader) {
    long id = runtime.getTableIdentifier().getId();
    Registration registration = tables.get(id);
    if (registration != null
        && registration.runtime == runtime
        && tables.remove(id, registration)) {
      GroupTransition canceled = registration.clearPendingGroupTransition(null);
      transitions.clearPendingIdleOptimizingProjectionClear(id);
      blockerRefreshWaiters.remove(id);
      mailbox.detach(id);
      blockedTables.remove(registration.envelope);
      registration.controller.settleAllEvaluationRequests();
      if (registration.group != null) {
        registration.group.detach(registration.envelope);
      }
      profiles.release(registration.envelope.getConfigProfileId());
      pins.evictCache(id);
      receipts.evictCache(id);
      commits.forget(id);
      lanes.evictCache(id);
      if (detachMaintenance) {
        external.detachTableWithoutCancel(id);
        transitions.forgetAdmittedTable(id);
      }
      closeRetiredGroupIfUnused(registration.group);
      if (canceled != null
          && canceled.kind == GroupTransitionKind.BIND
          && canceled.group != registration.group) {
        closeRetiredGroupIfUnused(canceled.group);
      }
      runtime.publishManagedProcess(null);
      if (detachMaintenance || !preserveProcessStateReader) {
        runtime.bindProcessStateReader(null);
      }
    }
  }

  @Override
  public void close() {
    synchronized (this) {
      admissionStopped = true;
      closed = true;
    }
    blockers.removeRefreshListener(blockerRefreshListener);
    blockerRetryTimer.close();
    blockedTables.clear();
    retirementRetryTimer.close();
    retiredRefreshPending.clear();
    mailbox.close();
    tables.values().forEach(registration -> detach(registration.runtime));
    if (defaultTableService != null) {
      defaultTableService.setDropCancelHook(null);
    }
    blockerRefreshWaiters.clear();
    if (unassignedGroup != null) {
      unassignedGroup.close();
    }
    external.close();
    lifecycleMetrics.close();
    pools.close();
  }

  private enum GroupTransitionKind {
    UNBIND,
    BIND
  }

  private static final class GroupTransition {
    private final GroupTransitionKind kind;
    private final OptimizingGroupCoordinator group;
    private final long version;

    private GroupTransition(
        GroupTransitionKind kind, OptimizingGroupCoordinator group, long version) {
      this.kind = kind;
      this.group = group;
      this.version = version;
    }
  }

  /** Pure-tracking plugin fallback when the format plugin is disabled and external jobs remain. */
  private static final class DisabledFormatTrackingPlugin implements FormatLifecyclePlugin {
    private final Set<TableFormat> formats;
    private final String pluginName;

    private DisabledFormatTrackingPlugin(TableFormat format) {
      this.formats = Collections.singleton(Objects.requireNonNull(format, "format"));
      this.pluginName = "disabled-" + format.name().toLowerCase(Locale.ROOT);
    }

    @Override
    public String name() {
      return pluginName;
    }

    @Override
    public Set<TableFormat> supportedFormats() {
      return formats;
    }

    @Override
    public Set<TableActionClass> supportedActionClasses(TableFormat format) {
      return Collections.emptySet();
    }

    @Override
    public TableActionEvaluation evaluate(ActionEvalContext context) {
      return TableActionEvaluation.notNecessary(context.getObservedVersion());
    }

    @Override
    public TableActionPlan plan(ActionPlanContext context) {
      return TableActionPlan.empty(
          context.getDescriptor(),
          ExecutionMode.EXTERNAL_ASYNC_ENGINE,
          context.getExpectedPinnedVersion(),
          context.getProcessId());
    }

    @Override
    public Optional<TableOptimizingCommitter> createCommitter(ActionCommitContext context) {
      return Optional.empty();
    }

    @Override
    public void open(Map<String, String> properties) {
      throw new UnsupportedOperationException("Disabled plugin must never be opened");
    }

    @Override
    public void close() {}
  }

  private static final class Registration {
    private final DefaultTableRuntime runtime;
    private final TableControlEnvelope envelope;
    private final TableLifecycleController controller;
    private final FormatLifecyclePlugin plugin;
    private final AtomicBoolean reevaluate;
    private final boolean trackingOnly;
    @Nullable private volatile OptimizingGroupCoordinator group;
    @Nullable private OptimizingGroupCoordinator desiredGroup;
    private long desiredGroupVersion;
    @Nullable private volatile GroupTransition pendingTransition;

    private Registration(
        DefaultTableRuntime runtime,
        TableControlEnvelope envelope,
        TableLifecycleController controller,
        FormatLifecyclePlugin plugin,
        AtomicBoolean reevaluate,
        boolean trackingOnly,
        @Nullable OptimizingGroupCoordinator group) {
      this.runtime = runtime;
      this.envelope = envelope;
      this.controller = controller;
      this.plugin = plugin;
      this.reevaluate = reevaluate;
      this.trackingOnly = trackingOnly;
      this.group = group;
      this.desiredGroup = group;
    }

    @Nullable
    private GroupTransition clearPendingGroupTransition(
        @Nullable OptimizingGroupCoordinator nextDesiredGroup) {
      GroupTransition previous = this.pendingTransition;
      this.pendingTransition = null;
      this.desiredGroup = nextDesiredGroup;
      this.desiredGroupVersion++;
      return previous;
    }

    private void scheduleGroupUnbind(OptimizingGroupCoordinator expectedOldGroup) {
      this.desiredGroup = null;
      long version = ++this.desiredGroupVersion;
      this.pendingTransition =
          new GroupTransition(GroupTransitionKind.UNBIND, expectedOldGroup, version);
    }

    private void scheduleGroupBind(OptimizingGroupCoordinator nextGroup) {
      this.desiredGroup = nextGroup;
      long version = ++this.desiredGroupVersion;
      this.pendingTransition = new GroupTransition(GroupTransitionKind.BIND, nextGroup, version);
    }
  }

  private List<TableProcessStore> activeProcessStates(long tableId) {
    if (tableId <= 0L) {
      return Collections.emptyList();
    }
    Registration registration = tables.get(tableId);
    if (registration == null) {
      return Collections.emptyList();
    }
    List<TableProcessStore> states = new ArrayList<>();
    Set<Long> seenProcessIds = new HashSet<>();
    if (external != null) {
      for (TableProcessStore store : external.activeProcessStores(tableId)) {
        if (store != null && !isTerminalStore(store) && seenProcessIds.add(store.getProcessId())) {
          states.add(AsyncExternalActionTracker.ReadOnlyProcessStoreSnapshot.copyOf(store));
        }
      }
    }
    if (localMaintenanceExecutor != null) {
      for (TableProcessStore store : localMaintenanceExecutor.activeProcessStores(tableId)) {
        if (store != null && !isTerminalStore(store) && seenProcessIds.add(store.getProcessId())) {
          states.add(AsyncExternalActionTracker.ReadOnlyProcessStoreSnapshot.copyOf(store));
        }
      }
    }
    long activeProcessId = registration.envelope.getActiveProcessId();
    ExecutionMode activeMode = registration.envelope.getActiveExecutionMode();
    ManagedOptimizingProcess managed =
        activeProcessId > 0L && activeMode == ExecutionMode.OPTIMIZER_TASKS
            ? (registration.group != null
                ? registration.group.process(activeProcessId)
                : ready.get(activeProcessId))
            : null;
    ActionDescriptor activeAction = TableTransitions.activeAction(registration.controller);
    OptimizingProcess optimizingProcess = registration.runtime.getOptimizingProcess();
    if (optimizingProcess != null && !optimizingProcess.isClosed()) {
      ProcessStatus status = optimizingProcess.getStatus();
      if (!isTerminalProcessStatus(status)
          && seenProcessIds.add(optimizingProcess.getProcessId())) {
        states.add(
            snapshotFromOptimizingProcess(
                tableId,
                optimizingProcess,
                status != null ? status : ProcessStatus.RUNNING,
                registration.envelope,
                managed != null && managed.getProcessId() == optimizingProcess.getProcessId()
                    ? managed
                    : null,
                activeAction));
      }
    }
    if (managed != null && !managed.isDetached() && seenProcessIds.add(managed.getProcessId())) {
      states.add(snapshotFromManagedProcess(tableId, managed, registration.envelope, activeAction));
    }
    return states.isEmpty() ? Collections.emptyList() : Collections.unmodifiableList(states);
  }

  private static boolean isTerminalStore(@Nullable TableProcessStore store) {
    if (store == null) {
      return true;
    }
    ProcessStatus status = store.getStatus();
    if (status == ProcessStatus.FAILED) {
      return TableProcessMeta.FAILED_TERMINAL_STAGE.equals(store.getProcessStage());
    }
    return isTerminalProcessStatus(status);
  }

  private static boolean isTerminalProcessStatus(@Nullable ProcessStatus status) {
    return status == ProcessStatus.SUCCESS
        || status == ProcessStatus.FAILED
        || status == ProcessStatus.CANCELED
        || status == ProcessStatus.KILLED
        || status == ProcessStatus.CLOSED;
  }

  private static AsyncExternalActionTracker.ReadOnlyProcessStoreSnapshot
      snapshotFromOptimizingProcess(
          long tableId,
          OptimizingProcess process,
          ProcessStatus status,
          TableControlEnvelope envelope,
          @Nullable ManagedOptimizingProcess managed,
          @Nullable ActionDescriptor activeAction) {
    String actionName = resolveActionName(activeAction, managed);
    String processType =
        process.getOptimizingType() != null ? process.getOptimizingType().name() : actionName;
    String stage =
        envelope.getActiveProcessId() == process.getProcessId()
            ? envelope.getPhase().name().toLowerCase(Locale.ROOT)
            : "executing";
    TaskMetricsSummary metricsSummary = process.getSummary();
    Map<String, String> summary =
        metricsSummary != null ? metricsSummary.summaryAsMap(false) : Collections.emptyMap();
    return new AsyncExternalActionTracker.ReadOnlyProcessStoreSnapshot(
        process.getProcessId(),
        process.getTableId() > 0L ? process.getTableId() : tableId,
        "",
        status,
        processType,
        stage,
        ActionArbiter.OPTIMIZER_ENGINE,
        0,
        process.getPlanTime(),
        0L,
        "",
        Collections.emptyMap(),
        summary,
        Action.register(actionName));
  }

  private static AsyncExternalActionTracker.ReadOnlyProcessStoreSnapshot snapshotFromManagedProcess(
      long tableId,
      ManagedOptimizingProcess managed,
      TableControlEnvelope envelope,
      @Nullable ActionDescriptor activeAction) {
    String actionName = resolveActionName(activeAction, managed);
    String processType =
        managed.getOptimizingType() != null ? managed.getOptimizingType().name() : actionName;
    ProcessStatus status =
        managed.isCancelRequested() ? ProcessStatus.CANCELING : ProcessStatus.RUNNING;
    return new AsyncExternalActionTracker.ReadOnlyProcessStoreSnapshot(
        managed.getProcessId(),
        tableId,
        "",
        status,
        processType,
        managed.getPhase().name().toLowerCase(Locale.ROOT),
        ActionArbiter.OPTIMIZER_ENGINE,
        0,
        envelope.getLastPlanTimeMs(),
        0L,
        "",
        Collections.emptyMap(),
        summarizeManagedTasks(managed),
        Action.register(actionName));
  }

  private static String resolveActionName(
      @Nullable ActionDescriptor activeAction, @Nullable ManagedOptimizingProcess managed) {
    if (activeAction != null) {
      return activeAction.getActionName();
    }
    if (managed != null && managed.getActionClass() != null) {
      return managed.getActionClass().defaultActionName();
    }
    return TableActionClass.REWRITE_DATA.defaultActionName();
  }

  private static Map<String, String> summarizeManagedTasks(ManagedOptimizingProcess managed) {
    List<TaskRuntime<?>> runtimes = managed.taskRuntimes();
    if (runtimes == null || runtimes.isEmpty()) {
      return Collections.emptyMap();
    }
    List<TaskMetricsSummary> summaries = new ArrayList<>(runtimes.size());
    for (TaskRuntime<?> task : runtimes) {
      if (task != null && task.getTaskDescriptor() != null) {
        TaskMetricsSummary taskSummary = task.getTaskDescriptor().toMetricsSummary();
        if (taskSummary != null) {
          summaries.add(taskSummary);
        }
      }
    }
    return summaries.isEmpty()
        ? Collections.emptyMap()
        : TaskMetricsSummary.aggregate(summaries).summaryAsMap(false);
  }
}
