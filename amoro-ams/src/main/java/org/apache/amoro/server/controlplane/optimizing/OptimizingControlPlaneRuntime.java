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

import org.apache.amoro.ServerTableIdentifier;
import org.apache.amoro.TableFormat;
import org.apache.amoro.api.BlockableOperation;
import org.apache.amoro.config.Configurations;
import org.apache.amoro.controlplane.ControlFailure;
import org.apache.amoro.controlplane.Either;
import org.apache.amoro.controlplane.TerminalState;
import org.apache.amoro.controlplane.spi.CapabilityTag;
import org.apache.amoro.controlplane.spi.ExecutionMode;
import org.apache.amoro.controlplane.spi.FormatLifecyclePlugin;
import org.apache.amoro.controlplane.spi.LegacyProcessFactoryBridge;
import org.apache.amoro.process.ExecuteEngine;
import org.apache.amoro.process.ProcessFactory;
import org.apache.amoro.server.AmoroManagementConf;
import org.apache.amoro.server.controlplane.commit.FencedCommitCoordinator;
import org.apache.amoro.server.controlplane.dispatch.TaskTimeoutReaper;
import org.apache.amoro.server.controlplane.envelope.ConfigProfilePool;
import org.apache.amoro.server.controlplane.envelope.ControlPhase;
import org.apache.amoro.server.controlplane.envelope.FormatCodeRegistry;
import org.apache.amoro.server.controlplane.envelope.TableControlEnvelope;
import org.apache.amoro.server.controlplane.persistence.ActionLaneStore;
import org.apache.amoro.server.controlplane.persistence.CommitReceiptStore;
import org.apache.amoro.server.controlplane.persistence.VersionPinStore;
import org.apache.amoro.server.controlplane.reconcile.LifecycleMetrics;
import org.apache.amoro.server.controlplane.reconcile.TableLifecycleController;
import org.apache.amoro.server.controlplane.reconcile.TableTransitions;
import org.apache.amoro.server.controlplane.scheduler.AsyncExternalActionTracker;
import org.apache.amoro.server.controlplane.scheduler.BoundedAsyncStagePools;
import org.apache.amoro.server.controlplane.scheduler.SingleFlightMailBoxScheduler;
import org.apache.amoro.server.controlplane.scheduler.SingleFlightMailBoxScheduler.ReconcileResult;
import org.apache.amoro.server.manager.MetricManager;
import org.apache.amoro.server.optimizing.OptimizingOwnership;
import org.apache.amoro.server.optimizing.OptimizingStatus;
import org.apache.amoro.server.persistence.OptimizingPayloadCodec;
import org.apache.amoro.server.persistence.PersistentBase;
import org.apache.amoro.server.process.ProcessFactoryRouter;
import org.apache.amoro.server.table.DefaultTableRuntime;
import org.apache.amoro.server.table.DefaultTableRuntimeStore;
import org.apache.amoro.server.table.blocker.ActiveBlockerCache;
import org.apache.amoro.server.table.blocker.ActiveBlockerCache.BlockerLookupResult;
import org.apache.amoro.table.TableIdentifier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.ServiceLoader;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Function;
import java.util.function.Predicate;

/** Shared optimizing services and the mailbox registrations for locally owned tables. */
public final class OptimizingControlPlaneRuntime extends PersistentBase implements AutoCloseable {
  private static final Logger LOG = LoggerFactory.getLogger(OptimizingControlPlaneRuntime.class);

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
  private final TableTransitions transitions;
  private final SingleFlightMailBoxScheduler mailbox;
  private final Function<DefaultTableRuntime, OptimizingOwnership> ownership;
  private final Predicate<DefaultTableRuntime> localOwnership;
  private final Set<Long> blockerRefreshWaiters = ConcurrentHashMap.newKeySet();
  private final AtomicBoolean blockerRetryScheduled = new AtomicBoolean();
  private final Set<DefaultTableRuntime> retiredRefreshPending = ConcurrentHashMap.newKeySet();
  private final AtomicBoolean retirementRetryScheduled = new AtomicBoolean();
  private final Runnable blockerRefreshListener = this::onBlockerRefreshCompleted;
  private volatile Function<String, ExecuteEngine> engines = name -> null;
  private volatile boolean closed;
  private OptimizingGroupCoordinator unassignedGroup;
  private final Set<OptimizingGroupCoordinator> retiringGroups = ConcurrentHashMap.newKeySet();

  /** For standalone coordinators with an in-memory ownership predicate that performs no I/O. */
  public OptimizingControlPlaneRuntime(
      Configurations config,
      ProcessFactoryRouter router,
      Predicate<DefaultTableRuntime> localOwnership,
      TaskTimeoutReaper timeouts) {
    this(
        config,
        router,
        timeouts,
        runtime ->
            localOwnership.test(runtime)
                ? OptimizingOwnership.OWNED
                : OptimizingOwnership.NOT_OWNED,
        localOwnership);
  }

  public OptimizingControlPlaneRuntime(
      Configurations config,
      ProcessFactoryRouter router,
      TaskTimeoutReaper timeouts,
      Function<DefaultTableRuntime, OptimizingOwnership> ownership) {
    this(config, router, timeouts, ownership, runtime -> true);
  }

  /** The local predicate runs under the runtime row lock and must perform no I/O. */
  public OptimizingControlPlaneRuntime(
      Configurations config,
      ProcessFactoryRouter router,
      TaskTimeoutReaper timeouts,
      Function<DefaultTableRuntime, OptimizingOwnership> ownership,
      Predicate<DefaultTableRuntime> localOwnership) {
    this.ownership = ownership;
    this.localOwnership = localOwnership;
    this.timeouts = timeouts;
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
    Set<String> factoryProviders = new HashSet<>();
    ServiceLoader.load(ProcessFactory.class)
        .forEach(factory -> factoryProviders.add(factory.name()));
    Map<String, FormatLifecyclePlugin> providers = new HashMap<>();
    for (FormatLifecyclePlugin provider : ServiceLoader.load(FormatLifecyclePlugin.class)) {
      providers.put(provider.name(), provider);
      for (TableFormat format : provider.supportedFormats()) {
        if (!factoryProviders.contains(provider.name())
            && !router.supportedFormats().contains(format)) {
          plugins.put(format, provider);
        }
      }
    }
    for (TableFormat format : router.supportedFormats()) {
      ProcessFactory factory = router.forFormat(format);
      FormatLifecyclePlugin provider = providers.get(factory.name());
      plugins.put(
          format,
          provider == null
              ? new LegacyProcessFactoryBridge(factory)
              : provider.bindProcessFactory(factory));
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
      allocatedExternal = new AsyncExternalActionTracker(pools);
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
      allocatedMailbox =
          new SingleFlightMailBoxScheduler(
              Math.max(4, Math.min(16, Runtime.getRuntime().availableProcessors())),
              envelope -> {
                Registration registration = tables.get(envelope.getTableId());
                if (registration == null || registration.envelope != envelope) {
                  throw TerminalState.INSTANCE;
                }
                if (registration.envelope.getActiveProcessId() > 0
                    || registration.envelope.isDispatchBlocked()) {
                  try {
                    refreshDispatchBlockerNonBlocking(registration);
                  } catch (RuntimeException failure) {
                    if (registration.group != null) {
                      registration.group.withdrawPending(envelope);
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
    return group;
  }

  public boolean supports(TableFormat format) {
    return plugins.containsKey(format);
  }

  public synchronized void attach(
      DefaultTableRuntime runtime, @Nullable OptimizingGroupCoordinator group) {
    attachInternal(runtime, group, false);
  }

  public synchronized void attachAndRecover(
      DefaultTableRuntime runtime, @Nullable OptimizingGroupCoordinator group) {
    attachInternal(runtime, group, true);
  }

  private void attachInternal(
      DefaultTableRuntime runtime,
      @Nullable OptimizingGroupCoordinator group,
      boolean recoverSynchronously) {
    OptimizingOwnership initialOwnership = ownership.apply(runtime);
    if (closed
        || !(runtime.store() instanceof DefaultTableRuntimeStore)
        || initialOwnership == OptimizingOwnership.NOT_OWNED) {
      return;
    }
    FormatLifecyclePlugin plugin = plugins.get(runtime.getFormat());
    if (plugin == null) {
      return;
    }
    ServerTableIdentifier identifier = runtime.getTableIdentifier();
    Registration previous = tables.get(identifier.getId());
    if (previous != null
        && previous.runtime == runtime
        && previous.group == group
        && !previous.envelope.isDetached()
        && previous.envelope.getShardEpoch() == runtime.shardEpoch()) {
      if (!recoverSynchronously) {
        refresh(runtime);
        return;
      }
      if (isActivelyManaged(previous)) {
        settlePreviousConfiguration(runtime, group);
        refresh(runtime);
        return;
      }
    }
    TableControlEnvelope envelope =
        new TableControlEnvelope(identifier.getId(), formats.register(runtime.getFormat().name()));
    envelope.setShardEpoch(runtime.shardEpoch());
    envelope.setGroupName(group != null ? group.groupName() : null);
    envelope.setConfigProfileId(profiles.intern(runtime.getTableConfig()));
    envelope.observeVersions(runtime.getCurrentSnapshotId(), runtime.getCurrentChangeSnapshotId());
    syncDispatchPriority(runtime, envelope, group);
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
        () -> isOptimizingBlockedForController(identifier.getIdentifier(), identifier.getId()));
    if (group != null) {
      controller.bindOptimizingGroup(
          group,
          () -> recover(runtime, envelope, group, plugin),
          () ->
              runtime.getOptimizingConfig().isEnabled()
                  && Objects.equals(group.groupName(), runtime.getGroupName())
                  && optimizingEligibility(plugin, runtime) == Eligibility.ELIGIBLE,
          () -> commitReadiness(runtime, group, plugin));
    }
    if (previous != null) {
      detach(previous.runtime, false);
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
    Registration registration = new Registration(runtime, envelope, controller, group);
    tables.put(identifier.getId(), registration);
    try {
      refreshDispatchBlocker(registration);
      if (group != null) {
        group.onTableChanged(envelope);
        if (group == unassignedGroup || retiringGroups.contains(group)) {
          controller.retire();
        }
      }
      long retryDelayNanos = recoverSynchronously ? controller.recoverAtStartup() : 0L;
      boolean registered =
          retryDelayNanos > 0L
              ? mailbox.register(envelope) && mailbox.wakeUp(envelope, retryDelayNanos)
              : mailbox.registerAndWake(envelope);
      if (registered) {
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
    FormatLifecyclePlugin plugin = plugins.get(runtime.getFormat());
    Eligibility eligibility =
        plugin == null ? Eligibility.ELIGIBLE : optimizingEligibility(plugin, runtime);
    if (registration.controller.isRetiring()) {
      return true;
    }
    if (registration.group == null && nextGroup == null) {
      return false;
    }
    if (registration.group == nextGroup && eligibility != Eligibility.INELIGIBLE) {
      return false;
    }
    long activeId = registration.envelope.getActiveProcessId();
    if (activeId == 0) {
      if (nextGroup == null) {
        if (registration.controller.isIdleAndSettled()) {
          detach(runtime, false);
          if (runtime.getOptimizingStatus() != OptimizingStatus.IDLE
              || runtime.getProcessId() != 0) {
            runtime.completeEmptyProcess();
          }
          return false;
        }
        mailbox.wakeUp(registration.envelope, 0);
        return true;
      }
      return false;
    }
    ManagedOptimizingProcess process =
        registration.group == null ? null : registration.group.process(activeId);
    if (registration.group == nextGroup) {
      ControlPhase phase = registration.envelope.getPhase();
      if (phase == ControlPhase.COMMITTING || phase == ControlPhase.RECONCILING_COMMIT) {
        return false;
      }
      return process != null
          ? process.cancelBeforeCommit()
          : registration.controller.requestCancel(tableId, activeId);
    }
    if (process != null) {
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
      runtime.requestManagedEvaluation();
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
    tables.values().stream()
        .filter(registration -> registration.group == group)
        .forEach(registration -> registration.controller.retire());
    closeRetiredGroupIfUnused(group);
  }

  private void finishRetirement(Registration registration) {
    synchronized (this) {
      if (tables.get(registration.envelope.getTableId()) != registration) {
        return;
      }
      detach(registration.runtime, false);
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
    if (group != null
        && retiringGroups.contains(group)
        && tables.values().stream().noneMatch(registration -> registration.group == group)) {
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
                registration.envelope.setDispatchBlocked(true);
                if (registration.group != null) {
                  registration.group.dispatchPriorityChanged(registration.envelope);
                }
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
    if (registration.envelope.setDispatchBlocked(blocked) && registration.group != null) {
      registration.group.dispatchPriorityChanged(registration.envelope);
    }
  }

  private void refreshDispatchBlockerNonBlocking(Registration registration) {
    boolean blocked =
        isOptimizingBlockedNonBlocking(
            registration.runtime.getTableIdentifier().getIdentifier(),
            registration.envelope.getTableId());
    if (registration.envelope.setDispatchBlocked(blocked) && registration.group != null) {
      registration.group.dispatchPriorityChanged(registration.envelope);
    }
  }

  private boolean isOptimizingBlockedForController(TableIdentifier identifier, long tableId) {
    if (mailbox.isCurrentWorkerThread()
        || Thread.currentThread().getName().startsWith("ams-mailbox-")) {
      return isOptimizingBlockedNonBlocking(identifier, tableId);
    }
    return blockers.isBlocked(identifier, BlockableOperation.OPTIMIZE);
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
    if (!closed && blockerRetryScheduled.compareAndSet(false, true)) {
      try {
        blockerRetryTimer.schedule(
            () -> {
              blockerRetryScheduled.set(false);
              wakeBlockerRefreshWaiters();
            },
            TimeUnit.MILLISECONDS.toNanos(50));
      } catch (RuntimeException | Error failure) {
        blockerRetryScheduled.set(false);
        if (!closed) {
          throw failure;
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
    detach(runtime, true);
  }

  private void detach(DefaultTableRuntime runtime, boolean detachMaintenance) {
    long id = runtime.getTableIdentifier().getId();
    Registration registration = tables.get(id);
    if (registration != null
        && registration.runtime == runtime
        && tables.remove(id, registration)) {
      blockerRefreshWaiters.remove(id);
      mailbox.detach(id);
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
      }
      closeRetiredGroupIfUnused(registration.group);
      runtime.publishManagedProcess(null);
    }
  }

  @Override
  public void close() {
    synchronized (this) {
      closed = true;
    }
    blockers.removeRefreshListener(blockerRefreshListener);
    blockerRetryTimer.close();
    retirementRetryTimer.close();
    retiredRefreshPending.clear();
    mailbox.close();
    tables.values().forEach(registration -> detach(registration.runtime));
    blockerRefreshWaiters.clear();
    if (unassignedGroup != null) {
      unassignedGroup.close();
    }
    external.close();
    lifecycleMetrics.close();
    pools.close();
  }

  private static final class Registration {
    private final DefaultTableRuntime runtime;
    private final TableControlEnvelope envelope;
    private final TableLifecycleController controller;
    @Nullable private final OptimizingGroupCoordinator group;

    private Registration(
        DefaultTableRuntime runtime,
        TableControlEnvelope envelope,
        TableLifecycleController controller,
        @Nullable OptimizingGroupCoordinator group) {
      this.runtime = runtime;
      this.envelope = envelope;
      this.controller = controller;
      this.group = group;
    }
  }
}
