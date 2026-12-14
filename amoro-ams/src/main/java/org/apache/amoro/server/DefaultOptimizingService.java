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

package org.apache.amoro.server;

import org.apache.amoro.AmoroTable;
import org.apache.amoro.OptimizerProperties;
import org.apache.amoro.TableRuntime;
import org.apache.amoro.api.OptimizerRegisterInfo;
import org.apache.amoro.api.OptimizingService;
import org.apache.amoro.api.OptimizingTask;
import org.apache.amoro.api.OptimizingTaskId;
import org.apache.amoro.api.OptimizingTaskResult;
import org.apache.amoro.client.AmsServerInfo;
import org.apache.amoro.config.Configurations;
import org.apache.amoro.config.TableConfiguration;
import org.apache.amoro.controlplane.spi.CapabilityTag;
import org.apache.amoro.exception.ForbiddenException;
import org.apache.amoro.exception.ObjectNotExistsException;
import org.apache.amoro.exception.OptimizingClosedException;
import org.apache.amoro.exception.PluginRetryAuthException;
import org.apache.amoro.exception.TaskNotFoundException;
import org.apache.amoro.exception.TaskRuntimeException;
import org.apache.amoro.process.ProcessFactory;
import org.apache.amoro.resource.Resource;
import org.apache.amoro.resource.ResourceGroup;
import org.apache.amoro.resource.ResourceType;
import org.apache.amoro.server.catalog.CatalogManager;
import org.apache.amoro.server.controlplane.dispatch.TaskTimeoutReaper;
import org.apache.amoro.server.controlplane.optimizing.ManagedOptimizingProcess;
import org.apache.amoro.server.controlplane.optimizing.OptimizingControlPlaneRuntime;
import org.apache.amoro.server.controlplane.optimizing.OptimizingGroupCoordinator;
import org.apache.amoro.server.controlplane.reconcile.UnifiedProcessCancelService;
import org.apache.amoro.server.controlplane.sharding.TableRemovalCause;
import org.apache.amoro.server.ha.HighAvailabilityContainer;
import org.apache.amoro.server.manager.FormatLifecyclePluginManager;
import org.apache.amoro.server.manager.MetricManager;
import org.apache.amoro.server.optimizing.OptimizerGroupMetrics;
import org.apache.amoro.server.optimizing.OptimizingOwnership;
import org.apache.amoro.server.optimizing.OptimizingStatus;
import org.apache.amoro.server.optimizing.TaskRuntime;
import org.apache.amoro.server.optimizing.dra.DynamicAllocationConfig;
import org.apache.amoro.server.persistence.PersistenceFailureReporter;
import org.apache.amoro.server.persistence.StatedPersistentBase;
import org.apache.amoro.server.persistence.mapper.OptimizerMapper;
import org.apache.amoro.server.persistence.mapper.ResourceMapper;
import org.apache.amoro.server.process.ExecuteEngineManager;
import org.apache.amoro.server.process.ProcessFactoryRouter;
import org.apache.amoro.server.resource.OptimizerInstance;
import org.apache.amoro.server.resource.OptimizerManager;
import org.apache.amoro.server.resource.QuotaProvider;
import org.apache.amoro.server.resource.TwoPhaseResourceManager;
import org.apache.amoro.server.table.DefaultTableRuntime;
import org.apache.amoro.server.table.DefaultTableService;
import org.apache.amoro.server.table.RuntimeHandlerChain;
import org.apache.amoro.server.table.TableService;
import org.apache.amoro.shade.guava32.com.google.common.base.Preconditions;
import org.apache.amoro.shade.guava32.com.google.common.collect.Sets;
import org.apache.amoro.shade.guava32.com.google.common.util.concurrent.ThreadFactoryBuilder;
import org.apache.amoro.utils.CompatiblePropertyUtil;
import org.jetbrains.annotations.NotNull;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.sql.Timestamp;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.DelayQueue;
import java.util.concurrent.Delayed;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.Predicate;
import java.util.stream.Collectors;

/**
 * DefaultOptimizingService is implementing the OptimizerManager Thrift service, which manages the
 * optimizing tasks for tables. It includes methods for authenticating optimizers, polling tasks
 * from the optimizing queue, acknowledging tasks,and completing tasks. The code uses several data
 * structures, including maps for optimizing queues ,task runtimes, and authenticated optimizers.
 *
 * <p>The code also includes a TimerTask for detecting and removing expired optimizers and
 * suspending tasks.
 */
public class DefaultOptimizingService extends StatedPersistentBase
    implements OptimizingService.Iface, QuotaProvider {

  private static final Logger LOG = LoggerFactory.getLogger(DefaultOptimizingService.class);

  private final long groupMinParallelismCheckInterval;
  private final int groupMaxKeepingAttempts;
  private final long optimizerTouchTimeout;
  private static final int TOUCH_BATCH_SIZE = 256;
  private static final long DEFAULT_TOUCH_FLUSH_INTERVAL_MS = 2000;
  private final long touchFlushIntervalMs;
  private final TaskTimeoutReaper taskTimeoutReaper;
  private final TwoPhaseResourceManager resourceLifecycle = new TwoPhaseResourceManager();
  private final Map<String, Long> dirtyTouchTimes = new ConcurrentHashMap<>();
  private final Object optimizerRegistryLock = new Object();
  private final ScheduledExecutorService maintenance =
      Executors.newScheduledThreadPool(
          3,
          new ThreadFactoryBuilder()
              .setNameFormat("optimizer-maintenance-%d")
              .setDaemon(true)
              .build());
  private final int maxPlanningParallelism;
  private final int maxTimeoutRetries;
  private final long pollingTimeout;
  private final boolean breakQuotaLimit;
  private final long refreshGroupInterval;
  private final Map<String, GroupRegistration> groups = new ConcurrentHashMap<>();
  private final OptimizingControlPlaneRuntime controlPlane;
  private final Map<String, OptimizerInstance> authOptimizers = new ConcurrentHashMap<>();
  private final OptimizerKeeper optimizerKeeper = new OptimizerKeeper("optimizer-keeper-thread");
  private final OptimizerGroupKeeper optimizerGroupKeeper =
      new OptimizerGroupKeeper("optimizer-group-keeper-thread");
  private final OptimizingConfigWatcher optimizingConfigWatcher = new OptimizingConfigWatcher();
  private final CatalogManager catalogManager;
  private final OptimizerManager optimizerManager;
  private final TableService tableService;
  private final RuntimeHandlerChain tableHandlerChain;
  private final BucketAssignStore bucketAssignStore;
  private final HighAvailabilityContainer haContainer;
  private final boolean isMasterSlaveMode;
  @Nullable private final ProcessFactoryRouter router;

  /**
   * Production constructor wired from {@link FormatLifecyclePluginManager} and shared cancel
   * service.
   */
  public DefaultOptimizingService(
      Configurations serviceConfig,
      CatalogManager catalogManager,
      OptimizerManager optimizerManager,
      TableService tableService,
      BucketAssignStore bucketAssignStore,
      HighAvailabilityContainer haContainer,
      @Nullable FormatLifecyclePluginManager pluginManager,
      @Nullable ExecuteEngineManager engineManager,
      @Nullable UnifiedProcessCancelService cancelService) {
    this(
        serviceConfig,
        catalogManager,
        optimizerManager,
        tableService,
        bucketAssignStore,
        haContainer,
        pluginManager,
        engineManager,
        cancelService,
        null);
  }

  public DefaultOptimizingService(
      Configurations serviceConfig,
      CatalogManager catalogManager,
      OptimizerManager optimizerManager,
      TableService tableService,
      BucketAssignStore bucketAssignStore,
      HighAvailabilityContainer haContainer,
      List<ProcessFactory> processFactories) {
    this(
        serviceConfig,
        catalogManager,
        optimizerManager,
        tableService,
        bucketAssignStore,
        haContainer,
        null,
        null,
        null,
        new ProcessFactoryRouter(
            Optional.ofNullable(processFactories).orElseGet(Collections::emptyList)));
  }

  private DefaultOptimizingService(
      Configurations serviceConfig,
      CatalogManager catalogManager,
      OptimizerManager optimizerManager,
      TableService tableService,
      BucketAssignStore bucketAssignStore,
      HighAvailabilityContainer haContainer,
      @Nullable FormatLifecyclePluginManager pluginManager,
      @Nullable ExecuteEngineManager engineManager,
      @Nullable UnifiedProcessCancelService cancelService,
      @Nullable ProcessFactoryRouter legacyRouter) {
    this.optimizerTouchTimeout =
        serviceConfig.getDurationInMillis(AmoroManagementConf.OPTIMIZER_HB_TIMEOUT);
    this.touchFlushIntervalMs =
        Math.max(1, Math.min(DEFAULT_TOUCH_FLUSH_INTERVAL_MS, optimizerTouchTimeout / 4));
    long taskAckTimeout =
        serviceConfig.getDurationInMillis(AmoroManagementConf.OPTIMIZER_TASK_ACK_TIMEOUT);
    long taskExecuteTimeout =
        serviceConfig.getDurationInMillis(AmoroManagementConf.OPTIMIZER_TASK_EXECUTE_TIMEOUT);
    this.taskTimeoutReaper = new TaskTimeoutReaper(taskAckTimeout, taskExecuteTimeout);
    this.maxTimeoutRetries =
        serviceConfig.getInteger(AmoroManagementConf.SELF_OPTIMIZING_MAX_TIMEOUT_RETRY_COUNT);
    this.refreshGroupInterval =
        serviceConfig.getDurationInMillis(AmoroManagementConf.OPTIMIZING_REFRESH_GROUP_INTERVAL);
    this.maxPlanningParallelism =
        serviceConfig.getInteger(AmoroManagementConf.OPTIMIZER_MAX_PLANNING_PARALLELISM);
    this.pollingTimeout =
        serviceConfig.getDurationInMillis(AmoroManagementConf.OPTIMIZER_POLLING_TIMEOUT);
    this.breakQuotaLimit =
        serviceConfig.getBoolean(AmoroManagementConf.OPTIMIZING_BREAK_QUOTA_LIMIT_ENABLED);
    this.groupMinParallelismCheckInterval =
        serviceConfig.getDurationInMillis(
            AmoroManagementConf.OPTIMIZER_GROUP_MIN_PARALLELISM_CHECK_INTERVAL);
    this.groupMaxKeepingAttempts =
        serviceConfig.getInteger(AmoroManagementConf.OPTIMIZER_GROUP_MAX_KEEPING_ATTEMPTS);
    this.tableService = tableService;
    this.catalogManager = catalogManager;
    this.optimizerManager = optimizerManager;
    optimizerManager.bindOptimizerRuntime(
        this::evictOptimizerNow,
        token -> {
          OptimizerInstance local = authOptimizers.get(token);
          return local == null ? 0L : local.getTouchTime();
        });
    this.bucketAssignStore = bucketAssignStore;
    this.haContainer = haContainer;
    this.isMasterSlaveMode =
        haContainer != null
            && serviceConfig.getBoolean(AmoroManagementConf.HA_USE_MASTER_SLAVE_MODE);
    this.router = legacyRouter;
    this.tableHandlerChain = new TableRuntimeHandlerImpl();
    if (legacyRouter != null) {
      this.controlPlane =
          new OptimizingControlPlaneRuntime(
              serviceConfig, legacyRouter, taskTimeoutReaper, this::currentOwnership);
      LOG.info(
          "Optimizing router initialised: delegates={} formats={}",
          legacyRouter.delegates().stream().map(ProcessFactory::name).collect(Collectors.toList()),
          legacyRouter.supportedFormats());
    } else {
      DefaultTableService defaultTableService =
          tableService instanceof DefaultTableService ? (DefaultTableService) tableService : null;
      this.controlPlane =
          new OptimizingControlPlaneRuntime(
              serviceConfig,
              pluginManager,
              engineManager,
              defaultTableService,
              cancelService,
              taskTimeoutReaper,
              this::currentOwnership,
              runtime -> true);
      LOG.info(
          "Unified lifecycle control plane initialised: plugins={} formats={}",
          pluginManager == null ? Collections.emptyList() : pluginManager.pluginsByName().keySet(),
          pluginManager == null
              ? Collections.emptySet()
              : pluginManager.pluginsByFormat().keySet());
    }
  }

  public RuntimeHandlerChain getTableRuntimeHandler() {
    return tableHandlerChain;
  }

  public OptimizingControlPlaneRuntime controlPlane() {
    return controlPlane;
  }

  public void stopAdmission() {
    controlPlane.stopAdmission();
  }

  private void loadGroups(List<DefaultTableRuntime> tableRuntimeList) {
    PersistenceFailureReporter.throwIfStartupFailed();
    getAs(ResourceMapper.class, ResourceMapper::selectResourceGroups)
        .forEach(this::createResourceGroup);
    synchronized (optimizerRegistryLock) {
      getAs(OptimizerMapper.class, OptimizerMapper::selectAll).forEach(this::registerOptimizer);
    }
    PersistenceFailureReporter.throwIfStartupFailed();
    for (DefaultTableRuntime runtime : tableRuntimeList) {
      PersistenceFailureReporter.throwIfStartupFailed();
      attachTableStartup(runtime);
      PersistenceFailureReporter.throwIfStartupFailed();
    }
  }

  private void registerOptimizer(OptimizerInstance optimizer) {
    GroupRegistration group = lookupGroup(optimizer.getGroupName());
    if (group != null) {
      group.metrics.addOptimizer(optimizer);
      authOptimizers.put(optimizer.getToken(), optimizer);
      group.coordinator.coresChanged();
      optimizerKeeper.keepInTouch(optimizer);
    }
  }

  private void unregisterOptimizer(String token) {
    doAs(OptimizerMapper.class, mapper -> mapper.deleteOptimizer(token));
    evictOptimizerNow(token);
  }

  public void evictOptimizerNow(String token) {
    GroupRegistration group = null;
    synchronized (optimizerRegistryLock) {
      OptimizerInstance optimizer = authOptimizers.remove(token);
      dirtyTouchTimes.remove(token);
      if (optimizer != null) {
        group = lookupGroup(optimizer.getGroupName());
        if (group != null) {
          group.metrics.removeOptimizer(optimizer);
          group.coordinator.coresChanged();
        }
      }
    }
    if (group != null) {
      group.coordinator.evict(System.currentTimeMillis(), token);
    }
  }

  @Override
  public void ping() {}

  public List<TaskRuntime<?>> listTasks(String optimizerGroup) {
    return getGroup(optimizerGroup).coordinator.tasks();
  }

  @Override
  public void touch(String authToken) {
    Preconditions.checkArgument(authToken != null, "authToken can not be null");
    if (authOptimizers.computeIfPresent(
            authToken,
            (token, optimizer) -> {
              dirtyTouchTimes.merge(token, optimizer.touch().getTouchTime(), Math::max);
              return optimizer;
            })
        == null) {
      throw new PluginRetryAuthException("Optimizer has not been authenticated");
    }
  }

  public synchronized void flushPendingTouchesNow() {
    Map<String, Long> pending = new HashMap<>();
    dirtyTouchTimes.forEach(
        (token, time) -> {
          if (dirtyTouchTimes.remove(token, time)) {
            pending.put(token, time);
          }
        });
    if (pending.isEmpty()) {
      return;
    }
    try {
      doAs(
          OptimizerMapper.class,
          mapper -> {
            Map<String, Long> batch = new HashMap<>();
            for (Map.Entry<String, Long> touch : pending.entrySet()) {
              batch.put(touch.getKey(), touch.getValue());
              if (batch.size() == TOUCH_BATCH_SIZE) {
                mapper.updateTouchTimes(batch);
                batch.clear();
              }
            }
            if (!batch.isEmpty()) {
              mapper.updateTouchTimes(batch);
            }
          });
    } catch (RuntimeException e) {
      pending.forEach(
          (token, time) ->
              authOptimizers.computeIfPresent(
                  token,
                  (key, optimizer) -> {
                    dirtyTouchTimes.merge(key, time, Math::max);
                    return optimizer;
                  }));
      throw e;
    }
  }

  private OptimizerInstance getAuthenticatedOptimizer(String authToken) {
    Preconditions.checkArgument(authToken != null, "authToken can not be null");
    return Optional.ofNullable(authOptimizers.get(authToken))
        .orElseThrow(() -> new PluginRetryAuthException("Optimizer has not been authenticated"));
  }

  @Override
  public OptimizingTask pollTask(String authToken, int threadId) {
    OptimizerInstance optimizer = getAuthenticatedOptimizer(authToken);
    optimizer.getThread(threadId);
    OptimizingGroupCoordinator group = getGroup(optimizer.getGroupName()).coordinator;
    Set<CapabilityTag> capabilities =
        OptimizerProperties.parseCapabilities(optimizer.getProperties());
    try {
      OptimizingTask task =
          group.pollTask(
              capabilities, authToken, threadId, TimeUnit.MILLISECONDS.toNanos(pollingTimeout));
      if (task != null && !authOptimizers.containsKey(authToken)) {
        group.evict(System.currentTimeMillis(), authToken);
        throw new PluginRetryAuthException("Optimizer has not been authenticated");
      }
      return task;
    } catch (InterruptedException interrupted) {
      Thread.currentThread().interrupt();
      return null;
    }
  }

  @Override
  public void ackTask(String authToken, int threadId, OptimizingTaskId taskId) {
    OptimizerInstance optimizer = getAuthenticatedOptimizer(authToken);
    optimizer.getThread(threadId);
    OptimizingGroupCoordinator group = getGroup(optimizer.getGroupName()).coordinator;
    if (!group.ackTask(authToken, threadId, taskId)) {
      checkTaskState(group, taskId);
      throw new TaskRuntimeException("Task has been reset or not yet scheduled, taskId:%s", taskId);
    }
  }

  @Override
  public void completeTask(String authToken, OptimizingTaskResult result) {
    OptimizerInstance optimizer = getAuthenticatedOptimizer(authToken);
    optimizer.getThread(result.getThreadId());
    OptimizingGroupCoordinator group = getGroup(optimizer.getGroupName()).coordinator;
    if (!group.completeTask(authToken, result)) {
      checkTaskState(group, result.getTaskId());
    }
  }

  private void checkTaskState(OptimizingGroupCoordinator group, OptimizingTaskId id) {
    ManagedOptimizingProcess process = group.process(id.getProcessId());
    if (process == null || !process.hasTask(id)) {
      throw new TaskNotFoundException(id);
    }
    if (process.isDetached() || process.isCancelRequested()) {
      throw new OptimizingClosedException(id.getProcessId());
    }
  }

  @Override
  public String authenticate(OptimizerRegisterInfo registerInfo) {
    LOG.info("Register optimizer {}.", registerInfo);
    Optional.ofNullable(
            registerInfo.getProperties().get(OptimizerProperties.OPTIMIZER_HEART_BEAT_INTERVAL))
        .ifPresent(
            interval -> {
              if (Long.parseLong(interval) >= optimizerTouchTimeout) {
                throw new ForbiddenException(
                    String.format(
                        "The %s:%s configuration should be less than AMS's %s:%s",
                        OptimizerProperties.OPTIMIZER_HEART_BEAT_INTERVAL,
                        interval,
                        AmoroManagementConf.OPTIMIZER_HB_TIMEOUT.key(),
                        optimizerTouchTimeout));
              }
            });

    synchronized (optimizerRegistryLock) {
      GroupRegistration group = getGroup(registerInfo.getGroupName());
      OptimizerInstance optimizer =
          new OptimizerInstance(registerInfo, group.resource.getContainer());
      resourceLifecycle.authenticate(optimizer);
      registerOptimizer(optimizer);
      return optimizer.getToken();
    }
  }

  @Override
  public boolean cancelProcess(long processId) {
    return controlPlane.cancelProcessViaService(processId);
  }

  @Override
  public List<String> getOptimizingNodeUrls() {
    if (bucketAssignStore == null) {
      return Collections.emptyList();
    }
    try {
      List<AmsServerInfo> nodes = bucketAssignStore.getAliveNodes();
      List<String> urls = new ArrayList<>(nodes.size());
      for (AmsServerInfo node : nodes) {
        if (node.getHost() != null
            && node.getThriftBindPort() != null
            && node.getThriftBindPort() > 0) {
          urls.add(String.format("thrift://%s:%d", node.getHost(), node.getThriftBindPort()));
        }
      }
      return urls;
    } catch (Exception e) {
      LOG.warn("Failed to get optimizing node URLs from bucket assign store", e);
      return Collections.emptyList();
    }
  }

  @Nullable
  private GroupRegistration lookupGroup(@Nullable String name) {
    return name == null ? null : groups.get(name);
  }

  private GroupRegistration getGroup(String name) {
    return Optional.ofNullable(lookupGroup(name))
        .orElseThrow(() -> new ObjectNotExistsException("Optimizer group " + name));
  }

  private void attachTable(DefaultTableRuntime runtime) {
    runtime.setMaxInputSizePerThreadResolver(this::getMaxInputSizePerThread);
    if (controlPlane.shouldManageRuntime(runtime)) {
      runtime.enableManagedLifecycle();
      runtime.bindManagedRefresh(() -> refreshTable(runtime));
    }
    refreshTable(runtime);
  }

  private void attachTableStartup(DefaultTableRuntime runtime) {
    runtime.setMaxInputSizePerThreadResolver(this::getMaxInputSizePerThread);
    if (controlPlane.shouldManageRuntime(runtime)) {
      runtime.enableManagedLifecycle();
      runtime.bindManagedRefresh(() -> refreshTable(runtime));
    }
    if (currentOwnership(runtime) == OptimizingOwnership.NOT_OWNED) {
      PersistenceFailureReporter.throwIfStartupFailed();
      return;
    }
    try {
      GroupRegistration registration = lookupGroup(runtime.getGroupName());
      if (registration != null) {
        controlPlane.attachAndRecover(runtime, registration.coordinator);
      } else if (controlPlane.shouldManageRuntime(runtime)) {
        controlPlane.attachAndRecover(runtime, null);
      } else if (runtime.getOptimizingStatus() != null
          && (runtime.getProcessId() != 0
              || runtime.getOptimizingStatus() != OptimizingStatus.IDLE)) {
        controlPlane.retireUnassigned(runtime);
      }
    } catch (RuntimeException failure) {
      PersistenceFailureReporter.record(PersistenceFailureReporter.Phase.STATEMENT, failure);
      PersistenceFailureReporter.throwIfStartupFailed();
      throw failure;
    }
  }

  private void refreshTable(DefaultTableRuntime runtime) {
    if (currentOwnership(runtime) != OptimizingOwnership.OWNED) {
      return;
    }
    controlPlane.refreshGroupBinding(
        runtime,
        () -> {
          GroupRegistration registration = lookupGroup(runtime.getGroupName());
          return registration == null ? null : registration.coordinator;
        });
  }

  public void deleteOptimizer(String group, String resourceId) {
    List<OptimizerInstance> deleteOptimizers =
        getAs(OptimizerMapper.class, mapper -> mapper.selectByResourceId(resourceId));
    deleteOptimizers.forEach(
        optimizer -> {
          String token = optimizer.getToken();
          unregisterOptimizer(token);
        });
  }

  public synchronized void createResourceGroup(ResourceGroup resource) {
    if (shuttingDown || resource == null || resource.getName() == null) {
      return;
    }
    String name = resource.getName();
    if (controlPlane.isRetiringGroup(name)) {
      return;
    }
    boolean created =
        groups.computeIfAbsent(
                name,
                ignored -> {
                  OptimizingGroupCoordinator coordinator =
                      controlPlane.createGroup(name, groupConfig(resource));
                  OptimizerGroupMetrics metrics =
                      new OptimizerGroupMetrics(
                          name, MetricManager.getInstance().getGlobalRegistry(), coordinator);
                  metrics.register();
                  optimizerGroupKeeper.keepInTouch(name, 1);
                  return new GroupRegistration(resource, coordinator, metrics);
                })
            != null;
    if (created) {
      controlPlane.onResourceGroupCreated(name);
    }
  }

  private OptimizingGroupCoordinator.Config groupConfig(ResourceGroup resource) {
    return new OptimizingGroupCoordinator.Config(
        maxPlanningParallelism,
        1,
        3,
        maxTimeoutRetries,
        breakQuotaLimit,
        org.apache.amoro.server.optimizing.SchedulingPolicy.sorterFor(resource),
        () -> getTotalQuota(resource.getName()));
  }

  public synchronized void deleteResourceGroup(String name) {
    if (shuttingDown || name == null) {
      return;
    }
    GroupRegistration group;
    synchronized (optimizerRegistryLock) {
      group = groups.remove(name);
      if (group == null) {
        return;
      }
      authOptimizers.forEach(
          (token, optimizer) -> {
            if (name.equals(optimizer.getGroupName()) && authOptimizers.remove(token, optimizer)) {
              dirtyTouchTimes.remove(token);
            }
          });
    }
    group.metrics.unregister();
    controlPlane.retireGroup(group.coordinator);
  }

  public synchronized void updateResourceGroup(ResourceGroup resource) {
    if (shuttingDown || resource == null) {
      return;
    }
    GroupRegistration group = lookupGroup(resource.getName());
    if (group != null) {
      group.coordinator.configure(groupConfig(resource));
      group.resource = resource;
    }
  }

  public long getMaxInputSizePerThread(String groupName) {
    GroupRegistration group = lookupGroup(groupName);
    return group == null
        ? OptimizerProperties.MAX_INPUT_FILE_SIZE_PER_THREAD_DEFAULT
        : CompatiblePropertyUtil.propertyAsLong(
            group.resource.getProperties(),
            OptimizerProperties.MAX_INPUT_FILE_SIZE_PER_THREAD,
            OptimizerProperties.MAX_INPUT_FILE_SIZE_PER_THREAD_DEFAULT);
  }

  private static final class GroupRegistration {
    private volatile ResourceGroup resource;
    private final OptimizingGroupCoordinator coordinator;
    private final OptimizerGroupMetrics metrics;

    private GroupRegistration(
        ResourceGroup resource,
        OptimizingGroupCoordinator coordinator,
        OptimizerGroupMetrics metrics) {
      this.resource = resource;
      this.coordinator = coordinator;
      this.metrics = metrics;
    }

    private void close() {
      metrics.unregister();
      coordinator.close();
    }
  }

  OptimizingOwnership currentOwnership(DefaultTableRuntime tableRuntime) {
    try {
      if (!tableService.isCurrentRuntime(tableRuntime)) {
        return OptimizingOwnership.NOT_OWNED;
      }
      if (!isMasterSlaveMode) {
        return OptimizingOwnership.OWNED;
      }
      if (tableService instanceof DefaultTableService) {
        return ((DefaultTableService) tableService).ownsCurrentShard(tableRuntime)
            ? OptimizingOwnership.OWNED
            : OptimizingOwnership.NOT_OWNED;
      }
      if (bucketAssignStore == null || haContainer == null) {
        return OptimizingOwnership.UNKNOWN;
      }
      Optional<String> bucketId = tableService.getCurrentRuntimeBucketId(tableRuntime);
      if (!bucketId.isPresent()) {
        return OptimizingOwnership.UNKNOWN;
      }
      AmsServerInfo currentServerInfo = haContainer.getOptimizingServiceServerInfo();
      if (currentServerInfo == null) {
        return OptimizingOwnership.UNKNOWN;
      }
      return bucketAssignStore.getAssignments(currentServerInfo).contains(bucketId.get())
          ? OptimizingOwnership.OWNED
          : OptimizingOwnership.NOT_OWNED;
    } catch (Exception e) {
      LOG.warn(
          "Optimizing ownership table={} ownership=UNKNOWN action=SKIP result=ERROR",
          tableRuntime == null ? "null" : tableRuntime.getTableIdentifier(),
          e);
      return OptimizingOwnership.UNKNOWN;
    }
  }

  public void dispose() {
    synchronized (this) {
      shuttingDown = true;
    }
    optimizingConfigWatcher.dispose();
    maintenance.shutdown();
    optimizerKeeper.dispose();
    optimizerGroupKeeper.dispose();
    try {
      flushPendingTouchesNow();
    } catch (RuntimeException e) {
      LOG.warn("Failed to flush optimizer heartbeats on shutdown", e);
    }
    controlPlane.close();
    groups.values().forEach(GroupRegistration::close);
    if (router != null) {
      router
          .delegates()
          .forEach(
              factory -> {
                try {
                  factory.close();
                } catch (Exception e) {
                  LOG.warn("Error closing ProcessFactory '{}': {}", factory.name(), e.getMessage());
                }
              });
    }
    tableHandlerChain.dispose();
    groups.clear();
    authOptimizers.clear();
  }

  @Override
  public int getTotalQuota(String resourceGroup) {
    GroupRegistration group = lookupGroup(resourceGroup);
    return group == null ? 0 : group.metrics.getThreadCount();
  }

  private class TableRuntimeHandlerImpl extends RuntimeHandlerChain {

    @Override
    public void handleStatusChanged(TableRuntime runtime, OptimizingStatus originalStatus) {
      controlPlane.refresh((DefaultTableRuntime) runtime);
    }

    @Override
    public void handleConfigChanged(TableRuntime runtime, TableConfiguration originalConfig) {
      DefaultTableRuntime local = (DefaultTableRuntime) runtime;
      controlPlane.refreshConfiguration(local);
      refreshTable(local);
    }

    @Override
    public void handleTableAdded(AmoroTable<?> table, TableRuntime runtime) {
      attachTable((DefaultTableRuntime) runtime);
    }

    @Override
    public void handleTableRemoved(TableRuntime runtime) {
      controlPlane.detach((DefaultTableRuntime) runtime);
    }

    @Override
    protected void handleTableRemoved(TableRuntime runtime, TableRemovalCause cause) {
      if (cause == TableRemovalCause.TABLE_DROPPED) {
        ((DefaultTableRuntime) runtime)
            .bindManagedDrop(() -> controlPlane.detach((DefaultTableRuntime) runtime));
      } else {
        controlPlane.detach((DefaultTableRuntime) runtime);
      }
    }

    @Override
    protected void initHandler(List<TableRuntime> tableRuntimeList) {
      LOG.info("OptimizerManagementService begin initializing");
      List<DefaultTableRuntime> defaultRuntimes =
          tableRuntimeList.stream()
              .filter(t -> t instanceof DefaultTableRuntime)
              .map(t -> (DefaultTableRuntime) t)
              .collect(Collectors.toList());
      defaultRuntimes.forEach(
          tr ->
              tr.setMaxInputSizePerThreadResolver(
                  DefaultOptimizingService.this::getMaxInputSizePerThread));
      try {
        loadGroups(defaultRuntimes);
      } catch (RuntimeException | Error failure) {
        controlPlane.close();
        groups.values().forEach(GroupRegistration::close);
        groups.clear();
        authOptimizers.clear();
        PersistenceFailureReporter.throwIfStartupFailed();
        throw failure;
      }
      startMaintenance();
      optimizerKeeper.start();
      optimizerGroupKeeper.start();
      optimizingConfigWatcher.start();
      LOG.info("SuspendingDetector for Optimizer has been started.");
      LOG.info("OptimizerManagementService initializing has completed");
    }

    @Override
    protected void doDispose() {}
  }

  private class OptimizerKeepingTask implements Delayed {

    private final OptimizerInstance optimizerInstance;
    private final long lastTouchTime;

    public OptimizerKeepingTask(OptimizerInstance optimizer) {
      this.optimizerInstance = optimizer;
      this.lastTouchTime = optimizer.getTouchTime();
    }

    @Override
    public long getDelay(@NotNull TimeUnit unit) {
      return unit.convert(
          lastTouchTime + optimizerTouchTimeout - System.currentTimeMillis(),
          TimeUnit.MILLISECONDS);
    }

    @Override
    public int compareTo(@NotNull Delayed o) {
      OptimizerKeepingTask another = (OptimizerKeepingTask) o;
      return Long.compare(lastTouchTime, another.lastTouchTime);
    }

    public String getToken() {
      return optimizerInstance.getToken();
    }

    public OptimizerInstance getOptimizer() {
      return optimizerInstance;
    }
  }

  protected abstract class AbstractKeeper<T extends Delayed> implements Runnable {
    protected volatile boolean stopped = false;
    protected final Thread thread = new Thread(this);
    protected final DelayQueue<T> suspendingQueue = new DelayQueue<>();

    public AbstractKeeper(String threadName) {
      thread.setName(threadName);
      thread.setDaemon(true);
    }

    public void start() {
      thread.start();
    }

    public void dispose() {
      stopped = true;
      thread.interrupt();
    }

    @Override
    public void run() {
      // Use 1/4 of optimizerTouchTimeout as sync interval (default ~30 seconds), used for
      // master-slave follower sync.
      long syncInterval = Math.max(5000, optimizerTouchTimeout / 4);
      // In non-master-slave mode, this node is always the leader.
      boolean wasLeader = !isMasterSlaveMode;
      while (!stopped) {
        try {
          boolean isLeader = !isMasterSlaveMode || haContainer.hasLeadership();
          if (!wasLeader && isLeader) {
            // Follower → Leader transition: subclass takes over monitoring of inherited optimizers.
            onBecomeLeader();
          }
          wasLeader = isLeader;

          if (isLeader) {
            T keepingTask = suspendingQueue.poll(syncInterval, TimeUnit.MILLISECONDS);
            if (keepingTask != null) {
              if (isMasterSlaveMode && !haContainer.hasLeadership()) {
                suspendingQueue.offer(keepingTask);
              } else {
                processTask(keepingTask);
              }
            }
          } else {
            // Not leader: let subclass handle follower state (e.g. sync optimizer list from DB)
            onFollowerTick(syncInterval);
          }
        } catch (InterruptedException ignored) {
        } catch (Throwable t) {
          if (!stopped) {
            LOG.error("{} has encountered a problem.", this.getClass().getSimpleName(), t);
            try {
              Thread.sleep(1000);
            } catch (InterruptedException ignored) {
            }
          }
        }
      }
    }

    protected abstract void processTask(T task) throws Exception;

    protected void onFollowerTick(long syncInterval) throws InterruptedException {
      Thread.sleep(syncInterval);
    }

    protected void onBecomeLeader() {}
  }

  private class OptimizerKeeper extends AbstractKeeper<OptimizerKeepingTask> {

    public OptimizerKeeper(String threadName) {
      super(threadName);
    }

    public void keepInTouch(OptimizerInstance optimizerInstance) {
      Preconditions.checkNotNull(optimizerInstance, "token can not be null");
      suspendingQueue.add(new OptimizerKeepingTask(optimizerInstance));
    }

    @Override
    protected void processTask(OptimizerKeepingTask keepingTask) {
      String token = keepingTask.getToken();
      OptimizerInstance optimizer = keepingTask.getOptimizer();
      if (authOptimizers.get(token) != optimizer) {
        return;
      }
      long cutoff = System.currentTimeMillis() - optimizerTouchTimeout;
      if (optimizer.getTouchTime() <= cutoff) {
        long deleted =
            updateAs(
                OptimizerMapper.class,
                mapper -> mapper.deleteIfExpired(token, new Timestamp(cutoff)));
        if (deleted != 0) {
          evictOptimizerNow(token);
          return;
        }
        Timestamp persisted = getAs(OptimizerMapper.class, mapper -> mapper.selectTouchTime(token));
        if (persisted == null) {
          evictOptimizerNow(token);
          return;
        }
        optimizer.setTouchTime(persisted.getTime());
      }
      keepInTouch(optimizer);
    }

    @Override
    protected void onFollowerTick(long syncInterval) throws InterruptedException {
      loadOptimizersFromDatabase();
      Thread.sleep(syncInterval);
    }

    @Override
    protected void onBecomeLeader() {
      synchronized (optimizerRegistryLock) {
        loadOptimizersFromDatabase();
        suspendingQueue.clear();
        authOptimizers.values().forEach(this::keepInTouch);
      }
    }

    private void loadOptimizersFromDatabase() {
      List<String> revoked;
      synchronized (optimizerRegistryLock) {
        Map<String, OptimizerInstance> persisted =
            getAs(OptimizerMapper.class, OptimizerMapper::selectAll).stream()
                .collect(Collectors.toMap(OptimizerInstance::getToken, optimizer -> optimizer));
        persisted.forEach(
            (token, dbOptimizer) -> {
              OptimizerInstance local = authOptimizers.get(token);
              if (local == null) {
                registerOptimizer(dbOptimizer);
              } else {
                local.setTouchTime(dbOptimizer.getTouchTime());
              }
            });
        revoked =
            authOptimizers.keySet().stream()
                .filter(token -> !persisted.containsKey(token))
                .collect(Collectors.toList());
      }
      revoked.forEach(DefaultOptimizingService.this::evictOptimizerNow);
    }
  }

  private void startMaintenance() {
    scheduleMaintenance(this::flushPendingTouchesNow, touchFlushIntervalMs);
    scheduleMaintenance(this::reapTimedOutTasks, 1000);
    scheduleMaintenance(
        () -> {
          if (!isMasterSlaveMode || haContainer.hasLeadership()) {
            resourceLifecycle.reapExpiredContainerResources(
                System.currentTimeMillis(),
                optimizerManager::optimizerContainer,
                optimizerManager::evictOptimizerTokens);
          }
        },
        5000);
  }

  private void scheduleMaintenance(Runnable operation, long intervalMs) {
    maintenance.scheduleWithFixedDelay(
        () -> {
          try {
            operation.run();
          } catch (RuntimeException e) {
            LOG.warn("Optimizer maintenance failed", e);
          }
        },
        intervalMs,
        intervalMs,
        TimeUnit.MILLISECONDS);
  }

  private void reapTimedOutTasks() {
    Map<String, Boolean> deadTokens = new HashMap<>();
    Predicate<String> deadToken =
        token ->
            !authOptimizers.containsKey(token)
                && deadTokens.computeIfAbsent(
                    token,
                    key ->
                        getAs(OptimizerMapper.class, mapper -> mapper.selectTouchTime(key))
                            == null);
    long now = System.currentTimeMillis();
    groups.values().forEach(group -> group.coordinator.reap(now, deadToken));
  }

  private volatile boolean shuttingDown;

  private class OptimizingConfigWatcher implements Runnable {
    private final ScheduledExecutorService scheduler =
        Executors.newSingleThreadScheduledExecutor(
            new ThreadFactoryBuilder()
                .setNameFormat("resource-group-watcher-%d")
                .setDaemon(true)
                .build());

    void start() {
      run();
      synchronized (DefaultOptimizingService.this) {
        if (!shuttingDown) {
          scheduler.scheduleAtFixedRate(
              this, refreshGroupInterval, refreshGroupInterval, TimeUnit.MILLISECONDS);
        }
      }
    }

    @Override
    public void run() {
      syncGroups();
    }

    private void syncGroups() {
      if (shuttingDown) {
        return;
      }
      try {
        List<ResourceGroup> resourceGroups = optimizerManager.listResourceGroups();
        Set<String> groupNames =
            resourceGroups.stream().map(ResourceGroup::getName).collect(Collectors.toSet());
        Sets.difference(groups.keySet(), groupNames)
            .forEach(DefaultOptimizingService.this::deleteResourceGroup);
        resourceGroups.forEach(
            resourceGroup -> {
              boolean newGroup = !groups.containsKey(resourceGroup.getName());
              if (newGroup) {
                createResourceGroup(resourceGroup);
              } else {
                GroupRegistration current = lookupGroup(resourceGroup.getName());
                if (current != null && !current.resource.equals(resourceGroup)) {
                  updateResourceGroup(resourceGroup);
                }
              }
            });
      } catch (Throwable t) {
        LOG.error("Sync optimizer groups failed, will retry later.", t);
      }
    }

    void dispose() {
      scheduler.shutdownNow();
      try {
        if (!scheduler.awaitTermination(30, TimeUnit.SECONDS)) {
          LOG.warn("Resource group watcher did not terminate");
        }
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
      }
    }
  }

  private class OptimizerGroupKeepingTask implements Delayed {

    private final String groupName;
    private final long lastCheckTime;
    private final int attempts;

    public OptimizerGroupKeepingTask(String groupName, int attempts) {
      this.groupName = groupName;
      this.lastCheckTime = System.currentTimeMillis();
      this.attempts = attempts;
    }

    @Override
    public long getDelay(@NotNull TimeUnit unit) {
      return unit.convert(
          lastCheckTime + groupMinParallelismCheckInterval * attempts - System.currentTimeMillis(),
          TimeUnit.MILLISECONDS);
    }

    @Override
    public int compareTo(@NotNull Delayed o) {
      OptimizerGroupKeepingTask another = (OptimizerGroupKeepingTask) o;
      return Long.compare(lastCheckTime, another.lastCheckTime);
    }

    public int getMinParallelism(ResourceGroup resourceGroup) {
      return DynamicAllocationConfig.resolveMinParallelism(resourceGroup);
    }

    public int tryKeeping(ResourceGroup resourceGroup) {
      return getMinParallelism(resourceGroup)
          - resourceLifecycle.countEffectiveResourceThreads(groupName, System.currentTimeMillis());
    }

    public ResourceGroup getResourceGroup() {
      GroupRegistration group = lookupGroup(groupName);
      return group == null ? null : group.resource;
    }

    public String getGroupName() {
      return groupName;
    }

    public int getAttempts() {
      return attempts;
    }
  }

  /**
   * Optimizer group keeper thread responsible for monitoring resource group status and
   * automatically maintaining optimizer resources.
   */
  private class OptimizerGroupKeeper extends AbstractKeeper<OptimizerGroupKeepingTask> {

    public OptimizerGroupKeeper(String threadName) {
      super(threadName);
    }

    public void keepInTouch(String groupName, int attempts) {
      Preconditions.checkNotNull(groupName, "groupName can not be null");
      Preconditions.checkArgument(attempts > 0, "attempts must be greater than 0");
      if (this.stopped) {
        return;
      }
      suspendingQueue.add(new OptimizerGroupKeepingTask(groupName, attempts));
    }

    @Override
    protected void processTask(OptimizerGroupKeepingTask keepingTask) {
      ResourceGroup resourceGroup = keepingTask.getResourceGroup();
      if (resourceGroup == null) {
        LOG.warn(
            "ResourceGroup:{} may have been deleted, stop keeping it", keepingTask.getGroupName());
        return;
      }

      int requiredCores = keepingTask.tryKeeping(resourceGroup);
      if (requiredCores <= 0) {
        LOG.debug(
            "The Resource Group:{} has sufficient resources, keep it", resourceGroup.getName());
        keepInTouch(resourceGroup.getName(), 1);
        return;
      }

      if (keepingTask.getAttempts() > groupMaxKeepingAttempts) {
        int minParallelism = keepingTask.getMinParallelism(resourceGroup);
        if (DynamicAllocationConfig.isEffectivelyEnabled(resourceGroup)) {
          // Dynamic allocation owns scale decisions for the group; never erode its
          // min-parallelism floor automatically.
          LOG.warn(
              "Resource Group:{}, creating optimizer {} times in a row, optimizers still below min-parallel:{}; dynamic allocation is enabled so min-parallel is kept",
              resourceGroup.getName(),
              keepingTask.getAttempts(),
              minParallelism);
          keepInTouch(resourceGroup.getName(), 1);
          return;
        }
        LOG.warn(
            "Resource Group:{}, creating optimizer {} times in a row, optimizers still below min-parallel:{}, will reset min-parallel to {}",
            resourceGroup.getName(),
            keepingTask.getAttempts(),
            minParallelism,
            minParallelism - requiredCores);
        resourceGroup
            .getProperties()
            .put(
                DynamicAllocationConfig.effectiveMinParallelismKey(resourceGroup),
                String.valueOf(minParallelism - requiredCores));
        updateResourceGroup(resourceGroup);
        optimizerManager.updateResourceGroup(resourceGroup);
        keepInTouch(resourceGroup.getName(), 1);
        return;
      }

      Resource resource =
          new Resource.Builder(
                  resourceGroup.getContainer(), resourceGroup.getName(), ResourceType.OPTIMIZER)
              .setProperties(new HashMap<>(resourceGroup.getProperties()))
              .setThreadCount(requiredCores)
              .build();
      try {
        // Containers.get throws for an unknown container name; it must stay inside the try so
        // the finally-block keepInTouch still re-queues the group - otherwise a single lookup
        // failure silently removes the group from scale-out monitoring until restart.
        optimizerManager.requestOptimizerResource(resource);
      } finally {
        keepInTouch(resourceGroup.getName(), keepingTask.getAttempts() + 1);
      }
      LOG.info(
          "Resource Group:{} has insufficient resources, created an optimizer with parallelism of {}",
          resourceGroup.getName(),
          requiredCores);
    }
  }
}
