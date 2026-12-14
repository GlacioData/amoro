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

import static org.apache.amoro.server.AmoroManagementConf.HA_USE_MASTER_SLAVE_MODE;

import io.javalin.Javalin;
import io.javalin.http.Context;
import io.javalin.http.HttpStatus;
import org.apache.amoro.Constants;
import org.apache.amoro.OptimizerProperties;
import org.apache.amoro.TableRuntime;
import org.apache.amoro.api.AmoroTableMetastore;
import org.apache.amoro.api.OptimizingService;
import org.apache.amoro.config.ConfigHelpers;
import org.apache.amoro.config.ConfigurationException;
import org.apache.amoro.config.Configurations;
import org.apache.amoro.config.shade.utils.ConfigShadeUtils;
import org.apache.amoro.exception.AmoroRuntimeException;
import org.apache.amoro.server.catalog.CatalogManager;
import org.apache.amoro.server.catalog.DefaultCatalogManager;
import org.apache.amoro.server.controlplane.reconcile.UnifiedProcessCancelService;
import org.apache.amoro.server.dashboard.DashboardServer;
import org.apache.amoro.server.dashboard.JavalinJsonMapper;
import org.apache.amoro.server.dashboard.auth.CorsBeforeHandler;
import org.apache.amoro.server.dashboard.utils.AmsUtil;
import org.apache.amoro.server.ha.HighAvailabilityContainer;
import org.apache.amoro.server.ha.HighAvailabilityContainerFactory;
import org.apache.amoro.server.manager.EventsManager;
import org.apache.amoro.server.manager.FormatLifecyclePluginManager;
import org.apache.amoro.server.manager.MetricManager;
import org.apache.amoro.server.persistence.DataSourceFactory;
import org.apache.amoro.server.persistence.HttpSessionHandlerFactory;
import org.apache.amoro.server.persistence.PersistenceFailureReporter;
import org.apache.amoro.server.persistence.PersistenceUnavailableDuringStartupException;
import org.apache.amoro.server.persistence.SqlSessionFactoryProvider;
import org.apache.amoro.server.persistence.TableRuntimeMeta;
import org.apache.amoro.server.persistence.mapper.TableRuntimeMapper;
import org.apache.amoro.server.process.ExecuteEngineManager;
import org.apache.amoro.server.resource.ContainerMetadata;
import org.apache.amoro.server.resource.Containers;
import org.apache.amoro.server.resource.DefaultOptimizerManager;
import org.apache.amoro.server.resource.OptimizerManager;
import org.apache.amoro.server.scheduler.inline.InlineTableExecutors;
import org.apache.amoro.server.table.DefaultTableManager;
import org.apache.amoro.server.table.DefaultTableRuntime;
import org.apache.amoro.server.table.DefaultTableRuntimeFactory;
import org.apache.amoro.server.table.DefaultTableService;
import org.apache.amoro.server.table.RuntimeHandlerChain;
import org.apache.amoro.server.table.TableManager;
import org.apache.amoro.server.table.TableService;
import org.apache.amoro.server.utils.ThriftServiceProxy;
import org.apache.amoro.shade.guava32.com.google.common.annotations.VisibleForTesting;
import org.apache.amoro.shade.guava32.com.google.common.collect.Maps;
import org.apache.amoro.shade.guava32.com.google.common.util.concurrent.ThreadFactoryBuilder;
import org.apache.amoro.shade.jackson2.com.fasterxml.jackson.core.type.TypeReference;
import org.apache.amoro.shade.jackson2.com.fasterxml.jackson.databind.JsonNode;
import org.apache.amoro.shade.thrift.org.apache.thrift.TMultiplexedProcessor;
import org.apache.amoro.shade.thrift.org.apache.thrift.TProcessor;
import org.apache.amoro.shade.thrift.org.apache.thrift.protocol.TBinaryProtocol;
import org.apache.amoro.shade.thrift.org.apache.thrift.protocol.TProtocolFactory;
import org.apache.amoro.shade.thrift.org.apache.thrift.server.TServer;
import org.apache.amoro.shade.thrift.org.apache.thrift.server.TServerEventHandler;
import org.apache.amoro.shade.thrift.org.apache.thrift.server.TThreadedSelectorServer;
import org.apache.amoro.shade.thrift.org.apache.thrift.transport.TNonblockingServerSocket;
import org.apache.amoro.shade.thrift.org.apache.thrift.transport.TTransportException;
import org.apache.amoro.shade.thrift.org.apache.thrift.transport.TTransportFactory;
import org.apache.amoro.shade.thrift.org.apache.thrift.transport.layered.TFramedTransport;
import org.apache.amoro.utils.JacksonUtil;
import org.apache.commons.lang3.StringUtils;
import org.apache.ibatis.session.SqlSession;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.yaml.snakeyaml.Yaml;

import javax.sql.DataSource;

import java.net.InetSocketAddress;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ThreadFactory;
import java.util.function.Function;

public class AmoroServiceContainer {

  public static final Logger LOG = LoggerFactory.getLogger(AmoroServiceContainer.class);

  public static final String SERVER_CONFIG_FILENAME = "config.yaml";
  private static boolean IS_MASTER_SLAVE_MODE = false;

  private final HighAvailabilityContainer haContainer;
  private DataSource dataSource;
  private CatalogManager catalogManager;
  private TableManager tableManager;
  private OptimizerManager optimizerManager;
  // Published via volatile write only after initialize() completes (JLS SE 8 §17.4.5).
  // Source: https://docs.oracle.com/javase/specs/jls/se8/html/jls-17.html#jls-17.4.5
  private volatile TableService tableService;
  private volatile DefaultOptimizingService optimizingService;
  private ExecuteEngineManager executeEngineManager;
  private FormatLifecyclePluginManager formatLifecyclePluginManager;
  private volatile UnifiedProcessCancelService processCancelService;
  private Configurations serviceConfig;
  private TServer tableManagementServer;
  private TServer optimizingServiceServer;
  private Javalin httpServer;
  private AmsServiceMetrics amsServiceMetrics;
  private HAState haState = HAState.INITIALIZING;
  private AmsAssignService amsAssignService;

  public AmoroServiceContainer() throws Exception {
    initConfig();
    haContainer = HighAvailabilityContainerFactory.create(serviceConfig);
    haContainer.registerAndElect();
  }

  public static void main(String[] args) {
    try {
      AmoroServiceContainer service = new AmoroServiceContainer();
      Runtime.getRuntime()
          .addShutdownHook(
              new Thread(
                  () -> {
                    LOG.info("AMS service is shutting down...");
                    service.dispose();
                    LOG.info("AMS service has been shut down");
                  }));

      service.startBaseServices();
      service.runLeaderElectionLoop();
    } catch (Throwable t) {
      LOG.error("AMS encountered an unknown exception, will exit...", t);
      System.exit(1);
    }
  }

  void runLeaderElectionLoop() throws Exception {
    while (true) {
      // Keep cleanup failures suppressed when a fatal startup error exits the election loop.
      try (AutoCloseable cleanup = this::stopLeaderServices) {
        try {
          waitLeaderShip();
          startLeaderServices();
          waitFollowerShip();
        } catch (PersistenceUnavailableDuringStartupException e) {
          // A failed initialization must not loop through every table or immediately retry
          // leadership.
          throw e;
        } catch (ConfigurationException e) {
          LOG.error("AMS will exit...", e);
          System.exit(1);
        } catch (Exception e) {
          LOG.error("AMS start error", e);
        }
      }
    }
  }

  public enum HAState {
    INITIALIZING(0),
    FOLLOWER(1),
    LEADER(2);

    private int code;

    HAState(int code) {
      this.code = code;
    }

    public int getCode() {
      return code;
    }
  }

  public HAState getHaState() {
    return haState;
  }

  public void waitLeaderShip() throws Exception {
    haContainer.waitLeaderShip();
  }

  public void waitFollowerShip() throws Exception {
    haContainer.waitFollowerShip();
  }

  public void startRestServices() throws Exception {
    EventsManager.getInstance();
    MetricManager.getInstance();

    catalogManager = new DefaultCatalogManager(serviceConfig);
    tableManager = new DefaultTableManager(serviceConfig, catalogManager);
    optimizerManager = new DefaultOptimizerManager(serviceConfig, catalogManager);

    initHttpService();
    startHttpService();
    registerAmsServiceMetric();
  }

  /**
   * Start base services that every AMS node needs regardless of HA mode: REST/HTTP and
   * catalog/table managers. In master-slave mode, also starts the optimizing service (including
   * Thrift), because non-leader nodes must serve optimizer requests. In active-standby mode, the
   * optimizing service is deferred to {@link #startLeaderServices} since the standby node does not
   * serve any requests.
   */
  public void startBaseServices() throws Exception {
    startRestServices();
    if (IS_MASTER_SLAVE_MODE) {
      startOptimizingService();
    }
    if (haState == HAState.INITIALIZING) {
      haState = HAState.FOLLOWER;
    }
  }

  /**
   * Create optimizing service objects, register handler chains, initialize table service, and start
   * the Thrift servers.
   */
  private void startOptimizingService() throws Exception {
    try (PersistenceFailureReporter.StartupScope scope =
        PersistenceFailureReporter.startupScope()) {
      try {
        initializeOptimizingService();
        initThriftService();
        startThriftService();
      } catch (Exception failure) {
        PersistenceFailureReporter.record(PersistenceFailureReporter.Phase.STATEMENT, failure);
        scope.check();
        throw failure;
      }
      scope.check();
    }
  }

  void initializeOptimizingService() throws Exception {
    ExecuteEngineManager localEngineManager = new ExecuteEngineManager();
    FormatLifecyclePluginManager localPluginManager = null;
    DefaultTableService candidateTableService = null;
    try {
      localEngineManager.initialize();
      this.executeEngineManager = localEngineManager;

      localPluginManager = new FormatLifecyclePluginManager();
      localPluginManager.initialize(serviceConfig, localEngineManager);
      this.formatLifecyclePluginManager = localPluginManager;

      DefaultTableRuntimeFactory defaultRuntimeFactory = new DefaultTableRuntimeFactory();
      defaultRuntimeFactory.initializeLifecyclePlugins(localPluginManager.listEnabledPlugins());

      BucketAssignStore bucketAssignStore = null;
      if (IS_MASTER_SLAVE_MODE && haContainer != null) {
        bucketAssignStore = BucketAssignStoreFactory.create(haContainer, serviceConfig);
      }

      candidateTableService =
          new DefaultTableService(
              serviceConfig,
              catalogManager,
              defaultRuntimeFactory,
              haContainer,
              bucketAssignStore,
              localPluginManager);

      UnifiedProcessCancelService sharedCancelService = getOrCreateProcessCancelService();
      DefaultOptimizingService localOptimizingService =
          new DefaultOptimizingService(
              serviceConfig,
              catalogManager,
              optimizerManager,
              candidateTableService,
              bucketAssignStore,
              haContainer,
              localPluginManager,
              localEngineManager,
              sharedCancelService);
      this.optimizingService = localOptimizingService;
      defaultRuntimeFactory.withMaxInputSizePerThreadResolver(
          localOptimizingService::getMaxInputSizePerThread);

      LOG.info("Setting up AMS table executors...");
      InlineTableExecutors.getInstance().setup(candidateTableService, serviceConfig);
      addHandlerChain(candidateTableService, localOptimizingService.getTableRuntimeHandler());
      if (tableManager instanceof DefaultTableManager) {
        ((DefaultTableManager) tableManager)
            .bindBlockerChanges(
                identifier ->
                    localOptimizingService
                        .controlPlane()
                        .blockerChanged(org.apache.amoro.table.TableIdentifier.of(identifier)));
      }
      addHandlerChain(
          candidateTableService,
          InlineTableExecutors.getInstance().getProcessDataExpiringExecutor());
      addHandlerChain(
          candidateTableService, InlineTableExecutors.getInstance().getBlockerExpiringExecutor());
      addHandlerChain(
          candidateTableService, InlineTableExecutors.getInstance().getTableRefreshingExecutor());
      initializeTableService(candidateTableService);
    } catch (Throwable failure) {
      if (candidateTableService != null && this.tableService == null) {
        try {
          candidateTableService.dispose();
        } catch (Throwable disposeFailure) {
          if (disposeFailure != failure) {
            failure.addSuppressed(disposeFailure);
          }
        }
      }
      disposeAfterFailedInitialization(failure);
      throw failure;
    }
  }

  private void disposeAfterFailedInitialization(Throwable failure) {
    try {
      if (tableService == null) {
        disposeRuntimeServices();
      } else {
        disposeOptimizingService();
      }
    } catch (Throwable cleanupFailure) {
      if (cleanupFailure != failure) {
        failure.addSuppressed(cleanupFailure);
      }
    }
  }

  void initializeTableService(TableService candidateTableService) {
    candidateTableService.initialize();
    PersistenceFailureReporter.throwIfStartupFailed();
    LOG.info("AMS table service have been initialized");
    // Safe publication: expose tableService to HTTP/dashboard threads only after initialize()
    // completes so callers of getTableService() never block on DefaultTableService.checkStarted().
    // Source: https://docs.oracle.com/javase/specs/jls/se8/html/jls-17.html#jls-17.4.5
    this.tableService = candidateTableService;
    if (tableManager != null) {
      tableManager.setTableService(candidateTableService);
    }
  }

  /**
   * Start leader-exclusive services. In active-standby mode this starts the optimizing service
   * (including Thrift) since only the leader serves requests. In master-slave mode the optimizing
   * service is already started in {@link #startBaseServices} because non-leader nodes also serve
   * optimizer requests; here only the leader-exclusive schedulers (e.g. AmsAssignService) are
   * started.
   */
  public void startLeaderServices() throws Exception {
    if (haState == HAState.LEADER) {
      return;
    }
    try {
      if (IS_MASTER_SLAVE_MODE) {
        // AmsAssignService may have been stopped and set to null by a previous stopLeaderServices
        // call (leader re-election); recreate it if needed.
        if (amsAssignService == null && haContainer != null) {
          try {
            BucketAssignStore bucketAssignStore =
                BucketAssignStoreFactory.create(haContainer, serviceConfig);
            amsAssignService = new AmsAssignService(haContainer, serviceConfig, bucketAssignStore);
          } catch (Exception e) {
            LOG.error("Failed to recreate AmsAssignService", e);
          }
        }
        if (amsAssignService != null) {
          amsAssignService.start();
          LOG.info("AmsAssignService started");
        }
      } else {
        startOptimizingService();
      }
      haState = HAState.LEADER;
    } catch (Exception e) {
      haState = HAState.INITIALIZING;
      try {
        stopLeaderServices();
      } catch (Throwable cleanupFailure) {
        // Preserve the fatal startup type so the main loop cannot retry it as a generic error.
        if (cleanupFailure != e) {
          e.addSuppressed(cleanupFailure);
        }
      }
      throw e;
    }
  }

  /**
   * Stop leader-exclusive services. In active-standby mode this disposes the entire optimizing
   * service (including Thrift and service objects), since the standby node does not serve any
   * requests. In master-slave mode only the leader-exclusive schedulers are stopped; Thrift stays
   * running so the node can continue serving optimizer requests.
   */
  public void stopLeaderServices() {
    if (haState == HAState.FOLLOWER) {
      return;
    }
    if (IS_MASTER_SLAVE_MODE) {
      if (amsAssignService != null) {
        LOG.info("Stopping AmsAssignService...");
        amsAssignService.stop();
        amsAssignService = null;
      }
    } else {
      disposeOptimizingService();
    }
    haState = HAState.FOLLOWER;
  }

  private void addHandlerChain(TableService targetTableService, RuntimeHandlerChain chain) {
    if (chain != null) {
      targetTableService.addHandlerChain(chain);
    }
  }

  public void disposeOptimizingService() {
    Throwable primaryFailure = null;
    TServer currentTableManagementServer = this.tableManagementServer;
    this.tableManagementServer = null;
    if (currentTableManagementServer != null) {
      primaryFailure =
          runCleanupStage(
              primaryFailure,
              "stopping table management server",
              () -> {
                LOG.info(
                    "Stopping table management server[serving:{}] ...",
                    currentTableManagementServer.isServing());
                currentTableManagementServer.stop();
              });
    }
    TServer currentOptimizingServiceServer = this.optimizingServiceServer;
    this.optimizingServiceServer = null;
    if (currentOptimizingServiceServer != null) {
      primaryFailure =
          runCleanupStage(
              primaryFailure,
              "stopping optimizing server",
              () -> {
                LOG.info(
                    "Stopping optimizing server[serving:{}] ...",
                    currentOptimizingServiceServer.isServing());
                currentOptimizingServiceServer.stop();
              });
    }
    if (tableManager != null) {
      primaryFailure =
          runCleanupStage(
              primaryFailure,
              "clearing table manager table service",
              () -> tableManager.setTableService(null));
    }
    DefaultOptimizingService currentOptimizingService = this.optimizingService;
    if (currentOptimizingService != null) {
      primaryFailure =
          runCleanupStage(
              primaryFailure,
              "stopping optimizing service admission",
              currentOptimizingService::stopAdmission);
    }
    TableService currentTableService = this.tableService;
    this.tableService = null;
    if (currentTableService != null) {
      LOG.info("Stopping table service...");
      primaryFailure =
          runCleanupStage(primaryFailure, "stopping table service", currentTableService::dispose);
    }
    primaryFailure = disposeRuntimeServices(primaryFailure);
    rethrowIfFatalOrRuntime(primaryFailure);
  }

  private void disposeRuntimeServices() {
    rethrowIfFatalOrRuntime(disposeRuntimeServices(null));
  }

  private Throwable disposeRuntimeServices(Throwable primaryFailure) {
    DefaultOptimizingService currentOptimizingService = this.optimizingService;
    this.optimizingService = null;
    if (currentOptimizingService != null) {
      LOG.info("Stopping optimizing service...");
      primaryFailure =
          runCleanupStage(
              primaryFailure, "stopping optimizing service", currentOptimizingService::dispose);
    }
    FormatLifecyclePluginManager currentPluginManager = this.formatLifecyclePluginManager;
    this.formatLifecyclePluginManager = null;
    if (currentPluginManager != null) {
      LOG.info("Stopping lifecycle plugin manager...");
      primaryFailure =
          runCleanupStage(
              primaryFailure, "stopping lifecycle plugin manager", currentPluginManager::close);
    }
    ExecuteEngineManager currentEngineManager = this.executeEngineManager;
    this.executeEngineManager = null;
    if (currentEngineManager != null) {
      LOG.info("Stopping execute engine manager...");
      primaryFailure =
          runCleanupStage(
              primaryFailure, "stopping execute engine manager", currentEngineManager::close);
    }
    return primaryFailure;
  }

  private Throwable runCleanupStage(Throwable primaryFailure, String description, Runnable action) {
    try {
      action.run();
      return primaryFailure;
    } catch (Throwable failure) {
      LOG.error("Error {}", description, failure);
      if (primaryFailure == null) {
        return failure;
      }
      if (failure != primaryFailure) {
        primaryFailure.addSuppressed(failure);
      }
      return primaryFailure;
    }
  }

  private static void rethrowIfFatalOrRuntime(Throwable primaryFailure) {
    if (primaryFailure instanceof RuntimeException) {
      throw (RuntimeException) primaryFailure;
    }
    if (primaryFailure instanceof Error) {
      throw (Error) primaryFailure;
    }
    if (primaryFailure != null) {
      throw new IllegalStateException("Unexpected cleanup failure", primaryFailure);
    }
  }

  public void disposeRestService() {
    if (httpServer != null) {
      LOG.info("Stopping http server...");
      try {
        httpServer.close();
      } catch (Exception e) {
        LOG.error("Error stopping http server", e);
      }
    }
    if (amsServiceMetrics != null) {
      amsServiceMetrics.unregister();
    }

    EventsManager.dispose();
    MetricManager.dispose();
  }

  public void dispose() {
    stopLeaderServices();
    disposeOptimizingService();
    disposeRestService();
  }

  private void initConfig() throws Exception {
    LOG.info("initializing configurations...");
    new ConfigurationHelper().init();
    IS_MASTER_SLAVE_MODE = serviceConfig.getBoolean(HA_USE_MASTER_SLAVE_MODE);
  }

  public Configurations getServiceConfig() {
    return serviceConfig;
  }

  private void startThriftService() {
    startThriftServer(tableManagementServer, "thrift-table-management-server-thread");
    startThriftServer(optimizingServiceServer, "thrift-optimizing-server-thread");
  }

  private void startThriftServer(TServer server, String threadName) {
    Thread thread = new Thread(server::serve, threadName);
    thread.setDaemon(true);
    thread.start();
    LOG.info("{} has been started", threadName);
  }

  private UnifiedProcessCancelService getOrCreateProcessCancelService() {
    UnifiedProcessCancelService existing = this.processCancelService;
    if (existing != null) {
      return existing;
    }
    Configurations config = this.serviceConfig != null ? this.serviceConfig : new Configurations();
    UnifiedProcessCancelService created =
        UnifiedProcessCancelService.builder()
            .maxRetryCount(
                Math.max(
                    0,
                    config.get(AmoroManagementConf.LIFECYCLE_REMOTE_MAINTENANCE_MAX_RETRY_COUNT)))
            .shardOwnershipVerifier(tableId -> isLocalShardOwnedForCancel(config, tableId))
            .optimizingCanceller(
                (tableId, processId) -> {
                  DefaultOptimizingService currentOptimizingService = this.optimizingService;
                  return currentOptimizingService != null
                      && currentOptimizingService
                          .controlPlane()
                          .cancelOptimizingProcess(tableId, processId);
                })
            .localMaintenanceCanceller(
                (tableId, processId, reason) -> {
                  DefaultOptimizingService currentOptimizingService = this.optimizingService;
                  if (currentOptimizingService != null) {
                    currentOptimizingService
                        .controlPlane()
                        .cancelLocalMaintenance(tableId, processId);
                  }
                })
            .remoteProcessCanceller(
                (tableId, processId, reason) -> {
                  DefaultOptimizingService currentOptimizingService = this.optimizingService;
                  if (currentOptimizingService != null) {
                    currentOptimizingService
                        .controlPlane()
                        .cancelExternalProcess(tableId, processId, reason);
                  }
                })
            .planningProcessMatcher(
                (tableId, processId) -> {
                  DefaultOptimizingService currentOptimizingService = this.optimizingService;
                  return currentOptimizingService != null
                      && currentOptimizingService
                          .controlPlane()
                          .ownsPlanningProcess(tableId, processId);
                })
            .processTableLocator(
                processId -> {
                  DefaultOptimizingService currentOptimizingService = this.optimizingService;
                  return currentOptimizingService == null
                      ? null
                      : currentOptimizingService
                          .controlPlane()
                          .findTableIdByPlanningProcess(processId);
                })
            .tableMailboxWaker(
                tableId -> {
                  DefaultOptimizingService currentOptimizingService = this.optimizingService;
                  if (currentOptimizingService != null) {
                    currentOptimizingService.controlPlane().wakeUp(tableId);
                    return;
                  }
                  TableRuntime runtime = TableService.getRuntimeIfReady(this.tableService, tableId);
                  if (runtime instanceof DefaultTableRuntime) {
                    ((DefaultTableRuntime) runtime).requestManagedEvaluation();
                  }
                })
            .build();
    this.processCancelService = created;
    return created;
  }

  private boolean isLocalShardOwnedForCancel(Configurations config, long tableId) {
    TableService currentTableService = this.tableService;
    if (currentTableService == null) {
      return false;
    }
    if (currentTableService instanceof DefaultTableService) {
      DefaultTableService defaultTableService = (DefaultTableService) currentTableService;
      if (!defaultTableService.isInitialized()) {
        return false;
      }
      if (!config.getBoolean(AmoroManagementConf.HA_USE_MASTER_SLAVE_MODE)) {
        return true;
      }
      TableRuntime runtime = defaultTableService.getRuntime(tableId);
      if (runtime == null || !defaultTableService.isCurrentRuntime(runtime)) {
        return false;
      }
      try {
        if (defaultTableService.ownsCurrentShard(runtime)) {
          return true;
        }
      } catch (RuntimeException unavailable) {
        LOG.warn("Failed to verify local shard ownership for table {}", tableId, unavailable);
        return false;
      }
      if (this.haState != HAState.LEADER || !defaultTableService.isCurrentRuntime(runtime)) {
        return false;
      }
      try {
        if (defaultTableService.getCurrentRuntimeBucketId(runtime).isPresent()
            || !defaultTableService.isCurrentRuntime(runtime)) {
          return false;
        }
        return isUnbucketedRuntimePresentInDb(tableId);
      } catch (RuntimeException unavailable) {
        LOG.warn("Failed to verify unbucketed runtime state for table {}", tableId, unavailable);
        return false;
      }
    }
    return !config.getBoolean(AmoroManagementConf.HA_USE_MASTER_SLAVE_MODE)
        && currentTableService.getRuntime(tableId) != null;
  }

  private static boolean isUnbucketedRuntimePresentInDb(long tableId) {
    try (SqlSession session = SqlSessionFactoryProvider.getInstance().get().openSession(true)) {
      TableRuntimeMeta meta = session.getMapper(TableRuntimeMapper.class).selectRuntime(tableId);
      return meta != null && (meta.getBucketId() == null || meta.getBucketId().trim().isEmpty());
    }
  }

  private void initHttpService() {
    DashboardServer dashboardServer =
        new DashboardServer(
            serviceConfig,
            catalogManager,
            tableManager,
            optimizerManager,
            this,
            getOrCreateProcessCancelService());
    RestExtensionManager restExtensionManager = new RestExtensionManager();
    restExtensionManager.initialize();
    List<RestExtension> restExtensions =
        restExtensionManager.loadExtensions(serviceConfig, catalogManager, tableManager);
    Function<Context, Optional<RestExtension>> handleExceptionByExtension =
        ctx -> restExtensions.stream().filter(ext -> ext.needHandleException(ctx)).findFirst();

    httpServer =
        Javalin.create(
            config -> {
              DashboardServer.configureStaticFiles(config.staticFiles);
              config.jetty.sessionHandler(
                  () -> HttpSessionHandlerFactory.createSessionHandler(dataSource, serviceConfig));
              config.jsonMapper(JavalinJsonMapper.createDefaultJsonMapper());
              config.showJavalinBanner = false;
            });

    httpServer.routes(
        () -> {
          dashboardServer.endpoints().addEndpoints();
          for (RestExtension restExtension : restExtensions) {
            restExtension.endpoints().addEndpoints();
          }
        });

    // Apply CORS before authentication so error responses also get the allowlist headers.
    httpServer.before(
        new CorsBeforeHandler(
            serviceConfig.get(AmoroManagementConf.HTTP_SERVER_CORS_ALLOWED_ORIGINS)));
    httpServer.options("/*", ctx -> ctx.status(HttpStatus.NO_CONTENT));
    httpServer.before(dashboardServer::preHandleRequest);
    httpServer.exception(
        Exception.class,
        (e, ctx) -> {
          Optional<RestExtension> extension = handleExceptionByExtension.apply(ctx);
          if (extension.isPresent()) {
            extension.get().handleException(e, ctx);
          } else {
            dashboardServer.handleException(e, ctx);
          }
        });
    // default response handle
    httpServer.error(
        HttpStatus.NOT_FOUND.getCode(),
        ctx -> {
          Optional<RestExtension> extension = handleExceptionByExtension.apply(ctx);
          if (!extension.isPresent()) {
            DashboardServer.handleHttpError(ctx, HttpStatus.NOT_FOUND, "page not found!");
          }
        });

    httpServer.error(
        HttpStatus.INTERNAL_SERVER_ERROR.getCode(),
        ctx -> {
          Optional<RestExtension> extension = handleExceptionByExtension.apply(ctx);
          if (!extension.isPresent()) {
            DashboardServer.handleHttpError(
                ctx, HttpStatus.INTERNAL_SERVER_ERROR, "internal error!");
          }
        });
  }

  private void startHttpService() {
    int port = serviceConfig.getInteger(AmoroManagementConf.HTTP_SERVER_PORT);
    httpServer.start(port);

    LOG.info(
        "\n"
            + "    ___     __  ___ ____   ____   ____ \n"
            + "   /   |   /  |/  // __ \\ / __ \\ / __ \\\n"
            + "  / /| |  / /|_/ // / / // /_/ // / / /\n"
            + " / ___ | / /  / // /_/ // _, _// /_/ / \n"
            + "/_/  |_|/_/  /_/ \\____//_/ |_| \\____/  \n"
            + "                                       \n"
            + "      https://amoro.apache.org/       \n");

    LOG.info("Http server start at {}.", port);
  }

  private void registerAmsServiceMetric() {
    amsServiceMetrics =
        new AmsServiceMetrics(MetricManager.getInstance().getGlobalRegistry(), this);
    amsServiceMetrics.register();
  }

  private void initThriftService() throws TTransportException {
    LOG.info("Initializing thrift service...");
    long maxMessageSize = serviceConfig.get(AmoroManagementConf.THRIFT_MAX_MESSAGE_SIZE).getBytes();
    int selectorThreads = serviceConfig.getInteger(AmoroManagementConf.THRIFT_SELECTOR_THREADS);
    int workerThreads = serviceConfig.getInteger(AmoroManagementConf.THRIFT_WORKER_THREADS);
    int queueSizePerSelector =
        serviceConfig.getInteger(AmoroManagementConf.THRIFT_QUEUE_SIZE_PER_THREAD);
    String bindHost = serviceConfig.getString(AmoroManagementConf.SERVER_BIND_HOST);

    AmoroTableMetastore.Processor<AmoroTableMetastore.Iface> tableManagementProcessor =
        new AmoroTableMetastore.Processor<>(
            ThriftServiceProxy.createProxy(
                AmoroTableMetastore.Iface.class,
                new TableManagementService(catalogManager, tableManager),
                AmoroRuntimeException::normalizeCompatibly));
    tableManagementServer =
        createThriftServer(
            tableManagementProcessor,
            Constants.THRIFT_TABLE_SERVICE_NAME,
            bindHost,
            serviceConfig.getInteger(AmoroManagementConf.TABLE_SERVICE_THRIFT_BIND_PORT),
            Executors.newFixedThreadPool(
                workerThreads, getThriftThreadFactory(Constants.THRIFT_TABLE_SERVICE_NAME)),
            selectorThreads,
            queueSizePerSelector,
            maxMessageSize,
            new ThriftConnectionEventHandler(Constants.THRIFT_TABLE_SERVICE_NAME));

    OptimizingService.Processor<OptimizingService.Iface> optimizingProcessor =
        new OptimizingService.Processor<>(
            ThriftServiceProxy.createProxy(
                OptimizingService.Iface.class,
                optimizingService,
                AmoroRuntimeException::normalize));
    optimizingServiceServer =
        createThriftServer(
            optimizingProcessor,
            Constants.THRIFT_OPTIMIZING_SERVICE_NAME,
            bindHost,
            serviceConfig.getInteger(AmoroManagementConf.OPTIMIZING_SERVICE_THRIFT_BIND_PORT),
            Executors.newCachedThreadPool(
                getThriftThreadFactory(Constants.THRIFT_OPTIMIZING_SERVICE_NAME)),
            selectorThreads,
            queueSizePerSelector,
            maxMessageSize,
            new ThriftConnectionEventHandler(Constants.THRIFT_OPTIMIZING_SERVICE_NAME));
  }

  static TServer createThriftServer(
      TProcessor processor,
      String processorName,
      String bindHost,
      int port,
      ExecutorService executorService,
      int selectorThreads,
      int queueSizePerSelector,
      long maxMessageSize,
      TServerEventHandler eventHandler)
      throws TTransportException {
    if (selectorThreads < 1) {
      throw new IllegalArgumentException(
          "Thrift selector thread count (thrift-server.selector-thread-count) must be positive, "
              + "got: "
              + selectorThreads);
    }
    if (queueSizePerSelector < 1) {
      throw new IllegalArgumentException(
          "Thrift selector queue size (thrift-server.selector-queue-size) must be positive, "
              + "got: "
              + queueSizePerSelector);
    }
    TNonblockingServerSocket serverTransport = getServerSocket(bindHost, port);
    try {
      return createThriftServer(
          processor,
          processorName,
          serverTransport,
          executorService,
          selectorThreads,
          queueSizePerSelector,
          maxMessageSize,
          eventHandler);
    } catch (RuntimeException e) {
      serverTransport.close();
      throw e;
    }
  }

  @VisibleForTesting
  static TServer createThriftServer(
      TProcessor processor,
      String processorName,
      TNonblockingServerSocket serverTransport,
      ExecutorService executorService,
      int selectorThreads,
      int queueSizePerSelector,
      long maxMessageSize,
      TServerEventHandler eventHandler) {
    LOG.info("Initializing thrift server: {}", processorName);
    LOG.info("Starting {} thrift server on port: {}", processorName, serverTransport.getPort());
    final TProtocolFactory protocolFactory = new TBinaryProtocol.Factory();
    final TProtocolFactory inputProtoFactory =
        new TBinaryProtocol.Factory(true, true, maxMessageSize, maxMessageSize);
    TTransportFactory transportFactory = createThriftTransportFactory(maxMessageSize);
    TMultiplexedProcessor multiplexedProcessor = new TMultiplexedProcessor();
    multiplexedProcessor.registerProcessor(processorName, processor);
    TThreadedSelectorServer.Args args =
        new TThreadedSelectorServer.Args(serverTransport)
            .processor(multiplexedProcessor)
            .transportFactory(transportFactory)
            .protocolFactory(protocolFactory)
            .inputProtocolFactory(inputProtoFactory)
            .executorService(executorService)
            .selectorThreads(selectorThreads)
            .acceptQueueSizePerThread(queueSizePerSelector);
    LOG.info(
        "The number of selector threads for the {} thrift server is: {}",
        processorName,
        selectorThreads);
    LOG.info(
        "The size of per-selector queue for the {} thrift server is: {}",
        processorName,
        queueSizePerSelector);
    TServer server = new TThreadedSelectorServer(args);
    server.setServerEventHandler(eventHandler);
    return server;
  }

  static TTransportFactory createThriftTransportFactory(long maxMessageSize) {
    if (maxMessageSize <= 0 || maxMessageSize > Integer.MAX_VALUE) {
      throw new IllegalArgumentException(
          "Thrift max message size must be between 1 and " + Integer.MAX_VALUE + " bytes");
    }
    return new TFramedTransport.Factory((int) maxMessageSize);
  }

  private ThreadFactory getThriftThreadFactory(String processorName) {
    return new ThreadFactoryBuilder()
        .setDaemon(false)
        .setNameFormat(
            "thrift-server-"
                + String.join("-", StringUtils.splitByCharacterTypeCamelCase(processorName))
                    .toLowerCase(Locale.ROOT)
                + "-%d")
        .build();
  }

  private class ConfigurationHelper {

    private JsonNode yamlConfig;

    public void init() throws Exception {
      Map<String, Object> envConfig = initEnvConfig();
      initServiceConfig(envConfig);
      initContainerConfig();
    }

    private void initServiceConfig(Map<String, Object> envConfig) throws Exception {
      LOG.info("initializing service configuration...");
      String configPath = Environments.getConfigPath() + "/" + SERVER_CONFIG_FILENAME;
      LOG.info("load config from path: {}", configPath);
      yamlConfig =
          JacksonUtil.fromObjects(
              new Yaml().loadAs(Files.newInputStream(Paths.get(configPath)), Map.class));
      Map<String, Object> systemConfig =
          JacksonUtil.getMap(
              yamlConfig,
              AmoroManagementConf.SYSTEM_CONFIG,
              new TypeReference<Map<String, Object>>() {});
      Map<String, Object> expandedConfigurationMap = Maps.newHashMap();
      expandConfigMap(systemConfig, "", expandedConfigurationMap);
      // If same configurations in files and environment variables, environment variables have
      // higher priority.
      expandedConfigurationMap.putAll(envConfig);
      // Decrypt the sensitive configurations if specified
      expandedConfigurationMap = ConfigShadeUtils.decryptConfig(expandedConfigurationMap);
      serviceConfig = Configurations.fromObjectMap(expandedConfigurationMap);
      AmoroManagementConfValidator.validateConfig(serviceConfig);
      dataSource = DataSourceFactory.createDataSource(serviceConfig);
      SqlSessionFactoryProvider.getInstance().init(dataSource);
    }

    private Map<String, Object> initEnvConfig() {
      LOG.info("initializing system env configuration...");
      Map<String, String> envs = System.getenv();
      envs.forEach((k, v) -> LOG.info("export {}={}", k, v));
      String prefix = AmoroManagementConf.SYSTEM_CONFIG.toUpperCase();
      return ConfigHelpers.convertConfigurationKeys(prefix, System.getenv());
    }

    private void initContainerConfig() {
      LOG.info("initializing container configuration...");
      JsonNode containers = yamlConfig.get(AmoroManagementConf.CONTAINER_LIST);
      List<ContainerMetadata> containerList = new ArrayList<>();
      if (containers != null && containers.isArray()) {
        for (final JsonNode containerConfig : containers) {
          ContainerMetadata container =
              new ContainerMetadata(
                  containerConfig.get(AmoroManagementConf.CONTAINER_NAME).asText(),
                  containerConfig.get(AmoroManagementConf.CONTAINER_IMPL).asText());

          Map<String, String> containerProperties =
              new HashMap<>(
                  JacksonUtil.getMap(
                      containerConfig,
                      AmoroManagementConf.CONTAINER_PROPERTIES,
                      new TypeReference<Map<String, String>>() {}));

          // put properties in config.yaml first.
          containerProperties.put(OptimizerProperties.AMS_HOME, Environments.getHomePath());
          containerProperties.putIfAbsent(
              OptimizerProperties.AMS_OPTIMIZER_URI,
              AmsUtil.getAMSThriftAddress(serviceConfig, Constants.THRIFT_OPTIMIZING_SERVICE_NAME));
          // When master-slave mode is enabled, automatically inject the flag into container
          // properties to ensure the -msm argument is correctly passed when starting optimizers.
          if (serviceConfig.getBoolean(AmoroManagementConf.HA_USE_MASTER_SLAVE_MODE)) {
            containerProperties.putIfAbsent(
                OptimizerProperties.OPTIMIZER_MASTER_SLAVE_MODE_ENABLED, "true");
          }
          // put addition system properties
          container.setProperties(containerProperties);
          containerList.add(container);
        }
      }
      Containers.init(containerList);
    }
  }

  static TNonblockingServerSocket getServerSocket(String bindHost, int portNum)
      throws TTransportException {
    InetSocketAddress serverAddress;
    serverAddress = new InetSocketAddress(bindHost, portNum);
    return new TNonblockingServerSocket(serverAddress);
  }

  @SuppressWarnings("unchecked")
  @VisibleForTesting
  public static void expandConfigMap(
      Map<String, Object> config, String prefix, Map<String, Object> result) {
    for (Map.Entry<String, Object> entry : config.entrySet()) {
      String key = entry.getKey();
      Object value = entry.getValue();
      String fullKey = prefix.isEmpty() ? key : prefix + "." + key;
      if (value instanceof Map) {
        Map<String, Object> subMap = (Map<String, Object>) value;
        expandConfigMap(subMap, fullKey, result);
      } else {
        result.put(fullKey, value);
      }
    }
  }

  @VisibleForTesting
  public TableService getTableService() {
    return this.tableService;
  }

  @VisibleForTesting
  public CatalogManager getCatalogManager() {
    return this.catalogManager;
  }

  @VisibleForTesting
  public OptimizerManager getOptimizerManager() {
    return this.optimizerManager;
  }
}
