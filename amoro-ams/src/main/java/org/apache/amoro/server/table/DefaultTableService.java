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

package org.apache.amoro.server.table;

import org.apache.amoro.AmoroTable;
import org.apache.amoro.ServerTableIdentifier;
import org.apache.amoro.TableFormat;
import org.apache.amoro.TableIDWithFormat;
import org.apache.amoro.TableRuntime;
import org.apache.amoro.api.CatalogMeta;
import org.apache.amoro.client.AmsServerInfo;
import org.apache.amoro.config.Configurations;
import org.apache.amoro.config.TableConfiguration;
import org.apache.amoro.controlplane.spi.CommitReceipt;
import org.apache.amoro.exception.RuntimeStateConflictException;
import org.apache.amoro.process.ProcessStatus;
import org.apache.amoro.server.AmoroManagementConf;
import org.apache.amoro.server.BucketAssignStore;
import org.apache.amoro.server.catalog.CatalogManager;
import org.apache.amoro.server.catalog.ExternalCatalog;
import org.apache.amoro.server.catalog.InternalCatalog;
import org.apache.amoro.server.catalog.ServerCatalog;
import org.apache.amoro.server.controlplane.envelope.ControlPhase;
import org.apache.amoro.server.controlplane.optimizing.ManagedProcessFinalizer;
import org.apache.amoro.server.controlplane.optimizing.ManagedProcessFinalizer.DropInspection;
import org.apache.amoro.server.controlplane.persistence.ProcessRecoveryEvidence;
import org.apache.amoro.server.controlplane.reconcile.LifecycleCheckpoint;
import org.apache.amoro.server.controlplane.reconcile.TableTransitions;
import org.apache.amoro.server.controlplane.sharding.EpochShardCoordinator;
import org.apache.amoro.server.controlplane.sharding.EpochShardCoordinator.LocalExitReceipt;
import org.apache.amoro.server.controlplane.sharding.OwnerLivenessProbe;
import org.apache.amoro.server.controlplane.sharding.TableRemovalCause;
import org.apache.amoro.server.ha.DataBaseHighAvailabilityContainer;
import org.apache.amoro.server.ha.HighAvailabilityContainer;
import org.apache.amoro.server.manager.FormatLifecyclePluginManager;
import org.apache.amoro.server.manager.MetricManager;
import org.apache.amoro.server.optimizing.OptimizingStatus;
import org.apache.amoro.server.persistence.BucketIdCount;
import org.apache.amoro.server.persistence.BucketShardEpochMeta;
import org.apache.amoro.server.persistence.NestedSqlSession;
import org.apache.amoro.server.persistence.PersistenceFailureReporter;
import org.apache.amoro.server.persistence.PersistentBase;
import org.apache.amoro.server.persistence.TableRuntimeMeta;
import org.apache.amoro.server.persistence.TableRuntimeState;
import org.apache.amoro.server.persistence.mapper.TableMetaMapper;
import org.apache.amoro.server.persistence.mapper.TableProcessMapper;
import org.apache.amoro.server.persistence.mapper.TableRuntimeMapper;
import org.apache.amoro.server.process.ProcessFactoryRouter;
import org.apache.amoro.server.process.TableProcessMeta;
import org.apache.amoro.shade.guava32.com.google.common.annotations.VisibleForTesting;
import org.apache.amoro.shade.guava32.com.google.common.base.MoreObjects;
import org.apache.amoro.shade.guava32.com.google.common.base.Objects;
import org.apache.amoro.shade.guava32.com.google.common.base.Preconditions;
import org.apache.amoro.shade.guava32.com.google.common.collect.Lists;
import org.apache.amoro.shade.guava32.com.google.common.collect.Sets;
import org.apache.amoro.shade.guava32.com.google.common.util.concurrent.ThreadFactoryBuilder;
import org.apache.amoro.table.TableRuntimeFactory;
import org.apache.amoro.table.TableSummary;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.util.AbstractMap;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.PriorityQueue;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BiConsumer;
import java.util.function.Function;
import java.util.stream.Collectors;

public class DefaultTableService extends PersistentBase implements TableService {

  public static final Logger LOG = LoggerFactory.getLogger(DefaultTableService.class);
  private final long externalCatalogRefreshingInterval;

  private final Map<Long, TableRuntime> tableRuntimeMap = new ConcurrentHashMap<>();
  private final Map<Long, BucketShardEpochMeta> loadedShards = new ConcurrentHashMap<>();
  private final EpochShardCoordinator shardCoordinator = new EpochShardCoordinator();
  private final long drainTimeoutMillis;
  private static final String LOCAL_INCARNATION_ID = UUID.randomUUID().toString();
  private final Map<Long, LocalWorker> localWorkers = new ConcurrentHashMap<>();
  private final Set<String> drainingBuckets = new HashSet<>();
  private final Map<Long, Integer> droppingTables = new HashMap<>();
  private final ThreadLocal<DropGuard> activeDropGuard = new ThreadLocal<>();
  private final ThreadLocal<Boolean> disappearedExternalTableCleanup = new ThreadLocal<>();
  private volatile DropCancelHook dropCancelHook;
  private volatile long remoteDropWaitMillis = 1500L;
  private volatile boolean closing;
  private volatile Map<String, BucketShardEpochMeta> ownedShards = Collections.emptyMap();
  private final SelfOptimizingTableMetrics selfOptimizingTableMetrics;

  private final ScheduledExecutorService tableExplorerScheduler =
      Executors.newSingleThreadScheduledExecutor(
          new ThreadFactoryBuilder()
              .setNameFormat("table-explorer-scheduler-%d")
              .setDaemon(true)
              .build());
  private final CompletableFuture<Boolean> initialized = new CompletableFuture<>();
  private final Configurations serverConfiguration;
  private final CatalogManager catalogManager;
  private final TableRuntimeFactory tableRuntimeFactory;
  private final HighAvailabilityContainer haContainer;
  private final BucketAssignStore bucketAssignStore;
  private final boolean isMasterSlaveMode;
  private RuntimeHandlerChain headHandler;
  private ExecutorService tableExplorerExecutors;

  // Master-slave mode related fields
  private ScheduledExecutorService bucketTableSyncScheduler;
  private volatile List<String> assignedBucketIds = new ArrayList<>();

  /**
   * Serializes the "read bucket counts → select bucket" critical section so that concurrent
   * table-explorer threads cannot pick the same bucket ID within the same exploration cycle.
   *
   * <p>Using only a DB-side count is insufficient: {@code insertRuntime} may be executed inside a
   * larger uncommitted {@code doAsTransaction}, so a concurrent thread reading the DB before that
   * transaction commits still sees the old count and picks the same bucket. The {@code
   * pendingBucketAssignments} map below compensates by tracking in-memory reservations that have
   * been decided but may not yet be visible in the DB.
   */
  private final Object bucketAssignLock = new Object();

  /**
   * Tracks bucket-ID reservations made during the current exploration cycle that have been decided
   * (and recorded in-memory) but whose DB writes may not yet be committed. This map is always
   * accessed under {@code bucketAssignLock} and is cleared at the start of each exploration cycle
   * so that it never drifts from the committed DB state across cycles.
   */
  private final Map<String, Integer> pendingBucketAssignments = new HashMap<>();

  private final long bucketTableSyncInterval;

  public DefaultTableService(
      Configurations configuration,
      CatalogManager catalogManager,
      TableRuntimeFactory tableRuntimeFactory) {
    this(
        configuration,
        catalogManager,
        tableRuntimeFactory,
        null,
        null,
        (FormatLifecyclePluginManager) null);
  }

  public DefaultTableService(
      Configurations configuration,
      CatalogManager catalogManager,
      TableRuntimeFactory tableRuntimeFactory,
      HighAvailabilityContainer haContainer,
      BucketAssignStore bucketAssignStore) {
    this(
        configuration,
        catalogManager,
        tableRuntimeFactory,
        haContainer,
        bucketAssignStore,
        (FormatLifecyclePluginManager) null);
  }

  public DefaultTableService(
      Configurations configuration,
      CatalogManager catalogManager,
      TableRuntimeFactory tableRuntimeFactory,
      HighAvailabilityContainer haContainer,
      BucketAssignStore bucketAssignStore,
      @Nullable FormatLifecyclePluginManager pluginManager) {
    this(
        configuration,
        catalogManager,
        tableRuntimeFactory,
        haContainer,
        bucketAssignStore,
        pluginManager,
        null);
  }

  public DefaultTableService(
      Configurations configuration,
      CatalogManager catalogManager,
      TableRuntimeFactory tableRuntimeFactory,
      HighAvailabilityContainer haContainer,
      BucketAssignStore bucketAssignStore,
      @Nullable ProcessFactoryRouter optimizingRouter) {
    this(
        configuration,
        catalogManager,
        tableRuntimeFactory,
        haContainer,
        bucketAssignStore,
        null,
        optimizingRouter);
  }

  private DefaultTableService(
      Configurations configuration,
      CatalogManager catalogManager,
      TableRuntimeFactory tableRuntimeFactory,
      HighAvailabilityContainer haContainer,
      BucketAssignStore bucketAssignStore,
      @Nullable FormatLifecyclePluginManager pluginManager,
      @Nullable ProcessFactoryRouter optimizingRouter) {
    this.catalogManager = catalogManager;
    this.externalCatalogRefreshingInterval =
        configuration.get(AmoroManagementConf.REFRESH_EXTERNAL_CATALOGS_INTERVAL).toMillis();
    this.serverConfiguration = configuration;
    this.tableRuntimeFactory = tableRuntimeFactory;
    this.tableRuntimeFactory.withTableLoader(this::loadTable);
    this.haContainer = haContainer;
    this.bucketAssignStore = bucketAssignStore;
    this.isMasterSlaveMode = configuration.getBoolean(AmoroManagementConf.HA_USE_MASTER_SLAVE_MODE);
    this.bucketTableSyncInterval =
        configuration.get(AmoroManagementConf.HA_BUCKET_TABLE_SYNC_INTERVAL).toMillis();
    this.drainTimeoutMillis =
        configuration.get(AmoroManagementConf.LIFECYCLE_LOCAL_MAINTENANCE_DRAIN_TIMEOUT).toMillis();
    this.selfOptimizingTableMetrics =
        pluginManager != null
            ? new SelfOptimizingTableMetrics(
                MetricManager.getInstance().getGlobalRegistry(),
                tableRuntimeMap::values,
                pluginManager)
            : new SelfOptimizingTableMetrics(
                MetricManager.getInstance().getGlobalRegistry(),
                tableRuntimeMap::values,
                optimizingRouter);
  }

  @Override
  public void onTableCreated(InternalCatalog catalog, ServerTableIdentifier identifier) {
    triggerTableAdded(catalog, identifier);
  }

  @Override
  public void onTableDropped(InternalCatalog catalog, ServerTableIdentifier identifier) {
    if (identifier == null || identifier.getId() == null) {
      return;
    }
    long tableId = identifier.getId();
    DropGuard boundGuard = activeDropGuard.get();
    if (NestedSqlSession.hasActiveSession()) {
      performOnTableDroppedInCurrentSession(identifier, boundGuard);
      return;
    }
    boolean ownGuard = boundGuard == null || boundGuard.getTableId() != tableId;
    try {
      DropGuard guard = ownGuard ? prepareTableDrop(tableId) : boundGuard;
      try {
        doAsTransaction(() -> performOnTableDroppedInCurrentSession(identifier, guard));
      } finally {
        if (ownGuard) {
          releaseDropGuard(guard);
        }
      }
    } catch (RuntimeStateConflictException deferred) {
      LOG.warn(
          "Deferred removal of dropped table {} due to active lifecycle work or shard conflict: {}",
          tableId,
          deferred.getMessage());
    } catch (Exception e) {
      LOG.error("Error occurred while removing tableRuntime of table {}", tableId, e);
    }
  }

  private void performOnTableDroppedInCurrentSession(
      ServerTableIdentifier identifier, @Nullable DropGuard boundGuard) {
    long tableId = identifier.getId();
    TableRuntime tableRuntime = tableRuntimeMap.get(tableId);
    long expectedEpoch;
    if (boundGuard != null && boundGuard.getTableId() == tableId) {
      expectedEpoch = boundGuard.isRuntimePresent() ? boundGuard.getExpectedShardEpoch() : -1L;
    } else if (tableRuntime instanceof DefaultTableRuntime) {
      expectedEpoch = ((DefaultTableRuntime) tableRuntime).shardEpoch();
    } else {
      try (NestedSqlSession session = beginSession()) {
        TableRuntimeMeta meta = getMapper(session, TableRuntimeMapper.class).selectRuntime(tableId);
        expectedEpoch = meta == null ? -1L : meta.getShardEpoch();
      }
    }
    if (tableRuntime != null) {
      if (tableRuntime instanceof DefaultTableRuntime
          && ((DefaultTableRuntime) tableRuntime).store() instanceof DefaultTableRuntimeStore) {
        try (NestedSqlSession session = beginSession()) {
          ManagedProcessFinalizer.verifySafeToDropInTransaction(session, tableId);
        }
        DefaultTableRuntimeStore.withExpectedDropEpoch(expectedEpoch, tableRuntime::dispose);
      } else {
        try (NestedSqlSession session = beginSession()) {
          disposeCustomRuntimeInSession(session, tableRuntime, tableId, expectedEpoch);
        }
      }
      NestedSqlSession.registerAfterCommit(
          () -> {
            loadedShards.remove(tableId);
            tableRuntimeMap.remove(tableId, tableRuntime);
            if (headHandler != null) {
              headHandler.fireTableRemoved(tableRuntime, TableRemovalCause.TABLE_DROPPED);
            }
          });
      return;
    }
    try (NestedSqlSession session = beginSession()) {
      ManagedProcessFinalizer.disposeUnloadedTableInTransaction(session, tableId, expectedEpoch);
    }
  }

  @Override
  public void addHandlerChain(RuntimeHandlerChain handler) {
    checkNotStarted();
    if (headHandler == null) {
      headHandler = handler;
    } else {
      headHandler.appendNext(handler);
    }
  }

  @Override
  public void handleTableChanged(TableRuntime tableRuntime, OptimizingStatus originalStatus) {
    if (tableRuntime instanceof DefaultTableRuntime) {
      ((DefaultTableRuntime) tableRuntime).onStatusPersisted(originalStatus);
    }
    if (headHandler != null) {
      headHandler.fireStatusChanged(tableRuntime, originalStatus);
    }
  }

  @Override
  public void handleTableChanged(TableRuntime tableRuntime, TableConfiguration originalConfig) {
    if (headHandler != null) {
      headHandler.fireConfigChanged(tableRuntime, originalConfig);
    }
  }

  @Override
  public void initialize() {
    checkNotStarted();

    try {
      initializeInternal();
      scheduleBackgroundTasks();
      initialized.complete(true);
    } catch (Throwable failure) {
      // Complete exceptionally so any caller waiting in checkStarted() fails fast instead of
      // blocking indefinitely.
      // Source:
      // https://docs.oracle.com/javase/8/docs/api/java/util/concurrent/CompletableFuture.html#completeExceptionally-java.lang.Throwable-
      initialized.completeExceptionally(failure);
      throw failure;
    }
  }

  private void scheduleBackgroundTasks() {
    tableExplorerScheduler.scheduleAtFixedRate(
        () -> {
          // The first scan is scheduled immediately, before initialization is published.
          checkStarted();
          if (!closing) {
            exploreTableRuntimes();
          }
        },
        0,
        externalCatalogRefreshingInterval,
        TimeUnit.MILLISECONDS);

    if (isMasterSlaveMode && haContainer != null && bucketAssignStore != null) {
      // In master-slave mode, start periodic sync for assigned bucket tables
      // Delay the first sync to allow AmsAssignService to assign bucketIds first
      bucketTableSyncScheduler =
          Executors.newSingleThreadScheduledExecutor(
              new ThreadFactoryBuilder()
                  .setNameFormat("bucket-table-sync-scheduler-%d")
                  .setDaemon(true)
                  .build());
      bucketTableSyncScheduler.scheduleAtFixedRate(
          () -> {
            checkStarted();
            syncBucketTables();
          },
          bucketTableSyncInterval,
          bucketTableSyncInterval,
          TimeUnit.MILLISECONDS);
      // A follower's normal table sync interval may exceed the entire drain deadline.
      long pollMillis = Math.max(100L, Math.min(1000L, drainTimeoutMillis / 4));
      bucketTableSyncScheduler.scheduleWithFixedDelay(
          this::pollDrainIntent, pollMillis, pollMillis, TimeUnit.MILLISECONDS);
      LOG.info(
          "Master-slave mode: Started bucket table sync scheduler with interval {} ms (first sync delayed by {} ms)",
          bucketTableSyncInterval,
          bucketTableSyncInterval);
    }
  }

  private void initializeInternal() {
    if (tableExplorerExecutors == null) {
      int threadCount =
          serverConfiguration.getInteger(
              AmoroManagementConf.REFRESH_EXTERNAL_CATALOGS_THREAD_COUNT);
      int queueSize =
          serverConfiguration.getInteger(AmoroManagementConf.REFRESH_EXTERNAL_CATALOGS_QUEUE_SIZE);
      tableExplorerExecutors =
          new ThreadPoolExecutor(
              threadCount,
              threadCount,
              0,
              TimeUnit.SECONDS,
              new LinkedBlockingQueue<>(queueSize),
              new ThreadFactoryBuilder()
                  .setNameFormat("table-explorer-executor-%d")
                  .setDaemon(true)
                  .build());
    }
    if (isMasterSlaveMode && haContainer != null && bucketAssignStore != null) {
      syncBucketTables();
      PersistenceFailureReporter.throwIfStartupFailed();
      if (headHandler != null) {
        headHandler.initialize(new ArrayList<>(tableRuntimeMap.values()));
      }
      return;
    }
    List<TableRuntimeMeta> tableRuntimeMetaList =
        getAs(TableRuntimeMapper.class, TableRuntimeMapper::selectAllRuntimes);

    Map<Long, ServerTableIdentifier> identifierMap =
        getAs(TableMetaMapper.class, TableMetaMapper::selectAllTableIdentifiers).stream()
            .collect(Collectors.toMap(ServerTableIdentifier::getId, Function.identity()));

    Map<Long, List<TableRuntimeState>> statesMap =
        getAs(TableRuntimeMapper.class, TableRuntimeMapper::selectAllStates).stream()
            .filter(DefaultTableService::isRuntimeState)
            .collect(
                Collectors.toMap(
                    TableRuntimeState::getTableId,
                    Lists::newArrayList,
                    (a, b) -> {
                      a.addAll(b);
                      return a;
                    }));

    List<TableRuntime> tableRuntimes = new ArrayList<>(tableRuntimeMetaList.size());

    for (TableRuntimeMeta tableRuntimeMeta : tableRuntimeMetaList) {
      ServerTableIdentifier identifier = identifierMap.get(tableRuntimeMeta.getTableId());
      if (identifier == null) {
        LOG.warn(
            "No available table identifier found for table runtime meta id={}",
            tableRuntimeMeta.getTableId());
        continue;
      }
      List<TableRuntimeState> states = statesMap.get(tableRuntimeMeta.getTableId());
      if (states == null) {
        states = Collections.emptyList();
      }
      Optional<TableRuntime> tableRuntime =
          createTableRuntime(identifier, tableRuntimeMeta, states);
      if (!tableRuntime.isPresent()) {
        LOG.warn("No available table runtime factory found for table {}", identifier);
        continue;
      }
      tableRuntime.ifPresent(
          t -> {
            t.registerMetric(MetricManager.getInstance().getGlobalRegistry());
            tableRuntimeMap.put(t.getTableIdentifier().getId(), t);
            selfOptimizingTableMetrics.register(t);
            tableRuntimes.add(t);
          });
    }

    if (headHandler != null) {
      headHandler.initialize(tableRuntimes);
    }
  }

  /**
   * Return whether {@link #initialize()} has completed normally without blocking.
   *
   * <p>Source:
   * https://docs.oracle.com/javase/8/docs/api/java/util/concurrent/CompletableFuture.html#isDone--
   */
  public boolean isInitialized() {
    return initialized.isDone() && !initialized.isCompletedExceptionally();
  }

  @Override
  public TableRuntime getRuntime(Long tableId) {
    checkStarted();
    return tableRuntimeMap.get(tableId);
  }

  @Override
  public boolean isCurrentRuntime(TableRuntime tableRuntime) {
    if (tableRuntime == null || tableRuntime.getTableIdentifier() == null) {
      return false;
    }
    Long tableId = tableRuntime.getTableIdentifier().getId();
    return tableId != null && tableRuntimeMap.get(tableId) == tableRuntime;
  }

  @Override
  public Optional<String> getCurrentRuntimeBucketId(TableRuntime tableRuntime) {
    if (!isCurrentRuntime(tableRuntime)) {
      return Optional.empty();
    }
    Long tableId = tableRuntime.getTableIdentifier().getId();
    TableRuntimeMeta meta =
        getAs(TableRuntimeMapper.class, mapper -> mapper.selectRuntime(tableId));
    if (!isCurrentRuntime(tableRuntime) || meta == null) {
      return Optional.empty();
    }
    return Optional.ofNullable(meta.getBucketId()).filter(bucketId -> !bucketId.trim().isEmpty());
  }

  @VisibleForTesting
  public void setRuntime(TableRuntime tableRuntime) {
    checkStarted();
    tableRuntimeMap.put(tableRuntime.getTableIdentifier().getId(), tableRuntime);
    selfOptimizingTableMetrics.register(tableRuntime);
  }

  @Override
  public boolean contains(Long tableId) {
    checkStarted();
    return tableRuntimeMap.containsKey(tableId);
  }

  @Override
  public AmoroTable<?> loadTable(ServerTableIdentifier identifier) {
    return catalogManager.loadTable(identifier.getIdentifier());
  }

  @Override
  public void dispose() {
    requireOutsideTransaction();
    closing = true;
    if (bucketTableSyncScheduler != null) {
      bucketTableSyncScheduler.shutdown();
    }
    if (tableExplorerExecutors != null) {
      tableExplorerExecutors.shutdown();
    }
    try {
      drainLocalMaintenance(Collections.emptySet(), true);
    } catch (InterruptedException interrupted) {
      Thread.currentThread().interrupt();
      LOG.warn("Interrupted during local maintenance shutdown", interrupted);
    } catch (Exception failure) {
      LOG.warn("Could not confirm local maintenance shutdown", failure);
    } finally {
      tableExplorerScheduler.shutdown();
    }
    selfOptimizingTableMetrics.close();
    if (headHandler != null) {
      headHandler.dispose();
    }
    tableRuntimeMap.values().forEach(TableRuntime::unregisterMetric);
  }

  private String nodeKey(AmsServerInfo node) {
    return node.getHost() + ":" + node.getThriftBindPort();
  }

  public OwnerLivenessProbe ownerLivenessProbe() {
    return OwnerLivenessProbe.create(haContainer, bucketAssignStore);
  }

  public String localOwnerIncarnationId() {
    return LOCAL_INCARNATION_ID;
  }

  public String localOwnerNodeKey() {
    AmsServerInfo node = haContainer == null ? null : haContainer.getOptimizingServiceServerInfo();
    return node == null
        ? serverConfiguration.getString(AmoroManagementConf.SERVER_EXPOSE_HOST)
            + ":"
            + serverConfiguration.getInteger(
                AmoroManagementConf.OPTIMIZING_SERVICE_THRIFT_BIND_PORT)
        : nodeKey(node);
  }

  @FunctionalInterface
  public interface LocalMaintenanceDrainHook {
    /**
     * Request cooperative interruption without waiting. Queued runnables must still run finally.
     */
    void stopAdmission();
  }

  /**
   * Cooperative cancel callback for non-local maintenance processes during table drop preparation.
   */
  @FunctionalInterface
  public interface DropCancelHook {
    /**
     * Issue non-blocking cancellation requests for non-terminal processes blocking a table drop.
     */
    void requestCancel(long tableId, List<TableProcessMeta> nonTerminalProcesses);
  }

  /** Epoch-bound drop verification token issued by {@link #prepareTableDrop(long)}. */
  public static final class DropGuard {
    private final long tableId;
    private final long expectedShardEpoch;
    private final boolean runtimePresent;
    private final long preparedAtMillis;
    private final boolean remoteQuiescentOnly;
    private final AtomicBoolean released;

    public DropGuard(
        long tableId, long expectedShardEpoch, boolean runtimePresent, long preparedAtMillis) {
      this(tableId, expectedShardEpoch, runtimePresent, preparedAtMillis, false, false);
    }

    private DropGuard(
        long tableId,
        long expectedShardEpoch,
        boolean runtimePresent,
        long preparedAtMillis,
        boolean remoteQuiescentOnly,
        boolean trackedHold) {
      Preconditions.checkArgument(tableId > 0L, "tableId must be positive: %s", tableId);
      Preconditions.checkArgument(
          runtimePresent ? expectedShardEpoch >= 0L : expectedShardEpoch == -1L,
          "Invalid shard epoch %s for runtimePresent=%s",
          Long.valueOf(expectedShardEpoch),
          Boolean.valueOf(runtimePresent));
      this.tableId = tableId;
      this.expectedShardEpoch = expectedShardEpoch;
      this.runtimePresent = runtimePresent;
      this.preparedAtMillis = preparedAtMillis;
      this.remoteQuiescentOnly = remoteQuiescentOnly;
      this.released = new AtomicBoolean(!trackedHold);
    }

    public long getTableId() {
      return tableId;
    }

    public long getExpectedShardEpoch() {
      return expectedShardEpoch;
    }

    public boolean isRuntimePresent() {
      return runtimePresent;
    }

    public long getPreparedAtMillis() {
      return preparedAtMillis;
    }

    public boolean isRemoteQuiescentOnly() {
      return remoteQuiescentOnly;
    }

    private boolean markReleased() {
      return released.compareAndSet(false, true);
    }

    @Override
    public boolean equals(Object other) {
      if (this == other) {
        return true;
      }
      if (!(other instanceof DropGuard)) {
        return false;
      }
      DropGuard dropGuard = (DropGuard) other;
      return tableId == dropGuard.tableId
          && expectedShardEpoch == dropGuard.expectedShardEpoch
          && runtimePresent == dropGuard.runtimePresent
          && preparedAtMillis == dropGuard.preparedAtMillis;
    }

    @Override
    public int hashCode() {
      return java.util.Objects.hash(tableId, expectedShardEpoch, runtimePresent, preparedAtMillis);
    }

    @Override
    public String toString() {
      return MoreObjects.toStringHelper(this)
          .add("tableId", tableId)
          .add("expectedShardEpoch", expectedShardEpoch)
          .add("runtimePresent", runtimePresent)
          .add("preparedAtMillis", preparedAtMillis)
          .add("remoteQuiescentOnly", remoteQuiescentOnly)
          .toString();
    }
  }

  public void setDropCancelHook(@Nullable DropCancelHook dropCancelHook) {
    this.dropCancelHook = dropCancelHook;
  }

  @VisibleForTesting
  public void setRemoteDropWaitMillis(long remoteDropWaitMillis) {
    Preconditions.checkArgument(remoteDropWaitMillis >= 0L, "remoteDropWaitMillis must be >= 0");
    this.remoteDropWaitMillis = remoteDropWaitMillis;
  }

  public boolean isClosing() {
    return closing;
  }

  public boolean isTableDropping(long tableId) {
    synchronized (localWorkers) {
      return isTableDroppingLocked(tableId);
    }
  }

  private boolean isTableDroppingLocked(long tableId) {
    return droppingTables.getOrDefault(tableId, 0) > 0;
  }

  private void acquireDropHoldLocked(long tableId) {
    droppingTables.merge(tableId, 1, Integer::sum);
  }

  private void releaseDropHold(long tableId) {
    synchronized (localWorkers) {
      Integer count = droppingTables.get(tableId);
      if (count != null) {
        if (count <= 1) {
          droppingTables.remove(tableId);
        } else {
          droppingTables.put(tableId, count - 1);
        }
      }
    }
  }

  public void releaseDropGuard(@Nullable DropGuard guard) {
    if (guard != null && guard.markReleased()) {
      releaseDropHold(guard.getTableId());
    }
  }

  public void clearDroppingTable(long tableId) {
    releaseDropHold(tableId);
  }

  public void withDropGuard(@Nullable DropGuard guard, Runnable action) {
    java.util.Objects.requireNonNull(action, "action must not be null");
    DropGuard previous = activeDropGuard.get();
    if (guard == null) {
      activeDropGuard.remove();
    } else {
      activeDropGuard.set(guard);
    }
    try {
      action.run();
    } finally {
      if (previous == null) {
        activeDropGuard.remove();
      } else {
        activeDropGuard.set(previous);
      }
    }
  }

  /** Idempotently prepares a table for two-phase safe drop outside any DB transaction. */
  public DropGuard prepareTableDrop(ServerTableIdentifier tableIdentifier) {
    Preconditions.checkNotNull(tableIdentifier, "tableIdentifier must not be null");
    Preconditions.checkNotNull(tableIdentifier.getId(), "tableIdentifier id must not be null");
    return prepareTableDrop(tableIdentifier.getId());
  }

  /**
   * Idempotently prepares {@code tableId} for safe two-phase table drop strictly outside any SQL
   * transaction: blocks new local admission, verifies shard ownership, persists cancel intent,
   * drains in-JVM workers and polls asynchronous cancellations outside transactions, and fails
   * closed if active or unknown lifecycle work remains.
   */
  public DropGuard prepareTableDrop(long tableId) {
    return prepareTableDrop(tableId, Boolean.TRUE.equals(disappearedExternalTableCleanup.get()));
  }

  private DropGuard prepareTableDrop(long tableId, boolean allowQuiescentLeaderRemoteDrop) {
    Preconditions.checkArgument(tableId > 0L, "tableId must be positive: %s", tableId);
    Preconditions.checkState(
        !NestedSqlSession.hasActiveSession(),
        "prepareTableDrop must execute outside SQL transactions");
    LocalWorker worker;
    synchronized (localWorkers) {
      acquireDropHoldLocked(tableId);
      worker = localWorkers.get(tableId);
    }
    boolean keepDroppingMarker = false;
    try {
      TableRuntimeMeta runtimeMeta =
          getAs(TableRuntimeMapper.class, mapper -> mapper.selectRuntime(tableId));
      boolean remoteQuiescentOnly =
          ensureDropShardOwnership(tableId, runtimeMeta, allowQuiescentLeaderRemoteDrop);
      boolean runtimePresent = runtimeMeta != null;
      long expectedShardEpoch = runtimePresent ? runtimeMeta.getShardEpoch() : -1L;

      if (!remoteQuiescentOnly) {
        DropInspection initial = inspectDropStateOutsideTx(tableId);
        if (worker != null || initial.isBlocked()) {
          boolean waitForAsyncCancel =
              persistDropCancelIntent(tableId, expectedShardEpoch, runtimePresent);
          if (worker != null) {
            worker.requestDrain();
          }
          DropCancelHook hook = this.dropCancelHook;
          if (hook != null && !initial.getBlockingProcesses().isEmpty()) {
            try {
              hook.requestCancel(tableId, initial.getBlockingProcesses());
            } catch (RuntimeException failure) {
              LOG.warn("Drop cancel hook failed for table {}", tableId, failure);
            }
          }
          drainBeforeDrop(tableId, worker, hook != null || waitForAsyncCancel);
        }
      }

      synchronized (localWorkers) {
        if (localWorkers.get(tableId) != null) {
          throw new RuntimeStateConflictException(tableId, EpochShardCoordinator.LOCAL_WORKER_KEY);
        }
      }
      DropInspection recheck = inspectDropStateOutsideTx(tableId);
      if (remoteQuiescentOnly) {
        if (!ManagedProcessFinalizer.isStrictlyQuiescent(recheck)) {
          throw new RuntimeStateConflictException(
              tableId,
              recheck.getBlockingStateKey() != null
                  ? recheck.getBlockingStateKey()
                  : TableTransitions.STATE_KEY);
        }
      } else if (recheck.isBlocked()) {
        throw new RuntimeStateConflictException(tableId, recheck.getBlockingStateKey());
      }
      TableRuntimeMeta latestMeta =
          getAs(TableRuntimeMapper.class, mapper -> mapper.selectRuntime(tableId));
      if (runtimePresent != (latestMeta != null)
          || (runtimePresent && latestMeta.getShardEpoch() != expectedShardEpoch)) {
        throw new RuntimeStateConflictException(tableId, "table_runtime");
      }
      DropGuard guard =
          new DropGuard(
              tableId,
              expectedShardEpoch,
              runtimePresent,
              System.currentTimeMillis(),
              remoteQuiescentOnly,
              true);
      keepDroppingMarker = true;
      return guard;
    } finally {
      if (!keepDroppingMarker) {
        releaseDropHold(tableId);
      }
    }
  }

  /**
   * Re-verifies inside the locked drop transaction that no local worker, shard migration, blocking
   * non-terminal process, active lane, version pin, busy checkpoint, or bound/in-flight commit
   * receipt appeared after {@link #prepareTableDrop(long)}.
   */
  public void verifyDropGuardInTransaction(NestedSqlSession session, DropGuard guard) {
    Preconditions.checkNotNull(session, "session must not be null");
    Preconditions.checkNotNull(guard, "guard must not be null");
    long tableId = guard.getTableId();
    synchronized (localWorkers) {
      if (localWorkers.get(tableId) != null) {
        throw new RuntimeStateConflictException(tableId, EpochShardCoordinator.LOCAL_WORKER_KEY);
      }
    }
    TableRuntimeMapper runtimeMapper = getMapper(session, TableRuntimeMapper.class);
    if (guard.isRuntimePresent()) {
      runtimeMapper.lockRuntimeRow(tableId);
      Long actualEpoch = runtimeMapper.selectShardEpoch(tableId);
      if (actualEpoch == null || actualEpoch.longValue() != guard.getExpectedShardEpoch()) {
        throw new RuntimeStateConflictException(tableId, "table_runtime");
      }
    } else if (runtimeMapper.selectShardEpoch(tableId) != null) {
      throw new RuntimeStateConflictException(tableId, "table_runtime");
    }
    if (guard.isRemoteQuiescentOnly()) {
      ManagedProcessFinalizer.verifyStrictlyQuiescentInTransaction(session, tableId);
    } else {
      ManagedProcessFinalizer.verifySafeToDropInTransaction(session, tableId);
    }
  }

  private boolean ensureDropShardOwnership(
      long tableId,
      @Nullable TableRuntimeMeta runtimeMeta,
      boolean allowQuiescentLeaderRemoteDrop) {
    if (!isMasterSlaveMode
        || haContainer == null
        || bucketAssignStore == null
        || runtimeMeta == null) {
      return false;
    }
    String bucketId = runtimeMeta.getBucketId();
    if (bucketId == null || bucketId.trim().isEmpty()) {
      if (!haContainer.hasLeadership()) {
        throw new RuntimeStateConflictException(tableId, "bucket_shard_epoch");
      }
      return false;
    }
    String clusterName = serverConfiguration.getString(AmoroManagementConf.HA_CLUSTER_NAME);
    String localNode = localOwnerNodeKey();
    BucketShardEpochMeta dbAssignment = null;
    for (BucketShardEpochMeta entry : shardCoordinator.getAssignments(clusterName)) {
      if (bucketId.equals(entry.getBucketId())) {
        dbAssignment = entry;
        break;
      }
    }
    if (dbAssignment != null) {
      boolean ownedLocally =
          dbAssignment.getOwnerNodeKey() == null
              ? haContainer.hasLeadership()
              : localNode.equals(dbAssignment.getOwnerNodeKey());
      if (ownedLocally) {
        if (dbAssignment.getShardEpoch() != runtimeMeta.getShardEpoch()) {
          throw new RuntimeStateConflictException(tableId, "bucket_shard_epoch");
        }
        return false;
      }
      if (allowQuiescentLeaderRemoteDrop && canLeaderDisposeQuiescentRemoteTable(tableId)) {
        return true;
      }
      throw new RuntimeStateConflictException(tableId, "bucket_shard_epoch");
    }
    BucketShardEpochMeta loaded = loadedShards.get(tableId);
    if (loaded != null && (!matchesOwnedShard(loaded) || drainingBuckets.contains(bucketId))) {
      throw new RuntimeStateConflictException(tableId, "bucket_shard_epoch");
    }
    if (!ownedShards.isEmpty() && !ownedShards.containsKey(bucketId)) {
      if (allowQuiescentLeaderRemoteDrop && canLeaderDisposeQuiescentRemoteTable(tableId)) {
        return true;
      }
      throw new RuntimeStateConflictException(tableId, "bucket_shard_epoch");
    }
    return false;
  }

  private boolean canLeaderDisposeQuiescentRemoteTable(long tableId) {
    if (!isMasterSlaveMode
        || haContainer == null
        || !haContainer.hasLeadership()
        || tableRuntimeMap.get(tableId) != null
        || loadedShards.get(tableId) != null) {
      return false;
    }
    synchronized (localWorkers) {
      if (localWorkers.get(tableId) != null) {
        return false;
      }
    }
    return ManagedProcessFinalizer.isStrictlyQuiescent(inspectDropStateOutsideTx(tableId));
  }

  private void withDisappearedExternalTableDrop(Runnable action) {
    Boolean previous = disappearedExternalTableCleanup.get();
    disappearedExternalTableCleanup.set(Boolean.TRUE);
    try {
      action.run();
    } finally {
      if (previous == null) {
        disappearedExternalTableCleanup.remove();
      } else {
        disappearedExternalTableCleanup.set(previous);
      }
    }
  }

  private DropInspection inspectDropStateOutsideTx(long tableId) {
    try (NestedSqlSession session = beginSession()) {
      return ManagedProcessFinalizer.inspectDropBlockers(session, tableId);
    }
  }

  private boolean persistDropCancelIntent(
      long tableId, long expectedShardEpoch, boolean runtimePresent) {
    boolean[] waitForAsync = new boolean[] {false};
    doAsTransaction(
        () -> {
          try (NestedSqlSession session = beginSession()) {
            TableRuntimeMapper runtimeMapper = getMapper(session, TableRuntimeMapper.class);
            if (runtimePresent) {
              runtimeMapper.lockRuntimeRow(tableId);
              Long actualEpoch = runtimeMapper.selectShardEpoch(tableId);
              if (actualEpoch == null || actualEpoch.longValue() != expectedShardEpoch) {
                throw new RuntimeStateConflictException(tableId, "table_runtime");
              }
            } else if (runtimeMapper.selectRuntime(tableId) != null) {
              throw new RuntimeStateConflictException(tableId, "table_runtime");
            }
            DropInspection inspection =
                ManagedProcessFinalizer.inspectDropBlockers(session, tableId);
            LifecycleCheckpoint checkpoint = inspection.getCheckpoint();
            if (checkpoint != null
                && !checkpoint.isCancelRequested()
                && (checkpoint.getPhase().isBusy() || checkpoint.getProcessId() > 0L)) {
              TableRuntimeState rawState =
                  runtimeMapper.getCurrentState(tableId, TableTransitions.STATE_KEY);
              if (rawState != null) {
                int updated =
                    runtimeMapper.setStateValueIfVersion(
                        tableId,
                        TableTransitions.STATE_KEY,
                        rawState.getStateVersion(),
                        checkpoint.withCancelRequested(true).encode());
                if (updated == 1) {
                  waitForAsync[0] = true;
                }
              }
            }
            if (checkpoint != null
                && (checkpoint.isCancelRequested()
                    || checkpoint.getPhase().isCommitPhase()
                    || checkpoint.getPhase() == ControlPhase.DRAINING)) {
              waitForAsync[0] = true;
            }
            CommitReceipt receipt = inspection.getReceipt();
            if (receipt != null
                && (receipt.isInFlight() || receipt.getState() == CommitReceipt.State.COMMITTED)) {
              waitForAsync[0] = true;
            }
            TableProcessMapper processMapper = getMapper(session, TableProcessMapper.class);
            for (TableProcessMeta process : inspection.getBlockingProcesses()) {
              ProcessStatus status = process.getStatus();
              if (status == ProcessStatus.CANCELING) {
                waitForAsync[0] = true;
                continue;
              }
              if (status != ProcessStatus.PENDING
                  && status != ProcessStatus.SUBMITTED
                  && status != ProcessStatus.RUNNING) {
                continue;
              }
              if (status == ProcessStatus.PENDING
                  && checkpoint != null
                  && !checkpoint.isLegacyRecoveryBarrierActive()
                  && checkpoint.getProcessId() == process.getProcessId()
                  && (ProcessRecoveryEvidence.PREPARED.equals(checkpoint.getRemoteSubmitState())
                      || ProcessRecoveryEvidence.DISPATCHING.equals(
                          checkpoint.getRemoteSubmitState()))
                  && process.normalizedExternalProcessIdentifier() == null) {
                continue;
              }
              String failMessage =
                  process.getFailMessage() == null || process.getFailMessage().trim().isEmpty()
                      ? "Table drop requested"
                      : process.getFailMessage();
              int updated =
                  processMapper.updateProcessIfVersion(
                      tableId,
                      process.getProcessId(),
                      process.getExternalProcessIdentifier(),
                      ProcessStatus.CANCELING,
                      "canceling",
                      process.getRetryNumber(),
                      0L,
                      failMessage,
                      process.getProcessParameters(),
                      process.getSummary(),
                      process.getStateVersion());
              if (updated == 1) {
                waitForAsync[0] = true;
              }
            }
          }
        });
    return waitForAsync[0];
  }

  private void drainBeforeDrop(
      long tableId, @Nullable LocalWorker worker, boolean waitForAsyncCancel) {
    long now = System.nanoTime();
    long localDeadline = now + TimeUnit.MILLISECONDS.toNanos(Math.max(0L, drainTimeoutMillis));
    if (worker != null) {
      try {
        worker.exit.get(Math.max(0L, localDeadline - System.nanoTime()), TimeUnit.NANOSECONDS);
      } catch (TimeoutException timeout) {
        LOG.warn(
            "Timed out waiting {} ms for local maintenance exit before dropping table {}",
            drainTimeoutMillis,
            tableId);
      } catch (InterruptedException interrupted) {
        Thread.currentThread().interrupt();
        throw new RuntimeStateConflictException(tableId, EpochShardCoordinator.LOCAL_WORKER_KEY);
      } catch (Exception failure) {
        LOG.warn("Failed waiting for local maintenance exit on table {}", tableId, failure);
      }
    }
    if (!waitForAsyncCancel) {
      return;
    }
    long remoteWindowMs =
        Math.min(Math.max(0L, drainTimeoutMillis), Math.max(0L, remoteDropWaitMillis));
    long remoteDeadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(remoteWindowMs);
    int pollCount = 0;
    while (System.nanoTime() < remoteDeadline && inspectDropStateOutsideTx(tableId).isBlocked()) {
      if (pollCount % 2 == 0) {
        TableRuntime runtime = tableRuntimeMap.get(tableId);
        if (runtime instanceof DefaultTableRuntime && headHandler != null) {
          headHandler.fireStatusChanged(
              runtime, ((DefaultTableRuntime) runtime).getOptimizingStatus());
        }
      }
      pollCount++;
      long remainingMs = TimeUnit.NANOSECONDS.toMillis(remoteDeadline - System.nanoTime());
      if (remainingMs <= 0L) {
        break;
      }
      try {
        Thread.sleep(Math.min(15L, remainingMs));
      } catch (InterruptedException interrupted) {
        Thread.currentThread().interrupt();
        throw new RuntimeStateConflictException(tableId, "table_process");
      }
    }
  }

  /** Register in the admission transaction after the local checkpoint and before dispatch. */
  public LocalWorker registerLocalWorker(
      NestedSqlSession session,
      long tableId,
      long processId,
      long epoch,
      LocalMaintenanceDrainHook hook) {
    LocalExitReceipt binding = shardCoordinator.bindLocalWorker(session, tableId, processId, epoch);
    if (!binding.ownerNodeKey.equals(localOwnerNodeKey())
        || !binding.ownerIncarnationId.equals(LOCAL_INCARNATION_ID)) {
      throw new RuntimeStateConflictException(tableId, EpochShardCoordinator.LOCAL_WORKER_KEY);
    }
    synchronized (localWorkers) {
      BucketShardEpochMeta shard = loadedShards.get(tableId);
      if (closing
          || isTableDroppingLocked(tableId)
          || (isMasterSlaveMode
              && bucketAssignStore != null
              && (shard == null
                  || shard.getShardEpoch() != epoch
                  || drainingBuckets.contains(shard.getBucketId())
                  || !matchesOwnedShard(shard)))) {
        throw new RuntimeStateConflictException(tableId, EpochShardCoordinator.LOCAL_WORKER_KEY);
      }
      LocalWorker worker = new LocalWorker(binding, shard, hook);
      if (localWorkers.putIfAbsent(tableId, worker) != null) {
        throw new RuntimeStateConflictException(tableId, EpochShardCoordinator.LOCAL_WORKER_KEY);
      }
      session.afterRollback(worker::retire);
      return worker;
    }
  }

  /** A submission is tracked until finally, independently of cancellation and runtime detach. */
  public final class LocalWorker {
    private final LocalExitReceipt binding;
    private final BucketShardEpochMeta shard;
    private final LocalMaintenanceDrainHook hook;
    private final AtomicBoolean draining = new AtomicBoolean();
    private final AtomicBoolean finished = new AtomicBoolean();
    private final CompletableFuture<Void> exit = new CompletableFuture<>();

    private LocalWorker(
        LocalExitReceipt binding, BucketShardEpochMeta shard, LocalMaintenanceDrainHook hook) {
      this.binding = binding;
      this.shard = shard;
      this.hook = java.util.Objects.requireNonNull(hook, "hook");
    }

    /** Call from the dequeued worker immediately before starting storage I/O. */
    public boolean canStart() {
      requireOutsideTransaction();
      if (shard != null) {
        try {
          if (!bucketAssignStore
                  .getAssignments(haContainer.getOptimizingServiceServerInfo())
                  .contains(shard.getBucketId())
              || !shardCoordinator.verifyNodeOwnsBucket(
                  shard.getClusterName(),
                  shard.getBucketId(),
                  binding.ownerNodeKey,
                  binding.oldEpoch)) {
            return false;
          }
        } catch (Exception unavailable) {
          LOG.warn("Cannot verify admission for table {}", binding.tableId, unavailable);
          return false;
        }
      }
      synchronized (localWorkers) {
        return !closing
            && !isTableDroppingLocked(binding.tableId)
            && !draining.get()
            && !finished.get()
            && (shard == null
                || (matchesOwnedShard(shard) && !drainingBuckets.contains(shard.getBucketId())))
            && localWorkers.get(binding.tableId) == this;
      }
    }

    private void requestDrain() {
      if (!finished.get() && draining.compareAndSet(false, true)) {
        try {
          hook.stopAdmission();
        } catch (RuntimeException failure) {
          LOG.warn("Failed to interrupt local worker for table {}", binding.tableId, failure);
        }
      }
    }

    /** Invoke only from the worker's outermost finally, even after timeout or loss of ownership. */
    public void exited() {
      requireOutsideTransaction();
      if (finished.compareAndSet(false, true)) {
        // Cooperative cancellation must not interrupt the final JDBC acknowledgement.
        boolean interrupted = Thread.interrupted();
        try {
          deliver(binding.exitedAt(System.currentTimeMillis()), 1);
        } finally {
          if (interrupted) {
            Thread.currentThread().interrupt();
          }
        }
      }
    }

    private void deliver(LocalExitReceipt receipt, int delaySeconds) {
      try {
        shardCoordinator.recordLocalExit(receipt);
        retire();
      } catch (RuntimeException failure) {
        // One retry at a time per tracked worker. Never change the original exit timestamp.
        LOG.warn("Cannot persist worker exit for table {}", binding.tableId, failure);
        try {
          tableExplorerScheduler.schedule(
              () -> deliver(receipt, Math.min(30, delaySeconds * 2)),
              delaySeconds,
              TimeUnit.SECONDS);
        } catch (RejectedExecutionException shutdown) {
          LOG.warn(
              "Worker exit could not be confirmed before shutdown for table {}", binding.tableId);
        }
      }
    }

    private void retire() {
      localWorkers.remove(binding.tableId, this);
      exit.complete(null);
    }
  }

  /** Recover a late worker exit from the shared database, including on a different AMS node. */
  public boolean consumeLocalExit(
      long tableId,
      long processId,
      long newEpoch,
      BiConsumer<NestedSqlSession, LifecycleCheckpoint> converge) {
    requireOutsideTransaction();
    BucketShardEpochMeta shard = loadedShards.get(tableId);
    if (closing
        || shard == null
        || shard.getShardEpoch() != newEpoch
        || !matchesOwnedShard(shard)
        || !shardCoordinator.verifyNodeOwnsBucket(
            shard.getClusterName(), shard.getBucketId(), localOwnerNodeKey(), newEpoch)) {
      return false;
    }
    return shardCoordinator.consumeLocalExit(tableId, processId, newEpoch, converge);
  }

  private static void requireOutsideTransaction() {
    if (NestedSqlSession.hasActiveSession()) {
      throw new IllegalStateException("Local maintenance drain cannot run in a SQL transaction");
    }
  }

  private void pollDrainIntent() {
    if (closing || localWorkers.isEmpty()) {
      return;
    }
    try {
      Set<String> revoked = new HashSet<>(ownedShards.keySet());
      revoked.removeAll(
          bucketAssignStore.getAssignments(haContainer.getOptimizingServiceServerInfo()));
      if (!revoked.isEmpty()) {
        requestDrains(revoked, false);
      }
    } catch (Exception unavailable) {
      LOG.warn("Cannot read local maintenance drain requests", unavailable);
    }
  }

  private List<LocalWorker> requestDrains(Set<String> buckets, boolean shutdown) {
    requireOutsideTransaction();
    List<LocalWorker> workers = new ArrayList<>();
    synchronized (localWorkers) {
      drainingBuckets.addAll(buckets);
      for (LocalWorker worker : localWorkers.values()) {
        if (shutdown || (worker.shard != null && buckets.contains(worker.shard.getBucketId()))) {
          workers.add(worker);
        }
      }
    }
    workers.forEach(LocalWorker::requestDrain);
    return workers;
  }

  /** All outgoing buckets share one deadline. No session survives a wait or a polling interval. */
  private void drainLocalMaintenance(Set<String> buckets, boolean shutdown) throws Exception {
    long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(drainTimeoutMillis);
    List<LocalWorker> workers = requestDrains(buckets, shutdown);
    try {
      for (LocalWorker worker : workers) {
        worker.exit.get(Math.max(0L, deadline - System.nanoTime()), TimeUnit.NANOSECONDS);
      }
      // The assignment store is the cross-process drain intent. Remote owners acknowledge it by
      // retiring their pending slots in the same transaction as their graceful-release flag.
      while (!shutdown
          && haContainer.hasLeadership()
          && shardCoordinator.hasPendingWorkers(buckets)) {
        long remaining = deadline - System.nanoTime();
        if (remaining <= 0) {
          throw new TimeoutException();
        }
        TimeUnit.NANOSECONDS.sleep(Math.min(remaining, TimeUnit.MILLISECONDS.toNanos(200)));
      }
    } catch (TimeoutException timeout) {
      LOG.warn(
          "Local maintenance drain timed out after {} ms. Unverified slots remain held",
          drainTimeoutMillis);
    }
  }

  private Map<String, Set<String>> requestedOwners() throws Exception {
    Map<String, Set<String>> requested = new HashMap<>();
    bucketAssignStore
        .getAllAssignments()
        .forEach(
            (server, buckets) ->
                buckets.forEach(
                    bucket ->
                        requested
                            .computeIfAbsent(bucket, k -> new HashSet<>())
                            .add(nodeKey(server))));
    return requested;
  }

  private void refreshOwnedShards() throws Exception {
    String clusterName = serverConfiguration.getString(AmoroManagementConf.HA_CLUSTER_NAME);
    AmsServerInfo node = haContainer.getOptimizingServiceServerInfo();
    if (node == null) {
      return;
    }
    String localNodeKey = nodeKey(node);
    List<BucketShardEpochMeta> current = shardCoordinator.getAssignments(clusterName);
    if (haContainer.hasLeadership()) {
      Map<String, Set<String>> requested = requestedOwners();
      Set<String> outgoing = new HashSet<>();
      for (BucketShardEpochMeta shard : current) {
        Set<String> targets = requested.getOrDefault(shard.getBucketId(), Collections.emptySet());
        if (shard.getOwnerNodeKey() != null
            && targets.size() <= 1
            && !targets.contains(shard.getOwnerNodeKey())) {
          outgoing.add(shard.getBucketId());
        }
      }
      if (!outgoing.isEmpty()) {
        // Phase one. Even the leader can be the old owner. Wait before acquiring any lease.
        drainLocalMaintenance(outgoing, false);
        Map<String, Set<String>> latest = requestedOwners();
        // A reassignment during the wait requires a fresh drain decision on the next sync.
        outgoing.removeIf(bucket -> !Objects.equal(requested.get(bucket), latest.get(bucket)));
      }
      Map<String, BucketShardEpochMeta> byBucket =
          current.stream()
              .collect(Collectors.toMap(BucketShardEpochMeta::getBucketId, Function.identity()));
      Set<String> buckets = new HashSet<>(byBucket.keySet());
      buckets.addAll(requested.keySet());
      for (String bucket : buckets) {
        BucketShardEpochMeta assignment = byBucket.get(bucket);
        String owner = assignment == null ? null : assignment.getOwnerNodeKey();
        Set<String> candidates = requested.getOrDefault(bucket, Collections.emptySet());
        // The legacy store publishes assignments one node at a time. Keep the existing owner
        // during an overlapping write and hand off once the new assignment is unambiguous.
        if (candidates.size() > 1) {
          continue;
        }
        String nextOwner = candidates.isEmpty() ? null : candidates.iterator().next();
        if (!closing
            && !Objects.equal(owner, nextOwner)
            && (owner == null || outgoing.contains(bucket))) {
          // Phase two. The lease lock and the owner/epoch CAS share one short SQL transaction.
          Runnable handoff =
              () ->
                  shardCoordinator.transferBucket(
                      clusterName,
                      bucket,
                      owner,
                      nextOwner,
                      assignment == null ? 0 : assignment.getShardEpoch());
          if (haContainer instanceof DataBaseHighAvailabilityContainer) {
            ((DataBaseHighAvailabilityContainer) haContainer).runIfLeaseOwned(handoff);
          } else if (haContainer.hasLeadership()) {
            handoff.run();
          }
        }
      }
      current = shardCoordinator.getAssignments(clusterName);
    } else {
      pollDrainIntent();
    }

    Set<String> locallyAssigned = new HashSet<>(bucketAssignStore.getAssignments(node));
    ownedShards =
        current.stream()
            .filter(shard -> locallyAssigned.contains(shard.getBucketId()))
            .filter(shard -> localNodeKey.equals(shard.getOwnerNodeKey()))
            .collect(Collectors.toMap(BucketShardEpochMeta::getBucketId, Function.identity()));
    assignedBucketIds = new ArrayList<>(ownedShards.keySet());
    synchronized (localWorkers) {
      drainingBuckets.clear();
    }
  }

  public Collection<TableRuntime> localTableRuntimes() {
    return Collections.unmodifiableCollection(tableRuntimeMap.values());
  }

  /** Checks the loaded incarnation against the authoritative bucket owner and epoch. */
  public boolean ownsCurrentShard(TableRuntime runtime) {
    if (!isCurrentRuntime(runtime)) {
      return false;
    }
    BucketShardEpochMeta shard = loadedShards.get(runtime.getTableIdentifier().getId());
    if (shard == null || !matchesOwnedShard(shard)) {
      return false;
    }
    return shardCoordinator.verifyNodeOwnsBucket(
            shard.getClusterName(),
            shard.getBucketId(),
            shard.getOwnerNodeKey(),
            shard.getShardEpoch())
        && isCurrentRuntime(runtime);
  }

  private boolean matchesOwnedShard(BucketShardEpochMeta loaded) {
    BucketShardEpochMeta current = ownedShards.get(loaded.getBucketId());
    return current != null && current.getShardEpoch() == loaded.getShardEpoch();
  }

  /** Reconcile local tables with the active bucket epochs, including an empty assignment. */
  @VisibleForTesting
  synchronized void syncBucketTables() {
    if (closing || !isMasterSlaveMode || haContainer == null || bucketAssignStore == null) {
      return;
    }
    try {
      refreshOwnedShards();
      if (closing) {
        return;
      }
      Set<Long> unseen = new HashSet<>(tableRuntimeMap.keySet());
      for (Long tableId : unseen) {
        BucketShardEpochMeta loaded = loadedShards.get(tableId);
        if (loaded == null || !matchesOwnedShard(loaded)) {
          unloadMigratedTable(tableId);
        }
      }

      List<String> buckets = new ArrayList<>(ownedShards.keySet());
      long afterId = 0;
      while (!buckets.isEmpty()) {
        long cursor = afterId;
        List<TableRuntimeMeta> page =
            getAs(
                TableRuntimeMapper.class,
                mapper ->
                    mapper.selectRuntimesByBucketIdsAfterId(
                        buckets, false, cursor, EpochShardCoordinator.PAGE_SIZE));
        page.forEach(meta -> unseen.remove(meta.getTableId()));
        loadBucketPage(page);
        if (page.size() < EpochShardCoordinator.PAGE_SIZE) {
          break;
        }
        afterId = page.get(page.size() - 1).getTableId();
      }
      unseen.forEach(this::unloadMigratedTable);
    } catch (InterruptedException interrupted) {
      Thread.currentThread().interrupt();
      LOG.warn("Interrupted before shard handoff", interrupted);
    } catch (Exception e) {
      PersistenceFailureReporter.record(PersistenceFailureReporter.Phase.STATEMENT, e);
      LOG.error("Error during bucket table sync", e);
    }
  }

  private void loadBucketPage(List<TableRuntimeMeta> page) {
    List<Long> missingIds =
        page.stream()
            .map(TableRuntimeMeta::getTableId)
            .filter(id -> !tableRuntimeMap.containsKey(id))
            .collect(Collectors.toList());
    if (missingIds.isEmpty()) {
      return;
    }

    Map<Long, ServerTableIdentifier> identifiers =
        getAs(TableMetaMapper.class, mapper -> mapper.selectTableIdentifiers(missingIds)).stream()
            .collect(Collectors.toMap(ServerTableIdentifier::getId, Function.identity()));
    Map<Long, List<TableRuntimeState>> states =
        getAs(TableRuntimeMapper.class, mapper -> mapper.selectStatesByTableIds(missingIds))
            .stream()
            .filter(DefaultTableService::isRuntimeState)
            .collect(Collectors.groupingBy(TableRuntimeState::getTableId));

    for (TableRuntimeMeta meta : page) {
      Long tableId = meta.getTableId();
      ServerTableIdentifier identifier = identifiers.get(tableId);
      if (identifier == null) {
        continue;
      }

      BucketShardEpochMeta shard = ownedShards.get(meta.getBucketId());
      TableRuntimeMeta aligned = meta;
      if (meta.getShardEpoch() != shard.getShardEpoch()) {
        if (!shardCoordinator.alignRuntimeEpoch(meta, shard.getShardEpoch())) {
          continue;
        }
        aligned = getAs(TableRuntimeMapper.class, mapper -> mapper.selectRuntime(tableId));
        if (aligned == null || aligned.getShardEpoch() != shard.getShardEpoch()) {
          continue;
        }
      }
      try {
        loadBucketRuntime(
            identifier, aligned, states.getOrDefault(tableId, Collections.emptyList()), shard);
      } catch (RuntimeException e) {
        LOG.warn(
            "Failed to load table {} for bucket {}; will retry on the next sync",
            identifier,
            shard.getBucketId(),
            e);
      }
    }
  }

  private void loadBucketRuntime(
      ServerTableIdentifier identifier,
      TableRuntimeMeta meta,
      List<TableRuntimeState> states,
      BucketShardEpochMeta shard) {
    boolean notify = headHandler != null && isInitialized();
    AmoroTable<?> table = notify ? loadTable(identifier) : null;
    if (notify && table == null) {
      LOG.warn("No catalog table found for {}; will retry on the next sync", identifier);
      return;
    }
    Optional<TableRuntime> created = createTableRuntime(identifier, meta, states);
    if (!created.isPresent()) {
      return;
    }

    Long tableId = meta.getTableId();
    TableRuntime runtime = created.get();
    // Handlers check local membership and shard ownership before adopting a table.
    loadedShards.put(tableId, shard);
    tableRuntimeMap.put(tableId, runtime);
    try {
      runtime.registerMetric(MetricManager.getInstance().getGlobalRegistry());
      selfOptimizingTableMetrics.register(runtime);
      if (notify) {
        headHandler.fireTableAdded(table, runtime);
      }
    } catch (RuntimeException e) {
      detachBucketRuntime(tableId, runtime);
      throw e;
    }
  }

  private void unloadMigratedTable(Long tableId) {
    TableRuntime runtime = tableRuntimeMap.get(tableId);
    if (runtime != null) {
      detachBucketRuntime(tableId, runtime);
      LOG.info("Unloaded table {} runtime after bucket migration", tableId);
    }
  }

  private void detachBucketRuntime(Long tableId, TableRuntime runtime) {
    if (!tableRuntimeMap.remove(tableId, runtime)) {
      return;
    }
    loadedShards.remove(tableId);
    try {
      if (headHandler != null) {
        headHandler.fireTableRemoved(runtime, TableRemovalCause.SHARD_MIGRATED);
      }
    } catch (RuntimeException e) {
      LOG.warn("Failed to detach handlers for table {}", tableId, e);
    } finally {
      try {
        runtime.unregisterMetric();
      } catch (RuntimeException e) {
        LOG.warn("Failed to unregister metrics for table {}", tableId, e);
      }
    }
  }

  /**
   * Selects the bucket with the fewest assigned tables using a min-heap.
   *
   * <p><b>Must be called while holding {@code bucketAssignLock}.</b> The method merges committed DB
   * counts with {@code pendingBucketAssignments} (reservations made in the current exploration
   * cycle whose DB writes may not yet be committed) so that concurrent callers within the same
   * cycle always see each other's reservations and never select the same bucket.
   */
  private String assignBucketIdForTable() {
    try {
      List<BucketIdCount> bucketIdCounts =
          getAs(
              TableRuntimeMapper.class,
              (TableRuntimeMapper mapper) -> mapper.countTablesByBucketId());

      int bucketIdTotalCount =
          serverConfiguration.getInteger(AmoroManagementConf.HA_BUCKET_ID_TOTAL_COUNT);
      Map<String, Integer> bucketTableCount = new HashMap<>();
      for (int i = 1; i <= bucketIdTotalCount; i++) {
        bucketTableCount.put(String.valueOf(i), 0);
      }

      for (BucketIdCount bucketIdCount : bucketIdCounts) {
        String bucketId = bucketIdCount.getBucketId();
        if (bucketId != null && !bucketId.trim().isEmpty()) {
          bucketTableCount.put(bucketId, bucketIdCount.getCount());
        }
      }

      // Overlay in-memory reservations from this exploration cycle: these writes may not yet be
      // committed to the DB, so the DB count alone would be stale for concurrent callers.
      pendingBucketAssignments.forEach(
          (bucket, pending) -> bucketTableCount.merge(bucket, pending, Integer::sum));

      PriorityQueue<Map.Entry<String, Integer>> minHeap =
          new PriorityQueue<>(
              Comparator.<Map.Entry<String, Integer>>comparingInt(Map.Entry::getValue)
                  .thenComparingInt(e -> Integer.parseInt(e.getKey())));

      for (Map.Entry<String, Integer> entry : bucketTableCount.entrySet()) {
        minHeap.offer(new AbstractMap.SimpleEntry<>(entry.getKey(), entry.getValue()));
      }

      if (!minHeap.isEmpty()) {
        Map.Entry<String, Integer> selected = minHeap.poll();
        String assignedBucketId = selected.getKey();
        // Record reservation immediately so the next caller (within the same lock-cycle) sees it.
        pendingBucketAssignments.merge(assignedBucketId, 1, Integer::sum);
        LOG.debug(
            "Assigned bucketId {} to new table (effective count: {})",
            assignedBucketId,
            selected.getValue());
        return assignedBucketId;
      }
    } catch (Exception e) {
      LOG.error("Failed to assign bucketId for table", e);
    }
    return null;
  }

  @VisibleForTesting
  void exploreTableRuntimes() {
    // In master-slave mode (fully wired), only leader node should explore table runtimes
    if (isMasterSlaveMode
        && haContainer != null
        && bucketAssignStore != null
        && !haContainer.hasLeadership()) {
      LOG.debug("Not the leader node in master-slave mode, skip exploring table runtimes");
      return;
    }
    if (!isInitialized()) {
      throw new IllegalStateException("TableService is not initialized");
    }
    long start = System.currentTimeMillis();
    // Reset the in-memory pending map so the new cycle starts from committed DB state.
    synchronized (bucketAssignLock) {
      pendingBucketAssignments.clear();
    }
    List<ServerCatalog> externalCatalogs = catalogManager.getServerCatalogs();
    List<String> externalCatalogNames =
        externalCatalogs.stream().map(ServerCatalog::name).collect(Collectors.toList());
    LOG.info("Syncing server catalogs: {}", String.join(",", externalCatalogNames));
    for (ServerCatalog serverCatalog : externalCatalogs) {
      try {
        if (serverCatalog.isInternal()) {
          exploreInternalCatalog((InternalCatalog) serverCatalog);
        } else {
          exploreExternalCatalog((ExternalCatalog) serverCatalog);
        }
      } catch (Throwable e) {
        LOG.error(
            "TableExplorer error when explore table runtimes for catalog:{}",
            serverCatalog.name(),
            e);
      }
    }

    // Clear TableRuntime objects that do not correspond to a catalog.
    // This scenario is mainly due to the fact that TableRuntime objects were not cleaned up in a
    // timely manner during the process of dropping the catalog due to concurrency considerations.
    // It is permissible to have some erroneous states in the middle, as long as the final data is
    // consistent.
    // In master-slave mode, only clean up tables assigned to this node
    // Exploration can overlap catalog creation, so refresh the catalog list before disposing
    // runtimes that may have been added after the initial catalog snapshot.
    Set<String> catalogNames =
        catalogManager.listCatalogMetas().stream()
            .map(CatalogMeta::getCatalogName)
            .collect(Collectors.toSet());
    for (TableRuntime tableRuntime : tableRuntimeMap.values()) {
      if (!catalogNames.contains(tableRuntime.getTableIdentifier().getCatalog())) {
        // In master-slave mode, only dispose tables assigned to this node
        if (isMasterSlaveMode && haContainer != null && bucketAssignStore != null) {
          try {
            TableRuntimeMeta meta =
                getAs(
                    TableRuntimeMapper.class,
                    mapper -> mapper.selectRuntime(tableRuntime.getTableIdentifier().getId()));
            if (meta != null && meta.getBucketId() != null) {
              if (!assignedBucketIds.contains(meta.getBucketId())) {
                // Not assigned to this node, skip
                continue;
              }
            }
          } catch (Exception e) {
            LOG.warn("Failed to check bucketId for table {}", tableRuntime.getTableIdentifier(), e);
          }
        }
        disposeTableSafelyDuringExplore(tableRuntime.getTableIdentifier());
      }
    }

    long end = System.currentTimeMillis();
    LOG.info("Syncing external catalogs took {} ms.", end - start);
  }

  @VisibleForTesting
  public void exploreExternalCatalog(ExternalCatalog externalCatalog) {
    final List<CompletableFuture<Set<TableIdentity>>> tableIdentifiersFutures =
        Lists.newArrayList();
    externalCatalog
        .listDatabases()
        .forEach(
            database -> {
              try {
                tableIdentifiersFutures.add(
                    CompletableFuture.supplyAsync(
                            () ->
                                externalCatalog.listTables(database).stream()
                                    .map(TableIdentity::new)
                                    .collect(Collectors.toSet()),
                            tableExplorerExecutors)
                        .exceptionally(
                            ex -> {
                              LOG.error(
                                  "TableExplorer list tables in database {} error", database, ex);
                              throw new RuntimeException(ex);
                            }));
              } catch (RejectedExecutionException e) {
                LOG.error(
                    "The queue of table explorer is full, please increase the queue size or thread count.");
              }
            });
    Set<TableIdentity> tableIdentifiers =
        tableIdentifiersFutures.stream()
            .map(CompletableFuture::join)
            .reduce(
                (a, b) -> {
                  a.addAll(b);
                  return a;
                })
            .orElse(Sets.newHashSet());
    LOG.info(
        "Loaded {} tables from external catalog {}.",
        tableIdentifiers.size(),
        externalCatalog.name());
    Map<TableIdentity, ServerTableIdentifier> serverTableIdentifiers =
        getAs(
                TableMetaMapper.class,
                mapper -> mapper.selectTableIdentifiersByCatalog(externalCatalog.name()))
            .stream()
            .collect(Collectors.toMap(TableIdentity::new, tableIdentifier -> tableIdentifier));
    LOG.info(
        "Loaded {} tables from Amoro server catalog {}.",
        serverTableIdentifiers.size(),
        externalCatalog.name());
    final List<CompletableFuture<Void>> taskFutures = Lists.newArrayList();
    Sets.difference(tableIdentifiers, serverTableIdentifiers.keySet())
        .forEach(
            tableIdentity -> {
              try {
                taskFutures.add(
                    CompletableFuture.runAsync(
                        () -> {
                          try {
                            syncTable(externalCatalog, tableIdentity);
                          } catch (Exception e) {
                            LOG.error(
                                "TableExplorer sync table {} error", tableIdentity.toString(), e);
                          }
                        },
                        tableExplorerExecutors));
              } catch (RejectedExecutionException e) {
                LOG.error(
                    "The queue of table explorer is full, please increase the queue size or thread count.");
              }
            });
    Sets.difference(serverTableIdentifiers.keySet(), tableIdentifiers)
        .forEach(
            tableIdentity -> {
              try {
                taskFutures.add(
                    CompletableFuture.runAsync(
                        () -> {
                          try {
                            withDisappearedExternalTableDrop(
                                () -> disposeTable(serverTableIdentifiers.get(tableIdentity)));
                          } catch (RuntimeStateConflictException deferred) {
                            LOG.warn(
                                "TableExplorer deferred disposal of disappeared table {} due to active lifecycle work: {}",
                                tableIdentity,
                                deferred.getMessage());
                          } catch (Exception e) {
                            LOG.error(
                                "TableExplorer dispose table {} error",
                                tableIdentity.toString(),
                                e);
                          }
                        },
                        tableExplorerExecutors));
              } catch (RejectedExecutionException e) {
                LOG.error(
                    "The queue of table explorer is full, please increase the queue size or thread count.");
              }
            });
    // Handle tables that exist in table_identifier but don't have TableRuntime in memory.
    // This ensures tables that were synced before TableRuntime support was added get their runtime
    // created.
    Set<ServerTableIdentifier> tablesWithoutRuntime =
        serverTableIdentifiers.values().stream()
            .filter(id -> !tableRuntimeMap.containsKey(id.getId()))
            .filter(id -> tableIdentifiers.contains(new TableIdentity(id)))
            .collect(Collectors.toSet());

    if (!tablesWithoutRuntime.isEmpty()) {
      LOG.info(
          "Found {} tables in catalog {} without TableRuntime, creating runtimes for them.",
          tablesWithoutRuntime.size(),
          externalCatalog.name());
      tablesWithoutRuntime.forEach(
          tableIdentifier -> {
            try {
              taskFutures.add(
                  CompletableFuture.runAsync(
                      () -> {
                        try {
                          triggerTableAdded(externalCatalog, tableIdentifier);
                        } catch (Exception e) {
                          LOG.error(
                              "TableExplorer sync table runtime {} error",
                              tableIdentifier.toString(),
                              e);
                        }
                      },
                      tableExplorerExecutors));
            } catch (RejectedExecutionException e) {
              LOG.error(
                  "The queue of table explorer is full, please increase the queue size or thread count.");
            }
          });
    }

    taskFutures.forEach(CompletableFuture::join);

    // In master-slave mode, historical tables already registered in Amoro DB may have a null
    // bucket_id if they predate the master-slave feature. Unlike new tables (handled above via
    // syncTable), these tables are already in serverTableIdentifiers and are skipped by the
    // Sets.difference logic. We must explicitly iterate over them here so the leader can assign
    // bucket IDs, mirroring the behaviour of exploreInternalCatalog.
    serverTableIdentifiers.values().stream()
        .filter(i -> !tableRuntimeMap.containsKey(i.getId()))
        .filter(i -> tableIdentifiers.contains(new TableIdentity(i)))
        .forEach(
            i -> {
              try {
                triggerTableAdded(externalCatalog, i);
              } catch (Exception e) {
                LOG.error("TableExplorer failed to assign bucketId for existing table {}", i, e);
              }
            });
  }

  private void exploreInternalCatalog(InternalCatalog internalCatalog) {
    LOG.info("Start explore internal catalog {}", internalCatalog.name());
    List<ServerTableIdentifier> identifiers =
        getAs(
            TableMetaMapper.class, m -> m.selectTableIdentifiersByCatalog(internalCatalog.name()));
    AtomicInteger addedCount = new AtomicInteger();
    identifiers.stream()
        .filter(i -> !tableRuntimeMap.containsKey(i.getId()))
        .peek(
            i ->
                LOG.info(
                    "Found new table {} in internal catalog {}, create table runtime for it.",
                    i,
                    internalCatalog.name()))
        .peek(i -> addedCount.incrementAndGet())
        .forEach(i -> triggerTableAdded(internalCatalog, i));

    Set<Long> tableIds =
        identifiers.stream().map(ServerTableIdentifier::getId).collect(Collectors.toSet());
    Set<ServerTableIdentifier> tablesToBeDisposed = Sets.newHashSet();
    tableRuntimeMap.forEach(
        (id, tableRuntime) -> {
          if (tableRuntime.getTableIdentifier().getCatalog().equals(internalCatalog.name())) {
            if (!tableIds.contains(id)) {
              LOG.info(
                  "Found table {} in internal catalog {} is removed, dispose table runtime for it.",
                  id,
                  internalCatalog.name());
              tablesToBeDisposed.add(tableRuntime.getTableIdentifier());
            }
          }
        });
    int disposedCount = 0;
    for (ServerTableIdentifier tableToBeDisposed : tablesToBeDisposed) {
      if (disposeTableSafelyDuringExplore(tableToBeDisposed)) {
        disposedCount++;
      }
    }
    LOG.info(
        "Explore internal catalog {} finished, {} tables are added, {} tables are disposed.",
        internalCatalog.name(),
        addedCount.get(),
        disposedCount);
  }

  private void checkStarted() {
    try {
      initialized.get();
    } catch (Exception e) {
      throw new RuntimeException(e);
    }
  }

  private void checkNotStarted() {
    if (initialized.isDone()) {
      throw new IllegalStateException("Table service has started.");
    }
  }

  private void syncTable(ExternalCatalog externalCatalog, TableIdentity tableIdentity) {
    AtomicBoolean tableRuntimeAdded = new AtomicBoolean(false);
    try {
      doAsTransaction(
          () ->
              externalCatalog.syncTable(
                  tableIdentity.getDatabase(),
                  tableIdentity.getTableName(),
                  tableIdentity.getFormat()),
          () -> {
            ServerTableIdentifier tableIdentifier =
                externalCatalog.getServerTableIdentifier(
                    tableIdentity.getDatabase(), tableIdentity.getTableName());
            tableRuntimeAdded.set(triggerTableAdded(externalCatalog, tableIdentifier));
          });
    } catch (Throwable t) {
      if (tableRuntimeAdded.get()) {
        revertTableRuntimeAdded(externalCatalog, tableIdentity);
      }
      throw t;
    }
  }

  private boolean triggerTableAdded(
      ServerCatalog catalog, ServerTableIdentifier serverTableIdentifier) {
    AmoroTable<?> table =
        catalog.loadTable(
            serverTableIdentifier.getDatabase(), serverTableIdentifier.getTableName());
    Map<String, String> properties = table.properties();
    if (!tableRuntimeFactory.accept(serverTableIdentifier, properties).isPresent()) {
      LOG.debug(
          "Skip creating table runtime for table {} because its format is not supported",
          serverTableIdentifier);
      return false;
    }

    TableRuntimeMeta meta = new TableRuntimeMeta();
    meta.setTableId(serverTableIdentifier.getId());
    meta.setTableConfig(properties);
    TableConfiguration configuration = TableConfigurations.parseTableConfig(properties);
    meta.setStatusCode(OptimizingStatus.IDLE.getCode());
    meta.setGroupName(configuration.getOptimizingConfig().getOptimizerGroup());
    meta.setTableSummary(new TableSummary());

    // In master-slave mode (fully wired), assign bucketId to the table if it's not assigned yet.
    // Only leader node should assign bucketIds; follower may still persist the table with null
    // bucketId (e.g. onTableCreated on follower), and leader will assign later via exploration.
    if (isMasterSlaveMode && haContainer != null && bucketAssignStore != null) {
      if (haContainer.hasLeadership()) {
        TableRuntimeMeta existingMeta =
            getAs(
                TableRuntimeMapper.class,
                mapper -> mapper.selectRuntime(serverTableIdentifier.getId()));
        if (existingMeta != null) {
          // Runtime already exists (e.g. inserted by follower with null bucketId)
          if (existingMeta.getBucketId() != null) {
            return true; // already assigned
          }
          // Existing row with null bucket_id: assign and update atomically so that concurrent
          // table-explorer threads reading identical DB counts cannot select the same bucket.
          synchronized (bucketAssignLock) {
            String assignedBucketId = assignBucketIdForTable();
            if (assignedBucketId != null) {
              long updated =
                  updateAs(
                      TableRuntimeMapper.class,
                      mapper ->
                          mapper.updateBucketIdIfNull(
                              serverTableIdentifier.getId(), assignedBucketId));
              if (updated == 1) {
                LOG.info(
                    "Assigned bucketId {} to existing table {} (was null)",
                    assignedBucketId,
                    serverTableIdentifier);
              } else {
                LOG.debug(
                    "Skipped backfill bucketId {} for table {} (row missing or bucket_id already set)",
                    assignedBucketId,
                    serverTableIdentifier);
              }
            }
          }
          return true; // handled existing row (assigned or failed to assign)
        }
        // New table: assign bucket and insert runtime atomically so that concurrent threads
        // cannot read identical DB counts and select the same bucket.
        synchronized (bucketAssignLock) {
          String assignedBucketId = assignBucketIdForTable();
          if (assignedBucketId != null) {
            meta.setBucketId(assignedBucketId);
            meta.setShardEpoch(
                shardCoordinator.getAuthoritativeEpoch(
                    serverConfiguration.getString(AmoroManagementConf.HA_CLUSTER_NAME),
                    assignedBucketId));
            LOG.info("Assigned bucketId {} to table {}", assignedBucketId, serverTableIdentifier);
          } else {
            LOG.warn(
                "Failed to assign bucketId to table {}, will be assigned later",
                serverTableIdentifier);
          }
          doAs(TableRuntimeMapper.class, mapper -> mapper.insertRuntime(meta));
        }
        return true;
      }
      // Follower: persist the table with null bucketId; leader will assign later.
      doAs(TableRuntimeMapper.class, mapper -> mapper.insertRuntime(meta));
      return true;
    }

    // Only skip local runtime creation when master-slave mode is fully wired (bucketAssignStore
    // is non-null). When bucketAssignStore is null (e.g. 3-arg test constructor), fall through
    // and create the runtime in memory as in non-master-slave mode.
    if (isMasterSlaveMode && haContainer != null && bucketAssignStore != null) {
      doAs(TableRuntimeMapper.class, mapper -> mapper.insertRuntime(meta));
      return true;
    }

    Optional<TableRuntime> tableRuntimeOpt =
        createTableRuntime(serverTableIdentifier, meta, Collections.emptyList());
    if (!tableRuntimeOpt.isPresent()) {
      LOG.info(
          "Table {} format {} is not supported for optimization. "
              + "Table metadata browsing is still available.",
          serverTableIdentifier,
          table.format());
      return false;
    }

    // Only insert to database if format is supported
    doAs(TableRuntimeMapper.class, mapper -> mapper.insertRuntime(meta));

    TableRuntime tableRuntime = tableRuntimeOpt.get();
    tableRuntimeMap.put(serverTableIdentifier.getId(), tableRuntime);
    selfOptimizingTableMetrics.register(tableRuntime);
    tableRuntime.registerMetric(MetricManager.getInstance().getGlobalRegistry());
    if (headHandler != null) {
      headHandler.fireTableAdded(table, tableRuntime);
    }
    return true;
  }

  // Runtime restore prunes unclaimed format state. Exit slots must survive every adoption.
  private static boolean isRuntimeState(TableRuntimeState state) {
    return !EpochShardCoordinator.LOCAL_WORKER_KEY.equals(state.getStateKey())
        && !EpochShardCoordinator.LOCAL_EXIT_KEY.equals(state.getStateKey());
  }

  private Optional<TableRuntime> createTableRuntime(
      ServerTableIdentifier identifier,
      TableRuntimeMeta runtimeMeta,
      List<TableRuntimeState> restoredStates) {
    Optional<TableRuntimeFactory.TableRuntimeCreator> creatorOpt =
        tableRuntimeFactory.accept(identifier, runtimeMeta.getTableConfig());

    return creatorOpt.map(
        creator -> {
          DefaultTableRuntimeStore store =
              new DefaultTableRuntimeStore(
                  identifier, runtimeMeta, creator.requiredStateKeys(), restoredStates);
          store.setRuntimeHandler(this);
          TableRuntime tableRuntime = creator.create(store);
          store.setTableRuntime(tableRuntime);
          return tableRuntime;
        });
  }

  private void revertTableRuntimeAdded(
      ExternalCatalog externalCatalog, TableIdentity tableIdentity) {
    ServerTableIdentifier tableIdentifier =
        externalCatalog.getServerTableIdentifier(
            tableIdentity.getDatabase(), tableIdentity.getTableName());
    if (tableIdentifier != null) {
      tableRuntimeMap.remove(tableIdentifier.getId());
    }
  }

  private boolean disposeTableSafelyDuringExplore(ServerTableIdentifier tableIdentifier) {
    try {
      disposeTable(tableIdentifier);
      return true;
    } catch (RuntimeStateConflictException deferred) {
      LOG.warn(
          "TableExplorer deferred disposal of table {} due to active lifecycle work or shard conflict: {}",
          tableIdentifier,
          deferred.getMessage());
    } catch (Exception e) {
      LOG.error("TableExplorer dispose table {} error", tableIdentifier, e);
    }
    return false;
  }

  @VisibleForTesting
  public void disposeTable(ServerTableIdentifier tableIdentifier) {
    disposeTable(tableIdentifier, null);
  }

  /**
   * Executes fenced two-phase table disposal for both runtime-present and runtime-absent tables.
   * When {@code preAcquiredGuard} is null, prepares an epoch-bound {@link DropGuard} outside any
   * transaction first.
   */
  public void disposeTable(
      ServerTableIdentifier tableIdentifier, @Nullable DropGuard preAcquiredGuard) {
    Preconditions.checkNotNull(tableIdentifier, "tableIdentifier must not be null");
    Preconditions.checkNotNull(tableIdentifier.getId(), "tableIdentifier id must not be null");
    long tableId = tableIdentifier.getId();
    if (preAcquiredGuard == null) {
      requireOutsideTransaction();
    } else {
      Preconditions.checkArgument(
          preAcquiredGuard.getTableId() == tableId,
          "DropGuard tableId %s does not match %s",
          preAcquiredGuard.getTableId(),
          tableId);
    }
    DropGuard guard = preAcquiredGuard != null ? preAcquiredGuard : prepareTableDrop(tableId);
    try {
      TableRuntime existedTableRuntime = tableRuntimeMap.get(tableId);
      BucketShardEpochMeta existedShard = loadedShards.get(tableId);
      try {
        Runnable disposeTx =
            () ->
                executeDisposeTableTransaction(
                    tableIdentifier, guard, existedTableRuntime, existedShard);
        if (guard.isRemoteQuiescentOnly()) {
          runRemoteQuiescentLeaderDrop(tableId, disposeTx);
        } else {
          disposeTx.run();
        }
      } catch (Throwable t) {
        if (existedTableRuntime != null) {
          tableRuntimeMap.putIfAbsent(tableId, existedTableRuntime);
        }
        if (existedShard != null) {
          loadedShards.putIfAbsent(tableId, existedShard);
        }
        throw t;
      }
    } finally {
      releaseDropGuard(guard);
    }
  }

  private void runRemoteQuiescentLeaderDrop(long tableId, Runnable disposeTx) {
    if (haContainer == null) {
      throw new RuntimeStateConflictException(tableId, "ha_lease");
    }
    if (haContainer instanceof DataBaseHighAvailabilityContainer) {
      requireOutsideTransaction();
      boolean[] executed = new boolean[] {false};
      // Lock ha_lease before opening the inner drop transaction so lock order stays
      // ha_lease -> table_identifier -> table_runtime -> state/process.
      ((DataBaseHighAvailabilityContainer) haContainer)
          .runIfLeaseOwned(
              () -> {
                executed[0] = true;
                disposeTx.run();
              });
      if (!executed[0]) {
        throw new RuntimeStateConflictException(tableId, "ha_lease");
      }
      return;
    }
    if (!haContainer.hasLeadership()) {
      throw new RuntimeStateConflictException(tableId, "ha_lease");
    }
    disposeTx.run();
  }

  private void verifyNonDatabaseHaLeadership(long tableId) {
    if (!(haContainer instanceof DataBaseHighAvailabilityContainer)
        && (haContainer == null || !haContainer.hasLeadership())) {
      throw new RuntimeStateConflictException(tableId, "ha_lease");
    }
  }

  private void executeDisposeTableTransaction(
      ServerTableIdentifier tableIdentifier,
      DropGuard guard,
      @Nullable TableRuntime existedTableRuntime,
      @Nullable BucketShardEpochMeta existedShard) {
    long tableId = tableIdentifier.getId();
    doAsTransaction(
        () -> {
          synchronized (localWorkers) {
            if (localWorkers.get(tableId) != null) {
              throw new RuntimeStateConflictException(
                  tableId, EpochShardCoordinator.LOCAL_WORKER_KEY);
            }
          }
          if (existedTableRuntime != null) {
            boolean defaultStoreRuntime =
                existedTableRuntime instanceof DefaultTableRuntime
                    && ((DefaultTableRuntime) existedTableRuntime).store()
                        instanceof DefaultTableRuntimeStore;
            try (NestedSqlSession session = beginSession()) {
              if (defaultStoreRuntime) {
                long expectedEpoch = guard.isRuntimePresent() ? guard.getExpectedShardEpoch() : -1L;
                Long actualEpoch =
                    getMapper(session, TableRuntimeMapper.class).selectShardEpoch(tableId);
                if ((expectedEpoch >= 0L
                        && (actualEpoch == null || actualEpoch.longValue() != expectedEpoch))
                    || (expectedEpoch < 0L && actualEpoch != null)) {
                  throw new RuntimeStateConflictException(tableId, "table_runtime");
                }
                if (guard.isRemoteQuiescentOnly()) {
                  ManagedProcessFinalizer.verifyStrictlyQuiescentInTransaction(session, tableId);
                  verifyNonDatabaseHaLeadership(tableId);
                } else {
                  ManagedProcessFinalizer.verifySafeToDropInTransaction(session, tableId);
                }
                DefaultTableRuntimeStore.withExpectedDropEpoch(
                    expectedEpoch, existedTableRuntime::dispose);
              } else {
                verifyDropGuardInTransaction(session, guard);
                if (guard.isRemoteQuiescentOnly()) {
                  verifyNonDatabaseHaLeadership(tableId);
                }
                disposeCustomRuntimeInSession(
                    session,
                    existedTableRuntime,
                    tableId,
                    guard.isRuntimePresent() ? guard.getExpectedShardEpoch() : -1L);
              }
              NestedSqlSession.registerAfterCommit(
                  () -> {
                    if (existedShard != null) {
                      loadedShards.remove(tableId, existedShard);
                    } else {
                      loadedShards.remove(tableId);
                    }
                    tableRuntimeMap.remove(tableId, existedTableRuntime);
                    if (headHandler != null) {
                      headHandler.fireTableRemoved(
                          existedTableRuntime, TableRemovalCause.TABLE_DROPPED);
                    }
                  });
            } catch (Exception e) {
              LOG.error("Error occurred while disposing table {}", tableIdentifier, e);
              throw e;
            }
            if (defaultStoreRuntime) {
              tableIdentifier.getTableName();
            } else {
              doAs(
                  TableMetaMapper.class,
                  mapper -> {
                    tableIdentifier.getTableName();
                    mapper.deleteTableIdById(tableId);
                  });
            }
          } else {
            if (guard.isRemoteQuiescentOnly()) {
              verifyNonDatabaseHaLeadership(tableId);
            }
            doAs(
                TableMetaMapper.class,
                mapper -> {
                  tableIdentifier.getTableName();
                  mapper.deleteTableIdById(tableId);
                });
            try (NestedSqlSession session = beginSession()) {
              synchronized (localWorkers) {
                if (localWorkers.get(tableId) != null) {
                  throw new RuntimeStateConflictException(
                      tableId, EpochShardCoordinator.LOCAL_WORKER_KEY);
                }
              }
              if (guard.isRemoteQuiescentOnly()) {
                verifyDropGuardInTransaction(session, guard);
                verifyNonDatabaseHaLeadership(tableId);
              }
              ManagedProcessFinalizer.disposeUnloadedTableInTransaction(
                  session, tableId, guard.isRuntimePresent() ? guard.getExpectedShardEpoch() : -1L);
            }
          }
        });
  }

  private void disposeCustomRuntimeInSession(
      NestedSqlSession session, TableRuntime tableRuntime, long tableId, long expectedEpoch) {
    ManagedProcessFinalizer.closeDroppedTable(session, tableId, expectedEpoch);
    if (headHandler != null) {
      // Resolve format before deleting persisted state so invalid custom runtimes fail atomically.
      tableRuntime.getFormat();
    }
    tableRuntime.dispose();
    TableRuntimeMapper runtimeMapper = getMapper(session, TableRuntimeMapper.class);
    if (expectedEpoch >= 0L) {
      runtimeMapper.deleteRuntime(tableId);
    }
    runtimeMapper.removeAllTableStates(tableId);
  }

  private static class TableIdentity {

    private final String database;
    private final String tableName;

    private final TableFormat format;

    protected TableIdentity(TableIDWithFormat idWithFormat) {
      this.database = idWithFormat.getIdentifier().getDatabase();
      this.tableName = idWithFormat.getIdentifier().getTableName();
      this.format = idWithFormat.getTableFormat();
    }

    protected TableIdentity(ServerTableIdentifier serverTableIdentifier) {
      this.database = serverTableIdentifier.getDatabase();
      this.tableName = serverTableIdentifier.getTableName();
      this.format = serverTableIdentifier.getFormat();
    }

    protected TableIdentity(String database, String tableName, TableFormat format) {
      this.database = database;
      this.tableName = tableName;
      this.format = format;
    }

    public String getDatabase() {
      return database;
    }

    public String getTableName() {
      return tableName;
    }

    public TableFormat getFormat() {
      return format;
    }

    @Override
    public boolean equals(Object o) {
      if (this == o) {
        return true;
      }
      if (o == null || getClass() != o.getClass()) {
        return false;
      }
      TableIdentity that = (TableIdentity) o;
      return Objects.equal(database, that.database) && Objects.equal(tableName, that.tableName);
    }

    @Override
    public int hashCode() {
      return Objects.hashCode(database, tableName);
    }

    @Override
    public String toString() {
      return MoreObjects.toStringHelper(this)
          .add("database", database)
          .add("tableName", tableName)
          .toString();
    }
  }
}
