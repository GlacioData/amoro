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
import org.apache.amoro.server.AmoroManagementConf;
import org.apache.amoro.server.BucketAssignStore;
import org.apache.amoro.server.catalog.CatalogManager;
import org.apache.amoro.server.catalog.ExternalCatalog;
import org.apache.amoro.server.catalog.InternalCatalog;
import org.apache.amoro.server.catalog.ServerCatalog;
import org.apache.amoro.server.controlplane.sharding.EpochShardCoordinator;
import org.apache.amoro.server.controlplane.sharding.TableRemovalCause;
import org.apache.amoro.server.ha.DataBaseHighAvailabilityContainer;
import org.apache.amoro.server.ha.HighAvailabilityContainer;
import org.apache.amoro.server.manager.MetricManager;
import org.apache.amoro.server.optimizing.OptimizingStatus;
import org.apache.amoro.server.persistence.BucketIdCount;
import org.apache.amoro.server.persistence.BucketShardEpochMeta;
import org.apache.amoro.server.persistence.PersistenceFailureReporter;
import org.apache.amoro.server.persistence.PersistentBase;
import org.apache.amoro.server.persistence.TableRuntimeMeta;
import org.apache.amoro.server.persistence.TableRuntimeState;
import org.apache.amoro.server.persistence.mapper.TableMetaMapper;
import org.apache.amoro.server.persistence.mapper.TableRuntimeMapper;
import org.apache.amoro.server.process.ProcessFactoryRouter;
import org.apache.amoro.shade.guava32.com.google.common.annotations.VisibleForTesting;
import org.apache.amoro.shade.guava32.com.google.common.base.MoreObjects;
import org.apache.amoro.shade.guava32.com.google.common.base.Objects;
import org.apache.amoro.shade.guava32.com.google.common.collect.Lists;
import org.apache.amoro.shade.guava32.com.google.common.collect.Sets;
import org.apache.amoro.shade.guava32.com.google.common.util.concurrent.ThreadFactoryBuilder;
import org.apache.amoro.table.TableRuntimeFactory;
import org.apache.amoro.table.TableSummary;
import org.apache.amoro.utils.TablePropertyUtil;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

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
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;
import java.util.stream.Collectors;

public class DefaultTableService extends PersistentBase implements TableService {

  public static final Logger LOG = LoggerFactory.getLogger(DefaultTableService.class);
  private final long externalCatalogRefreshingInterval;

  private final Map<Long, TableRuntime> tableRuntimeMap = new ConcurrentHashMap<>();
  private final Map<Long, BucketShardEpochMeta> loadedShards = new ConcurrentHashMap<>();
  private final EpochShardCoordinator shardCoordinator = new EpochShardCoordinator();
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
    this(configuration, catalogManager, tableRuntimeFactory, null, null, null);
  }

  public DefaultTableService(
      Configurations configuration,
      CatalogManager catalogManager,
      TableRuntimeFactory tableRuntimeFactory,
      HighAvailabilityContainer haContainer,
      BucketAssignStore bucketAssignStore) {
    this(configuration, catalogManager, tableRuntimeFactory, haContainer, bucketAssignStore, null);
  }

  public DefaultTableService(
      Configurations configuration,
      CatalogManager catalogManager,
      TableRuntimeFactory tableRuntimeFactory,
      HighAvailabilityContainer haContainer,
      BucketAssignStore bucketAssignStore,
      ProcessFactoryRouter optimizingRouter) {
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
    this.selfOptimizingTableMetrics =
        new SelfOptimizingTableMetrics(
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
    Optional.ofNullable(tableRuntimeMap.get(identifier.getId()))
        .ifPresent(
            tableRuntime -> {
              try {
                if (headHandler != null) {
                  headHandler.fireTableRemoved(tableRuntime, TableRemovalCause.TABLE_DROPPED);
                }
                tableRuntime.dispose();
                loadedShards.remove(identifier.getId());
                tableRuntimeMap.remove(
                    identifier.getId()); // remove only after successful operation
              } catch (Exception e) {
                LOG.error(
                    "Error occurred while removing tableRuntime of table {}",
                    identifier.getId(),
                    e);
              }
            });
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
          exploreTableRuntimes();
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
    selfOptimizingTableMetrics.close();
    tableExplorerScheduler.shutdown();
    if (bucketTableSyncScheduler != null) {
      bucketTableSyncScheduler.shutdown();
    }
    if (tableExplorerExecutors != null) {
      tableExplorerExecutors.shutdown();
    }
    if (headHandler != null) {
      headHandler.dispose();
    }
    tableRuntimeMap.values().forEach(TableRuntime::unregisterMetric);
  }

  private String nodeKey(AmsServerInfo node) {
    return node.getHost() + ":" + node.getThriftBindPort();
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
        if (!Objects.equal(owner, nextOwner)) {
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
    }

    Set<String> locallyAssigned = new HashSet<>(bucketAssignStore.getAssignments(node));
    ownedShards =
        current.stream()
            .filter(shard -> locallyAssigned.contains(shard.getBucketId()))
            .filter(shard -> localNodeKey.equals(shard.getOwnerNodeKey()))
            .collect(Collectors.toMap(BucketShardEpochMeta::getBucketId, Function.identity()));
    assignedBucketIds = new ArrayList<>(ownedShards.keySet());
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
    if (!isMasterSlaveMode || haContainer == null || bucketAssignStore == null) {
      return;
    }
    try {
      refreshOwnedShards();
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
        disposeTable(tableRuntime.getTableIdentifier());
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
                            disposeTable(serverTableIdentifiers.get(tableIdentity));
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
    tablesToBeDisposed.forEach(this::disposeTable);
    LOG.info(
        "Explore internal catalog {} finished, {} tables are added, {} tables are disposed.",
        internalCatalog.name(),
        addedCount.get(),
        tablesToBeDisposed.size());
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
    if (TableFormat.ICEBERG.equals(table.format())) {
      if (TablePropertyUtil.isMixedTableStore(table.properties())) {
        return false;
      }
    }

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

  @VisibleForTesting
  public void disposeTable(ServerTableIdentifier tableIdentifier) {
    TableRuntime existedTableRuntime = tableRuntimeMap.get(tableIdentifier.getId());
    try {
      doAsTransaction(
          () ->
              Optional.ofNullable(existedTableRuntime)
                  .ifPresent(
                      tableRuntime -> {
                        try {
                          if (headHandler != null) {
                            headHandler.fireTableRemoved(
                                tableRuntime, TableRemovalCause.TABLE_DROPPED);
                          }
                          tableRuntime.dispose();
                          tableRuntimeMap.remove(
                              tableIdentifier.getId()); // remove only after successful operation
                        } catch (Exception e) {
                          LOG.error("Error occurred while disposing table {}", tableIdentifier, e);
                          throw e;
                        }
                      }),
          () ->
              doAs(
                  TableMetaMapper.class,
                  mapper ->
                      mapper.deleteTableIdByName(
                          tableIdentifier.getCatalog(),
                          tableIdentifier.getDatabase(),
                          tableIdentifier.getTableName())));
    } catch (Throwable t) {
      tableRuntimeMap.putIfAbsent(tableIdentifier.getId(), existedTableRuntime);
      throw t;
    }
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
