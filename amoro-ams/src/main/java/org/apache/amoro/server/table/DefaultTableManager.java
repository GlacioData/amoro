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

import com.github.pagehelper.Page;
import com.github.pagehelper.PageHelper;
import com.github.pagehelper.PageInfo;
import org.apache.amoro.ServerTableIdentifier;
import org.apache.amoro.TableRuntime;
import org.apache.amoro.api.BlockableOperation;
import org.apache.amoro.api.Blocker;
import org.apache.amoro.api.TableIdentifier;
import org.apache.amoro.config.Configurations;
import org.apache.amoro.exception.AlreadyExistsException;
import org.apache.amoro.exception.AmoroRuntimeException;
import org.apache.amoro.exception.BlockerConflictException;
import org.apache.amoro.exception.IllegalMetadataException;
import org.apache.amoro.exception.ObjectNotExistsException;
import org.apache.amoro.exception.PersistenceException;
import org.apache.amoro.exception.RuntimeStateConflictException;
import org.apache.amoro.server.AmoroManagementConf;
import org.apache.amoro.server.AmoroServiceConstants;
import org.apache.amoro.server.catalog.CatalogManager;
import org.apache.amoro.server.catalog.InternalCatalog;
import org.apache.amoro.server.controlplane.envelope.ControlPhase;
import org.apache.amoro.server.controlplane.optimizing.ManagedProcessFinalizer;
import org.apache.amoro.server.controlplane.reconcile.TableTransitions;
import org.apache.amoro.server.dashboard.model.TableOptimizingInfo;
import org.apache.amoro.server.dashboard.utils.OptimizingUtil;
import org.apache.amoro.server.optimizing.OptimizingTaskMeta;
import org.apache.amoro.server.optimizing.TaskRuntime;
import org.apache.amoro.server.persistence.NestedSqlSession;
import org.apache.amoro.server.persistence.PersistenceFailureReporter;
import org.apache.amoro.server.persistence.PersistentBase;
import org.apache.amoro.server.persistence.TableRuntimeMeta;
import org.apache.amoro.server.persistence.TableRuntimeState;
import org.apache.amoro.server.persistence.mapper.OptimizerMapper;
import org.apache.amoro.server.persistence.mapper.OptimizingProcessMapper;
import org.apache.amoro.server.persistence.mapper.TableBlockerMapper;
import org.apache.amoro.server.persistence.mapper.TableMetaMapper;
import org.apache.amoro.server.persistence.mapper.TableProcessMapper;
import org.apache.amoro.server.persistence.mapper.TableRuntimeMapper;
import org.apache.amoro.server.process.TableProcessMeta;
import org.apache.amoro.server.resource.OptimizerInstance;
import org.apache.amoro.server.table.blocker.TableBlocker;
import org.apache.amoro.shade.guava32.com.google.common.base.Preconditions;
import org.apache.amoro.shade.guava32.com.google.common.collect.Lists;
import org.apache.amoro.shade.guava32.com.google.common.collect.Maps;
import org.apache.amoro.shade.guava32.com.google.common.util.concurrent.Striped;
import org.apache.amoro.utils.SnowflakeIdGenerator;
import org.apache.commons.lang.StringUtils;
import org.apache.commons.lang3.tuple.Pair;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.locks.Lock;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.stream.Collectors;

public class DefaultTableManager extends PersistentBase implements TableManager {

  public static final Logger LOG = LoggerFactory.getLogger(DefaultTableManager.class);
  private static final int TABLE_BLOCKER_RETRY = 3;
  private static final Striped<Lock> BLOCKER_LOCKS = Striped.lock(1024);
  private final long blockerTimeout;

  private final CatalogManager catalogManager;

  // Safe publication from leader startup thread to HTTP/dashboard threads (JLS SE 8 §17.4.5).
  // Source: https://docs.oracle.com/javase/specs/jls/se8/html/jls-17.html#jls-17.4.5
  private volatile @Nullable TableService tableService;

  public DefaultTableManager(Configurations configuration, CatalogManager catalogManager) {
    this.catalogManager = catalogManager;
    this.blockerTimeout = configuration.get(AmoroManagementConf.BLOCKER_TIMEOUT).toMillis();
  }

  @Override
  public void setTableService(@Nullable TableService tableService) {
    this.tableService = tableService;
  }

  private Optional<TableService> tableService() {
    return Optional.ofNullable(tableService);
  }

  @Override
  public void dropTableMetadata(TableIdentifier tableIdentifier, boolean deleteData) {
    dropTableMetadata(tableIdentifier, deleteData, null);
  }

  /**
   * Executes two-phase safe table metadata drop: prepares an epoch-bound {@link
   * DefaultTableService.DropGuard} outside DB transactions (when {@code preAcquiredGuard} is null),
   * locks and re-verifies the guard inside the drop transaction before {@link
   * InternalCatalog#dropTable(String, String)}, and disposes runtime state atomically.
   */
  public void dropTableMetadata(
      TableIdentifier tableIdentifier,
      boolean deleteData,
      @Nullable DefaultTableService.DropGuard preAcquiredGuard) {
    if (StringUtils.isBlank(tableIdentifier.getTableName())) {
      throw new IllegalMetadataException("table name is blank");
    }
    if (StringUtils.isBlank(tableIdentifier.getCatalog())) {
      throw new IllegalMetadataException("catalog is blank");
    }
    if (StringUtils.isBlank(tableIdentifier.getDatabase())) {
      throw new IllegalMetadataException("database is blank");
    }

    String catalog = tableIdentifier.getCatalog();
    String database = tableIdentifier.getDatabase();
    String table = tableIdentifier.getTableName();
    InternalCatalog internalCatalog = catalogManager.getInternalCatalog(catalog);
    if (!internalCatalog.tableExists(database, table)) {
      throw new ObjectNotExistsException(tableIdentifier);
    }
    ServerTableIdentifier identifier =
        getAs(
            TableMetaMapper.class,
            mapper -> mapper.selectTableIdentifier(catalog, database, table));
    if (identifier == null || identifier.getId() == null) {
      throw new ObjectNotExistsException(tableIdentifier);
    }

    long tableId = identifier.getId();
    if (preAcquiredGuard != null && preAcquiredGuard.getTableId() != tableId) {
      throw new RuntimeStateConflictException(tableId, "table_runtime");
    }
    TableService currentService = tableService;
    if (!(currentService instanceof DefaultTableService)) {
      try (NestedSqlSession session = beginSession()) {
        try {
          TableMetaMapper metaMapper = getMapper(session, TableMetaMapper.class);
          metaMapper.lockTableIdentifier(catalog, database, table);
          ServerTableIdentifier locked = metaMapper.selectTableIdentifier(catalog, database, table);
          if (locked == null
              || !Objects.equals(locked.getId(), identifier.getId())
              || !internalCatalog.tableExists(database, table)) {
            throw new ObjectNotExistsException(tableIdentifier);
          }
          TableRuntimeMapper runtimeMapper = getMapper(session, TableRuntimeMapper.class);
          if (preAcquiredGuard != null) {
            if (preAcquiredGuard.isRuntimePresent()) {
              runtimeMapper.lockRuntimeRow(tableId);
              Long actualEpoch = runtimeMapper.selectShardEpoch(tableId);
              if (actualEpoch == null
                  || actualEpoch.longValue() != preAcquiredGuard.getExpectedShardEpoch()) {
                throw new RuntimeStateConflictException(tableId, "table_runtime");
              }
            } else if (runtimeMapper.selectShardEpoch(tableId) != null) {
              throw new RuntimeStateConflictException(tableId, "table_runtime");
            }
          } else {
            runtimeMapper.lockRuntimeRow(tableId);
          }
          ManagedProcessFinalizer.verifySafeToDropInTransaction(session, tableId);
          ServerTableIdentifier dropped = internalCatalog.dropTable(database, table);
          if (currentService != null) {
            currentService.onTableDropped(internalCatalog, dropped);
          }
          session.commit();
        } catch (Throwable t) {
          PersistenceFailureReporter.record(PersistenceFailureReporter.Phase.STATEMENT, t);
          rollbackAfterFailure(session, t);
          throw AmoroRuntimeException.wrap(t, PersistenceException::new);
        }
      }
      return;
    }

    DefaultTableService defaultTableService = (DefaultTableService) currentService;
    DefaultTableService.DropGuard guard =
        preAcquiredGuard != null
            ? preAcquiredGuard
            : defaultTableService.prepareTableDrop(identifier);
    try {
      try (NestedSqlSession session = beginSession()) {
        try {
          TableMetaMapper metaMapper = getMapper(session, TableMetaMapper.class);
          metaMapper.lockTableIdentifier(catalog, database, table);
          ServerTableIdentifier locked = metaMapper.selectTableIdentifier(catalog, database, table);
          if (locked == null
              || !Objects.equals(locked.getId(), identifier.getId())
              || !internalCatalog.tableExists(database, table)) {
            throw new ObjectNotExistsException(tableIdentifier);
          }
          defaultTableService.verifyDropGuardInTransaction(session, guard);
          ServerTableIdentifier dropped = internalCatalog.dropTable(database, table);
          defaultTableService.withDropGuard(
              guard, () -> defaultTableService.onTableDropped(internalCatalog, dropped));
          session.commit();
        } catch (Throwable t) {
          PersistenceFailureReporter.record(PersistenceFailureReporter.Phase.STATEMENT, t);
          rollbackAfterFailure(session, t);
          throw AmoroRuntimeException.wrap(t, PersistenceException::new);
        }
      }
    } finally {
      defaultTableService.releaseDropGuard(guard);
    }
  }

  @Override
  public void createTable(String catalogName, TableMetadata tableMetadata) {
    InternalCatalog catalog = catalogManager.getInternalCatalog(catalogName);
    String database = tableMetadata.getTableIdentifier().getDatabase();
    String table = tableMetadata.getTableIdentifier().getTableName();
    if (catalog.tableExists(database, table)) {
      throw new AlreadyExistsException(
          tableMetadata.getTableIdentifier().getIdentifier().buildTableIdentifier());
    }

    TableMetadata metadata = catalog.createTable(tableMetadata);
    tableService().ifPresent(s -> s.onTableCreated(catalog, metadata.getTableIdentifier()));
  }

  @Override
  public List<ServerTableIdentifier> listManagedTables() {
    return getAs(TableMetaMapper.class, TableMetaMapper::selectAllTableIdentifiers);
  }

  private volatile Consumer<TableIdentifier> blockerChanged = table -> {};

  public void bindBlockerChanges(Consumer<TableIdentifier> listener) {
    blockerChanged = Objects.requireNonNull(listener, "listener");
  }

  private void notifyBlockerChanged(TableIdentifier table) {
    NestedSqlSession.registerAfterCommit(() -> blockerChanged.accept(table));
  }

  private void notifyBlockerChanged(String catalog, String database, String table) {
    notifyBlockerChanged(new TableIdentifier(catalog, database, table));
  }

  @Override
  public Blocker block(
      TableIdentifier tableIdentifier,
      List<BlockableOperation> operations,
      Map<String, String> properties) {
    Preconditions.checkNotNull(operations, "operations should not be null");
    Preconditions.checkArgument(!operations.isEmpty(), "operations should not be empty");
    Preconditions.checkArgument(blockerTimeout > 0, "blocker timeout must > 0");
    Lock lock = blockerLock(tableIdentifier);
    lock.lock();
    try {
      for (int attempt = 0; attempt < TABLE_BLOCKER_RETRY; attempt++) {
        TableBlocker[] inserted = new TableBlocker[1];
        try {
          doAsTransaction(
              () -> lockBlockerTable(tableIdentifier),
              () -> inserted[0] = insertBlocker(tableIdentifier, operations, properties));
          notifyBlockerChanged(tableIdentifier);
          return inserted[0].buildBlocker();
        } catch (PersistenceException failure) {
          if (!isBlockerChainRace(failure) || NestedSqlSession.hasActiveSession()) {
            throw failure;
          }
        }
      }
      throw new BlockerConflictException("Failed to create a blocker: conflict meet max retry");
    } finally {
      lock.unlock();
    }
  }

  private TableBlocker insertBlocker(
      TableIdentifier identifier,
      List<BlockableOperation> operations,
      Map<String, String> properties) {
    String catalog = identifier.getCatalog();
    String database = identifier.getDatabase();
    String table = identifier.getTableName();
    long now = System.currentTimeMillis();
    return getAs(
        TableBlockerMapper.class,
        mapper -> {
          mapper.deleteExpiredBlockers(catalog, database, table, now);
          List<TableBlocker> active = mapper.selectBlockers(catalog, database, table, now);
          long predecessor = latestBlockerId(active);
          // A different AMS can release the predecessor without this JVM's lock. Hold its
          // database row through insertion, and recheck the chain if the release won the race.
          while (predecessor != -1L) {
            mapper.lockBlocker(predecessor);
            active = mapper.selectBlockers(catalog, database, table, now);
            long latest = latestBlockerId(active);
            if (latest == predecessor) {
              break;
            }
            predecessor = latest;
          }
          if (TableBlocker.conflict(operations, active)) {
            throw new BlockerConflictException(operations + " is conflict with " + active);
          }
          TableBlocker blocker =
              TableBlocker.buildTableBlocker(
                  identifier, operations, properties, now, blockerTimeout, predecessor);
          Preconditions.checkState(
              mapper.insert(blocker) == 1 && blocker.getBlockerId() > 0,
              "Blocker insert did not return a generated identifier");
          return blocker;
        });
  }

  private static long latestBlockerId(List<TableBlocker> active) {
    return active.stream().mapToLong(TableBlocker::getBlockerId).max().orElse(-1L);
  }

  private static boolean isBlockerChainRace(PersistenceException failure) {
    for (Throwable cause = failure; cause != null; cause = cause.getCause()) {
      if (cause instanceof SQLException) {
        SQLException sql = (SQLException) cause;
        if (sql.getErrorCode() == 1062 || "23505".equals(sql.getSQLState())) {
          String message = String.valueOf(sql.getMessage()).toLowerCase(Locale.ROOT);
          return message.contains("uq_prev") || message.contains("prev_uq");
        }
      }
    }
    return false;
  }

  private static Lock blockerLock(TableIdentifier identifier) {
    return BLOCKER_LOCKS.get(
        identifier.getCatalog()
            + "\0"
            + identifier.getDatabase()
            + "\0"
            + identifier.getTableName());
  }

  private void lockBlockerTable(TableIdentifier identifier) {
    doAs(
        TableMetaMapper.class,
        mapper ->
            mapper.lockTableIdentifier(
                identifier.getCatalog(), identifier.getDatabase(), identifier.getTableName()));
  }

  @Override
  public void releaseBlocker(TableIdentifier tableIdentifier, String blockerId) {
    long id = Long.parseLong(blockerId);
    if (tableIdentifier == null) {
      TableBlocker blocker =
          getAs(TableBlockerMapper.class, mapper -> mapper.selectBlocker(id, 0L));
      doAs(TableBlockerMapper.class, mapper -> mapper.deleteBlocker(id));
      if (blocker != null) {
        notifyBlockerChanged(blocker.getCatalog(), blocker.getDatabase(), blocker.getTableName());
      }
      return;
    }
    Lock lock = blockerLock(tableIdentifier);
    lock.lock();
    try {
      doAsTransaction(
          () -> lockBlockerTable(tableIdentifier),
          () -> doAs(TableBlockerMapper.class, mapper -> mapper.deleteBlocker(id)));
      notifyBlockerChanged(tableIdentifier);
    } finally {
      lock.unlock();
    }
  }

  @Override
  public long renewBlocker(TableIdentifier tableIdentifier, String blockerId) {
    int retry = 0;
    while (retry++ < TABLE_BLOCKER_RETRY) {
      long now = System.currentTimeMillis();
      long id = Long.parseLong(blockerId);
      TableBlocker tableBlocker =
          getAs(TableBlockerMapper.class, mapper -> mapper.selectBlocker(id, now));
      if (tableBlocker == null) {
        throw new ObjectNotExistsException("Blocker " + blockerId + " of " + tableIdentifier);
      }
      long current = System.currentTimeMillis();
      long expirationTime = now + blockerTimeout;
      long effectRow =
          updateAs(
              TableBlockerMapper.class, mapper -> mapper.renewBlocker(id, current, expirationTime));
      if (effectRow > 0) {
        notifyBlockerChanged(
            tableBlocker.getCatalog(), tableBlocker.getDatabase(), tableBlocker.getTableName());
        return expirationTime;
      }
    }
    throw new BlockerConflictException("Failed to renew a blocker: conflict meet max retry");
  }

  @Override
  public List<Blocker> getBlockers(TableIdentifier tableIdentifier) {
    return getAs(
            TableBlockerMapper.class,
            mapper ->
                mapper.selectBlockers(
                    tableIdentifier.getCatalog(),
                    tableIdentifier.getDatabase(),
                    tableIdentifier.getTableName(),
                    System.currentTimeMillis()))
        .stream()
        .map(TableBlocker::buildBlocker)
        .collect(Collectors.toList());
  }

  @Override
  public ServerTableIdentifier getServerTableIdentifier(TableIdentifier id) {
    return getAs(
        TableMetaMapper.class,
        mapper ->
            mapper.selectTableIdentifier(id.getCatalog(), id.getDatabase(), id.getTableName()));
  }

  @Override
  public TableProcessMeta getTableProcessMeta(long processId) {
    return getAs(TableProcessMapper.class, mapper -> mapper.getProcessMeta(processId));
  }

  @Override
  public boolean isActivePlanningProcess(long tableId, long processId) {
    if (processId <= 0) {
      return false;
    }
    TableRuntimeState state =
        getAs(
            TableRuntimeMapper.class,
            mapper -> mapper.getState(tableId, TableTransitions.STATE_KEY));
    if (state == null || TableTransitions.persistedProcessId(state) != processId) {
      return false;
    }
    ControlPhase phase = TableTransitions.persistedPhase(state);
    return phase == ControlPhase.PLANNING || phase == ControlPhase.IDLE;
  }

  @Override
  public TableRuntimeMeta getTableRuntimeMata(ServerTableIdentifier id) {
    return getAs(TableRuntimeMapper.class, mapper -> mapper.selectRuntime(id.getId()));
  }

  @Override
  public Pair<List<TableOptimizingInfo>, Integer> queryTableOptimizingInfo(
      TableOptimizingQuery query) {
    List<TableRuntimeMeta> ret;
    int total;
    if (query.requiresDerivedProcessing()) {
      ret =
          getAs(
              TableRuntimeMapper.class,
              mapper ->
                  mapper.queryForGroups(
                      query.getOptimizerGroup(),
                      query.getFuzzyDbName(),
                      query.getFuzzyTableName(),
                      query.getStatusCodeFilters()));
      total = ret.size();
    } else {
      // PageHelper uses one-based page numbers. Keep this path unchanged for default queries.
      int pageNumber = (query.getOffset() / query.getLimit()) + 1;
      try (Page<?> ignore = PageHelper.startPage(pageNumber, query.getLimit(), true)) {
        ret =
            getAs(
                TableRuntimeMapper.class,
                mapper ->
                    mapper.queryForGroups(
                        query.getOptimizerGroup(),
                        query.getFuzzyDbName(),
                        query.getFuzzyTableName(),
                        query.getStatusCodeFilters()));
        PageInfo<TableRuntimeMeta> pageInfo = new PageInfo<>(ret);
        total = (int) pageInfo.getTotal();
      }
    }

    if (ret.isEmpty()) {
      return Pair.of(Collections.emptyList(), total);
    }

    List<TableOptimizingInfo> infos = buildTableOptimizingInfos(ret);
    if (!query.requiresDerivedProcessing()) {
      return Pair.of(infos, total);
    }

    List<TableOptimizingInfo> filteredInfos = applyDerivedQuery(infos, query);
    total = filteredInfos.size();
    int fromIndex = Math.min(query.getOffset(), total);
    int toIndex = (int) Math.min((long) fromIndex + query.getLimit(), total);
    return Pair.of(new ArrayList<>(filteredInfos.subList(fromIndex, toIndex)), total);
  }

  private List<TableOptimizingInfo> buildTableOptimizingInfos(List<TableRuntimeMeta> runtimes) {
    List<Long> tableIds =
        runtimes.stream().map(TableRuntimeMeta::getTableId).collect(Collectors.toList());
    List<ServerTableIdentifier> identifiers =
        getAs(TableMetaMapper.class, mapper -> mapper.selectTableIdentifiers(tableIds));
    Map<Long, ServerTableIdentifier> tableId2Identifier =
        identifiers.stream()
            .collect(Collectors.toMap(ServerTableIdentifier::getId, Function.identity()));

    List<Long> processIds =
        getAs(
            TableProcessMapper.class,
            mapper -> mapper.selectTableMaxOptimizingProcessIds(tableIds));

    List<OptimizingTaskMeta> taskMetas =
        getAs(
            OptimizingProcessMapper.class,
            m -> {
              if (processIds.isEmpty()) {
                return Lists.newArrayList();
              } else {
                return m.selectOptimizeTaskMetas(processIds);
              }
            });
    Map<Long, List<OptimizingTaskMeta>> tableTaskMetaMap =
        taskMetas.stream()
            .collect(Collectors.groupingBy(OptimizingTaskMeta::getTableId, Collectors.toList()));

    // load quota info
    Map<Long, List<TaskRuntime.TaskQuota>> tableQuotaMap = getQuotaTime(tableIds);
    List<OptimizerInstance> instances = getAs(OptimizerMapper.class, OptimizerMapper::selectAll);
    Map<String, Integer> optimizerThreadCountMap =
        instances == null
            ? Collections.emptyMap()
            : instances.stream()
                .collect(
                    Collectors.groupingBy(
                        OptimizerInstance::getGroupName,
                        Collectors.summingInt(OptimizerInstance::getThreadCount)));

    List<TableOptimizingInfo> infos =
        runtimes.stream()
            .map(
                meta -> {
                  ServerTableIdentifier identifier = tableId2Identifier.get(meta.getTableId());
                  List<OptimizingTaskMeta> tasks = tableTaskMetaMap.get(meta.getTableId());
                  List<TaskRuntime.TaskQuota> quotas = tableQuotaMap.get(meta.getTableId());
                  int threadCount = optimizerThreadCountMap.getOrDefault(meta.getGroupName(), 0);
                  TableOptimizingInfo info =
                      OptimizingUtil.buildTableOptimizeInfo(
                          identifier, meta, tasks, quotas, Math.max(threadCount, 1));
                  info.setHealthScore(resolveHealthScore(tableService, identifier, meta));
                  return info;
                })
            .collect(Collectors.toList());
    return infos;
  }

  private List<TableOptimizingInfo> applyDerivedQuery(
      List<TableOptimizingInfo> infos, TableOptimizingQuery query) {
    List<TableOptimizingInfo> filtered =
        infos.stream()
            .filter(info -> matchesHealthScore(info, query))
            .filter(
                info ->
                    query.getDurationMinMinutes() == null
                        || info.getDuration() > query.getDurationMinMillis())
            .collect(Collectors.toList());

    Comparator<TableOptimizingInfo> comparator = comparator(query.getSortField());
    if (comparator != null) {
      if (query.getSortOrder() == TableOptimizingQuery.SortOrder.DESC) {
        comparator = comparator.reversed();
      }
      filtered.sort(comparator);
    }
    return filtered;
  }

  private boolean matchesHealthScore(TableOptimizingInfo info, TableOptimizingQuery query) {
    if (query.getHealthScoreMin() == null && query.getHealthScoreMax() == null) {
      return true;
    }
    int healthScore = info.getHealthScore();
    return healthScore >= 0
        && (query.getHealthScoreMin() == null || healthScore >= query.getHealthScoreMin())
        && (query.getHealthScoreMax() == null || healthScore <= query.getHealthScoreMax());
  }

  @Nullable
  private Comparator<TableOptimizingInfo> comparator(
      @Nullable TableOptimizingQuery.SortField sortField) {
    if (sortField == TableOptimizingQuery.SortField.DURATION) {
      return Comparator.comparingLong(TableOptimizingInfo::getDuration);
    }
    if (sortField == TableOptimizingQuery.SortField.QUOTA) {
      return Comparator.comparingDouble(TableOptimizingInfo::getQuota);
    }
    return null;
  }

  static int resolveHealthScore(
      @Nullable TableService tableService,
      ServerTableIdentifier identifier,
      TableRuntimeMeta runtimeMeta) {
    if (!TableFormatSupports.instance().healthSupport(identifier.getFormat()).enabled()) {
      return runtimeMeta.getTableSummary().getHealthScore();
    }
    TableRuntime runtime = TableService.getRuntimeIfReady(tableService, identifier.getId());
    if (!(runtime instanceof DefaultTableRuntime)) {
      return -1;
    }
    return ((DefaultTableRuntime) runtime)
        .getRuntimeHealthSnapshot()
        .map(RuntimeHealthSnapshot::getCurrentHealthScore)
        .orElse(-1);
  }

  private Map<Long, List<TaskRuntime.TaskQuota>> getQuotaTime(List<Long> tableIds) {
    if (tableIds == null || tableIds.isEmpty()) {
      return Maps.newHashMap();
    }
    long calculatingEndTime = System.currentTimeMillis();
    long calculatingStartTime = calculatingEndTime - AmoroServiceConstants.QUOTA_LOOK_BACK_TIME;
    long minProcessId = SnowflakeIdGenerator.getMinSnowflakeId(calculatingStartTime);
    List<TaskRuntime.TaskQuota> quotas =
        getAs(
            OptimizingProcessMapper.class,
            mapper -> mapper.selectTableQuotas(tableIds, minProcessId));

    return quotas.stream()
        .collect(Collectors.groupingBy(TaskRuntime.TaskQuota::getTableId, Collectors.toList()));
  }
}
