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

package org.apache.amoro.server.dashboard;

import org.apache.amoro.ServerTableIdentifier;
import org.apache.amoro.TableRuntime;
import org.apache.amoro.config.Configurations;
import org.apache.amoro.server.AmoroManagementConf;
import org.apache.amoro.server.dashboard.model.OverviewDataSizeItem;
import org.apache.amoro.server.dashboard.model.OverviewResourceUsageItem;
import org.apache.amoro.server.dashboard.model.OverviewTopTableItem;
import org.apache.amoro.server.optimizing.OptimizingStatus;
import org.apache.amoro.server.persistence.PersistentBase;
import org.apache.amoro.server.persistence.TableRuntimeMeta;
import org.apache.amoro.server.persistence.mapper.CatalogMetaMapper;
import org.apache.amoro.server.persistence.mapper.OptimizerMapper;
import org.apache.amoro.server.persistence.mapper.TableMetaMapper;
import org.apache.amoro.server.persistence.mapper.TableRuntimeMapper;
import org.apache.amoro.server.resource.OptimizerInstance;
import org.apache.amoro.server.table.DefaultTableRuntime;
import org.apache.amoro.server.table.RuntimeHealthSnapshot;
import org.apache.amoro.server.table.TableFormatSupports;
import org.apache.amoro.server.table.TableService;
import org.apache.amoro.shade.guava32.com.google.common.annotations.VisibleForTesting;
import org.apache.amoro.shade.guava32.com.google.common.collect.ImmutableList;
import org.apache.amoro.shade.guava32.com.google.common.collect.Maps;
import org.apache.amoro.shade.guava32.com.google.common.util.concurrent.ThreadFactoryBuilder;
import org.apache.amoro.table.TableSummary;
import org.apache.commons.lang3.StringUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.Deque;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedDeque;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.stream.Collectors;

public class OverviewManager extends PersistentBase {

  public static final String STATUS_PENDING = "Pending";
  public static final String STATUS_PLANING = "Planing";
  public static final String STATUS_EXECUTING = "Executing";
  public static final String STATUS_IDLE = "Idle";
  public static final String STATUS_COMMITTING = "Committing";

  private static final Logger LOG = LoggerFactory.getLogger(OverviewManager.class);
  private volatile List<CachedTopTableItem> allTopTableItem = ImmutableList.of();
  private final Map<String, Long> optimizingStatusCountMap = new ConcurrentHashMap<>();
  private final ConcurrentLinkedDeque<OverviewResourceUsageItem> resourceUsageHistory =
      new ConcurrentLinkedDeque<>();
  private final ConcurrentLinkedDeque<OverviewDataSizeItem> dataSizeHistory =
      new ConcurrentLinkedDeque<>();
  private final AtomicInteger totalCatalog = new AtomicInteger();
  private final AtomicLong totalDataSize = new AtomicLong();
  private final AtomicInteger totalTableCount = new AtomicInteger();
  private final AtomicInteger totalCpu = new AtomicInteger();
  private final AtomicLong totalMemory = new AtomicLong();

  private final int maxRecordCount;
  private final Supplier<TableService> tableServiceSupplier;

  public OverviewManager(Configurations serverConfigs) {
    this(serverConfigs, () -> null);
  }

  public OverviewManager(
      Configurations serverConfigs, Supplier<TableService> tableServiceSupplier) {
    this(
        serverConfigs.getInteger(AmoroManagementConf.OVERVIEW_CACHE_MAX_SIZE),
        serverConfigs.get(AmoroManagementConf.OVERVIEW_CACHE_REFRESH_INTERVAL),
        tableServiceSupplier);
  }

  @VisibleForTesting
  public OverviewManager(int maxRecordCount, Duration refreshInterval) {
    this(maxRecordCount, refreshInterval, () -> null);
  }

  @VisibleForTesting
  OverviewManager(
      int maxRecordCount, Duration refreshInterval, Supplier<TableService> tableServiceSupplier) {
    this.maxRecordCount = maxRecordCount;
    this.tableServiceSupplier =
        java.util.Objects.requireNonNull(
            tableServiceSupplier, "Table service supplier must not be null");
    ScheduledExecutorService overviewUpdaterScheduler =
        Executors.newSingleThreadScheduledExecutor(
            new ThreadFactoryBuilder()
                .setNameFormat("overview-refresh-scheduler-%d")
                .setDaemon(true)
                .build());
    resetStatusMap();

    if (refreshInterval.toMillis() > 0) {
      overviewUpdaterScheduler.scheduleAtFixedRate(
          this::refresh, 1000L, refreshInterval.toMillis(), TimeUnit.MILLISECONDS);
    }
  }

  public List<OverviewTopTableItem> getAllTopTableItem() {
    ImmutableList.Builder<OverviewTopTableItem> result = ImmutableList.builder();
    for (CachedTopTableItem cached : allTopTableItem) {
      OverviewTopTableItem source = cached.statistics;
      OverviewTopTableItem projected = new OverviewTopTableItem(source.getTableName());
      projected.setTableSize(source.getTableSize());
      projected.setFileCount(source.getFileCount());
      projected.setAverageFileSize(source.getAverageFileSize());
      projected.setHealthScore(
          cached.runtimeHealthTableId == null
              ? source.getHealthScore()
              : runtimeHealthScore(cached.runtimeHealthTableId).orElse(-1));
      result.add(projected);
    }
    return result.build();
  }

  public int getTotalCatalog() {
    return totalCatalog.get();
  }

  public int getTotalTableCount() {
    return totalTableCount.get();
  }

  public long getTotalDataSize() {
    return totalDataSize.get();
  }

  public int getTotalCpu() {
    return totalCpu.get();
  }

  public long getTotalMemory() {
    return totalMemory.get();
  }

  public List<OverviewResourceUsageItem> getResourceUsageHistory(long startTime) {
    return resourceUsageHistory.stream()
        .filter(item -> item.getTs() >= startTime)
        .collect(Collectors.toList());
  }

  public List<OverviewDataSizeItem> getDataSizeHistory(long startTime) {
    return dataSizeHistory.stream()
        .filter(item -> item.getTs() >= startTime)
        .collect(Collectors.toList());
  }

  public Map<String, Long> getOptimizingStatus() {
    return optimizingStatusCountMap;
  }

  @VisibleForTesting
  public void refresh() {
    long start = System.currentTimeMillis();
    LOG.info("Refreshing overview cache");
    try {
      refreshTableCache(start);
      refreshResourceUsage(start);

    } catch (Exception e) {
      LOG.error("Refreshed overview cache failed", e);
    } finally {
      long end = System.currentTimeMillis();
      LOG.info("Refreshed overview cache in {} ms.", end - start);
    }
  }

  private void refreshTableCache(long ts) {
    int totalCatalogs = getAs(CatalogMetaMapper.class, CatalogMetaMapper::selectCatalogCount);

    List<TableRuntimeMeta> metas =
        getAs(TableRuntimeMapper.class, TableRuntimeMapper::selectAllRuntimes);
    Map<Long, ServerTableIdentifier> tableIdentifierMap =
        getAs(TableMetaMapper.class, TableMetaMapper::selectAllTableIdentifiers).stream()
            .collect(Collectors.toMap(ServerTableIdentifier::getId, Function.identity()));

    AtomicLong totalDataSize = new AtomicLong();
    AtomicInteger totalFileCounts = new AtomicInteger();
    Map<String, CachedTopTableItem> topTableItemMap = Maps.newHashMap();
    Map<String, Long> optimizingStatusMap = Maps.newHashMap();
    for (TableRuntimeMeta meta : metas) {
      ServerTableIdentifier identifier = tableIdentifierMap.get(meta.getTableId());
      if (identifier == null) {
        continue;
      }
      Optional<OverviewTopTableItem> optItem = toTopTableItem(identifier, meta);
      optItem.ifPresent(
          tableItem -> {
            topTableItemMap.put(
                tableItem.getTableName(),
                new CachedTopTableItem(
                    tableItem,
                    TableFormatSupports.instance().healthSupport(identifier.getFormat()).enabled()
                        ? identifier.getId()
                        : null));
            totalDataSize.addAndGet(tableItem.getTableSize());
            totalFileCounts.addAndGet(tableItem.getFileCount());
          });
      OptimizingStatus optimizingStatus = OptimizingStatus.ofCode(meta.getStatusCode());
      String status = statusToMetricString(optimizingStatus);
      if (StringUtils.isNotEmpty(status)) {
        optimizingStatusMap.putIfAbsent(status, 0L);
        optimizingStatusMap.computeIfPresent(status, (k, v) -> v + 1);
      }
    }

    this.totalCatalog.set(totalCatalogs);
    this.totalTableCount.set(topTableItemMap.size());
    this.totalDataSize.set(totalDataSize.get());
    this.allTopTableItem = ImmutableList.copyOf(topTableItemMap.values());
    addAndCheck(new OverviewDataSizeItem(ts, this.totalDataSize.get()));
    resetStatusMap();
    this.optimizingStatusCountMap.putAll(optimizingStatusMap);
  }

  @VisibleForTesting
  Optional<OverviewTopTableItem> toTopTableItem(
      ServerTableIdentifier identifier, TableRuntimeMeta meta) {
    if (meta == null) {
      return Optional.empty();
    }
    OverviewTopTableItem tableItem = new OverviewTopTableItem(fullTableName(identifier));
    if (meta.getTableSummary() != null) {
      TableSummary tableSummary = meta.getTableSummary();
      tableItem.setTableSize(tableSummary.getTotalFileSize());
      tableItem.setFileCount(tableSummary.getTotalFileCount());
      tableItem.setHealthScore(tableSummary.getHealthScore());
    }
    if (TableFormatSupports.instance().healthSupport(identifier.getFormat()).enabled()) {
      tableItem.setHealthScore(runtimeHealthScore(identifier.getId()).orElse(-1));
    }
    tableItem.setAverageFileSize(
        tableItem.getFileCount() == 0 ? 0 : tableItem.getTableSize() / tableItem.getFileCount());
    return Optional.of(tableItem);
  }

  static final class CachedTopTableItem {
    private final OverviewTopTableItem statistics;
    private final Long runtimeHealthTableId;

    CachedTopTableItem(OverviewTopTableItem statistics, Long runtimeHealthTableId) {
      this.statistics = statistics;
      this.runtimeHealthTableId = runtimeHealthTableId;
    }
  }

  private Optional<Integer> runtimeHealthScore(long tableId) {
    TableRuntime runtime = TableService.getRuntimeIfReady(tableServiceSupplier.get(), tableId);
    if (!(runtime instanceof DefaultTableRuntime)) {
      return Optional.empty();
    }
    return ((DefaultTableRuntime) runtime)
        .getRuntimeHealthSnapshot()
        .map(RuntimeHealthSnapshot::getCurrentHealthScore);
  }

  private String statusToMetricString(OptimizingStatus status) {
    if (status == null) {
      return null;
    }
    switch (status) {
      case PENDING:
        return STATUS_PENDING;
      case PLANNING:
        return STATUS_PLANING;
      case MINOR_OPTIMIZING:
      case MAJOR_OPTIMIZING:
      case FULL_OPTIMIZING:
        return STATUS_EXECUTING;
      case IDLE:
        return STATUS_IDLE;
      case COMMITTING:
        return STATUS_COMMITTING;
      default:
        return null;
    }
  }

  private void resetStatusMap() {
    optimizingStatusCountMap.clear();
    optimizingStatusCountMap.put(STATUS_PENDING, 0L);
    optimizingStatusCountMap.put(STATUS_PLANING, 0L);
    optimizingStatusCountMap.put(STATUS_EXECUTING, 0L);
    optimizingStatusCountMap.put(STATUS_IDLE, 0L);
    optimizingStatusCountMap.put(STATUS_COMMITTING, 0L);
  }

  private void refreshResourceUsage(long ts) {
    List<OptimizerInstance> instances = getAs(OptimizerMapper.class, OptimizerMapper::selectAll);
    AtomicInteger cpuCount = new AtomicInteger();
    AtomicLong memoryBytes = new AtomicLong();
    for (OptimizerInstance instance : instances) {
      cpuCount.addAndGet(instance.getThreadCount());
      memoryBytes.addAndGet(instance.getMemoryMb() * 1024L * 1024L);
    }
    this.totalCpu.set(cpuCount.get());
    this.totalMemory.set(memoryBytes.get());
    addAndCheck(new OverviewResourceUsageItem(ts, cpuCount.get(), memoryBytes.get()));
  }

  private void addAndCheck(OverviewDataSizeItem dataSizeItem) {
    dataSizeHistory.add(dataSizeItem);
    checkSize(dataSizeHistory);
  }

  private void addAndCheck(OverviewResourceUsageItem resourceUsageItem) {
    resourceUsageHistory.add(resourceUsageItem);
    checkSize(resourceUsageHistory);
  }

  private <T> void checkSize(Deque<T> deque) {
    if (deque.size() > maxRecordCount) {
      deque.poll();
    }
  }

  private String fullTableName(ServerTableIdentifier identifier) {
    return identifier
        .getCatalog()
        .concat(".")
        .concat(identifier.getDatabase())
        .concat(".")
        .concat(identifier.getTableName());
  }
}
