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

package org.apache.amoro.formats.iceberg.utils;

import org.apache.amoro.IcebergFileEntry;
import org.apache.amoro.ServerTableIdentifier;
import org.apache.amoro.TableFormat;
import org.apache.amoro.TableRuntime;
import org.apache.amoro.api.CommitMetaProducer;
import org.apache.amoro.config.OptimizingConfig;
import org.apache.amoro.formats.iceberg.spi.MixedHiveExtensionLoader;
import org.apache.amoro.iceberg.Constants;
import org.apache.amoro.optimizing.OptimizationContext;
import org.apache.amoro.optimizing.TableRuntimeOptimizingState;
import org.apache.amoro.optimizing.plan.AbstractOptimizingEvaluator;
import org.apache.amoro.optimizing.plan.AbstractOptimizingPlanner;
import org.apache.amoro.optimizing.plan.IcebergOptimizerEvaluator;
import org.apache.amoro.optimizing.plan.IcebergOptimizingPlanner;
import org.apache.amoro.optimizing.plan.MixedIcebergOptimizingEvaluator;
import org.apache.amoro.optimizing.plan.MixedIcebergOptimizingPlanner;
import org.apache.amoro.scan.TableEntriesScan;
import org.apache.amoro.shade.guava32.com.google.common.base.Preconditions;
import org.apache.amoro.shade.guava32.com.google.common.base.Predicate;
import org.apache.amoro.shade.guava32.com.google.common.collect.Iterables;
import org.apache.amoro.shade.guava32.com.google.common.collect.Lists;
import org.apache.amoro.table.BasicTableSnapshot;
import org.apache.amoro.table.KeyedTableSnapshot;
import org.apache.amoro.table.MixedTable;
import org.apache.amoro.table.StateKey;
import org.apache.amoro.table.TableSnapshot;
import org.apache.amoro.utils.ExpressionUtil;
import org.apache.amoro.utils.SnowflakeIdGenerator;
import org.apache.amoro.utils.TableFileUtil;
import org.apache.iceberg.ContentFile;
import org.apache.iceberg.DataOperations;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileContent;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.HasTableOperations;
import org.apache.iceberg.MetadataTableType;
import org.apache.iceberg.MetadataTableUtils;
import org.apache.iceberg.ReachableFileUtil;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.StructLike;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableOperations;
import org.apache.iceberg.TableScan;
import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.io.CloseableIterable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;

/** Util class for Iceberg table operations in format-iceberg module. */
public class IcebergTableUtil {

  private static final Logger LOG = LoggerFactory.getLogger(IcebergTableUtil.class);

  private static final StateKey<TableRuntimeOptimizingState> OPTIMIZING_STATE_KEY =
      StateKey.stateKey("optimizing_state")
          .jsonType(TableRuntimeOptimizingState.class)
          .defaultValue(new TableRuntimeOptimizingState());

  private static final StateKey<AbstractOptimizingEvaluator.PendingInput> PENDING_INPUT_KEY =
      StateKey.stateKey("pending_input")
          .jsonType(AbstractOptimizingEvaluator.PendingInput.class)
          .defaultValue(new AbstractOptimizingEvaluator.PendingInput());

  private IcebergTableUtil() {}

  public static long getSnapshotId(Table table, boolean refresh) {
    Snapshot currentSnapshot = getSnapshot(table, refresh);
    if (currentSnapshot == null) {
      return Constants.INVALID_SNAPSHOT_ID;
    } else {
      return currentSnapshot.snapshotId();
    }
  }

  public static TableSnapshot getSnapshot(MixedTable mixedTable, TableRuntime tableRuntime) {
    RuntimeSnapshotView state = RuntimeSnapshotView.from(tableRuntime);
    if (mixedTable.isUnkeyedTable()) {
      return new BasicTableSnapshot(state.currentSnapshotId);
    } else {
      return new KeyedTableSnapshot(state.currentSnapshotId, state.currentChangeSnapshotId);
    }
  }

  public static Snapshot getSnapshot(Table table, boolean refresh) {
    if (refresh) {
      table.refresh();
    }
    return table.currentSnapshot();
  }

  public static Optional<Snapshot> findFirstMatchSnapshot(
      Table table, Predicate<Snapshot> predicate) {
    List<Snapshot> snapshots = Lists.newArrayList(table.snapshots());
    Collections.reverse(snapshots);
    return Optional.ofNullable(Iterables.tryFind(snapshots, predicate).orNull());
  }

  /**
   * Find the latest optimizing snapshot in the table.
   *
   * @param table the Iceberg table
   * @return Optional snapshot
   */
  public static Optional<Snapshot> findLatestOptimizingSnapshot(Table table) {
    return IcebergTableUtil.findFirstMatchSnapshot(
        table,
        snapshot ->
            snapshot.summary().containsValue(CommitMetaProducer.OPTIMIZE.name())
                && DataOperations.REPLACE.equals(snapshot.operation()));
  }

  public static Set<String> getAllContentFilePath(Table internalTable) {
    Set<String> validFilesPath = new HashSet<>();

    TableEntriesScan entriesScan =
        TableEntriesScan.builder(internalTable)
            .includeFileContent(
                FileContent.DATA, FileContent.POSITION_DELETES, FileContent.EQUALITY_DELETES)
            .allEntries()
            .build();
    try (CloseableIterable<IcebergFileEntry> entries = entriesScan.entries()) {
      for (IcebergFileEntry entry : entries) {
        validFilesPath.add(TableFileUtil.getUriPath(entry.getFile().path().toString()));
      }
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }

    return validFilesPath;
  }

  public static Set<String> getAllStatisticsFilePath(Table table) {
    return ReachableFileUtil.statisticsFilesLocations(table).stream()
        .map(TableFileUtil::getUriPath)
        .collect(Collectors.toSet());
  }

  public static Set<DeleteFile> getDanglingDeleteFiles(Table internalTable) {
    if (internalTable.currentSnapshot() == null) {
      return Collections.emptySet();
    }
    long snapshotId = internalTable.currentSnapshot().snapshotId();
    Set<String> deleteFilesPath = new HashSet<>();
    TableScan tableScan = internalTable.newScan().useSnapshot(snapshotId);
    try (CloseableIterable<FileScanTask> fileScanTasks = tableScan.planFiles()) {
      for (FileScanTask fileScanTask : fileScanTasks) {
        for (DeleteFile delete : fileScanTask.deletes()) {
          deleteFilesPath.add(delete.path().toString());
        }
      }
    } catch (IOException e) {
      LOG.error("table scan plan files error", e);
      return Collections.emptySet();
    }

    Set<DeleteFile> danglingDeleteFiles = new HashSet<>();
    TableEntriesScan entriesScan =
        TableEntriesScan.builder(internalTable)
            .useSnapshot(snapshotId)
            .includeFileContent(FileContent.EQUALITY_DELETES, FileContent.POSITION_DELETES)
            .build();
    try (CloseableIterable<IcebergFileEntry> entries = entriesScan.entries()) {
      for (IcebergFileEntry entry : entries) {
        ContentFile<?> file = entry.getFile();
        String path = file.path().toString();
        if (!deleteFilesPath.contains(path)) {
          danglingDeleteFiles.add((DeleteFile) file);
        }
      }
    } catch (IOException e) {
      throw new RuntimeException("Error when fetch iceberg entries", e);
    }

    return danglingDeleteFiles;
  }

  /**
   * Fetch all manifest files of an Iceberg Table.
   *
   * @param table An iceberg table, or maybe base store or change store of mixed-iceberg format.
   * @return Path set of all valid manifest files.
   */
  public static Set<String> getAllManifestFiles(Table table) {
    Preconditions.checkArgument(
        table instanceof HasTableOperations, "the table must support table operation.");
    TableOperations ops = ((HasTableOperations) table).operations();

    Table allManifest =
        MetadataTableUtils.createMetadataTableInstance(
            ops,
            table.name(),
            table.name() + "#" + MetadataTableType.ALL_MANIFESTS.name(),
            MetadataTableType.ALL_MANIFESTS);

    Set<String> allManifestFiles =
        Collections.newSetFromMap(new java.util.concurrent.ConcurrentHashMap<>());
    TableScan scan = allManifest.newScan().select("path");

    CloseableIterable<FileScanTask> tasks = scan.planFiles();
    CloseableIterable<CloseableIterable<StructLike>> transform =
        CloseableIterable.transform(tasks, task -> task.asDataTask().rows());

    try (CloseableIterable<StructLike> rows = CloseableIterable.concat(transform)) {
      rows.forEach(r -> allManifestFiles.add(r.get(0, String.class)));
    } catch (IOException e) {
      throw new RuntimeException(e);
    }

    return allManifestFiles;
  }

  public static AbstractOptimizingEvaluator createOptimizingEvaluator(
      TableRuntime tableRuntime,
      MixedTable table,
      TableSnapshot snapshot,
      int maxPendingPartitions) {
    RuntimeSnapshotView state = RuntimeSnapshotView.from(tableRuntime);
    ServerTableIdentifier identifier = tableRuntime.getTableIdentifier();
    if (TableFormat.ICEBERG.equals(table.format())) {
      return new IcebergOptimizerEvaluator(
          identifier,
          state.config,
          table,
          snapshot,
          maxPendingPartitions,
          state.lastMinor,
          state.lastFull,
          state.lastMajor);
    } else if (TableFormat.MIXED_ICEBERG.equals(table.format())) {
      return new MixedIcebergOptimizingEvaluator(
          identifier,
          state.config,
          table,
          snapshot,
          maxPendingPartitions,
          state.lastMinor,
          state.lastFull,
          state.lastMajor);
    } else if (TableFormat.MIXED_HIVE.equals(table.format())) {
      return MixedHiveExtensionLoader.require()
          .createEvaluator(
              identifier,
              state.config,
              table,
              snapshot,
              maxPendingPartitions,
              state.lastMinor,
              state.lastFull,
              state.lastMajor);
    }
    throw new IllegalStateException("Un-supported table-format:" + table.format());
  }

  public static AbstractOptimizingEvaluator createOptimizingEvaluator(
      TableRuntime tableRuntime, MixedTable table, int maxPendingPartitions) {
    TableSnapshot snapshot = IcebergTableUtil.getSnapshot(table, tableRuntime);
    return createOptimizingEvaluator(tableRuntime, table, snapshot, maxPendingPartitions);
  }

  public static AbstractOptimizingPlanner createOptimizingPlanner(
      TableRuntime tableRuntime,
      MixedTable table,
      double availableCore,
      long maxInputSizePerThread) {
    RuntimeSnapshotView state = RuntimeSnapshotView.from(tableRuntime);
    AbstractOptimizingEvaluator.PendingInput pendingInput =
        state.pendingInput instanceof AbstractOptimizingEvaluator.PendingInput
            ? (AbstractOptimizingEvaluator.PendingInput) state.pendingInput
            : null;
    Expression partitionFilter =
        pendingInput == null
            ? Expressions.alwaysTrue()
            : pendingInput.getPartitions().entrySet().stream()
                .map(
                    entry ->
                        ExpressionUtil.convertPartitionDataToDataFilter(
                            table, entry.getKey(), entry.getValue()))
                .reduce(Expressions::or)
                .orElse(Expressions.alwaysTrue());
    long processId = SnowflakeIdGenerator.INSTANCE.generateId();
    ServerTableIdentifier identifier = tableRuntime.getTableIdentifier();
    TableSnapshot snapshot = IcebergTableUtil.getSnapshot(table, tableRuntime);
    if (TableFormat.ICEBERG.equals(table.format())) {
      return new IcebergOptimizingPlanner(
          identifier,
          state.config,
          table,
          snapshot,
          partitionFilter,
          processId,
          availableCore,
          maxInputSizePerThread,
          state.lastMinor,
          state.lastFull,
          state.lastMajor);
    } else if (TableFormat.MIXED_ICEBERG.equals(table.format())) {
      return new MixedIcebergOptimizingPlanner(
          identifier,
          state.config,
          table,
          snapshot,
          partitionFilter,
          processId,
          availableCore,
          maxInputSizePerThread,
          state.lastMinor,
          state.lastFull,
          state.lastMajor);
    } else if (TableFormat.MIXED_HIVE.equals(table.format())) {
      return MixedHiveExtensionLoader.require()
          .createPlanner(
              identifier,
              state.config,
              table,
              snapshot,
              partitionFilter,
              processId,
              availableCore,
              maxInputSizePerThread,
              state.lastMinor,
              state.lastFull,
              state.lastMajor);
    }
    throw new IllegalStateException("Unsupported table format:" + table.format());
  }

  private static final class RuntimeSnapshotView {
    private final OptimizingConfig config;
    private final long currentSnapshotId;
    private final long currentChangeSnapshotId;
    private final long lastMinor;
    private final long lastFull;
    private final long lastMajor;
    private final Object pendingInput;

    private RuntimeSnapshotView(
        OptimizingConfig config,
        long currentSnapshotId,
        long currentChangeSnapshotId,
        long lastMinor,
        long lastFull,
        long lastMajor,
        Object pendingInput) {
      this.config = config;
      this.currentSnapshotId = currentSnapshotId;
      this.currentChangeSnapshotId = currentChangeSnapshotId;
      this.lastMinor = lastMinor;
      this.lastFull = lastFull;
      this.lastMajor = lastMajor;
      this.pendingInput = pendingInput;
    }

    @SuppressWarnings("deprecation")
    private static RuntimeSnapshotView from(TableRuntime tableRuntime) {
      if (tableRuntime instanceof OptimizationContext) {
        OptimizationContext ctx = (OptimizationContext) tableRuntime;
        return new RuntimeSnapshotView(
            ctx.getOptimizingConfig(),
            ctx.getCurrentSnapshotId(),
            ctx.getCurrentChangeSnapshotId(),
            ctx.getLastMinorOptimizingTime(),
            ctx.getLastFullOptimizingTime(),
            ctx.getLastMajorOptimizingTime(),
            ctx.getPendingInput());
      }
      OptimizingConfig config =
          tableRuntime.getTableConfiguration() == null
              ? new OptimizingConfig()
              : tableRuntime.getTableConfiguration().getOptimizingConfig();
      TableRuntimeOptimizingState state = tableRuntime.getState(OPTIMIZING_STATE_KEY);
      if (state == null) {
        state = new TableRuntimeOptimizingState();
      }
      return new RuntimeSnapshotView(
          config,
          state.getCurrentSnapshotId(),
          state.getCurrentChangeSnapshotId(),
          state.getLastMinorOptimizingTime(),
          state.getLastFullOptimizingTime(),
          state.getLastMajorOptimizingTime(),
          tableRuntime.getState(PENDING_INPUT_KEY));
    }
  }
}
