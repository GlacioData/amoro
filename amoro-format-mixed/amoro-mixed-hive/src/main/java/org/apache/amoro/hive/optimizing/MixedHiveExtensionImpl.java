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

package org.apache.amoro.hive.optimizing;

import static org.apache.amoro.hive.op.UpdateHiveFiles.DELETE_UNTRACKED_HIVE_FILE;
import static org.apache.amoro.hive.op.UpdateHiveFiles.SYNC_DATA_TO_HIVE;

import org.apache.amoro.ServerTableIdentifier;
import org.apache.amoro.TableRuntime;
import org.apache.amoro.config.OptimizingConfig;
import org.apache.amoro.data.FileNameRules;
import org.apache.amoro.formats.iceberg.spi.MixedHiveExtension;
import org.apache.amoro.hive.HMSClientPool;
import org.apache.amoro.hive.optimizing.plan.MixedHiveOptimizingEvaluator;
import org.apache.amoro.hive.optimizing.plan.MixedHiveOptimizingPlanner;
import org.apache.amoro.hive.process.HiveCommitSyncProcess;
import org.apache.amoro.hive.table.SupportHive;
import org.apache.amoro.hive.utils.HiveLocationUtil;
import org.apache.amoro.hive.utils.HiveMetaSynchronizer;
import org.apache.amoro.hive.utils.HivePartitionUtil;
import org.apache.amoro.hive.utils.HiveTableUtil;
import org.apache.amoro.hive.utils.TableTypeUtil;
import org.apache.amoro.optimizing.RewriteFilesOutput;
import org.apache.amoro.optimizing.RewriteStageTask;
import org.apache.amoro.optimizing.plan.AbstractOptimizingEvaluator;
import org.apache.amoro.optimizing.plan.AbstractOptimizingPlanner;
import org.apache.amoro.process.ExecuteEngine;
import org.apache.amoro.process.TableProcess;
import org.apache.amoro.properties.HiveTableProperties;
import org.apache.amoro.table.MixedTable;
import org.apache.amoro.table.TableSnapshot;
import org.apache.amoro.table.UnkeyedTable;
import org.apache.amoro.utils.TableFileUtil;
import org.apache.amoro.utils.TablePropertyUtil;
import org.apache.hadoop.hive.metastore.api.Partition;
import org.apache.hadoop.hive.metastore.api.Table;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.StructLike;
import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.StructLikeMap;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.BiConsumer;
import java.util.stream.Collectors;

/**
 * {@link MixedHiveExtension} SPI implementation bridging Mixed-Hive evaluators, planners, Hive
 * location exclusions, commit file moves, and HMS commit synchronization into {@code
 * amoro-format-iceberg}.
 */
public final class MixedHiveExtensionImpl implements MixedHiveExtension {

  private static final Logger LOG = LoggerFactory.getLogger(MixedHiveExtensionImpl.class);

  @Override
  public boolean isHiveTable(MixedTable table) {
    return TableTypeUtil.isHive(table);
  }

  @Override
  public Set<String> getHiveLocations(MixedTable table) {
    return HiveLocationUtil.getHiveLocation(table);
  }

  @Override
  public AbstractOptimizingEvaluator createEvaluator(
      ServerTableIdentifier identifier,
      OptimizingConfig config,
      MixedTable table,
      TableSnapshot snapshot,
      int maxPendingPartitions,
      long lastMinorOptimizingTime,
      long lastFullOptimizingTime,
      long lastMajorOptimizingTime) {
    return new MixedHiveOptimizingEvaluator(
        identifier,
        config,
        table,
        snapshot,
        maxPendingPartitions,
        lastMinorOptimizingTime,
        lastFullOptimizingTime,
        lastMajorOptimizingTime);
  }

  @Override
  public AbstractOptimizingPlanner createPlanner(
      ServerTableIdentifier identifier,
      OptimizingConfig config,
      MixedTable table,
      TableSnapshot snapshot,
      Expression partitionFilter,
      long processId,
      double availableCore,
      long maxInputSizePerThread,
      long lastMinorOptimizingTime,
      long lastFullOptimizingTime,
      long lastMajorOptimizingTime) {
    return new MixedHiveOptimizingPlanner(
        identifier,
        config,
        table,
        snapshot,
        partitionFilter,
        processId,
        availableCore,
        maxInputSizePerThread,
        lastMinorOptimizingTime,
        lastFullOptimizingTime,
        lastMajorOptimizingTime);
  }

  @Nullable
  @Override
  public List<DataFile> moveFilesToHiveIfNeeded(
      MixedTable table, Collection<RewriteStageTask> tasks, boolean moveFileToHive) {
    if (!moveFileToHive) {
      return null;
    }

    HMSClientPool hiveClient = ((SupportHive) table).getHMSClient();
    Map<String, String> partitionPathMap = new HashMap<>();
    Types.StructType partitionSchema =
        table.isUnkeyedTable()
            ? table.asUnkeyedTable().spec().partitionType()
            : table.asKeyedTable().baseTable().spec().partitionType();

    List<DataFile> newTargetFiles = new ArrayList<>();
    for (RewriteStageTask task : tasks) {
      if (task.getOutput() == null) {
        continue;
      }
      RewriteFilesOutput output = task.getOutput();
      DataFile[] dataFiles = output.getDataFiles();
      if (dataFiles == null) {
        continue;
      }

      List<DataFile> targetFiles = Arrays.stream(dataFiles).collect(Collectors.toList());
      long maxTransactionId =
          targetFiles.stream()
              .mapToLong(dataFile -> FileNameRules.parseTransactionId(dataFile.path().toString()))
              .max()
              .orElse(0L);

      for (DataFile targetFile : targetFiles) {
        String partitionPath =
            partitionPathMap.computeIfAbsent(
                task.getPartition(),
                key ->
                    getPartitionPath(
                        table, hiveClient, maxTransactionId, targetFile, partitionSchema));
        DataFile finalDataFile = moveTargetFile(table, targetFile, partitionPath);
        newTargetFiles.add(finalDataFile);
      }
    }
    return newTargetFiles;
  }

  @Override
  public void configureHiveCommitProperties(
      MixedTable table, boolean moveFileToHive, BiConsumer<String, String> propertySetter) {
    if (TableTypeUtil.isHive(table)) {
      if (!moveFileToHive) {
        propertySetter.accept(DELETE_UNTRACKED_HIVE_FILE, "true");
      }
      propertySetter.accept(SYNC_DATA_TO_HIVE, "true");
    }
  }

  @Override
  public Optional<TableProcess> triggerHiveCommitSync(
      TableRuntime tableRuntime, ExecuteEngine localEngine) {
    return Optional.of(new HiveCommitSyncProcess(tableRuntime, localEngine));
  }

  @Override
  public TableProcess recoverHiveCommitSync(TableRuntime tableRuntime, ExecuteEngine localEngine) {
    return new HiveCommitSyncProcess(tableRuntime, localEngine);
  }

  @Override
  public void syncHiveMetadataIdempotently(MixedTable table) {
    if (isHiveTable(table)) {
      SupportHive supportHive = (SupportHive) table;
      if (table.spec().isUnpartitioned()) {
        try {
          supportHive
              .getHMSClient()
              .run(client -> client.getTable(table.id().getDatabase(), table.id().getTableName()));
        } catch (Exception e) {
          throw new RuntimeException(
              "Failed to verify HMS connectivity for unpartitioned Hive table " + table.id(), e);
        }
      }
      HiveMetaSynchronizer.syncMixedTableDataToHive(supportHive);
    }
  }

  private static String getPartitionPath(
      MixedTable table,
      HMSClientPool hiveClient,
      long maxTransactionId,
      DataFile targetFile,
      Types.StructType partitionSchema) {
    String icebergPartitionLocation = getIcebergPartitionLocation(table, targetFile.partition());
    if (icebergPartitionLocation != null) {
      return icebergPartitionLocation;
    }
    if (table.spec().isUnpartitioned()) {
      try {
        Table hiveTable =
            ((SupportHive) table)
                .getHMSClient()
                .run(
                    client -> client.getTable(table.id().getDatabase(), table.id().getTableName()));
        return hiveTable.getSd().getLocation();
      } catch (Exception e) {
        LOG.error("Get hive table failed", e);
        throw new RuntimeException("Get hive table failed", e);
      }
    }
    List<String> partitionValues =
        HivePartitionUtil.partitionValuesAsList(targetFile.partition(), partitionSchema);
    String hiveSubdirectory =
        table.isKeyedTable()
            ? HiveTableUtil.newHiveSubdirectory(maxTransactionId)
            : HiveTableUtil.newHiveSubdirectory();

    Partition partition = HivePartitionUtil.getPartition(hiveClient, table, partitionValues);
    if (partition == null) {
      return HiveTableUtil.newHiveDataLocation(
          ((SupportHive) table).hiveLocation(),
          table.spec(),
          targetFile.partition(),
          hiveSubdirectory);
    }
    return partition.getSd().getLocation();
  }

  @Nullable
  private static String getIcebergPartitionLocation(MixedTable table, StructLike partitionData) {
    UnkeyedTable baseTable =
        table.isKeyedTable() ? table.asKeyedTable().baseTable() : table.asUnkeyedTable();
    StructLikeMap<Map<String, String>> partitionProperty = baseTable.partitionProperty();
    Map<String, String> property =
        partitionProperty.get(
            table.spec().isUnpartitioned() ? TablePropertyUtil.EMPTY_STRUCT : partitionData);
    if (property == null) {
      return null;
    }
    return property.get(HiveTableProperties.PARTITION_PROPERTIES_KEY_HIVE_LOCATION);
  }

  private static DataFile moveTargetFile(
      MixedTable table, DataFile targetFile, String hiveLocation) {
    String oldFilePath = targetFile.path().toString();
    String newFilePath = TableFileUtil.getNewFilePath(hiveLocation, oldFilePath);

    if (!table.io().exists(newFilePath)) {
      if (!table.io().exists(hiveLocation)) {
        LOG.debug(
            "{} hive location {} does not exist and need to mkdir before rename",
            table.id(),
            hiveLocation);
        table.io().asFileSystemIO().makeDirectories(hiveLocation);
      }
      table.io().asFileSystemIO().rename(oldFilePath, newFilePath);
      LOG.debug("{} move file from {} to {}", table.id(), oldFilePath, newFilePath);
    }

    // org.apache.iceberg.BaseFile.set updates internal file path field cleanly.
    ((StructLike) targetFile).set(1, newFilePath);
    return targetFile;
  }
}
