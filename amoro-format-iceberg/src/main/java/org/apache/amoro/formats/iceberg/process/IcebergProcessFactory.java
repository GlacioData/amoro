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

package org.apache.amoro.formats.iceberg.process;

import org.apache.amoro.Action;
import org.apache.amoro.AmoroTable;
import org.apache.amoro.IcebergActions;
import org.apache.amoro.TableFormat;
import org.apache.amoro.TableRuntime;
import org.apache.amoro.config.ConfigOption;
import org.apache.amoro.config.ConfigOptions;
import org.apache.amoro.config.Configurations;
import org.apache.amoro.formats.iceberg.optimizing.KeyedTableCommit;
import org.apache.amoro.formats.iceberg.optimizing.UnKeyedTableCommit;
import org.apache.amoro.formats.iceberg.spi.MixedHiveExtensionLoader;
import org.apache.amoro.formats.iceberg.utils.IcebergTableUtil;
import org.apache.amoro.optimizing.RewriteStageTask;
import org.apache.amoro.optimizing.TableOptimizingCommitter;
import org.apache.amoro.optimizing.TableOptimizingPlanner;
import org.apache.amoro.process.ExecuteEngine;
import org.apache.amoro.process.LocalExecutionEngine;
import org.apache.amoro.process.ProcessFactory;
import org.apache.amoro.process.ProcessTriggerStrategy;
import org.apache.amoro.process.RecoverProcessFailedException;
import org.apache.amoro.process.StagedTaskDescriptor;
import org.apache.amoro.process.TableProcess;
import org.apache.amoro.process.TableProcessStore;
import org.apache.amoro.shade.guava32.com.google.common.collect.Lists;
import org.apache.amoro.shade.guava32.com.google.common.collect.Maps;
import org.apache.amoro.table.MixedTable;
import org.apache.amoro.table.TableCleanupState;
import org.apache.commons.lang3.tuple.Pair;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;

/** Default process factory for Iceberg and Iceberg-backed Mixed maintenance actions. */
public class IcebergProcessFactory implements ProcessFactory {

  public static final String PLUGIN_NAME = "iceberg";
  public static final ConfigOption<Boolean> SNAPSHOT_EXPIRE_ENABLED =
      ConfigOptions.key("expire-snapshots.enabled").booleanType().defaultValue(true);

  public static final ConfigOption<Duration> SNAPSHOT_EXPIRE_INTERVAL =
      ConfigOptions.key("expire-snapshots.interval")
          .durationType()
          .defaultValue(Duration.ofHours(1));

  public static final ConfigOption<Boolean> ORPHAN_FILES_CLEANING_ENABLED =
      ConfigOptions.key("clean-orphan-files.enabled").booleanType().defaultValue(true);

  public static final ConfigOption<Duration> ORPHAN_FILES_CLEANING_INTERVAL =
      ConfigOptions.key("clean-orphan-files.interval")
          .durationType()
          .defaultValue(Duration.ofDays(1));

  public static final ConfigOption<Boolean> DANGLING_DELETE_FILES_CLEANING_ENABLED =
      ConfigOptions.key("clean-dangling-delete-files.enabled").booleanType().defaultValue(true);

  public static final ConfigOption<Duration> DANGLING_DELETE_FILES_CLEANING_INTERVAL =
      ConfigOptions.key("clean-dangling-delete-files.interval")
          .durationType()
          .defaultValue(Duration.ofDays(1));

  public static final ConfigOption<Boolean> DATA_EXPIRE_ENABLED =
      ConfigOptions.key("expire-data.enabled").booleanType().defaultValue(true);

  public static final ConfigOption<Duration> DATA_EXPIRE_INTERVAL =
      ConfigOptions.key("expire-data.interval").durationType().defaultValue(Duration.ofDays(1));

  public static final ConfigOption<Boolean> AUTO_CREATE_TAGS_ENABLED =
      ConfigOptions.key("auto-create-tags.enabled").booleanType().defaultValue(true);

  public static final ConfigOption<Duration> AUTO_CREATE_TAGS_INTERVAL =
      ConfigOptions.key("auto-create-tags.interval")
          .durationType()
          .defaultValue(Duration.ofMinutes(1));

  public static final ConfigOption<Boolean> SYNC_HIVE_TABLES_ENABLED =
      ConfigOptions.key("sync-hive-tables.enabled").booleanType().defaultValue(false);

  public static final ConfigOption<Duration> SYNC_HIVE_TABLES_INTERVAL =
      ConfigOptions.key("sync-hive-tables.interval")
          .durationType()
          .defaultValue(Duration.ofMinutes(10));

  private ExecuteEngine localEngine;
  private final Map<Action, ProcessTriggerStrategy> actions = Maps.newHashMap();
  private final List<TableFormat> formats =
      Lists.newArrayList(TableFormat.ICEBERG, TableFormat.MIXED_ICEBERG, TableFormat.MIXED_HIVE);

  @Override
  public void availableExecuteEngines(Collection<ExecuteEngine> allAvailableEngines) {
    for (ExecuteEngine engine : allAvailableEngines) {
      if (engine instanceof LocalExecutionEngine) {
        this.localEngine = engine;
      }
    }
  }

  @Override
  public Map<TableFormat, Set<Action>> supportedActions() {
    return formats.stream()
        .map(f -> Pair.of(f, actions.keySet()))
        .collect(Collectors.toMap(Pair::getKey, Pair::getValue));
  }

  @Override
  public ProcessTriggerStrategy triggerStrategy(TableFormat format, Action action) {
    return actions.getOrDefault(action, ProcessTriggerStrategy.METADATA_TRIGGER);
  }

  @Override
  public Set<TableFormat> supportedFormats() {
    return new HashSet<>(formats);
  }

  @Override
  public TableOptimizingPlanner createPlanner(
      TableRuntime tableRuntime,
      AmoroTable<?> table,
      double availableCore,
      long maxInputSizePerThread) {
    MixedTable mixedTable = (MixedTable) table.originalTable();
    return IcebergTableUtil.createOptimizingPlanner(
        tableRuntime, mixedTable, availableCore, maxInputSizePerThread);
  }

  @Override
  public TableOptimizingCommitter createCommitter(
      AmoroTable<?> table,
      long targetSnapshotId,
      long targetChangeSnapshotId,
      Collection<? extends StagedTaskDescriptor<?, ?, ?>> successTasks,
      Map<String, Long> fromSequence,
      Map<String, Long> toSequence) {
    return createCommitter(
        table,
        targetSnapshotId,
        targetChangeSnapshotId,
        successTasks,
        fromSequence,
        toSequence,
        0L,
        null);
  }

  /** Creates a committer stamping {@code processId} and {@code commitToken} into summaries. */
  @SuppressWarnings("unchecked")
  public TableOptimizingCommitter createCommitter(
      AmoroTable<?> table,
      long targetSnapshotId,
      long targetChangeSnapshotId,
      Collection<? extends StagedTaskDescriptor<?, ?, ?>> successTasks,
      Map<String, Long> fromSequence,
      Map<String, Long> toSequence,
      long processId,
      String commitToken) {
    MixedTable mixedTable = (MixedTable) table.originalTable();
    List<RewriteStageTask> tasks = new ArrayList<>(((Collection<RewriteStageTask>) successTasks));
    if (mixedTable.isUnkeyedTable()) {
      return new UnKeyedTableCommit(targetSnapshotId, mixedTable, tasks, processId, commitToken);
    } else {
      return new KeyedTableCommit(
          mixedTable, tasks, targetSnapshotId, fromSequence, toSequence, processId, commitToken);
    }
  }

  @Override
  public Optional<TableProcess> trigger(TableRuntime tableRuntime, Action action) {
    if (!actions.containsKey(action)) {
      return Optional.empty();
    }

    if (IcebergActions.EXPIRE_SNAPSHOTS.equals(action)) {
      return triggerExpireSnapshot(tableRuntime);
    } else if (IcebergActions.CLEAN_ORPHAN.equals(action)) {
      return triggerCleanOrphans(tableRuntime);
    } else if (IcebergActions.CLEAN_DANGLING_DELETE.equals(action)) {
      return triggerCleanDanglingDelete(tableRuntime);
    } else if (IcebergActions.EXPIRE_DATA.equals(action)) {
      return triggerDataExpiring(tableRuntime);
    } else if (IcebergActions.AUTO_CREATE_TAGS.equals(action)) {
      return triggerAutoCreateTag(tableRuntime);
    } else if (IcebergActions.SYNC_HIVE_TABLES.equals(action)) {
      return triggerHiveCommitSync(tableRuntime);
    }

    return Optional.empty();
  }

  @Override
  public TableProcess recover(TableRuntime tableRuntime, TableProcessStore store)
      throws RecoverProcessFailedException {
    Action action = store.getAction();
    if (localEngine == null) {
      throw new RecoverProcessFailedException(
          "Local execution engine is not available for IcebergProcessFactory, "
              + "cannot recover action: "
              + action);
    }

    // Stateless, idempotent one-shot local maintenance tasks rebuild cleanly so they can run again.
    if (IcebergActions.EXPIRE_SNAPSHOTS.equals(action)) {
      return new SnapshotsExpiringProcess(tableRuntime, localEngine);
    } else if (IcebergActions.CLEAN_ORPHAN.equals(action)) {
      return new OrphanFilesCleaningProcess(tableRuntime, localEngine);
    } else if (IcebergActions.CLEAN_DANGLING_DELETE.equals(action)) {
      return new DanglingDeleteFilesCleaningProcess(tableRuntime, localEngine);
    } else if (IcebergActions.EXPIRE_DATA.equals(action)) {
      return new DataExpiringProcess(tableRuntime, localEngine);
    } else if (IcebergActions.AUTO_CREATE_TAGS.equals(action)) {
      return new TagsAutoCreatingProcess(tableRuntime, localEngine);
    } else if (IcebergActions.SYNC_HIVE_TABLES.equals(action)) {
      return MixedHiveExtensionLoader.recoverHiveCommitSync(tableRuntime, localEngine);
    }

    throw new RecoverProcessFailedException(
        "Unsupported action for IcebergProcessFactory: " + action);
  }

  @Override
  public void open(Map<String, String> properties) {
    if (properties == null || properties.isEmpty()) {
      return;
    }
    Configurations configs = Configurations.fromMap(properties);
    registerIntervalAction(
        configs,
        SNAPSHOT_EXPIRE_ENABLED,
        SNAPSHOT_EXPIRE_INTERVAL,
        IcebergActions.EXPIRE_SNAPSHOTS);
    registerIntervalAction(
        configs,
        ORPHAN_FILES_CLEANING_ENABLED,
        ORPHAN_FILES_CLEANING_INTERVAL,
        IcebergActions.CLEAN_ORPHAN);
    registerIntervalAction(
        configs,
        DANGLING_DELETE_FILES_CLEANING_ENABLED,
        DANGLING_DELETE_FILES_CLEANING_INTERVAL,
        IcebergActions.CLEAN_DANGLING_DELETE);
    registerIntervalAction(
        configs, DATA_EXPIRE_ENABLED, DATA_EXPIRE_INTERVAL, IcebergActions.EXPIRE_DATA);
    registerIntervalAction(
        configs,
        AUTO_CREATE_TAGS_ENABLED,
        AUTO_CREATE_TAGS_INTERVAL,
        IcebergActions.AUTO_CREATE_TAGS);
    registerIntervalAction(
        configs,
        SYNC_HIVE_TABLES_ENABLED,
        SYNC_HIVE_TABLES_INTERVAL,
        IcebergActions.SYNC_HIVE_TABLES);
  }

  private void registerIntervalAction(
      Configurations configs,
      ConfigOption<Boolean> enabledOpt,
      ConfigOption<Duration> intervalOpt,
      Action action) {
    if (configs.getBoolean(enabledOpt)) {
      this.actions.put(
          action, ProcessTriggerStrategy.triggerAtFixRate(configs.getDuration(intervalOpt)));
    }
  }

  private boolean isIntervalDue(TableRuntime tableRuntime, Action action, long lastExecuteTime) {
    ProcessTriggerStrategy strategy = actions.get(action);
    return System.currentTimeMillis() - lastExecuteTime >= strategy.getTriggerInterval().toMillis();
  }

  @SuppressWarnings("deprecation")
  private Optional<TableProcess> triggerExpireSnapshot(TableRuntime tableRuntime) {
    if (localEngine == null || !tableRuntime.getTableConfiguration().isExpireSnapshotEnabled()) {
      return Optional.empty();
    }
    long lastExecuteTime =
        tableRuntime.getState(TableCleanupState.KEY).getLastSnapshotsExpiringTime();
    if (!isIntervalDue(tableRuntime, IcebergActions.EXPIRE_SNAPSHOTS, lastExecuteTime)) {
      return Optional.empty();
    }
    return Optional.of(new SnapshotsExpiringProcess(tableRuntime, localEngine));
  }

  @SuppressWarnings("deprecation")
  private Optional<TableProcess> triggerCleanOrphans(TableRuntime tableRuntime) {
    if (localEngine == null || !tableRuntime.getTableConfiguration().isCleanOrphanEnabled()) {
      return Optional.empty();
    }
    long lastExecuteTime =
        tableRuntime.getState(TableCleanupState.KEY).getLastOrphanFilesCleanTime();
    if (!isIntervalDue(tableRuntime, IcebergActions.CLEAN_ORPHAN, lastExecuteTime)) {
      return Optional.empty();
    }
    return Optional.of(new OrphanFilesCleaningProcess(tableRuntime, localEngine));
  }

  @SuppressWarnings("deprecation")
  private Optional<TableProcess> triggerCleanDanglingDelete(TableRuntime tableRuntime) {
    if (localEngine == null
        || !tableRuntime.getTableConfiguration().isDeleteDanglingDeleteFilesEnabled()) {
      return Optional.empty();
    }
    long lastExecuteTime =
        tableRuntime.getState(TableCleanupState.KEY).getLastDanglingDeleteFilesCleanTime();
    if (!isIntervalDue(tableRuntime, IcebergActions.CLEAN_DANGLING_DELETE, lastExecuteTime)) {
      return Optional.empty();
    }
    return Optional.of(new DanglingDeleteFilesCleaningProcess(tableRuntime, localEngine));
  }

  @SuppressWarnings("deprecation")
  private Optional<TableProcess> triggerDataExpiring(TableRuntime tableRuntime) {
    if (localEngine == null
        || !tableRuntime.getTableConfiguration().getExpiringDataConfig().isEnabled()) {
      return Optional.empty();
    }
    long lastExecuteTime = tableRuntime.getState(TableCleanupState.KEY).getLastDataExpiringTime();
    if (!isIntervalDue(tableRuntime, IcebergActions.EXPIRE_DATA, lastExecuteTime)) {
      return Optional.empty();
    }
    return Optional.of(new DataExpiringProcess(tableRuntime, localEngine));
  }

  @SuppressWarnings("deprecation")
  private Optional<TableProcess> triggerAutoCreateTag(TableRuntime tableRuntime) {
    if (localEngine == null
        || tableRuntime.getFormat() != TableFormat.ICEBERG
        || !tableRuntime.getTableConfiguration().getTagConfiguration().isAutoCreateTag()) {
      return Optional.empty();
    }
    return Optional.of(new TagsAutoCreatingProcess(tableRuntime, localEngine));
  }

  private Optional<TableProcess> triggerHiveCommitSync(TableRuntime tableRuntime) {
    if (localEngine == null || tableRuntime.getFormat() != TableFormat.MIXED_HIVE) {
      return Optional.empty();
    }
    return MixedHiveExtensionLoader.triggerHiveCommitSync(tableRuntime, localEngine);
  }

  @Override
  public void close() {}

  @Override
  public String name() {
    return PLUGIN_NAME;
  }
}
