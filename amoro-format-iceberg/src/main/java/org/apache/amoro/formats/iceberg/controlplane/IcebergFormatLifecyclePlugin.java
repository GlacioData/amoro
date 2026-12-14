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

package org.apache.amoro.formats.iceberg.controlplane;

import org.apache.amoro.Action;
import org.apache.amoro.AmoroTable;
import org.apache.amoro.IcebergActions;
import org.apache.amoro.TableFormat;
import org.apache.amoro.TableRuntime;
import org.apache.amoro.config.ConfigHelpers;
import org.apache.amoro.config.ConfigOption;
import org.apache.amoro.config.ConfigOptions;
import org.apache.amoro.config.Configurations;
import org.apache.amoro.config.DataExpirationConfig;
import org.apache.amoro.config.OptimizingConfig;
import org.apache.amoro.config.TableConfiguration;
import org.apache.amoro.config.TagConfiguration;
import org.apache.amoro.controlplane.spi.ActionCommitContext;
import org.apache.amoro.controlplane.spi.ActionConflictPolicy;
import org.apache.amoro.controlplane.spi.ActionDescriptor;
import org.apache.amoro.controlplane.spi.ActionEvalContext;
import org.apache.amoro.controlplane.spi.ActionPlanContext;
import org.apache.amoro.controlplane.spi.ActionUrgency;
import org.apache.amoro.controlplane.spi.CapabilityTag;
import org.apache.amoro.controlplane.spi.CleanupTimestampField;
import org.apache.amoro.controlplane.spi.CommitPublicationProbe;
import org.apache.amoro.controlplane.spi.ExecutionMode;
import org.apache.amoro.controlplane.spi.ExecutionRequirement;
import org.apache.amoro.controlplane.spi.FormatLifecyclePlugin;
import org.apache.amoro.controlplane.spi.LocalActionTask;
import org.apache.amoro.controlplane.spi.LocalMaintenanceSpec;
import org.apache.amoro.controlplane.spi.PinExclusionCapability;
import org.apache.amoro.controlplane.spi.StandardMaintenanceOp;
import org.apache.amoro.controlplane.spi.TableActionClass;
import org.apache.amoro.controlplane.spi.TableActionEvaluation;
import org.apache.amoro.controlplane.spi.TableActionPlan;
import org.apache.amoro.controlplane.spi.TableVersionStamp;
import org.apache.amoro.formats.iceberg.optimizing.KeyedTableCommit;
import org.apache.amoro.formats.iceberg.optimizing.UnKeyedTableCommit;
import org.apache.amoro.formats.iceberg.spi.MixedHiveExtension;
import org.apache.amoro.formats.iceberg.spi.MixedHiveExtensionLoader;
import org.apache.amoro.formats.iceberg.utils.IcebergTableUtil;
import org.apache.amoro.optimizing.OptimizingPlanResult;
import org.apache.amoro.optimizing.RewriteStageTask;
import org.apache.amoro.optimizing.TableOptimizingCommitter;
import org.apache.amoro.optimizing.TableOptimizingPlanner;
import org.apache.amoro.process.ProcessFactory;
import org.apache.amoro.process.StagedTaskDescriptor;
import org.apache.amoro.table.BaseTable;
import org.apache.amoro.table.ChangeTable;
import org.apache.amoro.table.KeyedTable;
import org.apache.amoro.table.MixedTable;
import org.apache.amoro.table.TableCleanupState;
import org.apache.amoro.table.TableProperties;
import org.apache.amoro.table.UnkeyedTable;
import org.apache.amoro.utils.CompatiblePropertyUtil;
import org.apache.amoro.utils.IcebergThreadPools;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.SystemProperties;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.EnumMap;
import java.util.EnumSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CancellationException;

/**
 * Native {@link FormatLifecyclePlugin} implementation for {@link TableFormat#ICEBERG}, {@link
 * TableFormat#MIXED_ICEBERG}, and {@link TableFormat#MIXED_HIVE}.
 *
 * <p>Implements unified configuration validation, per-format optimizing gates, native Iceberg /
 * Mixed optimizing planning and token-stamping commits, and all six {@link
 * ExecutionMode#LOCAL_AMS_MAINTENANCE} maintenance actions without delegating to {@link
 * ProcessFactory}.
 */
public final class IcebergFormatLifecyclePlugin implements FormatLifecyclePlugin {

  private static final Logger LOG = LoggerFactory.getLogger(IcebergFormatLifecyclePlugin.class);

  /** Canonical plugin identifier registered in {@code lifecycle-plugins.yaml}. */
  public static final String PLUGIN_NAME = "iceberg";

  /** Global optimizing enable toggle property key. */
  public static final String OPTIMIZING_ENABLED_KEY = "optimizing.enabled";

  /** Optional per-format optimizing toggle override for {@link TableFormat#ICEBERG}. */
  public static final String ICEBERG_OPTIMIZING_ENABLED_KEY = "iceberg.optimizing.enabled";

  /** Optional per-format optimizing toggle override for {@link TableFormat#MIXED_ICEBERG}. */
  public static final String MIXED_ICEBERG_OPTIMIZING_ENABLED_KEY =
      "mixed-iceberg.optimizing.enabled";

  /** Optional per-format optimizing toggle override for {@link TableFormat#MIXED_HIVE}. */
  public static final String MIXED_HIVE_OPTIMIZING_ENABLED_KEY = "mixed-hive.optimizing.enabled";

  public static final String EXPIRE_SNAPSHOTS_ENABLED_KEY = "expire-snapshots.enabled";
  public static final String EXPIRE_SNAPSHOTS_INTERVAL_KEY = "expire-snapshots.interval";
  public static final String CLEAN_ORPHAN_FILES_ENABLED_KEY = "clean-orphan-files.enabled";
  public static final String CLEAN_ORPHAN_FILES_INTERVAL_KEY = "clean-orphan-files.interval";
  public static final String CLEAN_DANGLING_DELETE_FILES_ENABLED_KEY =
      "clean-dangling-delete-files.enabled";
  public static final String CLEAN_DANGLING_DELETE_FILES_INTERVAL_KEY =
      "clean-dangling-delete-files.interval";
  public static final String EXPIRE_DATA_ENABLED_KEY = "expire-data.enabled";
  public static final String EXPIRE_DATA_INTERVAL_KEY = "expire-data.interval";
  public static final String AUTO_CREATE_TAGS_ENABLED_KEY = "auto-create-tags.enabled";
  public static final String AUTO_CREATE_TAGS_INTERVAL_KEY = "auto-create-tags.interval";
  public static final String SYNC_HIVE_TABLES_ENABLED_KEY = "sync-hive-tables.enabled";
  public static final String SYNC_HIVE_TABLES_INTERVAL_KEY = "sync-hive-tables.interval";

  private static final ConfigOption<Integer> TABLE_MANIFEST_IO_THREAD_COUNT =
      ConfigOptions.key("table-manifest-io.thread-count").intType().defaultValue(20);

  private static final ConfigOption<Integer> TABLE_MANIFEST_IO_PLANNING_THREAD_COUNT =
      ConfigOptions.key("self-optimizing.plan-manifest-io-thread-count").intType().defaultValue(10);

  private static final ConfigOption<Integer> TABLE_MANIFEST_IO_COMMIT_THREAD_COUNT =
      ConfigOptions.key("self-optimizing.commit-manifest-io-thread-count")
          .intType()
          .defaultValue(10);

  private static final Set<TableFormat> SUPPORTED_FORMATS =
      immutableFormats(TableFormat.ICEBERG, TableFormat.MIXED_ICEBERG, TableFormat.MIXED_HIVE);

  private static final ExecutionRequirement REWRITE_REQUIREMENT =
      ExecutionRequirement.optimizerTasks(CapabilityTag.CPU_GENERAL);

  private static final LocalActionTask SYNC_HIVE_TABLES_TASK =
      execContext -> {
        Objects.requireNonNull(execContext, "LocalActionExecutionContext must not be null");
        if (execContext.isCancelled()) {
          throw new CancellationException(
              "sync-hive-tables cancelled before execution for "
                  + execContext.getTableIdentifier());
        }
        MixedHiveExtension extension = MixedHiveExtensionLoader.require();
        AmoroTable<?> amoroTable = execContext.loadTable();
        if (amoroTable == null || !(amoroTable.originalTable() instanceof MixedTable)) {
          throw new IllegalStateException(
              "Expected MixedTable for sync-hive-tables on " + execContext.getTableIdentifier());
        }
        extension.syncHiveMetadataIdempotently((MixedTable) amoroTable.originalTable());
        return Collections.emptyMap();
      };

  private static final Map<String, MaintenanceActionDef> ACTION_DEFS_BY_NAME =
      MaintenanceActionDef.indexByName();

  private volatile PluginConfig config = PluginConfig.DEFAULT;
  private final IcebergCommitPublicationProbe icebergProbe = new IcebergCommitPublicationProbe();
  private final MixedCommitPublicationProbe mixedProbe = new MixedCommitPublicationProbe();

  /** Side-effect-free constructor required for {@link java.util.ServiceLoader}. */
  public IcebergFormatLifecyclePlugin() {}

  @Override
  public void validateProperties(@Nullable Map<String, String> properties) {
    PluginConfig.parse(properties);
  }

  @Override
  public void open(@Nullable Map<String, String> properties) {
    this.config = PluginConfig.parse(properties);
  }

  @Override
  public void close() {}

  @Override
  public void initializeServerRuntime(@Nullable Configurations serverConfigs) {
    Configurations configs = serverConfigs != null ? serverConfigs : new Configurations();
    int halfCores = Runtime.getRuntime().availableProcessors() / 2;
    int workerThreadPoolSize =
        Math.max(halfCores, configs.getInteger(TABLE_MANIFEST_IO_THREAD_COUNT));
    System.setProperty(
        SystemProperties.WORKER_THREAD_POOL_SIZE_PROP, String.valueOf(workerThreadPoolSize));
    int planningThreadPoolSize =
        Math.max(halfCores, configs.getInteger(TABLE_MANIFEST_IO_PLANNING_THREAD_COUNT));
    int commitThreadPoolSize =
        Math.max(halfCores, configs.getInteger(TABLE_MANIFEST_IO_COMMIT_THREAD_COUNT));
    IcebergThreadPools.init(planningThreadPoolSize, commitThreadPoolSize);
  }

  /**
   * Temporary no-op compatibility shim until {@code bindProcessFactory} is removed in S010-PR5.
   *
   * <p>Native lifecycle execution never delegates to legacy {@link ProcessFactory} implementations.
   */
  @Override
  public FormatLifecyclePlugin bindProcessFactory(ProcessFactory factory) {
    return this;
  }

  @Override
  public String name() {
    return PLUGIN_NAME;
  }

  @Override
  public Set<TableFormat> supportedFormats() {
    return SUPPORTED_FORMATS;
  }

  @Override
  public boolean isOptimizingEnabled(@Nullable TableFormat format) {
    return config.isOptimizingEnabled(format);
  }

  @Override
  public boolean isOptimizingEligible(@Nullable TableRuntime runtime) {
    return isOptimizingEligible(config, runtime);
  }

  @Override
  public boolean isActionEnabled(
      @Nullable TableRuntime runtime, @Nullable ActionDescriptor action) {
    if (runtime == null || action == null) {
      return false;
    }
    TableFormat format = runtime.getFormat();
    if (!isIcebergOrMixed(format)) {
      return false;
    }
    PluginConfig current = this.config;
    if (action.getActionClass() == TableActionClass.REWRITE_DATA) {
      return isRewriteDataActionName(action.getActionName())
          && isOptimizingEligible(current, runtime);
    }
    String actionName = action.getActionName();
    MaintenanceActionDef def =
        actionName == null
            ? null
            : ACTION_DEFS_BY_NAME.get(actionName.trim().toLowerCase(Locale.ROOT));
    return def != null
        && def.actionClass == action.getActionClass()
        && current.isActionSupported(format, def)
        && def.isTableEnabled(runtime);
  }

  private static boolean isOptimizingEligible(
      PluginConfig pluginConfig, @Nullable TableRuntime runtime) {
    if (runtime == null || !pluginConfig.isOptimizingEnabled(runtime.getFormat())) {
      return false;
    }
    TableConfiguration tableConfig = tableConfiguration(runtime);
    OptimizingConfig optimizingConfig =
        tableConfig == null ? null : tableConfig.getOptimizingConfig();
    if (optimizingConfig != null) {
      return optimizingConfig.isEnabled();
    }
    Map<String, String> rawConfig = runtime.getTableConfig();
    return rawConfig == null
        || CompatiblePropertyUtil.propertyAsBoolean(
            rawConfig,
            TableProperties.ENABLE_SELF_OPTIMIZING,
            TableProperties.ENABLE_SELF_OPTIMIZING_DEFAULT);
  }

  @Override
  public Set<TableActionClass> supportedActionClasses(@Nullable TableFormat format) {
    if (!isIcebergOrMixed(format)) {
      return Collections.emptySet();
    }
    PluginConfig current = this.config;
    EnumSet<TableActionClass> supported = EnumSet.noneOf(TableActionClass.class);
    for (TableActionClass actionClass : TableActionClass.values()) {
      if (!supportedActionNames(current, format, actionClass).isEmpty()) {
        supported.add(actionClass);
      }
    }
    return supported.isEmpty() ? Collections.emptySet() : Collections.unmodifiableSet(supported);
  }

  @Override
  public List<String> supportedActionNames(
      @Nullable TableFormat format, TableActionClass actionClass) {
    return supportedActionNames(config, format, actionClass);
  }

  private static List<String> supportedActionNames(
      PluginConfig current, @Nullable TableFormat format, TableActionClass actionClass) {
    Objects.requireNonNull(actionClass, "actionClass must not be null");
    if (!isIcebergOrMixed(format)) {
      return Collections.emptyList();
    }
    if (actionClass == TableActionClass.REWRITE_DATA) {
      return current.isOptimizingEnabled(format)
          ? Collections.singletonList(TableActionClass.REWRITE_DATA.defaultActionName())
          : Collections.emptyList();
    }
    List<String> names = new ArrayList<>();
    for (MaintenanceActionDef def : MaintenanceActionDef.values()) {
      if (def.actionClass == actionClass && current.isActionSupported(format, def)) {
        names.add(def.actionName);
      }
    }
    return names.isEmpty() ? Collections.emptyList() : Collections.unmodifiableList(names);
  }

  @Override
  public Optional<Duration> scheduleInterval(
      @Nullable TableFormat format, @Nullable TableRuntime runtime, @Nullable String actionName) {
    if (!isIcebergOrMixed(format) || actionName == null) {
      return Optional.empty();
    }
    MaintenanceActionDef def = ACTION_DEFS_BY_NAME.get(actionName.trim().toLowerCase(Locale.ROOT));
    if (def == null || !config.isActionSupported(format, def)) {
      return Optional.empty();
    }
    return Optional.of(config.interval(def));
  }

  @Override
  public ActionConflictPolicy conflictPolicy(TableFormat format) {
    return ActionConflictPolicy.defaultBaseline();
  }

  @Override
  public TableActionEvaluation evaluate(ActionEvalContext context) {
    Objects.requireNonNull(context, "ActionEvalContext must not be null");
    PluginConfig current = this.config;
    TableRuntime tableRuntime = context.getTableRuntime();
    TableFormat format = tableRuntime.getFormat();
    TableActionClass actionClass = context.getActionClass();

    if (actionClass == TableActionClass.REWRITE_DATA) {
      return evaluateOptimizing(current, context, tableRuntime, format);
    }
    return evaluateMaintenance(current, context, tableRuntime, format, actionClass);
  }

  private static TableActionEvaluation evaluateOptimizing(
      PluginConfig current,
      ActionEvalContext context,
      TableRuntime tableRuntime,
      @Nullable TableFormat format) {
    String requestedName = requestedActionName(context);
    if (requestedName != null && !isRewriteDataActionName(requestedName)) {
      return TableActionEvaluation.notNecessary(resolveObservedVersion(context, null));
    }
    if (!isIcebergOrMixed(format) || !isOptimizingEligible(current, tableRuntime)) {
      return TableActionEvaluation.notNecessary(resolveObservedVersion(context, null));
    }
    AmoroTable<?> fallbackTable =
        context.getObservedVersion().isEmpty() && context.getTable() == null
            ? tableRuntime.loadTable()
            : null;
    TableVersionStamp observedVersion = resolveObservedVersion(context, fallbackTable);
    if (observedVersion.isEmpty()) {
      return TableActionEvaluation.notNecessary(observedVersion);
    }
    if (!context.isForceEvaluate() && observedVersion.equals(context.getLastReconciledVersion())) {
      return TableActionEvaluation.notNecessary(observedVersion);
    }
    ActionDescriptor descriptor =
        ActionDescriptor.builder(
                TableActionClass.REWRITE_DATA,
                TableActionClass.REWRITE_DATA.defaultActionName(),
                ActionUrgency.REWRITE)
            .requiredCapability(CapabilityTag.CPU_GENERAL)
            .createdAtMillis(context.getEvaluateTimeMillis())
            .build();
    TableActionEvaluation candidate =
        TableActionEvaluation.necessary(descriptor, observedVersion, observedVersion);
    return confirmOptimizingDemand(context, candidate);
  }

  private static TableActionEvaluation confirmOptimizingDemand(
      ActionEvalContext context, TableActionEvaluation candidate) {
    if (!candidate.isNecessary()
        || context.getTable() == null
        || context.getOptimizationContext() == null) {
      return candidate;
    }
    return context
        .getTable()
        .evaluatePendingInput(context.getOptimizationContext(), Integer.MAX_VALUE)
        .map(result -> candidate.confirmDemand(result, context.getEvaluateTimeMillis()))
        .orElseGet(() -> TableActionEvaluation.notNecessary(candidate.getObservedVersion()));
  }

  private static TableActionEvaluation evaluateMaintenance(
      PluginConfig current,
      ActionEvalContext context,
      TableRuntime tableRuntime,
      @Nullable TableFormat format,
      TableActionClass actionClass) {
    TableVersionStamp observedVersion = resolveObservedVersion(context, null);
    if (!isIcebergOrMixed(format)) {
      return TableActionEvaluation.notNecessary(observedVersion);
    }

    String requestedName = requestedActionName(context);
    if (requestedName != null) {
      MaintenanceActionDef def =
          ACTION_DEFS_BY_NAME.get(requestedName.trim().toLowerCase(Locale.ROOT));
      if (def == null || def.actionClass != actionClass) {
        return TableActionEvaluation.notNecessary(observedVersion);
      }
      return evaluateSingleMaintenance(
          current, context, tableRuntime, format, observedVersion, def);
    }

    TableActionEvaluation deferredFallback = null;
    for (MaintenanceActionDef def : MaintenanceActionDef.values()) {
      if (def.actionClass != actionClass || !current.isActionSupported(format, def)) {
        continue;
      }
      TableActionEvaluation evaluation =
          evaluateSingleMaintenance(current, context, tableRuntime, format, observedVersion, def);
      if (evaluation.isNecessary()) {
        return evaluation;
      }
      if (evaluation.getNextCheckDelayMillis() > 0L
          && (deferredFallback == null
              || evaluation.getNextCheckDelayMillis()
                  < deferredFallback.getNextCheckDelayMillis())) {
        deferredFallback = evaluation;
      }
    }
    return deferredFallback != null
        ? deferredFallback
        : TableActionEvaluation.notNecessary(observedVersion);
  }

  private static TableActionEvaluation evaluateSingleMaintenance(
      PluginConfig current,
      ActionEvalContext context,
      TableRuntime tableRuntime,
      TableFormat format,
      TableVersionStamp observedVersion,
      MaintenanceActionDef def) {
    if (!current.isActionSupported(format, def)) {
      return TableActionEvaluation.notNecessary(observedVersion);
    }
    if (!def.isTableEnabled(tableRuntime)) {
      return TableActionEvaluation.notNecessary(observedVersion);
    }
    if (def.hasCleanupTimestamp()) {
      long lastExecuteTime = def.readLastExecuteTime(tableRuntime);
      if (lastExecuteTime > 0L) {
        long now =
            context.getEvaluateTimeMillis() > 0L
                ? context.getEvaluateTimeMillis()
                : System.currentTimeMillis();
        long intervalMillis = current.intervalMillis(def);
        long elapsed = now - lastExecuteTime;
        if (elapsed < intervalMillis) {
          long delayMillis = Math.min(intervalMillis, Math.max(1L, intervalMillis - elapsed));
          return TableActionEvaluation.notNecessary(observedVersion, delayMillis);
        }
      }
    }
    ActionDescriptor descriptor =
        ActionDescriptor.builder(def.actionClass, def.actionName, def.urgency)
            .requiredCapability(CapabilityTag.CPU_GENERAL)
            .createdAtMillis(context.getEvaluateTimeMillis())
            .build();
    return TableActionEvaluation.necessaryWithRequirement(
        descriptor, observedVersion, TableVersionStamp.empty(), def.executionRequirement());
  }

  @Override
  public TableActionPlan plan(ActionPlanContext context) {
    Objects.requireNonNull(context, "ActionPlanContext must not be null");
    PluginConfig current = this.config;
    TableRuntime tableRuntime = context.getTableRuntime();
    TableFormat format = tableRuntime.getFormat();
    ActionDescriptor descriptor = context.getDescriptor();

    if (descriptor.getActionClass() == TableActionClass.REWRITE_DATA
        && isRewriteDataActionName(descriptor.getActionName())) {
      return planOptimizing(current, context, tableRuntime, format, descriptor);
    }
    return planMaintenance(current, context, tableRuntime, format, descriptor);
  }

  private static TableActionPlan planOptimizing(
      PluginConfig current,
      ActionPlanContext context,
      TableRuntime tableRuntime,
      @Nullable TableFormat format,
      ActionDescriptor descriptor) {
    ExecutionRequirement admitted = context.getAdmittedRequirement();
    if (admitted != null
        && (!REWRITE_REQUIREMENT.equals(admitted)
            || !CapabilityTag.CPU_GENERAL.equals(descriptor.getRequiredCapability()))) {
      return TableActionPlan.replanRequired(
          descriptor,
          ExecutionMode.OPTIMIZER_TASKS,
          observedVersionForPlanDrift(context),
          context.getProcessId());
    }
    if (!isIcebergOrMixed(format) || !isOptimizingEligible(current, tableRuntime)) {
      return TableActionPlan.empty(
          descriptor, ExecutionMode.OPTIMIZER_TASKS, TableVersionStamp.empty(), 0L);
    }

    AmoroTable<?> amoroTable =
        context.getTable() != null ? context.getTable() : tableRuntime.loadTable();
    if (amoroTable == null || !(amoroTable.originalTable() instanceof MixedTable)) {
      throw new IllegalStateException(
          "Resolved Iceberg/Mixed table must not be null for optimizing plan on "
              + tableRuntime.getTableIdentifier());
    }
    MixedTable mixedTable = (MixedTable) amoroTable.originalTable();
    TableOptimizingPlanner planner =
        IcebergTableUtil.createOptimizingPlanner(
            tableRuntime,
            mixedTable,
            resolveCores(context.getAvailableCores()),
            context.getMaxInputSizePerThread());
    if (planner == null) {
      throw new IllegalStateException(
          "Iceberg optimizing planner must not be null for " + tableRuntime.getTableIdentifier());
    }

    Throwable primaryFailure = null;
    try {
      long plannerProcessId = Math.max(0L, planner.getProcessId());
      if (!planner.isNecessary()) {
        return TableActionPlan.empty(
            descriptor, ExecutionMode.OPTIMIZER_TASKS, TableVersionStamp.empty(), plannerProcessId);
      }
      OptimizingPlanResult<?> planResult = planner.plan();
      if (planResult == null) {
        throw new IllegalStateException(
            "Iceberg optimizing planner returned null result for "
                + tableRuntime.getTableIdentifier());
      }
      long resultProcessId =
          planResult.getProcessId() >= 0L ? planResult.getProcessId() : plannerProcessId;
      TableVersionStamp expectedPin = context.getExpectedPinnedVersion();
      TableVersionStamp planVersion = buildPlanVersionStamp(planResult, mixedTable);
      if (!expectedPin.isEmpty() && !expectedPin.agreesWith(planVersion)) {
        return TableActionPlan.replanRequired(
            descriptor, ExecutionMode.OPTIMIZER_TASKS, planVersion, resultProcessId);
      }
      if (!expectedPin.isEmpty()) {
        planVersion =
            TableVersionStamp.of(
                planVersion.getDomainVersions(), expectedPin.getRetentionOrderMillis(), null);
      }
      List<? extends StagedTaskDescriptor<?, ?, ?>> tasks =
          planResult.getTasks() != null ? planResult.getTasks() : Collections.emptyList();
      if (tasks.isEmpty()) {
        return TableActionPlan.empty(
            descriptor, ExecutionMode.OPTIMIZER_TASKS, planVersion, resultProcessId);
      }
      return TableActionPlan.optimizerTasks(
          descriptor,
          planVersion,
          resultProcessId,
          true,
          tasks,
          planResult.getFromSequence(),
          planResult.getToSequence(),
          resolveMaxExecuteRetries(tableRuntime),
          planResult.getOptimizingType());
    } catch (Throwable failure) {
      primaryFailure = failure;
      throw failure;
    } finally {
      closePlanner(planner, primaryFailure);
    }
  }

  private static TableActionPlan planMaintenance(
      PluginConfig current,
      ActionPlanContext context,
      TableRuntime tableRuntime,
      @Nullable TableFormat format,
      ActionDescriptor descriptor) {
    ExecutionRequirement admitted = context.getAdmittedRequirement();
    MaintenanceActionDef def =
        ACTION_DEFS_BY_NAME.get(descriptor.getActionName().toLowerCase(Locale.ROOT));
    if (def == null) {
      if (admitted != null && admitted.getMode() != ExecutionMode.LOCAL_AMS_MAINTENANCE) {
        return TableActionPlan.replanRequired(
            descriptor,
            ExecutionMode.LOCAL_AMS_MAINTENANCE,
            context.getExpectedPinnedVersion(),
            context.getProcessId());
      }
      return TableActionPlan.empty(
          descriptor,
          ExecutionMode.LOCAL_AMS_MAINTENANCE,
          TableVersionStamp.empty(),
          context.getProcessId());
    }
    if (def.actionClass != descriptor.getActionClass()) {
      throw new IllegalArgumentException(
          String.format(
              "ActionDescriptor class %s does not match Iceberg maintenance action '%s' class %s",
              descriptor.getActionClass(), def.actionName, def.actionClass));
    }
    if (admitted != null && !def.executionRequirement().equals(admitted)) {
      return TableActionPlan.replanRequired(
          descriptor,
          ExecutionMode.LOCAL_AMS_MAINTENANCE,
          context.getExpectedPinnedVersion(),
          context.getProcessId());
    }
    if (!current.isActionSupported(format, def) || !def.isTableEnabled(tableRuntime)) {
      return TableActionPlan.empty(
          descriptor,
          ExecutionMode.LOCAL_AMS_MAINTENANCE,
          TableVersionStamp.empty(),
          context.getProcessId());
    }
    return TableActionPlan.localMaintenance(
        descriptor,
        context.getExpectedPinnedVersion(),
        context.getProcessId(),
        def.buildLocalSpec());
  }

  @Override
  public Optional<TableOptimizingCommitter> createCommitter(ActionCommitContext context) {
    Objects.requireNonNull(context, "ActionCommitContext must not be null");
    TableFormat format = context.getTable().format();
    if (!isIcebergOrMixed(format)
        || context.getDescriptor().getActionClass() != TableActionClass.REWRITE_DATA) {
      return Optional.empty();
    }
    Object rawTable = context.getTable().originalTable();
    if (!(rawTable instanceof MixedTable)) {
      throw new IllegalStateException(
          "Expected MixedTable for Iceberg/Mixed commit on " + context.getTable().id());
    }
    MixedTable mixedTable = (MixedTable) rawTable;
    Collection<? extends StagedTaskDescriptor<?, ?, ?>> rawTasks = context.getSuccessTasks();
    List<RewriteStageTask> tasks =
        rawTasks == null ? Collections.emptyList() : new ArrayList<>(rawTasks.size());
    if (rawTasks != null) {
      for (StagedTaskDescriptor<?, ?, ?> task : rawTasks) {
        if (!(task instanceof RewriteStageTask)) {
          throw new IllegalArgumentException(
              "Expected RewriteStageTask for Iceberg/Mixed commit, got "
                  + (task == null ? "null" : task.getClass().getName()));
        }
        tasks.add((RewriteStageTask) task);
      }
    }
    if (mixedTable.isUnkeyedTable()) {
      return Optional.of(
          new UnKeyedTableCommit(
              context.getTargetVersionId(),
              mixedTable,
              tasks,
              context.getProcessId(),
              context.getCommitToken()));
    }
    return Optional.of(
        new KeyedTableCommit(
            mixedTable,
            tasks,
            context.getTargetVersionId(),
            context.getFromSequence(),
            context.getToSequence(),
            context.getProcessId(),
            context.getCommitToken()));
  }

  @Override
  public boolean supportsManagedCommitRecovery(@Nullable TableFormat format) {
    return isIcebergOrMixed(format);
  }

  @Override
  public CommitPublicationProbe publicationProbe(@Nullable TableFormat format) {
    if (format == TableFormat.ICEBERG) {
      return icebergProbe;
    }
    if (format == TableFormat.MIXED_ICEBERG || format == TableFormat.MIXED_HIVE) {
      return mixedProbe;
    }
    return CommitPublicationProbe.unsupported();
  }

  private static boolean isIcebergOrMixed(@Nullable TableFormat format) {
    return format != null && SUPPORTED_FORMATS.contains(format);
  }

  @Nullable
  private static String requestedActionName(ActionEvalContext context) {
    if (context.getActionName() != null) {
      return context.getActionName();
    }
    Action legacy = context.getLegacyAction();
    return legacy == null ? null : legacy.getName();
  }

  private static boolean isRewriteDataActionName(@Nullable String actionName) {
    if (actionName == null) {
      return false;
    }
    String normalized = actionName.trim();
    return TableActionClass.REWRITE_DATA.defaultActionName().equalsIgnoreCase(normalized)
        || IcebergActions.REWRITE.getName().equalsIgnoreCase(normalized);
  }

  private static TableVersionStamp resolveObservedVersion(
      ActionEvalContext context, @Nullable AmoroTable<?> fallbackLoadedTable) {
    if (!context.getObservedVersion().isEmpty()) {
      return context.getObservedVersion();
    }
    AmoroTable<?> table = context.getTable() != null ? context.getTable() : fallbackLoadedTable;
    return table != null
        ? TableVersionStamp.fromSnapshot(table.currentSnapshot())
        : TableVersionStamp.empty();
  }

  private static TableVersionStamp observedVersionForPlanDrift(ActionPlanContext context) {
    if (context.getTable() != null) {
      return TableVersionStamp.fromSnapshot(context.getTable().currentSnapshot());
    }
    return context.getExpectedPinnedVersion();
  }

  private static TableVersionStamp buildPlanVersionStamp(
      OptimizingPlanResult<?> planResult, MixedTable mixedTable) {
    long baseOrSingle = planResult.getTargetSnapshotId();
    long change = planResult.getTargetChangeSnapshotId();
    long orderMillis = resolveSnapshotRetentionOrderMillis(mixedTable, baseOrSingle, change);
    if (change >= 0L) {
      Map<String, Long> domains = new LinkedHashMap<>(2);
      if (baseOrSingle >= 0L) {
        domains.put(TableVersionStamp.BASE_DOMAIN, baseOrSingle);
      }
      domains.put(TableVersionStamp.CHANGE_DOMAIN, change);
      return TableVersionStamp.of(domains, orderMillis, null);
    }
    if (baseOrSingle >= 0L) {
      return TableVersionStamp.of(
          Collections.singletonMap(TableVersionStamp.DEFAULT_DOMAIN, baseOrSingle),
          orderMillis,
          null);
    }
    return TableVersionStamp.empty();
  }

  private static long resolveSnapshotRetentionOrderMillis(
      MixedTable mixedTable, long baseSnapshotId, long changeSnapshotId) {
    long earliest = Long.MAX_VALUE;
    if (baseSnapshotId >= 0L) {
      Snapshot baseSnapshot = null;
      if (mixedTable.isKeyedTable()) {
        KeyedTable keyed = mixedTable.asKeyedTable();
        BaseTable baseTable = keyed == null ? null : keyed.baseTable();
        baseSnapshot = baseTable == null ? null : baseTable.snapshot(baseSnapshotId);
      } else {
        UnkeyedTable unkeyed = mixedTable.asUnkeyedTable();
        baseSnapshot = unkeyed == null ? null : unkeyed.snapshot(baseSnapshotId);
      }
      if (baseSnapshot != null && baseSnapshot.timestampMillis() >= 0L) {
        earliest = Math.min(earliest, baseSnapshot.timestampMillis());
      }
    }
    if (changeSnapshotId >= 0L && mixedTable.isKeyedTable()) {
      KeyedTable keyed = mixedTable.asKeyedTable();
      ChangeTable changeTable = keyed == null ? null : keyed.changeTable();
      Snapshot changeSnapshot = changeTable == null ? null : changeTable.snapshot(changeSnapshotId);
      if (changeSnapshot != null && changeSnapshot.timestampMillis() >= 0L) {
        earliest = Math.min(earliest, changeSnapshot.timestampMillis());
      }
    }
    return earliest == Long.MAX_VALUE ? TableVersionStamp.UNKNOWN_ORDER : earliest;
  }

  private static void closePlanner(
      TableOptimizingPlanner planner, @Nullable Throwable primaryFailure) {
    if (planner instanceof AutoCloseable) {
      try {
        ((AutoCloseable) planner).close();
      } catch (Exception closeException) {
        if (primaryFailure != null) {
          primaryFailure.addSuppressed(closeException);
        } else {
          LOG.warn(
              "Failed to close optimizing planner {}",
              planner.getClass().getName(),
              closeException);
        }
      }
    }
  }

  private static double resolveCores(double availableCores) {
    return availableCores > 0.0D ? availableCores : 1.0D;
  }

  @SuppressWarnings("deprecation")
  @Nullable
  private static TableConfiguration tableConfiguration(TableRuntime runtime) {
    return runtime.getTableConfiguration();
  }

  private static int resolveMaxExecuteRetries(TableRuntime tableRuntime) {
    TableConfiguration config = tableConfiguration(tableRuntime);
    OptimizingConfig optimizingConfig = config == null ? null : config.getOptimizingConfig();
    return optimizingConfig == null ? 0 : Math.max(0, optimizingConfig.getMaxExecuteRetryCount());
  }

  private static Set<TableFormat> immutableFormats(TableFormat... formats) {
    return Collections.unmodifiableSet(new LinkedHashSet<>(Arrays.asList(formats)));
  }

  private enum MaintenanceActionDef {
    EXPIRE_SNAPSHOTS(
        IcebergActions.EXPIRE_SNAPSHOTS.getName(),
        TableActionClass.EXPIRE_VERSIONS,
        ActionUrgency.NORMAL_MAINTENANCE,
        PinExclusionCapability.FINE_GRAINED_LOCAL_MAINTAINER,
        immutableFormats(TableFormat.ICEBERG, TableFormat.MIXED_ICEBERG, TableFormat.MIXED_HIVE),
        EXPIRE_SNAPSHOTS_ENABLED_KEY,
        true,
        EXPIRE_SNAPSHOTS_INTERVAL_KEY,
        Duration.ofHours(1),
        CleanupTimestampField.LAST_SNAPSHOTS_EXPIRING_TIME,
        StandardMaintenanceOp.EXPIRE_SNAPSHOTS) {
      @Override
      boolean isTableEnabled(TableRuntime runtime) {
        return readBooleanConfig(
            runtime,
            TableConfiguration::isExpireSnapshotEnabled,
            TableProperties.ENABLE_TABLE_EXPIRE,
            TableProperties.ENABLE_TABLE_EXPIRE_DEFAULT);
      }

      @Override
      long extractTimestamp(TableCleanupState state) {
        return state.getLastSnapshotsExpiringTime();
      }
    },
    EXPIRE_DATA(
        IcebergActions.EXPIRE_DATA.getName(),
        TableActionClass.EXPIRE_VERSIONS,
        ActionUrgency.NORMAL_MAINTENANCE,
        PinExclusionCapability.NONE,
        immutableFormats(TableFormat.ICEBERG, TableFormat.MIXED_ICEBERG, TableFormat.MIXED_HIVE),
        EXPIRE_DATA_ENABLED_KEY,
        true,
        EXPIRE_DATA_INTERVAL_KEY,
        Duration.ofDays(1),
        CleanupTimestampField.LAST_DATA_EXPIRING_TIME,
        StandardMaintenanceOp.EXPIRE_DATA) {
      @Override
      boolean isTableEnabled(TableRuntime runtime) {
        return readBooleanConfig(
            runtime,
            cfg -> {
              DataExpirationConfig dataConfig = cfg.getExpiringDataConfig();
              return dataConfig != null && dataConfig.isEnabled();
            },
            TableProperties.ENABLE_DATA_EXPIRATION,
            TableProperties.ENABLE_DATA_EXPIRATION_DEFAULT);
      }

      @Override
      long extractTimestamp(TableCleanupState state) {
        return state.getLastDataExpiringTime();
      }
    },
    AUTO_CREATE_TAGS(
        IcebergActions.AUTO_CREATE_TAGS.getName(),
        TableActionClass.EXPIRE_VERSIONS,
        ActionUrgency.NORMAL_MAINTENANCE,
        PinExclusionCapability.NONE,
        immutableFormats(TableFormat.ICEBERG),
        AUTO_CREATE_TAGS_ENABLED_KEY,
        true,
        AUTO_CREATE_TAGS_INTERVAL_KEY,
        Duration.ofMinutes(1),
        CleanupTimestampField.NONE,
        StandardMaintenanceOp.AUTO_CREATE_TAGS) {
      @Override
      boolean isTableEnabled(TableRuntime runtime) {
        return readBooleanConfig(
            runtime,
            cfg -> {
              TagConfiguration tagConfig = cfg.getTagConfiguration();
              return tagConfig != null && tagConfig.isAutoCreateTag();
            },
            TableProperties.ENABLE_AUTO_CREATE_TAG,
            TableProperties.ENABLE_AUTO_CREATE_TAG_DEFAULT);
      }
    },
    CLEAN_ORPHAN_FILES(
        IcebergActions.CLEAN_ORPHAN.getName(),
        TableActionClass.RECLAIM_STORAGE,
        ActionUrgency.LOW_GC,
        PinExclusionCapability.FINE_GRAINED_LOCAL_MAINTAINER,
        immutableFormats(TableFormat.ICEBERG, TableFormat.MIXED_ICEBERG, TableFormat.MIXED_HIVE),
        CLEAN_ORPHAN_FILES_ENABLED_KEY,
        true,
        CLEAN_ORPHAN_FILES_INTERVAL_KEY,
        Duration.ofDays(1),
        CleanupTimestampField.LAST_ORPHAN_FILES_CLEAN_TIME,
        StandardMaintenanceOp.CLEAN_ORPHAN_FILES) {
      @Override
      boolean isTableEnabled(TableRuntime runtime) {
        return readBooleanConfig(
            runtime,
            TableConfiguration::isCleanOrphanEnabled,
            TableProperties.ENABLE_ORPHAN_CLEAN,
            TableProperties.ENABLE_ORPHAN_CLEAN_DEFAULT);
      }

      @Override
      long extractTimestamp(TableCleanupState state) {
        return state.getLastOrphanFilesCleanTime();
      }
    },
    CLEAN_DANGLING_DELETE_FILES(
        IcebergActions.CLEAN_DANGLING_DELETE.getName(),
        TableActionClass.RECLAIM_STORAGE,
        ActionUrgency.LOW_GC,
        PinExclusionCapability.NONE,
        immutableFormats(TableFormat.ICEBERG),
        CLEAN_DANGLING_DELETE_FILES_ENABLED_KEY,
        true,
        CLEAN_DANGLING_DELETE_FILES_INTERVAL_KEY,
        Duration.ofDays(1),
        CleanupTimestampField.LAST_DANGLING_DELETE_FILES_CLEAN_TIME,
        StandardMaintenanceOp.CLEAN_DANGLING_DELETE_FILES) {
      @Override
      boolean isTableEnabled(TableRuntime runtime) {
        return readBooleanConfig(
            runtime,
            TableConfiguration::isDeleteDanglingDeleteFilesEnabled,
            TableProperties.ENABLE_DANGLING_DELETE_FILES_CLEAN,
            TableProperties.ENABLE_DANGLING_DELETE_FILES_CLEAN_DEFAULT);
      }

      @Override
      long extractTimestamp(TableCleanupState state) {
        return state.getLastDanglingDeleteFilesCleanTime();
      }
    },
    SYNC_HIVE_TABLES(
        IcebergActions.SYNC_HIVE_TABLES.getName(),
        TableActionClass.SYNC_METADATA,
        ActionUrgency.NORMAL_MAINTENANCE,
        PinExclusionCapability.NONE,
        immutableFormats(TableFormat.MIXED_HIVE),
        SYNC_HIVE_TABLES_ENABLED_KEY,
        false,
        SYNC_HIVE_TABLES_INTERVAL_KEY,
        Duration.ofMinutes(10),
        CleanupTimestampField.NONE,
        null) {
      @Override
      boolean isTableEnabled(TableRuntime runtime) {
        return true;
      }

      @Override
      LocalMaintenanceSpec buildLocalSpec() {
        return LocalMaintenanceSpec.custom(SYNC_HIVE_TABLES_TASK, timestampField);
      }
    };

    final String actionName;
    final TableActionClass actionClass;
    final ActionUrgency urgency;
    final PinExclusionCapability pinCapability;
    final Set<TableFormat> allowedFormats;
    final String enabledKey;
    final boolean defaultEnabled;
    final String intervalKey;
    final Duration defaultInterval;
    final CleanupTimestampField timestampField;
    @Nullable final StandardMaintenanceOp standardOp;
    final ExecutionRequirement requirement;

    MaintenanceActionDef(
        String actionName,
        TableActionClass actionClass,
        ActionUrgency urgency,
        PinExclusionCapability pinCapability,
        Set<TableFormat> allowedFormats,
        String enabledKey,
        boolean defaultEnabled,
        String intervalKey,
        Duration defaultInterval,
        CleanupTimestampField timestampField,
        @Nullable StandardMaintenanceOp standardOp) {
      this.actionName = actionName.toLowerCase(Locale.ROOT);
      this.actionClass = actionClass;
      this.urgency = urgency;
      this.pinCapability = pinCapability;
      this.allowedFormats = Collections.unmodifiableSet(allowedFormats);
      this.enabledKey = enabledKey;
      this.defaultEnabled = defaultEnabled;
      this.intervalKey = intervalKey;
      this.defaultInterval = defaultInterval;
      this.timestampField = timestampField;
      this.standardOp = standardOp;
      this.requirement = ExecutionRequirement.localMaintenance(0, pinCapability);
    }

    abstract boolean isTableEnabled(TableRuntime runtime);

    boolean hasCleanupTimestamp() {
      return timestampField != CleanupTimestampField.NONE;
    }

    long extractTimestamp(TableCleanupState state) {
      return 0L;
    }

    long readLastExecuteTime(TableRuntime runtime) {
      TableCleanupState state = runtime.getState(TableCleanupState.KEY);
      return state == null ? 0L : extractTimestamp(state);
    }

    ExecutionRequirement executionRequirement() {
      return requirement;
    }

    LocalMaintenanceSpec buildLocalSpec() {
      return LocalMaintenanceSpec.standard(standardOp, timestampField);
    }

    private static boolean readBooleanConfig(
        TableRuntime runtime,
        java.util.function.Predicate<TableConfiguration> accessor,
        String rawPropertyKey,
        boolean defaultValue) {
      TableConfiguration cfg = tableConfiguration(runtime);
      if (cfg != null) {
        return accessor.test(cfg);
      }
      Map<String, String> rawConfig = runtime.getTableConfig();
      if (rawConfig == null) {
        return false;
      }
      return CompatiblePropertyUtil.propertyAsBoolean(rawConfig, rawPropertyKey, defaultValue);
    }

    private static Map<String, MaintenanceActionDef> indexByName() {
      Map<String, MaintenanceActionDef> byName = new LinkedHashMap<>();
      for (MaintenanceActionDef def : values()) {
        byName.put(def.actionName.toLowerCase(Locale.ROOT), def);
      }
      return Collections.unmodifiableMap(byName);
    }
  }

  private static final class ActionSetting {
    private final boolean enabled;
    private final Duration interval;
    private final long intervalMillis;

    private ActionSetting(boolean enabled, Duration interval, long intervalMillis) {
      this.enabled = enabled;
      this.interval = interval;
      this.intervalMillis = intervalMillis;
    }
  }

  private static final class PluginConfig {
    private static final PluginConfig DEFAULT = parse(Collections.emptyMap());

    private final boolean optimizingEnabled;
    @Nullable private final Boolean icebergOptimizingOverride;
    @Nullable private final Boolean mixedIcebergOptimizingOverride;
    @Nullable private final Boolean mixedHiveOptimizingOverride;
    private final EnumMap<MaintenanceActionDef, ActionSetting> actionSettings;

    private PluginConfig(
        boolean optimizingEnabled,
        @Nullable Boolean icebergOptimizingOverride,
        @Nullable Boolean mixedIcebergOptimizingOverride,
        @Nullable Boolean mixedHiveOptimizingOverride,
        EnumMap<MaintenanceActionDef, ActionSetting> actionSettings) {
      this.optimizingEnabled = optimizingEnabled;
      this.icebergOptimizingOverride = icebergOptimizingOverride;
      this.mixedIcebergOptimizingOverride = mixedIcebergOptimizingOverride;
      this.mixedHiveOptimizingOverride = mixedHiveOptimizingOverride;
      this.actionSettings = actionSettings;
    }

    private boolean isOptimizingEnabled(@Nullable TableFormat format) {
      if (TableFormat.ICEBERG.equals(format)) {
        return icebergOptimizingOverride != null
            ? icebergOptimizingOverride.booleanValue()
            : optimizingEnabled;
      }
      if (TableFormat.MIXED_ICEBERG.equals(format)) {
        return mixedIcebergOptimizingOverride != null
            ? mixedIcebergOptimizingOverride.booleanValue()
            : optimizingEnabled;
      }
      if (TableFormat.MIXED_HIVE.equals(format)) {
        return mixedHiveOptimizingOverride != null
            ? mixedHiveOptimizingOverride.booleanValue()
            : optimizingEnabled;
      }
      return false;
    }

    private boolean isActionSupported(@Nullable TableFormat format, MaintenanceActionDef def) {
      if (format == null || !def.allowedFormats.contains(format)) {
        return false;
      }
      ActionSetting setting = actionSettings.get(def);
      return setting != null && setting.enabled;
    }

    private Duration interval(MaintenanceActionDef def) {
      return actionSettings.get(def).interval;
    }

    private long intervalMillis(MaintenanceActionDef def) {
      return actionSettings.get(def).intervalMillis;
    }

    private static PluginConfig parse(@Nullable Map<String, String> properties) {
      if (properties != null) {
        validateAllowedKeys(properties);
      }
      Map<String, String> source = properties == null ? Collections.emptyMap() : properties;
      boolean globalOptimizing = parseBooleanOrDefault(source, OPTIMIZING_ENABLED_KEY, true);
      Boolean icebergOverride = parseOptionalBoolean(source, ICEBERG_OPTIMIZING_ENABLED_KEY);
      Boolean mixedIcebergOverride =
          parseOptionalBoolean(source, MIXED_ICEBERG_OPTIMIZING_ENABLED_KEY);
      Boolean mixedHiveOverride = parseOptionalBoolean(source, MIXED_HIVE_OPTIMIZING_ENABLED_KEY);

      EnumMap<MaintenanceActionDef, ActionSetting> settings =
          new EnumMap<>(MaintenanceActionDef.class);
      for (MaintenanceActionDef def : MaintenanceActionDef.values()) {
        boolean enabled = parseBooleanOrDefault(source, def.enabledKey, def.defaultEnabled);
        Duration interval = parseIntervalOrDefault(source, def.intervalKey, def.defaultInterval);
        long intervalMillis = toValidatedPositiveMillis(def.intervalKey, interval);
        settings.put(def, new ActionSetting(enabled, interval, intervalMillis));
      }
      return new PluginConfig(
          globalOptimizing, icebergOverride, mixedIcebergOverride, mixedHiveOverride, settings);
    }

    private static void validateAllowedKeys(Map<String, String> properties) {
      for (Map.Entry<String, String> entry : properties.entrySet()) {
        String key = entry.getKey();
        if (key == null || key.trim().isEmpty()) {
          throw new IllegalArgumentException(
              "Iceberg lifecycle plugin property key must not be null or blank");
        }
        if (!isKnownKey(key)) {
          throw new IllegalArgumentException("Unknown iceberg lifecycle plugin property: " + key);
        }
        String value = entry.getValue();
        if (value == null || value.trim().isEmpty()) {
          throw new IllegalArgumentException(
              "Iceberg lifecycle plugin property '" + key + "' must not be null or blank");
        }
      }
    }

    private static boolean isKnownKey(String key) {
      if (OPTIMIZING_ENABLED_KEY.equals(key)
          || ICEBERG_OPTIMIZING_ENABLED_KEY.equals(key)
          || MIXED_ICEBERG_OPTIMIZING_ENABLED_KEY.equals(key)
          || MIXED_HIVE_OPTIMIZING_ENABLED_KEY.equals(key)) {
        return true;
      }
      for (MaintenanceActionDef def : MaintenanceActionDef.values()) {
        if (def.enabledKey.equals(key) || def.intervalKey.equals(key)) {
          return true;
        }
      }
      return false;
    }

    @Nullable
    private static Boolean parseOptionalBoolean(Map<String, String> props, String key) {
      if (!props.containsKey(key)) {
        return null;
      }
      return Boolean.valueOf(parseStrictBoolean(key, props.get(key)));
    }

    private static boolean parseBooleanOrDefault(
        Map<String, String> props, String key, boolean defaultValue) {
      if (!props.containsKey(key)) {
        return defaultValue;
      }
      return parseStrictBoolean(key, props.get(key));
    }

    private static boolean parseStrictBoolean(String key, @Nullable String rawValue) {
      if (rawValue == null) {
        throw new IllegalArgumentException("Boolean property '" + key + "' must not be null");
      }
      String normalized = rawValue.trim().toLowerCase(Locale.ROOT);
      if ("true".equals(normalized)) {
        return true;
      }
      if ("false".equals(normalized)) {
        return false;
      }
      throw new IllegalArgumentException(
          "Invalid boolean value '"
              + rawValue
              + "' for property '"
              + key
              + "'; expected 'true' or 'false'");
    }

    private static Duration parseIntervalOrDefault(
        Map<String, String> props, String key, Duration defaultValue) {
      if (!props.containsKey(key)) {
        return defaultValue;
      }
      String rawValue = props.get(key);
      if (rawValue == null || rawValue.trim().isEmpty()) {
        throw new IllegalArgumentException("Interval property '" + key + "' must not be blank");
      }
      try {
        return ConfigHelpers.TimeUtils.parseDuration(rawValue.trim());
      } catch (RuntimeException e) {
        throw new IllegalArgumentException(
            "Invalid duration value '" + rawValue + "' for property '" + key + "'", e);
      }
    }

    private static long toValidatedPositiveMillis(String key, Duration duration) {
      if (duration.isZero() || duration.isNegative()) {
        throw new IllegalArgumentException(
            "Interval property '" + key + "' must be > 0, got " + duration);
      }
      final long millis;
      try {
        millis = duration.toMillis();
      } catch (ArithmeticException e) {
        throw new IllegalArgumentException(
            "Interval property '" + key + "' exceeds 64-bit millisecond range: " + duration, e);
      }
      if (millis <= 0L) {
        throw new IllegalArgumentException(
            "Interval property '" + key + "' must be at least 1ms, got " + duration);
      }
      return millis;
    }
  }
}
