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

package org.apache.amoro.controlplane.spi;

import org.apache.amoro.Action;
import org.apache.amoro.AmoroTable;
import org.apache.amoro.IcebergActions;
import org.apache.amoro.OptimizerProperties;
import org.apache.amoro.PaimonActions;
import org.apache.amoro.TableFormat;
import org.apache.amoro.TableRuntime;
import org.apache.amoro.config.OptimizingConfig;
import org.apache.amoro.config.TableConfiguration;
import org.apache.amoro.optimizing.OptimizingPlanResult;
import org.apache.amoro.optimizing.TableOptimizingCommitter;
import org.apache.amoro.optimizing.TableOptimizingPlanner;
import org.apache.amoro.process.ExecuteEngine;
import org.apache.amoro.process.ProcessFactory;
import org.apache.amoro.process.RecoverProcessFailedException;
import org.apache.amoro.process.StagedTaskDescriptor;
import org.apache.amoro.process.TableProcess;
import org.apache.amoro.process.TableProcessStore;
import org.apache.amoro.shade.guava32.com.google.common.collect.ImmutableMap;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.EnumSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;

/**
 * Backward-compatible adapter wrapping any legacy {@link ProcessFactory} into {@link
 * FormatLifecyclePlugin} without modifying existing format plugin implementations.
 *
 * <p>Key safety guarantees enforced by this bridge:
 *
 * <ul>
 *   <li>{@link #evaluate(ActionEvalContext)} never builds heavy optimizing planners or invokes
 *       side-effectful {@link ProcessFactory#trigger};
 *   <li>{@link #plan(ActionPlanContext)} runs a single planner lifecycle with deterministic {@link
 *       AutoCloseable} cleanup, detects version drift via {@link
 *       TableActionPlan.PlanStatus#REPLAN_REQUIRED}, and wraps maintenance actions into {@link
 *       ExternalAsyncJobSpec};
 *   <li>Legacy expiration/reclamation actions are safely deferred via {@link
 *       TableActionEvaluation#retryAfter} while {@link VersionPin}s are active.
 * </ul>
 */
public final class LegacyProcessFactoryBridge implements FormatLifecyclePlugin {

  private static final Logger LOG = LoggerFactory.getLogger(LegacyProcessFactoryBridge.class);

  /**
   * Default backoff delay when legacy maintenance expiration defers to active {@link VersionPin}s.
   */
  static final long PIN_DEFERRAL_RETRY_MILLIS = 30_000L;

  private static final Map<Action, TableActionClass> DEFAULT_ACTION_MAPPINGS =
      ImmutableMap.<Action, TableActionClass>builder()
          .put(IcebergActions.REWRITE, TableActionClass.REWRITE_DATA)
          // PaimonActions.EXPIRE_SNAPSHOTS shares the same registered Action singleton.
          .put(IcebergActions.EXPIRE_SNAPSHOTS, TableActionClass.EXPIRE_VERSIONS)
          .put(IcebergActions.EXPIRE_DATA, TableActionClass.EXPIRE_VERSIONS)
          .put(IcebergActions.AUTO_CREATE_TAGS, TableActionClass.EXPIRE_VERSIONS)
          .put(IcebergActions.CLEAN_ORPHAN, TableActionClass.RECLAIM_STORAGE)
          .put(IcebergActions.CLEAN_DANGLING_DELETE, TableActionClass.RECLAIM_STORAGE)
          .put(PaimonActions.CLEAN_ORPHANS, TableActionClass.RECLAIM_STORAGE)
          .put(IcebergActions.SYNC_HIVE_TABLES, TableActionClass.SYNC_METADATA)
          .put(PaimonActions.SYNC_TABLE_META, TableActionClass.SYNC_METADATA)
          .put(IcebergActions.SYSTEM, TableActionClass.SYNC_METADATA)
          .build();

  private final ProcessFactory delegate;
  private final Map<Action, TableActionClass> customActionMappings;

  /** Creates a bridge using default Iceberg/Paimon and keyword-based action class mappings. */
  public LegacyProcessFactoryBridge(ProcessFactory delegate) {
    this(delegate, Collections.emptyMap());
  }

  /**
   * Creates a bridge with explicit {@link Action} to {@link TableActionClass} overrides checked
   * prior to the default mapping rules, while retaining pin protection for known actions.
   */
  public LegacyProcessFactoryBridge(
      ProcessFactory delegate, Map<Action, TableActionClass> customActionMappings) {
    this.delegate = Objects.requireNonNull(delegate, "delegate ProcessFactory must not be null");
    Objects.requireNonNull(customActionMappings, "customActionMappings must not be null");
    this.customActionMappings =
        customActionMappings.isEmpty()
            ? Collections.emptyMap()
            : ImmutableMap.copyOf(customActionMappings);
  }

  /** Returns the wrapped legacy {@link ProcessFactory}. */
  public ProcessFactory delegate() {
    return delegate;
  }

  @Override
  public String name() {
    return delegate.name();
  }

  @Override
  public void open(Map<String, String> properties) {
    delegate.open(properties);
  }

  @Override
  public void close() {
    delegate.close();
  }

  @Override
  public void availableExecuteEngines(Collection<ExecuteEngine> allAvailableEngines) {
    delegate.availableExecuteEngines(allAvailableEngines);
  }

  @Override
  public Set<TableFormat> supportedFormats() {
    Set<TableFormat> formats = new LinkedHashSet<>();
    Set<TableFormat> optimizingFormats = delegate.supportedFormats();
    if (optimizingFormats != null) {
      formats.addAll(optimizingFormats);
    }
    Map<TableFormat, Set<Action>> actionsByFormat = delegate.supportedActions();
    if (actionsByFormat != null) {
      for (Map.Entry<TableFormat, Set<Action>> entry : actionsByFormat.entrySet()) {
        if (entry.getKey() != null && entry.getValue() != null && !entry.getValue().isEmpty()) {
          formats.add(entry.getKey());
        }
      }
    }
    return Collections.unmodifiableSet(formats);
  }

  @Override
  public Set<TableActionClass> supportedActionClasses(TableFormat format) {
    if (format == null) {
      return Collections.emptySet();
    }
    EnumSet<TableActionClass> supported = EnumSet.noneOf(TableActionClass.class);
    Set<TableFormat> optimizingFormats = delegate.supportedFormats();
    if (optimizingFormats != null && optimizingFormats.contains(format)) {
      supported.add(TableActionClass.REWRITE_DATA);
    }
    Map<TableFormat, Set<Action>> actionsByFormat = delegate.supportedActions();
    if (actionsByFormat != null) {
      Set<Action> formatActions = actionsByFormat.get(format);
      if (formatActions != null) {
        for (Action action : formatActions) {
          if (action != null) {
            supported.add(mapActionToClass(action));
          }
        }
      }
    }
    return supported.isEmpty() ? Collections.emptySet() : Collections.unmodifiableSet(supported);
  }

  @Override
  public List<String> supportedActionNames(TableFormat format, TableActionClass actionClass) {
    Objects.requireNonNull(actionClass, "actionClass must not be null");
    if (format == null) {
      return Collections.emptyList();
    }
    Set<String> names = new LinkedHashSet<>();
    if (actionClass == TableActionClass.REWRITE_DATA && supportsOptimizing(format)) {
      names.add(TableActionClass.REWRITE_DATA.defaultActionName());
    }
    Map<TableFormat, Set<Action>> actionsByFormat = delegate.supportedActions();
    if (actionsByFormat != null) {
      Set<Action> formatActions = actionsByFormat.get(format);
      if (formatActions != null && !formatActions.isEmpty()) {
        List<String> legacyNames = new ArrayList<>();
        for (Action action : formatActions) {
          if (action != null && mapActionToClass(action) == actionClass) {
            legacyNames.add(action.getName());
          }
        }
        legacyNames.sort(Comparator.naturalOrder());
        names.addAll(legacyNames);
      }
    }
    return names.isEmpty()
        ? Collections.emptyList()
        : Collections.unmodifiableList(new ArrayList<>(names));
  }

  @Override
  public ActionConflictPolicy conflictPolicy(TableFormat format) {
    if (format != null && LANCE_FORMAT_NAME.equals(format.name())) {
      return ActionConflictPolicy.lanceVectorIndexSafe();
    }
    return ActionConflictPolicy.defaultBaseline();
  }

  @Override
  public TableActionEvaluation evaluate(ActionEvalContext context) {
    Objects.requireNonNull(context, "ActionEvalContext must not be null");
    TableRuntime tableRuntime = context.getTableRuntime();
    TableFormat format = tableRuntime.getFormat();
    TableActionClass actionClass = context.getActionClass();

    if (supportsOptimizing(format) && actionClass == TableActionClass.REWRITE_DATA) {
      String requestedName =
          context.getActionName() != null
              ? context.getActionName()
              : (context.getLegacyAction() != null ? context.getLegacyAction().getName() : null);
      if (requestedName == null
          || TableActionClass.REWRITE_DATA.defaultActionName().equalsIgnoreCase(requestedName)) {
        return evaluateOptimizing(context, tableRuntime);
      }
    }
    return evaluateMaintenanceAction(context, tableRuntime, format, actionClass);
  }

  @Override
  public TableActionPlan plan(ActionPlanContext context) {
    Objects.requireNonNull(context, "ActionPlanContext must not be null");
    TableRuntime tableRuntime = context.getTableRuntime();
    TableFormat format = tableRuntime.getFormat();
    ActionDescriptor descriptor = context.getDescriptor();
    int maxRetries = resolveMaxExecuteRetries(tableRuntime);

    if (supportsOptimizing(format)
        && descriptor.getActionClass() == TableActionClass.REWRITE_DATA
        && isOptimizingDescriptorAction(format, descriptor)) {
      return planOptimizing(context, tableRuntime, descriptor, maxRetries);
    }
    return planMaintenanceAction(context, tableRuntime, format, descriptor, maxRetries);
  }

  @Override
  public Optional<TableOptimizingCommitter> createCommitter(ActionCommitContext context) {
    Objects.requireNonNull(context, "ActionCommitContext must not be null");
    TableFormat format = context.getTable().format();
    if (!supportsOptimizing(format)
        || context.getDescriptor().getActionClass() != TableActionClass.REWRITE_DATA) {
      return Optional.empty();
    }
    TableOptimizingCommitter committer =
        delegate.createCommitter(
            context.getTable(),
            context.getTargetVersionId(),
            context.getTargetChangeVersionId(),
            context.getSuccessTasks(),
            context.getFromSequence(),
            context.getToSequence());
    if (committer == null) {
      throw new IllegalStateException(
          "Legacy ProcessFactory "
              + delegate.name()
              + " returned null TableOptimizingCommitter for action "
              + context.getDescriptor().getActionName());
    }
    return Optional.of(committer);
  }

  @Override
  public boolean supportsManagedCommitRecovery(TableFormat format) {
    return false;
  }

  @Override
  public Optional<TableProcess> recoverExternalAction(TableRuntime runtime, TableProcessStore store)
      throws RecoverProcessFailedException {
    Objects.requireNonNull(runtime, "TableRuntime must not be null");
    Objects.requireNonNull(store, "TableProcessStore must not be null");
    return Optional.ofNullable(delegate.recover(runtime, store));
  }

  /** Maps a legacy {@link Action} into the unified {@link TableActionClass}. */
  public TableActionClass mapActionToClass(Action action) {
    Objects.requireNonNull(action, "action must not be null");
    TableActionClass mapped = DEFAULT_ACTION_MAPPINGS.get(action);
    TableActionClass custom = customActionMappings.get(action);
    if (custom != null && (!requiresPinProtection(mapped) || requiresPinProtection(custom))) {
      return custom;
    }
    if (mapped != null) {
      return mapped;
    }
    String upper = action.getName().toUpperCase(Locale.ROOT);
    if (upper.contains("INDEX")) {
      return TableActionClass.BUILD_INDEX;
    }
    if (upper.contains("REWRITE") || upper.contains("COMPACT") || upper.contains("OPTIMIZ")) {
      return TableActionClass.REWRITE_DATA;
    }
    if (upper.contains("EXPIRE") || upper.contains("PRUNE") || upper.contains("TAG")) {
      return TableActionClass.EXPIRE_VERSIONS;
    }
    if (upper.contains("CLEAN")
        || upper.contains("ORPHAN")
        || upper.contains("RECLAIM")
        || upper.contains("GC")) {
      return TableActionClass.RECLAIM_STORAGE;
    }
    return TableActionClass.SYNC_METADATA;
  }

  private TableActionEvaluation evaluateOptimizing(
      ActionEvalContext context, TableRuntime tableRuntime) {
    if (!delegate.isOptimizingEligible(tableRuntime)) {
      return TableActionEvaluation.notNecessary(resolveObservedVersion(context, null));
    }
    TableVersionStamp observedVersion =
        resolveObservedVersion(
            context,
            context.getObservedVersion().isEmpty() && context.getTable() == null
                ? tableRuntime.loadTable()
                : null);
    if (observedVersion.isEmpty()) {
      return TableActionEvaluation.notNecessary(observedVersion);
    }
    if (!context.isForceEvaluate() && observedVersion.equals(context.getLastReconciledVersion())) {
      return TableActionEvaluation.notNecessary(observedVersion);
    }
    ActionDescriptor descriptor =
        ActionDescriptor.builder(
                TableActionClass.REWRITE_DATA, "rewrite-data", ActionUrgency.REWRITE)
            .requiredCapability(CapabilityTag.CPU_GENERAL)
            .createdAtMillis(context.getEvaluateTimeMillis())
            .build();
    return TableActionEvaluation.necessary(descriptor, observedVersion, observedVersion);
  }

  private TableActionEvaluation evaluateMaintenanceAction(
      ActionEvalContext context,
      TableRuntime tableRuntime,
      TableFormat format,
      TableActionClass actionClass) {
    TableVersionStamp observedVersion =
        resolveObservedVersion(
            context,
            actionClass.isOptimizingLane()
                    && context.getObservedVersion().isEmpty()
                    && context.getTable() == null
                ? tableRuntime.loadTable()
                : null);
    List<Action> candidates =
        resolveCandidateActions(
            format, actionClass, context.getLegacyAction(), context.getActionName());
    if (candidates.isEmpty()) {
      return TableActionEvaluation.notNecessary(observedVersion);
    }
    if (requiresPinProtection(actionClass) && context.hasActivePins()) {
      return TableActionEvaluation.retryAfter(observedVersion, PIN_DEFERRAL_RETRY_MILLIS);
    }
    Action selected = candidates.get(0);
    ActionDescriptor descriptor =
        ActionDescriptor.builder(actionClass, selected.getName(), defaultUrgencyFor(actionClass))
            .requiredCapability(CapabilityTag.CPU_GENERAL)
            .createdAtMillis(context.getEvaluateTimeMillis())
            .build();
    TableVersionStamp pinVersion =
        actionClass.isOptimizingLane() ? observedVersion : TableVersionStamp.empty();
    if (actionClass.isOptimizingLane() && pinVersion.isEmpty()) {
      return TableActionEvaluation.notNecessary(observedVersion);
    }
    return TableActionEvaluation.necessary(descriptor, observedVersion, pinVersion);
  }

  private TableActionPlan planOptimizing(
      ActionPlanContext context,
      TableRuntime tableRuntime,
      ActionDescriptor descriptor,
      int maxRetries) {
    if (!delegate.isOptimizingEligible(tableRuntime)) {
      return TableActionPlan.empty(
          descriptor, ExecutionMode.OPTIMIZER_TASKS, TableVersionStamp.empty(), 0L);
    }
    AmoroTable<?> table = resolveTable(context.getTable(), tableRuntime);
    if (table == null) {
      throw new IllegalStateException(
          "Resolved AmoroTable must not be null for optimizing plan on "
              + tableRuntime.getTableIdentifier());
    }
    TableOptimizingPlanner planner =
        delegate.createPlanner(
            tableRuntime,
            table,
            resolveCores(context.getAvailableCores()),
            resolveMaxInputBytes(context.getMaxInputSizePerThread()),
            Optional.ofNullable(context.getReusableAnalysis()));
    if (planner == null) {
      throw new IllegalStateException(
          "Legacy ProcessFactory "
              + delegate.name()
              + " returned null TableOptimizingPlanner for "
              + tableRuntime.getTableIdentifier());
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
            "Legacy ProcessFactory "
                + delegate.name()
                + " returned null OptimizingPlanResult for "
                + tableRuntime.getTableIdentifier());
      }
      long resultProcessId =
          planResult.getProcessId() >= 0L ? planResult.getProcessId() : plannerProcessId;
      TableVersionStamp expectedPin = context.getExpectedPinnedVersion();
      TableVersionStamp planVersion = buildPlanVersionStamp(planResult);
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
          maxRetries);
    } catch (Throwable failure) {
      primaryFailure = failure;
      throw failure;
    } finally {
      closePlanner(planner, primaryFailure);
    }
  }

  private TableActionPlan planMaintenanceAction(
      ActionPlanContext context,
      TableRuntime tableRuntime,
      TableFormat format,
      ActionDescriptor descriptor,
      int maxRetries) {
    Action exactAction = findExactSupportedAction(format, descriptor.getActionName());
    if (exactAction == null) {
      return TableActionPlan.empty(
          descriptor,
          ExecutionMode.EXTERNAL_ASYNC_ENGINE,
          TableVersionStamp.empty(),
          context.getProcessId());
    }
    TableActionClass actualClass = mapActionToClass(exactAction);
    if (actualClass != descriptor.getActionClass()) {
      throw new IllegalArgumentException(
          String.format(
              "ActionDescriptor class %s does not match legacy action '%s' mapped class %s",
              descriptor.getActionClass(), exactAction.getName(), actualClass));
    }
    if (requiresPinProtection(actualClass) && context.hasActivePins()) {
      return TableActionPlan.empty(
          descriptor,
          ExecutionMode.EXTERNAL_ASYNC_ENGINE,
          TableVersionStamp.empty(),
          context.getProcessId());
    }
    Optional<TableProcess> triggered = delegate.trigger(tableRuntime, exactAction);
    if (!triggered.isPresent()) {
      return TableActionPlan.empty(
          descriptor,
          ExecutionMode.EXTERNAL_ASYNC_ENGINE,
          TableVersionStamp.empty(),
          context.getProcessId());
    }
    ExternalAsyncJobSpec jobSpec = ExternalAsyncJobSpec.fromProcess(triggered.get(), maxRetries);
    return TableActionPlan.externalAsyncEngine(
        descriptor, context.getExpectedPinnedVersion(), context.getProcessId(), jobSpec);
  }

  private boolean isOptimizingDescriptorAction(TableFormat format, ActionDescriptor descriptor) {
    if (TableActionClass.REWRITE_DATA
        .defaultActionName()
        .equalsIgnoreCase(descriptor.getActionName())) {
      return true;
    }
    Action legacyMatch = findExactSupportedAction(format, descriptor.getActionName());
    return legacyMatch == null;
  }

  private static boolean requiresPinProtection(TableActionClass actionClass) {
    return actionClass == TableActionClass.EXPIRE_VERSIONS
        || actionClass == TableActionClass.RECLAIM_STORAGE;
  }

  private boolean supportsOptimizing(TableFormat format) {
    Set<TableFormat> formats = delegate.supportedFormats();
    return format != null && formats != null && formats.contains(format);
  }

  private List<Action> resolveCandidateActions(
      TableFormat format,
      TableActionClass actionClass,
      @Nullable Action hint,
      @Nullable String requestedActionName) {
    Map<TableFormat, Set<Action>> actionsByFormat = delegate.supportedActions();
    if (actionsByFormat == null || format == null) {
      return Collections.emptyList();
    }
    Set<Action> actions = actionsByFormat.get(format);
    if (actions == null || actions.isEmpty()) {
      return Collections.emptyList();
    }
    if (hint != null) {
      return actions.contains(hint) && mapActionToClass(hint) == actionClass
          ? Collections.singletonList(hint)
          : Collections.emptyList();
    }
    if (requestedActionName != null) {
      Action matchedByName = findExactSupportedAction(format, requestedActionName);
      return matchedByName != null && mapActionToClass(matchedByName) == actionClass
          ? Collections.singletonList(matchedByName)
          : Collections.emptyList();
    }
    List<Action> matched = new ArrayList<>();
    for (Action action : actions) {
      if (action != null && mapActionToClass(action) == actionClass) {
        matched.add(action);
      }
    }
    matched.sort(Comparator.comparing(Action::getName));
    return matched;
  }

  @Nullable
  private Action findExactSupportedAction(TableFormat format, String actionName) {
    Map<TableFormat, Set<Action>> actionsByFormat = delegate.supportedActions();
    if (actionsByFormat == null || format == null) {
      return null;
    }
    Set<Action> actions = actionsByFormat.get(format);
    if (actions == null || actions.isEmpty()) {
      return null;
    }
    for (Action action : actions) {
      if (action != null && action.getName().equalsIgnoreCase(actionName)) {
        return action;
      }
    }
    return null;
  }

  private static TableVersionStamp resolveObservedVersion(
      ActionEvalContext context, @Nullable AmoroTable<?> fallbackLoadedTable) {
    if (!context.getObservedVersion().isEmpty()) {
      return context.getObservedVersion();
    }
    AmoroTable<?> table = context.getTable() != null ? context.getTable() : fallbackLoadedTable;
    if (table != null) {
      return TableVersionStamp.fromSnapshot(table.currentSnapshot());
    }
    return TableVersionStamp.empty();
  }

  private static TableVersionStamp buildPlanVersionStamp(OptimizingPlanResult<?> planResult) {
    long baseOrSingle = planResult.getTargetSnapshotId();
    long change = planResult.getTargetChangeSnapshotId();
    if (change >= 0L) {
      Map<String, Long> domains = new LinkedHashMap<>();
      if (baseOrSingle >= 0L) {
        domains.put(TableVersionStamp.BASE_DOMAIN, baseOrSingle);
      }
      domains.put(TableVersionStamp.CHANGE_DOMAIN, change);
      return TableVersionStamp.of(domains, TableVersionStamp.UNKNOWN_ORDER, null);
    }
    if (baseOrSingle >= 0L) {
      return TableVersionStamp.of(
          Collections.singletonMap(TableVersionStamp.DEFAULT_DOMAIN, baseOrSingle),
          TableVersionStamp.UNKNOWN_ORDER,
          null);
    }
    return TableVersionStamp.empty();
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
              "Failed to close legacy planner {}", planner.getClass().getName(), closeException);
        }
      }
    }
  }

  @Nullable
  private static AmoroTable<?> resolveTable(
      @Nullable AmoroTable<?> provided, TableRuntime tableRuntime) {
    return provided != null ? provided : tableRuntime.loadTable();
  }

  private static double resolveCores(double availableCores) {
    return availableCores > 0.0D ? availableCores : 1.0D;
  }

  private static long resolveMaxInputBytes(long maxInputSizePerThread) {
    return maxInputSizePerThread > 0L
        ? maxInputSizePerThread
        : OptimizerProperties.MAX_INPUT_FILE_SIZE_PER_THREAD_DEFAULT;
  }

  private static ActionUrgency defaultUrgencyFor(TableActionClass actionClass) {
    switch (actionClass) {
      case REWRITE_DATA:
        return ActionUrgency.REWRITE;
      case BUILD_INDEX:
        return ActionUrgency.INDEX;
      case RECLAIM_STORAGE:
        return ActionUrgency.LOW_GC;
      case EXPIRE_VERSIONS:
      case SYNC_METADATA:
      default:
        return ActionUrgency.NORMAL_MAINTENANCE;
    }
  }

  private static int resolveMaxExecuteRetries(TableRuntime tableRuntime) {
    TableConfiguration config = tableRuntime.getTableConfiguration();
    if (config == null) {
      return 0;
    }
    OptimizingConfig optimizingConfig = config.getOptimizingConfig();
    if (optimizingConfig == null) {
      return 0;
    }
    return Math.max(0, optimizingConfig.getMaxExecuteRetryCount());
  }
}
