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

package org.apache.amoro.formats.paimon.controlplane;

import org.apache.amoro.Action;
import org.apache.amoro.AmoroTable;
import org.apache.amoro.TableFormat;
import org.apache.amoro.TableRuntime;
import org.apache.amoro.controlplane.spi.ActionCommitContext;
import org.apache.amoro.controlplane.spi.ActionConflictPolicy;
import org.apache.amoro.controlplane.spi.ActionEvalContext;
import org.apache.amoro.controlplane.spi.ActionPlanContext;
import org.apache.amoro.controlplane.spi.CommitPublicationProbe;
import org.apache.amoro.controlplane.spi.FormatLifecyclePlugin;
import org.apache.amoro.controlplane.spi.LegacyProcessFactoryBridge;
import org.apache.amoro.controlplane.spi.TableActionClass;
import org.apache.amoro.controlplane.spi.TableActionEvaluation;
import org.apache.amoro.controlplane.spi.TableActionPlan;
import org.apache.amoro.formats.paimon.PaimonTable;
import org.apache.amoro.formats.paimon.process.PaimonProcessFactory;
import org.apache.amoro.optimizing.OptimizingType;
import org.apache.amoro.optimizing.PendingInputResult;
import org.apache.amoro.optimizing.TableOptimizingCommitter;
import org.apache.amoro.process.ExecuteEngine;
import org.apache.amoro.process.ProcessFactory;
import org.apache.amoro.process.RecoverProcessFailedException;
import org.apache.amoro.process.StagedTaskDescriptor;
import org.apache.amoro.process.TableProcess;
import org.apache.amoro.process.TableProcessStore;

import javax.annotation.Nullable;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.EnumSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.function.Supplier;

/**
 * Thin {@link FormatLifecyclePlugin} adapter for {@link TableFormat#PAIMON}.
 *
 * <p>Delegates optimizing actions via {@link LegacyProcessFactoryBridge} to {@link
 * PaimonProcessFactory} (preserving {@code paimon-optimizer.enabled} kill-switch behavior
 * verbatim). An optional maintenance {@link ProcessFactory} may be supplied explicitly via {@link
 * #PaimonFormatLifecyclePlugin(ProcessFactory, ProcessFactory)} without auto-discovering or
 * clobbering {@code paimon-maintain}'s independent plugin configuration during {@link #open(Map)}
 * (only keys prefixed with {@value #MAINTENANCE_CONFIG_PREFIX} are forwarded).
 */
public final class PaimonFormatLifecyclePlugin implements FormatLifecyclePlugin {

  /** Plugin identifier matching {@link PaimonProcessFactory#PLUGIN_NAME}. */
  public static final String PLUGIN_NAME = PaimonProcessFactory.PLUGIN_NAME;

  /** Companion maintenance {@link ProcessFactory} plugin name in AMS. */
  public static final String MAINTENANCE_PLUGIN_NAME = "paimon-maintain";

  /** Prefix isolating dedicated maintenance properties passed through {@link #open(Map)}. */
  public static final String MAINTENANCE_CONFIG_PREFIX = "maintain.";

  private final LegacyProcessFactoryBridge optimizingBridge;
  @Nullable private final LegacyProcessFactoryBridge maintenanceBridge;
  private final PaimonCommitPublicationProbe publicationProbe = new PaimonCommitPublicationProbe();

  /**
   * Default ServiceLoader constructor wrapping a standalone {@link PaimonProcessFactory} without
   * auto-opening external maintenance plugins.
   */
  public PaimonFormatLifecyclePlugin() {
    this(new PaimonProcessFactory(), null);
  }

  /** Creates a lifecycle plugin wrapping the given optimizing {@link ProcessFactory}. */
  public PaimonFormatLifecyclePlugin(ProcessFactory optimizingFactory) {
    this(optimizingFactory, null);
  }

  /**
   * Creates a lifecycle plugin wrapping {@code optimizingFactory} and a pre-configured optional
   * maintenance {@link ProcessFactory} via {@link LegacyProcessFactoryBridge}.
   */
  public PaimonFormatLifecyclePlugin(
      ProcessFactory optimizingFactory, @Nullable ProcessFactory maintenanceFactory) {
    this.optimizingBridge =
        new LegacyProcessFactoryBridge(
            Objects.requireNonNull(
                optimizingFactory, "optimizing ProcessFactory must not be null"));
    this.maintenanceBridge =
        maintenanceFactory == null ? null : new LegacyProcessFactoryBridge(maintenanceFactory);
  }

  @Override
  public FormatLifecyclePlugin bindProcessFactory(ProcessFactory factory) {
    return new PaimonFormatLifecyclePlugin(factory);
  }

  @Override
  public String name() {
    return optimizingBridge.name();
  }

  @Override
  public void open(Map<String, String> properties) {
    optimizingBridge.open(properties);
    if (maintenanceBridge != null) {
      Map<String, String> maintenanceProps = extractMaintenanceProperties(properties);
      if (!maintenanceProps.isEmpty()) {
        maintenanceBridge.open(maintenanceProps);
      }
    }
  }

  @Override
  public void close() {
    RuntimeException primaryFailure = null;
    try {
      optimizingBridge.close();
    } catch (RuntimeException ex) {
      primaryFailure = ex;
    }
    if (maintenanceBridge != null) {
      try {
        maintenanceBridge.close();
      } catch (RuntimeException ex) {
        if (primaryFailure != null) {
          primaryFailure.addSuppressed(ex);
        } else {
          primaryFailure = ex;
        }
      }
    }
    if (primaryFailure != null) {
      throw primaryFailure;
    }
  }

  @Override
  public void availableExecuteEngines(Collection<ExecuteEngine> allAvailableEngines) {
    optimizingBridge.availableExecuteEngines(allAvailableEngines);
    if (maintenanceBridge != null) {
      maintenanceBridge.availableExecuteEngines(allAvailableEngines);
    }
  }

  @Override
  public Set<TableFormat> supportedFormats() {
    Set<TableFormat> formats = new LinkedHashSet<>(optimizingBridge.supportedFormats());
    if (maintenanceBridge != null) {
      formats.addAll(maintenanceBridge.supportedFormats());
    }
    return formats.isEmpty() ? Collections.emptySet() : Collections.unmodifiableSet(formats);
  }

  @Override
  public boolean isOptimizingEligible(TableRuntime runtime) {
    return optimizingBridge.isOptimizingEligible(runtime);
  }

  @Override
  public Set<TableActionClass> supportedActionClasses(@Nullable TableFormat format) {
    if (format != TableFormat.PAIMON) {
      return Collections.emptySet();
    }
    EnumSet<TableActionClass> classes = EnumSet.noneOf(TableActionClass.class);
    classes.addAll(optimizingBridge.supportedActionClasses(format));
    if (maintenanceBridge != null) {
      classes.addAll(maintenanceBridge.supportedActionClasses(format));
    }
    return classes.isEmpty() ? Collections.emptySet() : Collections.unmodifiableSet(classes);
  }

  @Override
  public List<String> supportedActionNames(
      @Nullable TableFormat format, TableActionClass actionClass) {
    Objects.requireNonNull(actionClass, "actionClass must not be null");
    if (format != TableFormat.PAIMON) {
      return Collections.emptyList();
    }
    Set<String> names =
        new LinkedHashSet<>(optimizingBridge.supportedActionNames(format, actionClass));
    if (maintenanceBridge != null) {
      names.addAll(maintenanceBridge.supportedActionNames(format, actionClass));
    }
    return names.isEmpty()
        ? Collections.emptyList()
        : Collections.unmodifiableList(new ArrayList<>(names));
  }

  @Override
  public ActionConflictPolicy conflictPolicy(TableFormat format) {
    return ActionConflictPolicy.defaultBaseline();
  }

  @Override
  public TableActionEvaluation evaluate(ActionEvalContext context) {
    Objects.requireNonNull(context, "ActionEvalContext must not be null");
    LegacyProcessFactoryBridge bridge =
        selectBridge(
            context.getTableRuntime().getFormat(),
            context.getActionClass(),
            context.getActionName(),
            context.getLegacyAction());
    TableActionEvaluation candidate = bridge.evaluate(context);
    if (bridge != optimizingBridge
        || !candidate.isNecessary()
        || !(context.getTable() instanceof PaimonTable)
        || context.getOptimizationContext() == null) {
      return candidate;
    }
    Optional<PendingInputResult> scan =
        context
            .getTable()
            .evaluatePendingInput(context.getOptimizationContext(), Integer.MAX_VALUE);
    if (!scan.isPresent()) {
      return TableActionEvaluation.notNecessary(candidate.getObservedVersion());
    }
    return candidate.confirmDemand(scan.get(), context.getEvaluateTimeMillis());
  }

  @Override
  public TableActionPlan plan(ActionPlanContext context) {
    Objects.requireNonNull(context, "ActionPlanContext must not be null");
    return selectBridge(
            context.getTableRuntime().getFormat(),
            context.getDescriptor().getActionClass(),
            context.getDescriptor().getActionName(),
            null)
        .plan(context);
  }

  /**
   * Extracts a deterministic encoded Paimon commit token binding the exact {@code (commitUser,
   * commitIdentifier)} carried in planned tasks, so callers can persist it in {@code
   * CommitReceipt}.
   */
  @Override
  public Optional<String> extractCommitToken(@Nullable TableActionPlan plan) {
    return PaimonCommitPublicationProbe.extractCommitToken(plan);
  }

  @Override
  public Optional<String> recoveryCommitToken(List<StagedTaskDescriptor<?, ?, ?>> tasks) {
    if (tasks.isEmpty()) {
      return Optional.empty();
    }
    return Optional.of(
        PaimonCommitPublicationProbe.extractTaskCommitToken(tasks)
            .orElseThrow(
                () -> new IllegalArgumentException("Missing Paimon recovery commit identity")));
  }

  @Override
  public Optional<TableOptimizingCommitter> createCommitter(ActionCommitContext context) {
    return optimizingBridge.createCommitter(context);
  }

  @Override
  public boolean supportsManagedCommitRecovery(@Nullable TableFormat format) {
    return format == TableFormat.PAIMON;
  }

  @Override
  public boolean supportsRecoveryCommitReplay() {
    return true;
  }

  @Override
  public boolean supportsReplanOnRecovery(Supplier<AmoroTable<?>> table, OptimizingType type) {
    return optimizingBridge.delegate().replanOnRecovery(table, type);
  }

  @Override
  public boolean supportsReplanOnRecovery(OptimizingType type) {
    return type == OptimizingType.FULL;
  }

  @Override
  public boolean supportsReadOnlyFullReconciliation() {
    return true;
  }

  @Override
  public CommitPublicationProbe publicationProbe(@Nullable TableFormat format) {
    return format == TableFormat.PAIMON ? publicationProbe : CommitPublicationProbe.unsupported();
  }

  @Override
  public Optional<TableProcess> recoverExternalAction(TableRuntime runtime, TableProcessStore store)
      throws RecoverProcessFailedException {
    Objects.requireNonNull(runtime, "TableRuntime must not be null");
    Objects.requireNonNull(store, "TableProcessStore must not be null");
    if (maintenanceBridge != null
        && supportsLegacyAction(maintenanceBridge, runtime.getFormat(), store.getAction())) {
      return maintenanceBridge.recoverExternalAction(runtime, store);
    }
    return optimizingBridge.recoverExternalAction(runtime, store);
  }

  private LegacyProcessFactoryBridge selectBridge(
      TableFormat format,
      TableActionClass actionClass,
      @Nullable String actionName,
      @Nullable Action legacyAction) {
    if (maintenanceBridge == null) {
      return optimizingBridge;
    }
    if (actionClass == TableActionClass.REWRITE_DATA) {
      String effectiveName =
          actionName != null ? actionName : (legacyAction != null ? legacyAction.getName() : null);
      if (effectiveName != null
          && !TableActionClass.REWRITE_DATA.defaultActionName().equalsIgnoreCase(effectiveName)
          && !optimizingBridge.supportedActionNames(format, actionClass).contains(effectiveName)
          && maintenanceBridge.supportedActionNames(format, actionClass).contains(effectiveName)) {
        return maintenanceBridge;
      }
      return optimizingBridge;
    }
    if (maintenanceBridge.supportedActionClasses(format).contains(actionClass)) {
      return maintenanceBridge;
    }
    return optimizingBridge;
  }

  private static boolean supportsLegacyAction(
      LegacyProcessFactoryBridge bridge, @Nullable TableFormat format, @Nullable Action action) {
    if (format == null || action == null) {
      return false;
    }
    Map<TableFormat, Set<Action>> actions = bridge.delegate().supportedActions();
    Set<Action> supported = actions == null ? null : actions.get(format);
    return supported != null && supported.contains(action);
  }

  private static Map<String, String> extractMaintenanceProperties(
      @Nullable Map<String, String> properties) {
    if (properties == null || properties.isEmpty()) {
      return Collections.emptyMap();
    }
    Map<String, String> extracted = new LinkedHashMap<>();
    int prefixLength = MAINTENANCE_CONFIG_PREFIX.length();
    for (Map.Entry<String, String> entry : properties.entrySet()) {
      String key = entry.getKey();
      if (key != null && key.startsWith(MAINTENANCE_CONFIG_PREFIX) && key.length() > prefixLength) {
        extracted.put(key.substring(prefixLength), entry.getValue());
      }
    }
    return extracted.isEmpty() ? Collections.emptyMap() : Collections.unmodifiableMap(extracted);
  }
}
