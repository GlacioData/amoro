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
import org.apache.amoro.TableFormat;
import org.apache.amoro.TableRuntime;
import org.apache.amoro.config.ConfigOption;
import org.apache.amoro.config.ConfigOptions;
import org.apache.amoro.config.Configurations;
import org.apache.amoro.config.OptimizingConfig;
import org.apache.amoro.config.TableConfiguration;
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
import org.apache.amoro.formats.iceberg.process.IcebergProcessFactory;
import org.apache.amoro.optimizing.TableOptimizingCommitter;
import org.apache.amoro.optimizing.TableOptimizingPlanner;
import org.apache.amoro.process.ExecuteEngine;
import org.apache.amoro.process.ProcessFactory;
import org.apache.amoro.process.RecoverProcessFailedException;
import org.apache.amoro.process.StagedTaskDescriptor;
import org.apache.amoro.process.TableProcess;
import org.apache.amoro.process.TableProcessStore;
import org.apache.amoro.shade.guava32.com.google.common.collect.ImmutableSet;
import org.apache.amoro.utils.IcebergThreadPools;
import org.apache.iceberg.SystemProperties;

import javax.annotation.Nullable;

import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.ServiceLoader;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * {@link FormatLifecyclePlugin} implementation for {@link TableFormat#ICEBERG}, {@link
 * TableFormat#MIXED_ICEBERG}, and {@link TableFormat#MIXED_HIVE}.
 *
 * <p>Delegates evaluation, planning, token-stamping committers, and maintenance process recovery to
 * {@link IcebergProcessFactory} (or an explicit custom {@link ProcessFactory} delegate), while
 * wiring {@link IcebergCommitPublicationProbe}, {@link MixedCommitPublicationProbe}, {@link
 * ActionConflictPolicy#defaultBaseline()}, and server-startup Iceberg thread-pool initialization.
 */
public final class IcebergFormatLifecyclePlugin implements FormatLifecyclePlugin {

  /** Plugin identifier matching {@link IcebergProcessFactory#PLUGIN_NAME}. */
  public static final String PLUGIN_NAME = IcebergProcessFactory.PLUGIN_NAME;

  private static final ConfigOption<Integer> TABLE_MANIFEST_IO_THREAD_COUNT =
      ConfigOptions.key("table-manifest-io.thread-count").intType().defaultValue(20);

  private static final ConfigOption<Integer> TABLE_MANIFEST_IO_PLANNING_THREAD_COUNT =
      ConfigOptions.key("self-optimizing.plan-manifest-io-thread-count").intType().defaultValue(10);

  private static final ConfigOption<Integer> TABLE_MANIFEST_IO_COMMIT_THREAD_COUNT =
      ConfigOptions.key("self-optimizing.commit-manifest-io-thread-count")
          .intType()
          .defaultValue(10);

  private static final Set<TableFormat> SUPPORTED_FORMATS =
      ImmutableSet.of(TableFormat.ICEBERG, TableFormat.MIXED_ICEBERG, TableFormat.MIXED_HIVE);

  private final LegacyProcessFactoryBridge bridge;
  private final boolean managedCommitRecoveryEnabled;
  private final IcebergCommitPublicationProbe icebergProbe = new IcebergCommitPublicationProbe();
  private final MixedCommitPublicationProbe mixedProbe = new MixedCommitPublicationProbe();

  /**
   * Default ServiceLoader constructor discovering the {@value #PLUGIN_NAME} {@link ProcessFactory}
   * when available on the classpath (enabling managed commit recovery when backed by {@link
   * IcebergProcessFactory}), or falling back to a metadata-only read guard when unbound.
   */
  public IcebergFormatLifecyclePlugin() {
    this(discoverDefault());
  }

  private IcebergFormatLifecyclePlugin(DiscoveredDelegate discovered) {
    this(discovered.delegate, discovered.managedCommitRecoveryEnabled);
  }

  /**
   * Creates a lifecycle plugin delegating to a third-party {@link ProcessFactory}. Managed commit
   * recovery defaults to {@code false} unless explicitly declared via {@link
   * #IcebergFormatLifecyclePlugin(ProcessFactory, boolean)} or backed by {@link
   * IcebergProcessFactory}.
   */
  public IcebergFormatLifecyclePlugin(ProcessFactory delegate) {
    this(delegate, delegate instanceof IcebergProcessFactory);
  }

  /**
   * Creates a lifecycle plugin delegating to {@code delegate} with an explicit flag stating whether
   * the paired committer stamps {@code amoro.process-id}/{@code amoro.commit-token} into Iceberg
   * snapshot summaries.
   */
  public IcebergFormatLifecyclePlugin(
      ProcessFactory delegate, boolean managedCommitRecoveryEnabled) {
    this.bridge =
        new LegacyProcessFactoryBridge(
            Objects.requireNonNull(delegate, "delegate ProcessFactory must not be null"));
    this.managedCommitRecoveryEnabled = managedCommitRecoveryEnabled;
  }

  private static DiscoveredDelegate discoverDefault() {
    for (ProcessFactory candidate : ServiceLoader.load(ProcessFactory.class)) {
      if (PLUGIN_NAME.equals(candidate.name())) {
        return new DiscoveredDelegate(candidate, candidate instanceof IcebergProcessFactory);
      }
    }
    return new DiscoveredDelegate(new IcebergProcessFactory(), true);
  }

  @Override
  public void initializeServerRuntime(Configurations serverConfigs) {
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

  @Override
  public FormatLifecyclePlugin bindProcessFactory(ProcessFactory factory) {
    return new IcebergFormatLifecyclePlugin(factory);
  }

  @Override
  public String name() {
    return bridge.name();
  }

  @Override
  public void open(Map<String, String> properties) {
    bridge.open(properties);
  }

  @Override
  public void close() {
    bridge.close();
  }

  @Override
  public Set<TableFormat> supportedFormats() {
    return bridge.supportedFormats();
  }

  @Override
  public boolean isOptimizingEligible(TableRuntime runtime) {
    return bridge.isOptimizingEligible(runtime);
  }

  @Override
  public Set<TableActionClass> supportedActionClasses(TableFormat format) {
    return bridge.supportedActionClasses(format);
  }

  @Override
  public List<String> supportedActionNames(TableFormat format, TableActionClass actionClass) {
    return bridge.supportedActionNames(format, actionClass);
  }

  @Override
  public ActionConflictPolicy conflictPolicy(TableFormat format) {
    return ActionConflictPolicy.defaultBaseline();
  }

  @Override
  public TableActionEvaluation evaluate(ActionEvalContext context) {
    return confirmDemand(context, bridge.evaluate(context));
  }

  @Override
  public List<TableActionEvaluation> evaluateAll(ActionEvalContext context) {
    return bridge.evaluateAll(context).stream()
        .map(candidate -> confirmDemand(context, candidate))
        .collect(Collectors.toList());
  }

  private static TableActionEvaluation confirmDemand(
      ActionEvalContext context, TableActionEvaluation candidate) {
    if (!candidate.isNecessary()
        || !candidate.getDescriptor().getActionClass().isOptimizingLane()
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

  @Override
  public TableActionPlan plan(ActionPlanContext context) {
    return bridge.plan(context);
  }

  @Override
  public Optional<TableOptimizingCommitter> createCommitter(ActionCommitContext context) {
    Objects.requireNonNull(context, "ActionCommitContext must not be null");
    ProcessFactory delegate = bridge.delegate();
    if (delegate instanceof IcebergProcessFactory) {
      TableFormat format = context.getTable().format();
      if (!isIcebergOrMixed(format)
          || context.getDescriptor().getActionClass() != TableActionClass.REWRITE_DATA) {
        return Optional.empty();
      }
      return Optional.of(
          ((IcebergProcessFactory) delegate)
              .createCommitter(
                  context.getTable(),
                  context.getTargetVersionId(),
                  context.getTargetChangeVersionId(),
                  context.getSuccessTasks(),
                  context.getFromSequence(),
                  context.getToSequence(),
                  context.getProcessId(),
                  context.getCommitToken()));
    }
    return bridge.createCommitter(context);
  }

  /** Returns whether this plugin instance was configured with a commit-token-stamping committer. */
  public boolean isManagedCommitRecoveryEnabled() {
    return managedCommitRecoveryEnabled;
  }

  @Override
  public boolean supportsManagedCommitRecovery(@Nullable TableFormat format) {
    return managedCommitRecoveryEnabled && isIcebergOrMixed(format);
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

  @Override
  public Optional<TableProcess> recoverExternalAction(TableRuntime runtime, TableProcessStore store)
      throws RecoverProcessFailedException {
    return bridge.recoverExternalAction(runtime, store);
  }

  @Override
  public void availableExecuteEngines(Collection<ExecuteEngine> allAvailableEngines) {
    bridge.availableExecuteEngines(allAvailableEngines);
  }

  private static boolean isIcebergOrMixed(@Nullable TableFormat format) {
    return format != null && SUPPORTED_FORMATS.contains(format);
  }

  private static final class DiscoveredDelegate {
    private final ProcessFactory delegate;
    private final boolean managedCommitRecoveryEnabled;

    private DiscoveredDelegate(ProcessFactory delegate, boolean managedCommitRecoveryEnabled) {
      this.delegate = delegate;
      this.managedCommitRecoveryEnabled = managedCommitRecoveryEnabled;
    }
  }

  @SuppressWarnings("unused")
  private static final class UnboundIcebergProcessFactory implements ProcessFactory {

    @Override
    public String name() {
      return PLUGIN_NAME;
    }

    @Override
    public void open(Map<String, String> properties) {}

    @Override
    public void close() {}

    @Override
    public Set<TableFormat> supportedFormats() {
      return SUPPORTED_FORMATS;
    }

    @Override
    public Map<TableFormat, Set<Action>> supportedActions() {
      return Collections.emptyMap();
    }

    @Override
    @SuppressWarnings("deprecation")
    public boolean isOptimizingEligible(TableRuntime tableRuntime) {
      TableConfiguration configuration =
          tableRuntime == null ? null : tableRuntime.getTableConfiguration();
      OptimizingConfig optimizingConfig =
          configuration == null ? null : configuration.getOptimizingConfig();
      return optimizingConfig == null || optimizingConfig.isEnabled();
    }

    @Override
    public TableOptimizingPlanner createPlanner(
        TableRuntime tableRuntime,
        AmoroTable<?> table,
        double availableCore,
        long maxInputSizePerThread) {
      throw new IllegalStateException(
          "Cannot plan without an Iceberg ProcessFactory delegate installed");
    }

    @Override
    public TableOptimizingCommitter createCommitter(
        AmoroTable<?> table,
        long targetSnapshotId,
        long targetChangeSnapshotId,
        Collection<? extends StagedTaskDescriptor<?, ?, ?>> successTasks,
        Map<String, Long> fromSequence,
        Map<String, Long> toSequence) {
      throw new IllegalStateException(
          "Cannot create committer without an Iceberg ProcessFactory delegate installed");
    }

    @Override
    public Optional<TableProcess> trigger(TableRuntime tableRuntime, Action action) {
      return Optional.empty();
    }

    @Override
    public TableProcess recover(TableRuntime tableRuntime, TableProcessStore store)
        throws RecoverProcessFailedException {
      throw new RecoverProcessFailedException(
          "Cannot recover external action without an Iceberg ProcessFactory delegate installed");
    }
  }
}
