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

package org.apache.amoro.formats.lance;

import org.apache.amoro.AmoroTable;
import org.apache.amoro.TableFormat;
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
import org.apache.amoro.controlplane.spi.LocalMaintenanceSpec;
import org.apache.amoro.controlplane.spi.PinExclusionCapability;
import org.apache.amoro.controlplane.spi.StandardMaintenanceOp;
import org.apache.amoro.controlplane.spi.TableActionClass;
import org.apache.amoro.controlplane.spi.TableActionEvaluation;
import org.apache.amoro.controlplane.spi.TableActionPlan;
import org.apache.amoro.controlplane.spi.TableVersionStamp;
import org.apache.amoro.exception.OptimizingCommitException;
import org.apache.amoro.optimizing.TableOptimizingCommitter;
import org.apache.commons.lang3.exception.ExceptionUtils;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Arrays;
import java.util.Collections;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;

/**
 * First-class {@link FormatLifecyclePlugin} implementation for Apache Lance datasets.
 *
 * <p>Demonstrates zero-coupling integration with the unified AMS optimizing control plane:
 *
 * <ul>
 *   <li>Dynamically registers {@link FormatLifecyclePlugin#LANCE_FORMAT_NAME};
 *   <li>Validates unified {@code lifecycle-plugins.yaml} properties ({@value
 *       #OPTIMIZING_ENABLED_KEY} default {@code true}, {@value #PRUNE_VERSIONS_ENABLED_KEY} default
 *       {@code false}, {@value #RECLAIM_STORAGE_ENABLED_KEY} default {@code false});
 *   <li>Exposes {@code REWRITE_DATA} and {@code BUILD_INDEX} (with {@link
 *       CapabilityTag#GPU_VECTOR}) on {@link ExecutionMode#OPTIMIZER_TASKS}, and reserves {@link
 *       ExecutionMode#LOCAL_AMS_MAINTENANCE} interfaces for {@code EXPIRE_VERSIONS} (mapped to
 *       {@value #PRUNE_VERSIONS_ACTION_NAME}) and {@code RECLAIM_STORAGE};
 *   <li>Enforces {@link ActionConflictPolicy#lanceVectorIndexSafe()} mutual exclusion between data
 *       fragment rewrite and vector index builds;
 *   <li>Stamps deterministic transaction UUIDs and exposes fail-closed {@link
 *       CommitPublicationProbe}.
 * </ul>
 */
public final class LanceFormatLifecyclePlugin implements FormatLifecyclePlugin {

  public static final String PLUGIN_NAME = "lance";
  public static final String OPTIMIZING_ENABLED_KEY = "optimizing.enabled";
  public static final String PRUNE_VERSIONS_ENABLED_KEY = "prune-versions.enabled";
  public static final String RECLAIM_STORAGE_ENABLED_KEY = "reclaim-storage.enabled";
  public static final String MAINTENANCE_ENABLED_KEY = "lance.maintenance.enabled";
  public static final String PRUNE_VERSIONS_ACTION_NAME = "PRUNE_VERSIONS";

  private static final Set<String> VALID_PROPERTY_KEYS =
      Collections.unmodifiableSet(
          new HashSet<>(
              Arrays.asList(
                  OPTIMIZING_ENABLED_KEY,
                  PRUNE_VERSIONS_ENABLED_KEY,
                  RECLAIM_STORAGE_ENABLED_KEY,
                  MAINTENANCE_ENABLED_KEY)));

  private static final Set<TableFormat> SUPPORTED_FORMATS =
      Collections.singleton(LanceTable.LANCE_FORMAT);

  private volatile boolean optimizingEnabled;
  private volatile boolean pruneVersionsEnabled;
  private volatile boolean reclaimStorageEnabled;

  public LanceFormatLifecyclePlugin() {
    this(true, false, false);
  }

  public LanceFormatLifecyclePlugin(boolean maintenanceEnabled) {
    this(true, maintenanceEnabled, maintenanceEnabled);
  }

  public LanceFormatLifecyclePlugin(
      boolean optimizingEnabled, boolean pruneVersionsEnabled, boolean reclaimStorageEnabled) {
    this.optimizingEnabled = optimizingEnabled;
    this.pruneVersionsEnabled = pruneVersionsEnabled;
    this.reclaimStorageEnabled = reclaimStorageEnabled;
  }

  @Override
  public String name() {
    return PLUGIN_NAME;
  }

  @Override
  public void validateProperties(Map<String, String> properties) {
    if (properties == null || properties.isEmpty()) {
      return;
    }
    for (Map.Entry<String, String> entry : properties.entrySet()) {
      String key = entry.getKey();
      if (key == null || key.trim().isEmpty()) {
        throw new IllegalArgumentException("Lance plugin property key must not be null or blank");
      }
      if (!VALID_PROPERTY_KEYS.contains(key)) {
        throw new IllegalArgumentException("Unknown Lance plugin property: '" + key + "'");
      }
      parseStrictBoolean(key, entry.getValue());
    }
  }

  @Override
  public void open(Map<String, String> properties) {
    validateProperties(properties);
    boolean nextOptimizing = true;
    boolean nextPruneVersions = false;
    boolean nextReclaimStorage = false;
    if (properties != null && !properties.isEmpty()) {
      if (properties.containsKey(MAINTENANCE_ENABLED_KEY)) {
        boolean legacyMaintenance =
            parseStrictBoolean(MAINTENANCE_ENABLED_KEY, properties.get(MAINTENANCE_ENABLED_KEY));
        nextPruneVersions = legacyMaintenance;
        nextReclaimStorage = legacyMaintenance;
      }
      if (properties.containsKey(OPTIMIZING_ENABLED_KEY)) {
        nextOptimizing =
            parseStrictBoolean(OPTIMIZING_ENABLED_KEY, properties.get(OPTIMIZING_ENABLED_KEY));
      }
      if (properties.containsKey(PRUNE_VERSIONS_ENABLED_KEY)) {
        nextPruneVersions =
            parseStrictBoolean(
                PRUNE_VERSIONS_ENABLED_KEY, properties.get(PRUNE_VERSIONS_ENABLED_KEY));
      }
      if (properties.containsKey(RECLAIM_STORAGE_ENABLED_KEY)) {
        nextReclaimStorage =
            parseStrictBoolean(
                RECLAIM_STORAGE_ENABLED_KEY, properties.get(RECLAIM_STORAGE_ENABLED_KEY));
      }
    }
    this.optimizingEnabled = nextOptimizing;
    this.pruneVersionsEnabled = nextPruneVersions;
    this.reclaimStorageEnabled = nextReclaimStorage;
  }

  @Override
  public void close() {}

  @Override
  public Set<TableFormat> supportedFormats() {
    return SUPPORTED_FORMATS;
  }

  @Override
  public boolean isOptimizingEnabled(TableFormat format) {
    return optimizingEnabled && LanceTable.LANCE_FORMAT.equals(format);
  }

  @Override
  public Set<TableActionClass> supportedActionClasses(TableFormat format) {
    if (!LanceTable.LANCE_FORMAT.equals(format)) {
      return Collections.emptySet();
    }
    EnumSet<TableActionClass> actions = EnumSet.noneOf(TableActionClass.class);
    if (optimizingEnabled) {
      actions.add(TableActionClass.REWRITE_DATA);
      actions.add(TableActionClass.BUILD_INDEX);
    }
    if (pruneVersionsEnabled) {
      actions.add(TableActionClass.EXPIRE_VERSIONS);
    }
    if (reclaimStorageEnabled) {
      actions.add(TableActionClass.RECLAIM_STORAGE);
    }
    return actions.isEmpty() ? Collections.emptySet() : Collections.unmodifiableSet(actions);
  }

  @Override
  public List<String> supportedActionNames(TableFormat format, TableActionClass actionClass) {
    Objects.requireNonNull(actionClass, "actionClass must not be null");
    if (!supportedActionClasses(format).contains(actionClass)) {
      return Collections.emptyList();
    }
    if (actionClass == TableActionClass.EXPIRE_VERSIONS) {
      return Collections.singletonList(PRUNE_VERSIONS_ACTION_NAME);
    }
    return Collections.singletonList(actionClass.defaultActionName());
  }

  @Override
  public ActionConflictPolicy conflictPolicy(TableFormat format) {
    return LanceTable.LANCE_FORMAT.equals(format)
        ? ActionConflictPolicy.lanceVectorIndexSafe()
        : ActionConflictPolicy.defaultBaseline();
  }

  @Override
  public List<TableActionEvaluation> evaluateAll(ActionEvalContext context) {
    Objects.requireNonNull(context, "ActionEvalContext must not be null");
    TableFormat format = context.getTableRuntime().getFormat();
    if ((format != null && !LanceTable.LANCE_FORMAT.equals(format))
        || !isActionEnabled(context.getActionClass())) {
      if (context.getActionName() != null || context.getLegacyAction() != null) {
        return Collections.singletonList(evaluate(context));
      }
      return Collections.emptyList();
    }
    return FormatLifecyclePlugin.super.evaluateAll(context);
  }

  @Override
  public TableActionEvaluation evaluate(ActionEvalContext context) {
    Objects.requireNonNull(context, "ActionEvalContext must not be null");
    TableActionClass actionClass = context.getActionClass();
    AmoroTable<?> amoroTable = context.getTable();
    TableVersionStamp observed =
        amoroTable instanceof LanceTable
            ? ((LanceTable) amoroTable).version()
            : context.getObservedVersion();
    TableFormat runtimeFormat = context.getTableRuntime().getFormat();
    if ((runtimeFormat != null && !LanceTable.LANCE_FORMAT.equals(runtimeFormat))
        || !isActionEnabled(actionClass)) {
      return TableActionEvaluation.notNecessary(observed);
    }
    if (!(amoroTable instanceof LanceTable)) {
      return TableActionEvaluation.retryAfter(observed, 1000L);
    }
    LanceTable table = (LanceTable) amoroTable;
    TableVersionStamp version = table.version();
    switch (actionClass) {
      case REWRITE_DATA:
        return table.manifest().fragments().size() > 1
            ? TableActionEvaluation.necessaryWithRequirement(
                descriptor(
                    actionClass,
                    actionClass.defaultActionName(),
                    ActionUrgency.REWRITE,
                    expectedCapability(actionClass)),
                version,
                version,
                expectedExecutionRequirement(actionClass))
            : TableActionEvaluation.notNecessary(version);
      case BUILD_INDEX:
        return table.manifest().indexPath() == null
            ? TableActionEvaluation.necessaryWithRequirement(
                descriptor(
                    actionClass,
                    actionClass.defaultActionName(),
                    ActionUrgency.INDEX,
                    expectedCapability(actionClass)),
                version,
                version,
                expectedExecutionRequirement(actionClass))
            : TableActionEvaluation.notNecessary(version);
      case EXPIRE_VERSIONS:
        if (context.hasActivePins()) {
          return TableActionEvaluation.retryAfter(version, 100L);
        }
        return table.hasHistory()
            ? TableActionEvaluation.necessaryWithRequirement(
                descriptor(
                    actionClass,
                    PRUNE_VERSIONS_ACTION_NAME,
                    ActionUrgency.LOW_GC,
                    expectedCapability(actionClass)),
                version,
                TableVersionStamp.empty(),
                expectedExecutionRequirement(actionClass))
            : TableActionEvaluation.notNecessary(version);
      case RECLAIM_STORAGE:
        if (context.hasActivePins()) {
          return TableActionEvaluation.retryAfter(version, 100L);
        }
        try {
          return table.hasUnreferencedFragments()
              ? TableActionEvaluation.necessaryWithRequirement(
                  descriptor(
                      actionClass,
                      actionClass.defaultActionName(),
                      ActionUrgency.LOW_GC,
                      expectedCapability(actionClass)),
                  version,
                  TableVersionStamp.empty(),
                  expectedExecutionRequirement(actionClass))
              : TableActionEvaluation.notNecessary(version);
        } catch (IOException e) {
          return TableActionEvaluation.retryAfter(version, 1000L);
        }
      default:
        return TableActionEvaluation.notNecessary(version);
    }
  }

  @Override
  public TableActionPlan plan(ActionPlanContext context) {
    Objects.requireNonNull(context, "ActionPlanContext must not be null");
    ActionDescriptor action = context.getDescriptor();
    TableActionClass actionClass = action.getActionClass();
    ExecutionRequirement expectedRequirement = expectedExecutionRequirement(actionClass);
    ExecutionMode expectedMode = expectedRequirement.getMode();
    TableVersionStamp pinned = context.getExpectedPinnedVersion();
    AmoroTable<?> amoroTable = context.getTable();
    if (!(amoroTable instanceof LanceTable) || !isActionEnabled(actionClass)) {
      return TableActionPlan.empty(action, expectedMode, pinned, context.getProcessId());
    }
    LanceTable table = (LanceTable) amoroTable;
    // Capture a single manifest snapshot atomically for pin verification and task creation.
    LanceTable.Manifest manifest = table.manifest();
    TableVersionStamp observed =
        TableVersionStamp.singleDomain(manifest.version(), manifest.commitTime());
    ExecutionRequirement admitted = context.getAdmittedRequirement();
    if (admitted != null && !expectedRequirement.equals(admitted)) {
      return TableActionPlan.replanRequired(action, expectedMode, observed, context.getProcessId());
    }
    if (!pinned.isEmpty() && !pinned.agreesWith(observed)) {
      return TableActionPlan.replanRequired(action, expectedMode, observed, context.getProcessId());
    }
    if (!actionClass.isOptimizingLane()) {
      if (context.hasActivePins()) {
        return TableActionPlan.empty(
            action, ExecutionMode.LOCAL_AMS_MAINTENANCE, pinned, context.getProcessId());
      }
      return planLocalMaintenanceReservation(
          action, table, pinned, observed, context.getProcessId());
    }

    List<String> fragmentPaths =
        manifest.fragments().stream().map(Path::toString).collect(Collectors.toList());
    long inputBytes = 0L;
    long inputRecords = 0L;
    try {
      inputBytes = LanceTable.totalBytes(manifest.fragments());
      inputRecords = LanceTable.readRows(manifest.fragments()).size();
    } catch (IOException e) {
      return TableActionPlan.replanRequired(
          action, ExecutionMode.OPTIMIZER_TASKS, observed, context.getProcessId());
    }

    String outputTarget =
        resolveOutputTarget(table.directory(), actionClass, context.getProcessId());
    LanceCompactionInput input =
        new LanceCompactionInput(
            manifest.version(),
            actionClass,
            fragmentPaths,
            outputTarget,
            fragmentPaths.size(),
            inputBytes,
            inputRecords);
    LanceCompactionTask task =
        new LanceCompactionTask(
            context.getTableRuntime().getTableIdentifier().getId(), "", input, new HashMap<>());
    return TableActionPlan.optimizerTasks(
        action,
        pinned,
        context.getProcessId(),
        true,
        Collections.singletonList(task),
        null,
        null,
        0);
  }

  private boolean isActionEnabled(TableActionClass actionClass) {
    if (actionClass == null) {
      return false;
    }
    switch (actionClass) {
      case REWRITE_DATA:
      case BUILD_INDEX:
        return optimizingEnabled;
      case EXPIRE_VERSIONS:
        return pruneVersionsEnabled;
      case RECLAIM_STORAGE:
        return reclaimStorageEnabled;
      default:
        return false;
    }
  }

  private static CapabilityTag expectedCapability(TableActionClass actionClass) {
    return actionClass == TableActionClass.BUILD_INDEX
        ? CapabilityTag.GPU_VECTOR
        : CapabilityTag.CPU_GENERAL;
  }

  private static ExecutionRequirement expectedExecutionRequirement(TableActionClass actionClass) {
    if (actionClass != null && actionClass.isOptimizingLane()) {
      return ExecutionRequirement.optimizerTasks(expectedCapability(actionClass));
    }
    return ExecutionRequirement.localMaintenance(0, PinExclusionCapability.NONE);
  }

  private static TableActionPlan planLocalMaintenanceReservation(
      ActionDescriptor action,
      LanceTable table,
      TableVersionStamp pinned,
      TableVersionStamp observed,
      long processId) {
    switch (action.getActionClass()) {
      case EXPIRE_VERSIONS:
        if (!table.hasHistory()) {
          return TableActionPlan.empty(
              action, ExecutionMode.LOCAL_AMS_MAINTENANCE, pinned, processId);
        }
        return TableActionPlan.localMaintenance(
            action,
            pinned,
            processId,
            LocalMaintenanceSpec.standard(
                StandardMaintenanceOp.EXPIRE_SNAPSHOTS,
                CleanupTimestampField.LAST_SNAPSHOTS_EXPIRING_TIME));
      case RECLAIM_STORAGE:
        try {
          if (!table.hasUnreferencedFragments()) {
            return TableActionPlan.empty(
                action, ExecutionMode.LOCAL_AMS_MAINTENANCE, pinned, processId);
          }
        } catch (IOException e) {
          return TableActionPlan.replanRequired(
              action, ExecutionMode.LOCAL_AMS_MAINTENANCE, observed, processId);
        }
        return TableActionPlan.localMaintenance(
            action,
            pinned,
            processId,
            LocalMaintenanceSpec.standard(
                StandardMaintenanceOp.CLEAN_ORPHAN_FILES,
                CleanupTimestampField.LAST_ORPHAN_FILES_CLEAN_TIME));
      default:
        return TableActionPlan.empty(
            action, ExecutionMode.LOCAL_AMS_MAINTENANCE, pinned, processId);
    }
  }

  private static boolean parseStrictBoolean(String key, String value) {
    if (value == null) {
      throw new IllegalArgumentException(
          "Lance plugin property '" + key + "' must be a boolean ('true' or 'false'), got null");
    }
    String normalized = value.trim().toLowerCase(Locale.ROOT);
    if ("true".equals(normalized)) {
      return true;
    }
    if ("false".equals(normalized)) {
      return false;
    }
    throw new IllegalArgumentException(
        "Invalid boolean value for Lance plugin property '" + key + "': '" + value + "'");
  }

  @Override
  public Optional<TableOptimizingCommitter> createCommitter(ActionCommitContext context) {
    Objects.requireNonNull(context, "ActionCommitContext must not be null");
    AmoroTable<?> amoroTable = context.getTable();
    if (!(amoroTable instanceof LanceTable)) {
      return Optional.empty();
    }
    LanceTable table = (LanceTable) amoroTable;
    return Optional.of(
        () -> {
          try {
            prepareCommit(context, table).publish();
          } catch (LanceTable.ManifestPreparationException rejected) {
            throw beforePublication(rejected);
          } catch (IOException e) {
            throw new UncheckedIOException(e);
          }
        });
  }

  private static LanceCommit prepareCommit(ActionCommitContext context, LanceTable table)
      throws OptimizingCommitException {
    try {
      LanceCompactionTask task = (LanceCompactionTask) context.getSuccessTasks().get(0);
      LanceCompactionOutput output = task.getOutput();
      String token = context.getCommitToken();
      UUID txId = (token == null || token.trim().isEmpty()) ? null : transactionId(token);
      switch (context.getDescriptor().getActionClass()) {
        case REWRITE_DATA:
          List<Path> fragments = LanceTable.toPaths(output.getOutputFragmentPaths());
          return () -> table.publishForOptimizing(output.getBaseVersion(), fragments, null, txId);
        case BUILD_INDEX:
          Path index = output.getIndexPath() == null ? null : Paths.get(output.getIndexPath());
          return () ->
              table.publishForOptimizing(
                  output.getBaseVersion(), table.manifest().fragments(), index, txId);
        case EXPIRE_VERSIONS:
          return () -> table.expireBefore(Long.MAX_VALUE, txId);
        case RECLAIM_STORAGE:
          return () -> table.reclaimUnreferencedFragments(txId);
        default:
          throw new IllegalArgumentException(
              "Unsupported Lance action: " + context.getDescriptor().getActionName());
      }
    } catch (IllegalStateException | IllegalArgumentException rejected) {
      throw beforePublication(rejected);
    }
  }

  private static OptimizingCommitException beforePublication(RuntimeException rejected) {
    if (ExceptionUtils.indexOfType(rejected, IOException.class) >= 0
        || ExceptionUtils.indexOfType(rejected, UncheckedIOException.class) >= 0) {
      throw rejected;
    }
    return OptimizingCommitException.beforePublication(
        "Lance rejected commit before publication", rejected);
  }

  @FunctionalInterface
  private interface LanceCommit {
    void publish() throws IOException;
  }

  @Override
  public boolean supportsManagedCommitRecovery(TableFormat format) {
    return LanceTable.LANCE_FORMAT.equals(format);
  }

  @Override
  public CommitPublicationProbe publicationProbe(TableFormat format) {
    if (!LanceTable.LANCE_FORMAT.equals(format)) {
      return CommitPublicationProbe.unsupported();
    }
    return (table, receipt) -> {
      if (!(table instanceof LanceTable) || !receipt.isInFlight()) {
        return CommitPublicationProbe.ProbeOutcome.INDETERMINATE;
      }
      try {
        if (((LanceTable) table).hasTransaction(transactionId(receipt.getCommitToken()))) {
          return CommitPublicationProbe.ProbeOutcome.PUBLISHED;
        }
      } catch (IOException unavailable) {
        return CommitPublicationProbe.ProbeOutcome.INDETERMINATE;
      }
      return CommitPublicationProbe.ProbeOutcome.INDETERMINATE;
    };
  }

  public static UUID transactionId(String commitToken) {
    return UUID.nameUUIDFromBytes(
        Objects.requireNonNull(commitToken, "commitToken must not be null")
            .getBytes(StandardCharsets.UTF_8));
  }

  private static ActionDescriptor descriptor(
      TableActionClass actionClass,
      String actionName,
      ActionUrgency urgency,
      CapabilityTag capability) {
    return ActionDescriptor.builder(actionClass, actionName, urgency)
        .requiredCapability(capability)
        .build();
  }

  private static String resolveOutputTarget(
      Path directory, TableActionClass actionClass, long processId) {
    if (actionClass == TableActionClass.REWRITE_DATA) {
      return directory.resolve("f-compacted-" + processId).toString();
    }
    if (actionClass == TableActionClass.BUILD_INDEX) {
      return directory.resolve("ivf-pq-" + processId).toString();
    }
    return null;
  }
}
