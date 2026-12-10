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
import org.apache.amoro.controlplane.spi.CommitPublicationProbe;
import org.apache.amoro.controlplane.spi.ExecutionMode;
import org.apache.amoro.controlplane.spi.FormatLifecyclePlugin;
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
import java.util.Collections;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.List;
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
 *   <li>Exposes {@code REWRITE_DATA}, {@code BUILD_INDEX} (with {@link CapabilityTag#GPU_VECTOR}),
 *       {@code EXPIRE_VERSIONS} (mapped to {@value #PRUNE_VERSIONS_ACTION_NAME}), and {@code
 *       RECLAIM_STORAGE};
 *   <li>Enforces {@link ActionConflictPolicy#lanceVectorIndexSafe()} mutual exclusion between data
 *       fragment rewrite and vector index builds;
 *   <li>Stamps deterministic transaction UUIDs and exposes fail-closed {@link
 *       CommitPublicationProbe}.
 * </ul>
 */
public final class LanceFormatLifecyclePlugin implements FormatLifecyclePlugin {

  public static final String PLUGIN_NAME = "lance";
  public static final String MAINTENANCE_ENABLED_KEY = "lance.maintenance.enabled";
  public static final String PRUNE_VERSIONS_ACTION_NAME = "PRUNE_VERSIONS";

  private static final Set<TableFormat> SUPPORTED_FORMATS =
      Collections.singleton(LanceTable.LANCE_FORMAT);

  private volatile boolean maintenanceEnabled;

  public LanceFormatLifecyclePlugin() {
    this(true);
  }

  public LanceFormatLifecyclePlugin(boolean maintenanceEnabled) {
    this.maintenanceEnabled = maintenanceEnabled;
  }

  @Override
  public String name() {
    return PLUGIN_NAME;
  }

  @Override
  public void open(Map<String, String> properties) {
    if (properties != null && properties.containsKey(MAINTENANCE_ENABLED_KEY)) {
      this.maintenanceEnabled = Boolean.parseBoolean(properties.get(MAINTENANCE_ENABLED_KEY));
    }
  }

  @Override
  public void close() {}

  @Override
  public Set<TableFormat> supportedFormats() {
    return SUPPORTED_FORMATS;
  }

  @Override
  public Set<TableActionClass> supportedActionClasses(TableFormat format) {
    if (!LanceTable.LANCE_FORMAT.equals(format)) {
      return Collections.emptySet();
    }
    EnumSet<TableActionClass> actions =
        EnumSet.of(TableActionClass.REWRITE_DATA, TableActionClass.BUILD_INDEX);
    if (maintenanceEnabled) {
      actions.add(TableActionClass.EXPIRE_VERSIONS);
      actions.add(TableActionClass.RECLAIM_STORAGE);
    }
    return Collections.unmodifiableSet(actions);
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
  public TableActionEvaluation evaluate(ActionEvalContext context) {
    Objects.requireNonNull(context, "ActionEvalContext must not be null");
    AmoroTable<?> amoroTable = context.getTable();
    if (!(amoroTable instanceof LanceTable)) {
      return TableActionEvaluation.retryAfter(context.getObservedVersion(), 1000L);
    }
    LanceTable table = (LanceTable) amoroTable;
    TableVersionStamp version = table.version();
    TableActionClass actionClass = context.getActionClass();
    switch (actionClass) {
      case REWRITE_DATA:
        return table.manifest().fragments().size() > 1
            ? TableActionEvaluation.necessary(
                descriptor(
                    actionClass,
                    actionClass.defaultActionName(),
                    ActionUrgency.REWRITE,
                    CapabilityTag.CPU_GENERAL),
                version,
                version)
            : TableActionEvaluation.notNecessary(version);
      case BUILD_INDEX:
        return table.manifest().indexPath() == null
            ? TableActionEvaluation.necessary(
                descriptor(
                    actionClass,
                    actionClass.defaultActionName(),
                    ActionUrgency.INDEX,
                    CapabilityTag.GPU_VECTOR),
                version,
                version)
            : TableActionEvaluation.notNecessary(version);
      case EXPIRE_VERSIONS:
        if (context.hasActivePins()) {
          return TableActionEvaluation.retryAfter(version, 100L);
        }
        return table.hasHistory()
            ? TableActionEvaluation.necessary(
                descriptor(
                    actionClass,
                    PRUNE_VERSIONS_ACTION_NAME,
                    ActionUrgency.LOW_GC,
                    CapabilityTag.CPU_GENERAL),
                version,
                TableVersionStamp.empty())
            : TableActionEvaluation.notNecessary(version);
      case RECLAIM_STORAGE:
        if (context.hasActivePins()) {
          return TableActionEvaluation.retryAfter(version, 100L);
        }
        try {
          return table.hasUnreferencedFragments()
              ? TableActionEvaluation.necessary(
                  descriptor(
                      actionClass,
                      actionClass.defaultActionName(),
                      ActionUrgency.LOW_GC,
                      CapabilityTag.CPU_GENERAL),
                  version,
                  TableVersionStamp.empty())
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
    AmoroTable<?> amoroTable = context.getTable();
    if (!(amoroTable instanceof LanceTable)) {
      return TableActionPlan.empty(
          context.getDescriptor(),
          ExecutionMode.OPTIMIZER_TASKS,
          context.getExpectedPinnedVersion(),
          context.getProcessId());
    }
    LanceTable table = (LanceTable) amoroTable;
    ActionDescriptor action = context.getDescriptor();
    TableVersionStamp pinned = context.getExpectedPinnedVersion();
    // Capture a single manifest snapshot atomically for pin verification and task creation.
    LanceTable.Manifest manifest = table.manifest();
    TableVersionStamp observed =
        TableVersionStamp.singleDomain(manifest.version(), manifest.commitTime());
    if (!pinned.isEmpty() && !pinned.agreesWith(observed)) {
      return TableActionPlan.replanRequired(
          action, ExecutionMode.OPTIMIZER_TASKS, observed, context.getProcessId());
    }
    if (!action.getActionClass().isOptimizingLane() && context.hasActivePins()) {
      return TableActionPlan.empty(
          action, ExecutionMode.OPTIMIZER_TASKS, pinned, context.getProcessId());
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
        resolveOutputTarget(table.directory(), action.getActionClass(), context.getProcessId());
    LanceCompactionInput input =
        new LanceCompactionInput(
            manifest.version(),
            action.getActionClass(),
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
