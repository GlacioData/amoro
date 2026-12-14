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

import org.apache.amoro.ActivePlugin;
import org.apache.amoro.AmoroTable;
import org.apache.amoro.TableFormat;
import org.apache.amoro.TableRuntime;
import org.apache.amoro.config.Configurations;
import org.apache.amoro.optimizing.OptimizingType;
import org.apache.amoro.optimizing.TableOptimizingCommitter;
import org.apache.amoro.process.ExecuteEngine;
import org.apache.amoro.process.ProcessFactory;
import org.apache.amoro.process.RecoverProcessFailedException;
import org.apache.amoro.process.StagedTaskDescriptor;
import org.apache.amoro.process.TableProcess;
import org.apache.amoro.process.TableProcessStore;
import org.apache.amoro.table.StateKey;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.function.Supplier;

/**
 * Format-agnostic Service Provider Interface unifying data compaction, index building, version
 * expiration, storage reclamation, and metadata synchronization across Iceberg, Mixed-Format,
 * Paimon, Hudi, and Lance.
 *
 * <p>AMS control-plane schedulers depend strictly on this interface and never import format-private
 * planner, committer, or index implementation classes.
 */
public interface FormatLifecyclePlugin extends ActivePlugin {

  /** Canonical format name reserved for Lance vector lakehouse plugins registered dynamically. */
  String LANCE_FORMAT_NAME = "LANCE";

  /** Declares the {@link TableFormat}s handled by this lifecycle plugin. */
  Set<TableFormat> supportedFormats();

  /**
   * Stateless, zero-side-effect pre-validation hook invoked by {@code FormatLifecyclePluginManager}
   * on all configured plugins before any plugin's {@link #open(Map)} method runs.
   *
   * <p>Implementations must validate format-specific property keys and values without allocating
   * resources, starting threads, opening external connections, or mutating plugin/global state.
   */
  default void validateProperties(Map<String, String> properties) {}

  /**
   * Returns whether table optimization (any optimizing lane in {@link TableActionClass}) is enabled
   * for {@code format} under this plugin's configuration.
   */
  default boolean isOptimizingEnabled(TableFormat format) {
    if (format == null) {
      return false;
    }
    Set<TableActionClass> actionClasses = supportedActionClasses(format);
    return actionClasses != null
        && actionClasses.stream()
            .filter(Objects::nonNull)
            .anyMatch(TableActionClass::isOptimizingLane);
  }

  /**
   * Returns whether {@code runtime} is eligible for format-specific optimizing based on its
   * persisted table configuration and runtime metadata.
   */
  default boolean isOptimizingEligible(TableRuntime runtime) {
    return true;
  }

  /**
   * Returns whether {@code action} is currently enabled for {@code runtime} under both this
   * plugin's configuration and the table's persisted configuration.
   *
   * <p>Implementations MUST be zero-I/O, side-effect-free, and consistent with the plugin and
   * table-config gates enforced by {@link #evaluate(ActionEvalContext)} so schedulers can detect
   * dynamically disabled active or retrying actions without performing table I/O or triggering
   * process creation.
   */
  default boolean isActionEnabled(TableRuntime runtime, ActionDescriptor action) {
    if (runtime == null || action == null || runtime.getFormat() == null) {
      return false;
    }
    TableFormat format = runtime.getFormat();
    TableActionClass actionClass = action.getActionClass();
    Set<TableActionClass> actionClasses = supportedActionClasses(format);
    if (actionClass == null || actionClasses == null || !actionClasses.contains(actionClass)) {
      return false;
    }
    List<String> names = supportedActionNames(format, actionClass);
    if (names != null && !names.isEmpty()) {
      String actionName = action.getActionName();
      if (actionName == null || names.stream().noneMatch(n -> actionName.equalsIgnoreCase(n))) {
        return false;
      }
    }
    if (actionClass.isOptimizingLane()) {
      return isOptimizingEnabled(format) && isOptimizingEligible(runtime);
    }
    return true;
  }

  /** Uses the configured process factory when the format supplies an adapter for it. */
  default FormatLifecyclePlugin bindProcessFactory(ProcessFactory factory) {
    return new LegacyProcessFactoryBridge(factory);
  }

  /** Declares the lifecycle action classes supported for {@code format}. */
  Set<TableActionClass> supportedActionClasses(TableFormat format);

  /**
   * Lists all concrete action names exposed under {@code actionClass} for {@code format}, avoiding
   * starvation when a format defines multiple sibling actions in one {@link TableActionClass}.
   */
  default List<String> supportedActionNames(TableFormat format, TableActionClass actionClass) {
    Objects.requireNonNull(actionClass, "actionClass must not be null");
    if (format == null || !supportedActionClasses(format).contains(actionClass)) {
      return Collections.emptyList();
    }
    return Collections.singletonList(actionClass.defaultActionName());
  }

  /**
   * Declares additional plugin-private {@link StateKey}s required for {@code format} so runtime
   * state restoration preserves them across restarts.
   *
   * <p>Format-intrinsic keys owned by {@link org.apache.amoro.table.TableRuntimeSupport} (for
   * example, {@code PaimonTableCreationTime.KEY}) must <strong>not</strong> be duplicated here,
   * because runtime initialization rejects duplicate state-key ownership and disabling a lifecycle
   * plugin must not lose format-intrinsic persisted state.
   */
  default List<StateKey<?>> requiredStates(TableFormat format) {
    return Collections.emptyList();
  }

  /**
   * Returns the optional configured initial delay before the first periodic execution of {@code
   * actionName} for {@code format}.
   *
   * <p>{@link Optional#empty()} means no explicit initial delay is configured (defaulting to the
   * scheduler startup grace delay {@code START_DELAY + interval}), whereas {@code
   * Optional.of(Duration.ZERO)} means an explicit {@code 0s} initial delay ({@code START_DELAY +
   * 0s}).
   */
  default Optional<Duration> initialDelay(TableFormat format, String actionName) {
    return Optional.empty();
  }

  /**
   * Returns the baseline periodic scheduling interval for {@code actionName} on {@code format} and
   * {@code runtime}, if the action runs on a periodic schedule, driving real {@code nextDueAtMs}
   * anti-starvation calculations.
   */
  default Optional<Duration> scheduleInterval(
      TableFormat format, TableRuntime runtime, String actionName) {
    return Optional.empty();
  }

  /**
   * Evaluates every concrete action matching {@code context.getActionClass()} (or only the single
   * targeted action when {@link ActionEvalContext#getActionName()} or {@link
   * ActionEvalContext#getLegacyAction()} is specified) without invoking side-effectful process
   * creation.
   */
  default List<TableActionEvaluation> evaluateAll(ActionEvalContext context) {
    Objects.requireNonNull(context, "ActionEvalContext must not be null");
    if (context.getActionName() != null || context.getLegacyAction() != null) {
      return Collections.singletonList(evaluate(context));
    }
    TableFormat format = context.getTableRuntime().getFormat();
    List<String> actionNames = supportedActionNames(format, context.getActionClass());
    if (actionNames.isEmpty()) {
      return Collections.emptyList();
    }
    List<TableActionEvaluation> evaluations = new ArrayList<>(actionNames.size());
    for (String actionName : actionNames) {
      evaluations.add(evaluate(context.withActionName(actionName)));
    }
    return Collections.unmodifiableList(evaluations);
  }

  /**
   * Returns the conflict arbitration policy applied by {@code ActionArbiter} after checking the
   * global baseline for {@code format}.
   */
  default ActionConflictPolicy conflictPolicy(TableFormat format) {
    return ActionConflictPolicy.defaultBaseline();
  }

  /**
   * Performs a lightweight version and necessity check for the requested action class.
   * Implementations must not retain heavy file lists or invoke side-effectful process creation
   * during evaluation.
   */
  TableActionEvaluation evaluate(ActionEvalContext context);

  /**
   * Plans 1..N {@code StagedTaskDescriptor}s (with optional {@link CapabilityTag} requirements) or
   * a durable {@link ExternalAsyncJobSpec}.
   */
  TableActionPlan plan(ActionPlanContext context);

  /** Returns a plan-specific publication identity when the format requires one. */
  default Optional<String> recoveryCommitToken(List<StagedTaskDescriptor<?, ?, ?>> tasks) {
    return Optional.empty();
  }

  default Optional<String> extractCommitToken(TableActionPlan plan) {
    return Optional.empty();
  }

  /**
   * Creates a centralized committer for {@link ExecutionMode#OPTIMIZER_TASKS} actions requiring
   * central AMS commit, or returns empty for non-central-commit actions.
   */
  Optional<TableOptimizingCommitter> createCommitter(ActionCommitContext context);

  /**
   * Returns {@code true} if {@code format} provides deterministic read-only publication probing
   * capable of recovering an uncertain {@link CommitReceipt.State#IN_FLIGHT} receipt across crashes
   * or timeouts.
   */
  default boolean supportsManagedCommitRecovery(TableFormat format) {
    return false;
  }

  /**
   * Returns a read-only publication probe used during {@code RECONCILING_COMMIT} to resolve an
   * uncertain {@link CommitReceipt.State#IN_FLIGHT} receipt across crashes or I/O timeouts.
   *
   * <p>Implementations must only return {@link CommitPublicationProbe.ProbeOutcome#NOT_PUBLISHED}
   * when metadata proves the prior commit attempt can never publish; transient metadata
   * invisibility must return {@link CommitPublicationProbe.ProbeOutcome#INDETERMINATE}.
   */
  default CommitPublicationProbe publicationProbe(TableFormat format) {
    return CommitPublicationProbe.unsupported();
  }

  /**
   * Reconstructs an in-flight external asynchronous {@link TableProcess} from durable persistence
   * during shard migration or AMS restart adoption.
   */
  default Optional<TableProcess> recoverExternalAction(
      TableRuntime runtime, TableProcessStore store) throws RecoverProcessFailedException {
    return Optional.empty();
  }

  /**
   * Supplies available execution engines (such as local or remote Spark engines) to plugins that
   * produce {@link ExecutionMode#EXTERNAL_ASYNC_ENGINE} plans.
   */
  default void availableExecuteEngines(Collection<ExecuteEngine> allAvailableEngines) {}

  /**
   * Whether the format supports replaying a commit during recovery after an AMS restart or shard
   * takeover without re-executing completed tasks.
   */
  default boolean supportsRecoveryCommitReplay() {
    return false;
  }

  /**
   * Whether in-flight processes of the given {@link OptimizingType} must be sealed and replanned
   * upon recovery rather than resuming partially completed tasks.
   */
  default boolean supportsReplanOnRecovery(Supplier<AmoroTable<?>> table, OptimizingType type) {
    return supportsReplanOnRecovery(type);
  }

  default boolean supportsReplanOnRecovery(OptimizingType type) {
    return false;
  }

  /**
   * Whether the format supports read-only reconciliation of previously completed outputs when a
   * FULL process is sealed during recovery.
   */
  default boolean supportsReadOnlyFullReconciliation() {
    return false;
  }

  /**
   * Initializes format-specific server runtime resources (such as thread pools or system
   * properties) from AMS {@code serverConfigs} during startup.
   */
  default void initializeServerRuntime(Configurations serverConfigs) {}
}
