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

package org.apache.amoro.server.controlplane.persistence;

import org.apache.amoro.TableFormat;
import org.apache.amoro.controlplane.spi.ExecutionMode;
import org.apache.amoro.controlplane.spi.TableActionClass;
import org.apache.amoro.process.ProcessStatus;
import org.apache.amoro.server.process.TableProcessMeta;
import org.apache.amoro.shade.guava32.com.google.common.base.CharMatcher;
import org.apache.amoro.shade.guava32.com.google.common.collect.ImmutableMap;
import org.apache.amoro.shade.guava32.com.google.common.collect.ImmutableSet;
import org.apache.amoro.shade.guava32.com.google.common.collect.Maps;

import javax.annotation.Nullable;

import java.util.Arrays;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

/** Classifies persisted processes and selects a recovery path without submitting any work. */
public final class ProcessChannelResolver {
  private static final Map<String, TableActionClass> ACTION_CLASSES =
      Maps.uniqueIndex(Arrays.asList(TableActionClass.values()), TableActionClass::name);

  private ProcessChannelResolver() {}

  public enum Outcome {
    RECOVER_OPTIMIZER_TASKS,
    RECOVER_LOCAL_MAINTENANCE,
    TRACK_EXTERNAL,
    TRACK_CANCELING,
    RESUME_PREPARED,
    PROBE_OR_RECOVER_DISPATCHING,
    UNKNOWN_SUBMIT_HOLD,
    UNRESOLVED
  }

  /** An engine can identify a channel even when the persisted action is unknown. */
  public static final class Resolution {
    @Nullable private final TableActionClass actionClass;
    @Nullable private final ExecutionMode executionMode;
    private final Outcome outcome;

    private Resolution(
        @Nullable TableActionClass actionClass,
        @Nullable ExecutionMode executionMode,
        Outcome outcome) {
      this.actionClass = actionClass;
      this.executionMode = executionMode;
      this.outcome = outcome;
    }

    @Nullable
    public TableActionClass getActionClass() {
      return actionClass;
    }

    @Nullable
    public ExecutionMode getExecutionMode() {
      return executionMode;
    }

    public Outcome getOutcome() {
      return outcome;
    }

    public boolean requiresHoldAndAlert() {
      return outcome == Outcome.UNRESOLVED || outcome == Outcome.UNKNOWN_SUBMIT_HOLD;
    }
  }

  /** Only a SQL NULL action_class permits fallback to the legacy process type. */
  public static Optional<TableActionClass> resolveActionClass(
      @Nullable String actionClass, @Nullable String processType) {
    if (actionClass != null) {
      return Optional.ofNullable(ACTION_CLASSES.get(actionClass));
    }
    LegacyAction action = LegacyAction.find(processType);
    return action == null ? Optional.empty() : Optional.of(action.actionClass);
  }

  public static Resolution resolve(
      TableProcessMeta meta,
      @Nullable TableFormat tableFormat,
      @Nullable ProcessRecoveryEvidence evidence) {
    TableActionClass actionClass = meta.resolveActionClassOptional().orElse(null);
    ExecutionMode mode = resolveMode(meta, tableFormat, actionClass);
    if (actionClass == null || mode == null) {
      return new Resolution(actionClass, mode, Outcome.UNRESOLVED);
    }
    switch (mode) {
      case OPTIMIZER_TASKS:
        return new Resolution(actionClass, mode, Outcome.RECOVER_OPTIMIZER_TASKS);
      case LOCAL_AMS_MAINTENANCE:
        return new Resolution(actionClass, mode, Outcome.RECOVER_LOCAL_MAINTENANCE);
      case EXTERNAL_ASYNC_ENGINE:
        return new Resolution(actionClass, mode, resolveExternal(meta, evidence));
      default:
        return new Resolution(actionClass, mode, Outcome.UNRESOLVED);
    }
  }

  @Nullable
  private static ExecutionMode resolveMode(
      TableProcessMeta meta, @Nullable TableFormat format, @Nullable TableActionClass actionClass) {
    String engine = trimToEmpty(meta.getExecutionEngine());
    if ("AMORO".equalsIgnoreCase(engine)) {
      return ExecutionMode.OPTIMIZER_TASKS;
    }
    if ("local".equalsIgnoreCase(engine) || "LOCAL_AMS".equalsIgnoreCase(engine)) {
      return ExecutionMode.LOCAL_AMS_MAINTENANCE;
    }
    if (!engine.isEmpty()) {
      return ExecutionMode.EXTERNAL_ASYNC_ENGINE;
    }

    if (actionClass != null && actionClass.isOptimizingLane()) {
      return ExecutionMode.OPTIMIZER_TASKS;
    }
    LegacyAction action = LegacyAction.find(meta.getProcessType());
    if (format != null
        && action != null
        && action.actionClass == actionClass
        && action.localFormats.contains(format.name())) {
      return ExecutionMode.LOCAL_AMS_MAINTENANCE;
    }
    return null;
  }

  private static Outcome resolveExternal(
      TableProcessMeta meta, @Nullable ProcessRecoveryEvidence evidence) {
    if (meta.normalizedExternalProcessIdentifier() != null) {
      return meta.getStatus() == ProcessStatus.CANCELING
          ? Outcome.TRACK_CANCELING
          : Outcome.TRACK_EXTERNAL;
    }

    // A legacy empty ID alone cannot prove that the engine never received the submission.
    if (meta.getStatus() == ProcessStatus.PENDING
        && evidence != null
        && evidence.matches(meta.getProcessId(), meta.getRetryNumber())
        && ProcessRecoveryEvidence.intentKey(
                meta.getTableId(), meta.getProcessId(), meta.getRetryNumber())
            .equals(trimToEmpty(evidence.getSubmitIntentKey()))) {
      if (ProcessRecoveryEvidence.PREPARED.equals(evidence.getRemoteSubmitState())) {
        return Outcome.RESUME_PREPARED;
      }
      if (ProcessRecoveryEvidence.DISPATCHING.equals(evidence.getRemoteSubmitState())) {
        return Outcome.PROBE_OR_RECOVER_DISPATCHING;
      }
    }
    return Outcome.UNKNOWN_SUBMIT_HOLD;
  }

  // Use the same whitespace definition as ExternalProcessIds, including non-breaking spaces.
  private static String trimToEmpty(@Nullable String value) {
    return value == null ? "" : CharMatcher.whitespace().trimFrom(value);
  }

  /**
   * Historical process types and the persisted format names for which local execution was
   * unambiguous. Other maintenance rows need an explicit engine.
   */
  private enum LegacyAction {
    MINOR(TableActionClass.REWRITE_DATA),
    MAJOR(TableActionClass.REWRITE_DATA),
    FULL(TableActionClass.REWRITE_DATA),
    REWRITE(TableActionClass.REWRITE_DATA),
    REWRITE_DATA(TableActionClass.REWRITE_DATA),
    BUILD_INDEX(TableActionClass.BUILD_INDEX),
    EXPIRE_SNAPSHOTS(TableActionClass.EXPIRE_VERSIONS, "ICEBERG", "MIXED_ICEBERG", "MIXED_HIVE"),
    EXPIRE_DATA(TableActionClass.EXPIRE_VERSIONS, "ICEBERG", "MIXED_ICEBERG", "MIXED_HIVE"),
    AUTO_CREATE_TAGS(TableActionClass.EXPIRE_VERSIONS, "ICEBERG"),
    PRUNE_VERSIONS(TableActionClass.EXPIRE_VERSIONS),
    CLEAN_ORPHAN_FILES(TableActionClass.RECLAIM_STORAGE, "ICEBERG", "MIXED_ICEBERG", "MIXED_HIVE"),
    CLEAN_ORPHANS(TableActionClass.RECLAIM_STORAGE),
    CLEAN_DANGLING_DELETE_FILES(TableActionClass.RECLAIM_STORAGE, "ICEBERG"),
    RECLAIM_STORAGE(TableActionClass.RECLAIM_STORAGE),
    SYNC_HIVE_METADATA(TableActionClass.SYNC_METADATA, "MIXED_HIVE"),
    SYNC_HIVE_TABLES(TableActionClass.SYNC_METADATA, "MIXED_HIVE"),
    SYNC_TABLE_META(TableActionClass.SYNC_METADATA, "PAIMON");

    private static final Map<String, LegacyAction> ALIASES;

    static {
      // Enumerate both spellings once. Replacing separators on input would accept mixed spellings.
      ImmutableMap.Builder<String, LegacyAction> aliases = ImmutableMap.builder();
      for (LegacyAction action : values()) {
        String name = action.name();
        aliases.put(name, action);
        if (name.indexOf('_') >= 0) {
          aliases.put(name.replace('_', '-'), action);
        }
      }
      ALIASES = aliases.build();
    }

    private final TableActionClass actionClass;
    private final Set<String> localFormats;

    LegacyAction(TableActionClass actionClass, String... localFormats) {
      this.actionClass = actionClass;
      this.localFormats = ImmutableSet.copyOf(localFormats);
    }

    @Nullable
    private static LegacyAction find(@Nullable String processType) {
      return processType == null ? null : ALIASES.get(processType.toUpperCase(Locale.ROOT));
    }
  }
}
