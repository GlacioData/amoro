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

import org.apache.amoro.optimizing.OptimizingType;
import org.apache.amoro.optimizing.TaskProperties;
import org.apache.amoro.process.StagedTaskDescriptor;
import org.apache.amoro.shade.guava32.com.google.common.base.Preconditions;

import javax.annotation.Nullable;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Immutable planning outcome produced by {@link FormatLifecyclePlugin#plan(ActionPlanContext)}.
 *
 * <p>Enforces structural invariants across {@link PlanStatus} and {@link ExecutionMode}, including:
 *
 * <ul>
 *   <li>{@link PlanStatus#READY} + {@link ExecutionMode#OPTIMIZER_TASKS}: carries 1..N {@link
 *       StagedTaskDescriptor}s whose capability tags match or inherit {@link
 *       ActionDescriptor#getRequiredCapability()} (rejecting conflicting task capability tags);
 *   <li>{@link PlanStatus#READY} + {@link ExecutionMode#LOCAL_AMS_MAINTENANCE}: carries a non-null
 *       {@link LocalMaintenanceSpec};
 *   <li>{@link PlanStatus#READY} + {@link ExecutionMode#EXTERNAL_ASYNC_ENGINE}: carries a durable
 *       non-null {@link ExternalAsyncJobSpec};
 *   <li>{@link PlanStatus#EMPTY} / {@link PlanStatus#REPLAN_REQUIRED}: zero executable tasks, no
 *       external job spec, no local maintenance spec, and {@code requiresCentralCommit == false}.
 * </ul>
 */
public final class TableActionPlan {

  /** Outcome status of planning. */
  public enum PlanStatus {
    /** Executable tasks or external async job specification were planned. */
    READY,
    /** No executable work was needed after detailed planning. */
    EMPTY,
    /** Observed table version drifted from the expected pinned version; caller must replan. */
    REPLAN_REQUIRED
  }

  private final PlanStatus status;
  private final ExecutionMode mode;
  private final ActionDescriptor descriptor;
  private final TableVersionStamp pinnedVersion;
  private final long plannedProcessId;
  private final boolean requiresCentralCommit;
  private final List<StagedTaskDescriptor<?, ?, ?>> tasks;
  @Nullable private final ExternalAsyncJobSpec externalJobSpec;
  @Nullable private final LocalMaintenanceSpec localMaintenanceSpec;
  private final Map<String, Long> fromSequence;
  private final Map<String, Long> toSequence;
  private final int maxTaskRetries;
  @Nullable private final OptimizingType optimizingType;

  private TableActionPlan(
      PlanStatus status,
      ExecutionMode mode,
      ActionDescriptor descriptor,
      TableVersionStamp pinnedVersion,
      long plannedProcessId,
      boolean requiresCentralCommit,
      @Nullable List<? extends StagedTaskDescriptor<?, ?, ?>> tasks,
      @Nullable ExternalAsyncJobSpec externalJobSpec,
      @Nullable LocalMaintenanceSpec localMaintenanceSpec,
      @Nullable Map<String, Long> fromSequence,
      @Nullable Map<String, Long> toSequence,
      int maxTaskRetries,
      @Nullable OptimizingType optimizingType) {
    this.optimizingType = optimizingType;
    this.status = Objects.requireNonNull(status, "PlanStatus must not be null");
    this.mode = Objects.requireNonNull(mode, "ExecutionMode must not be null");
    this.descriptor = Objects.requireNonNull(descriptor, "ActionDescriptor must not be null");
    this.pinnedVersion = Objects.requireNonNull(pinnedVersion, "pinnedVersion must not be null");
    Preconditions.checkArgument(
        plannedProcessId >= 0L, "plannedProcessId must be >= 0, got %s", plannedProcessId);
    Preconditions.checkArgument(
        maxTaskRetries >= 0, "maxTaskRetries must be >= 0, got %s", maxTaskRetries);

    this.fromSequence = immutableSequenceMap(fromSequence);
    this.toSequence = immutableSequenceMap(toSequence);

    if (status != PlanStatus.READY) {
      Preconditions.checkArgument(
          tasks == null || tasks.isEmpty(),
          "Non-READY plan (%s) must not carry staged tasks",
          status);
      Preconditions.checkArgument(
          externalJobSpec == null,
          "Non-READY plan (%s) must not carry an ExternalAsyncJobSpec",
          status);
      Preconditions.checkArgument(
          localMaintenanceSpec == null,
          "Non-READY plan (%s) must not carry a LocalMaintenanceSpec",
          status);
      Preconditions.checkArgument(
          !requiresCentralCommit, "Non-READY plan (%s) must not require central commit", status);
      this.tasks = Collections.emptyList();
      this.externalJobSpec = null;
      this.localMaintenanceSpec = null;
      this.requiresCentralCommit = false;
    } else if (mode == ExecutionMode.OPTIMIZER_TASKS) {
      Preconditions.checkArgument(
          tasks != null && !tasks.isEmpty(),
          "READY OPTIMIZER_TASKS plan requires at least one staged task");
      Preconditions.checkArgument(
          externalJobSpec == null, "OPTIMIZER_TASKS plan must not contain an ExternalAsyncJobSpec");
      Preconditions.checkArgument(
          localMaintenanceSpec == null,
          "OPTIMIZER_TASKS plan must not contain a LocalMaintenanceSpec");
      this.tasks =
          validateAndEnrichTasks(
              tasks, descriptor.getRequiredCapability(), descriptor.getActionClass());
      this.externalJobSpec = null;
      this.localMaintenanceSpec = null;
      this.requiresCentralCommit = requiresCentralCommit;
    } else if (mode == ExecutionMode.LOCAL_AMS_MAINTENANCE) {
      Preconditions.checkArgument(
          localMaintenanceSpec != null,
          "READY LOCAL_AMS_MAINTENANCE plan requires a non-null LocalMaintenanceSpec");
      Preconditions.checkArgument(
          tasks == null || tasks.isEmpty(),
          "LOCAL_AMS_MAINTENANCE plan must not contain staged tasks");
      Preconditions.checkArgument(
          externalJobSpec == null,
          "LOCAL_AMS_MAINTENANCE plan must not contain an ExternalAsyncJobSpec");
      Preconditions.checkArgument(
          !requiresCentralCommit, "LOCAL_AMS_MAINTENANCE plan must not require central commit");
      this.tasks = Collections.emptyList();
      this.externalJobSpec = null;
      this.localMaintenanceSpec = localMaintenanceSpec;
      this.requiresCentralCommit = false;
    } else if (mode == ExecutionMode.EXTERNAL_ASYNC_ENGINE) {
      Preconditions.checkArgument(
          externalJobSpec != null,
          "READY EXTERNAL_ASYNC_ENGINE plan requires a non-null ExternalAsyncJobSpec");
      Preconditions.checkArgument(
          tasks == null || tasks.isEmpty(),
          "EXTERNAL_ASYNC_ENGINE plan must not contain staged tasks");
      Preconditions.checkArgument(
          localMaintenanceSpec == null,
          "EXTERNAL_ASYNC_ENGINE plan must not contain a LocalMaintenanceSpec");
      Preconditions.checkArgument(
          !requiresCentralCommit, "EXTERNAL_ASYNC_ENGINE plan must not require central commit");
      this.tasks = Collections.emptyList();
      this.externalJobSpec = externalJobSpec;
      this.localMaintenanceSpec = null;
      this.requiresCentralCommit = false;
    } else {
      throw new IllegalArgumentException("Unsupported ExecutionMode: " + mode);
    }

    this.plannedProcessId = plannedProcessId;
    this.maxTaskRetries = maxTaskRetries;
  }

  /**
   * Creates an optimizer-task plan. Automatically yields {@link PlanStatus#EMPTY} when {@code
   * tasks} is empty.
   */
  public static TableActionPlan optimizerTasks(
      ActionDescriptor descriptor,
      TableVersionStamp pinnedVersion,
      long plannedProcessId,
      boolean requiresCentralCommit,
      List<? extends StagedTaskDescriptor<?, ?, ?>> tasks,
      @Nullable Map<String, Long> fromSequence,
      @Nullable Map<String, Long> toSequence,
      int maxTaskRetries) {
    return optimizerTasks(
        descriptor,
        pinnedVersion,
        plannedProcessId,
        requiresCentralCommit,
        tasks,
        fromSequence,
        toSequence,
        maxTaskRetries,
        null);
  }

  /** Creates an optimizer-task plan retaining the legacy optimizing classification. */
  public static TableActionPlan optimizerTasks(
      ActionDescriptor descriptor,
      TableVersionStamp pinnedVersion,
      long plannedProcessId,
      boolean requiresCentralCommit,
      List<? extends StagedTaskDescriptor<?, ?, ?>> tasks,
      @Nullable Map<String, Long> fromSequence,
      @Nullable Map<String, Long> toSequence,
      int maxTaskRetries,
      @Nullable OptimizingType optimizingType) {
    Objects.requireNonNull(tasks, "tasks list must not be null");
    if (tasks.isEmpty()) {
      return new TableActionPlan(
          PlanStatus.EMPTY,
          ExecutionMode.OPTIMIZER_TASKS,
          descriptor,
          pinnedVersion,
          plannedProcessId,
          false,
          Collections.emptyList(),
          null,
          null,
          fromSequence,
          toSequence,
          maxTaskRetries,
          null);
    }
    return new TableActionPlan(
        PlanStatus.READY,
        ExecutionMode.OPTIMIZER_TASKS,
        descriptor,
        pinnedVersion,
        plannedProcessId,
        requiresCentralCommit,
        tasks,
        null,
        null,
        fromSequence,
        toSequence,
        maxTaskRetries,
        optimizingType);
  }

  /** Creates a plan executed natively by AMS in its bounded local maintenance pool. */
  public static TableActionPlan localMaintenance(
      ActionDescriptor descriptor,
      TableVersionStamp pinnedVersion,
      long plannedProcessId,
      LocalMaintenanceSpec localSpec) {
    Objects.requireNonNull(localSpec, "localSpec must not be null");
    return new TableActionPlan(
        PlanStatus.READY,
        ExecutionMode.LOCAL_AMS_MAINTENANCE,
        descriptor,
        pinnedVersion,
        plannedProcessId,
        false,
        Collections.emptyList(),
        null,
        localSpec,
        null,
        null,
        0,
        null);
  }

  /** Creates a plan delegated to an asynchronous external {@code TableProcess} engine. */
  public static TableActionPlan externalAsyncEngine(
      ActionDescriptor descriptor,
      TableVersionStamp pinnedVersion,
      long plannedProcessId,
      ExternalAsyncJobSpec externalJobSpec) {
    Objects.requireNonNull(externalJobSpec, "externalJobSpec must not be null");
    return new TableActionPlan(
        PlanStatus.READY,
        ExecutionMode.EXTERNAL_ASYNC_ENGINE,
        descriptor,
        pinnedVersion,
        plannedProcessId,
        false,
        Collections.emptyList(),
        externalJobSpec,
        null,
        null,
        null,
        externalJobSpec.getMaxRetries(),
        null);
  }

  /** Creates an explicit {@link PlanStatus#EMPTY} plan indicating no work is required. */
  public static TableActionPlan empty(
      ActionDescriptor descriptor,
      ExecutionMode mode,
      TableVersionStamp pinnedVersion,
      long plannedProcessId) {
    return new TableActionPlan(
        PlanStatus.EMPTY,
        mode,
        descriptor,
        pinnedVersion,
        plannedProcessId,
        false,
        Collections.emptyList(),
        null,
        null,
        null,
        null,
        0,
        null);
  }

  /**
   * Creates an explicit {@link PlanStatus#REPLAN_REQUIRED} plan indicating that the underlying
   * table version drifted from the expected pinned version during planning.
   */
  public static TableActionPlan replanRequired(
      ActionDescriptor descriptor,
      ExecutionMode mode,
      TableVersionStamp observedVersion,
      long plannedProcessId) {
    return new TableActionPlan(
        PlanStatus.REPLAN_REQUIRED,
        mode,
        descriptor,
        observedVersion,
        plannedProcessId,
        false,
        Collections.emptyList(),
        null,
        null,
        null,
        null,
        0,
        null);
  }

  private static List<StagedTaskDescriptor<?, ?, ?>> validateAndEnrichTasks(
      List<? extends StagedTaskDescriptor<?, ?, ?>> source,
      CapabilityTag requiredCapability,
      TableActionClass actionClass) {
    // Phase 1: Pure validation pass with zero mutations so rejected plans leave every task
    // untouched.
    for (StagedTaskDescriptor<?, ?, ?> task : source) {
      Objects.requireNonNull(task, "Planned task must not be null");
      validateTaskProperties(task, requiredCapability, actionClass);
    }
    // Phase 2: Enrich missing capability/actionClass properties after the whole batch validates.
    List<StagedTaskDescriptor<?, ?, ?>> copy = new ArrayList<>(source.size());
    for (StagedTaskDescriptor<?, ?, ?> task : source) {
      enrichTaskProperties(task, requiredCapability, actionClass);
      copy.add(task);
    }
    return Collections.unmodifiableList(copy);
  }

  private static void validateTaskProperties(
      StagedTaskDescriptor<?, ?, ?> task,
      CapabilityTag requiredCapability,
      TableActionClass actionClass) {
    Map<String, String> props = task.getProperties();
    String rawCap = props == null ? null : props.get(TaskProperties.CAPABILITY_TAG);
    if (rawCap != null && !rawCap.trim().isEmpty()) {
      CapabilityTag explicitCap = CapabilityTag.of(rawCap);
      Preconditions.checkArgument(
          requiredCapability.equals(explicitCap),
          "Task explicit capability '%s' conflicts with descriptor required capability '%s'",
          explicitCap,
          requiredCapability);
    }
    String rawActionClass = props == null ? null : props.get(TaskProperties.ACTION_CLASS);
    if (rawActionClass != null && !rawActionClass.trim().isEmpty()) {
      TableActionClass explicitClass =
          TableActionClass.valueOf(rawActionClass.trim().toUpperCase(Locale.ROOT));
      Preconditions.checkArgument(
          actionClass == explicitClass,
          "Task explicit actionClass '%s' conflicts with descriptor actionClass '%s'",
          explicitClass,
          actionClass);
    }
  }

  private static void enrichTaskProperties(
      StagedTaskDescriptor<?, ?, ?> task,
      CapabilityTag requiredCapability,
      TableActionClass actionClass) {
    Map<String, String> props = task.getProperties();
    String rawCap = props == null ? null : props.get(TaskProperties.CAPABILITY_TAG);
    boolean missingCap = rawCap == null || rawCap.trim().isEmpty();
    String rawActionClass = props == null ? null : props.get(TaskProperties.ACTION_CLASS);
    boolean missingAction = rawActionClass == null || rawActionClass.trim().isEmpty();
    if (missingCap || missingAction) {
      Map<String, String> mutableProps = ensureMutableProperties(task, props);
      if (missingCap) {
        mutableProps.put(TaskProperties.CAPABILITY_TAG, requiredCapability.value());
      }
      if (missingAction) {
        mutableProps.put(TaskProperties.ACTION_CLASS, actionClass.name());
      }
    }
  }

  private static Map<String, String> ensureMutableProperties(
      StagedTaskDescriptor<?, ?, ?> task, @Nullable Map<String, String> existing) {
    if (existing == null) {
      Map<String, String> created = new LinkedHashMap<>();
      task.setProperties(created);
      return created;
    }
    if (isKnownMutableMap(existing)) {
      return existing;
    }
    Map<String, String> copy = new LinkedHashMap<>(existing);
    task.setProperties(copy);
    return copy;
  }

  private static boolean isKnownMutableMap(Map<String, String> map) {
    Class<?> clazz = map.getClass();
    return clazz == java.util.HashMap.class
        || clazz == LinkedHashMap.class
        || clazz == ConcurrentHashMap.class;
  }

  private static Map<String, Long> immutableSequenceMap(@Nullable Map<String, Long> source) {
    if (source == null || source.isEmpty()) {
      return Collections.emptyMap();
    }
    Map<String, Long> copy = new LinkedHashMap<>(source.size());
    source.forEach(
        (key, value) ->
            copy.put(
                Objects.requireNonNull(key, "Sequence partition key must not be null"),
                Objects.requireNonNull(value, "Sequence value must not be null")));
    return Collections.unmodifiableMap(copy);
  }

  /**
   * Resolves the effective {@link CapabilityTag} for {@code task}, falling back to {@link
   * ActionDescriptor#getRequiredCapability()} when the task property is absent and rejecting any
   * conflicting task tag.
   */
  public CapabilityTag effectiveCapability(StagedTaskDescriptor<?, ?, ?> task) {
    Objects.requireNonNull(task, "task must not be null");
    Map<String, String> props = task.getProperties();
    String rawCap = props == null ? null : props.get(TaskProperties.CAPABILITY_TAG);
    if (rawCap == null || rawCap.trim().isEmpty()) {
      return descriptor.getRequiredCapability();
    }
    CapabilityTag explicit = CapabilityTag.of(rawCap);
    Preconditions.checkArgument(
        descriptor.getRequiredCapability().equals(explicit),
        "Task capability '%s' conflicts with descriptor required capability '%s'",
        explicit,
        descriptor.getRequiredCapability());
    return explicit;
  }

  public PlanStatus getStatus() {
    return status;
  }

  public boolean isReady() {
    return status == PlanStatus.READY;
  }

  public boolean isEmpty() {
    return status == PlanStatus.EMPTY;
  }

  public boolean isReplanRequired() {
    return status == PlanStatus.REPLAN_REQUIRED;
  }

  public ExecutionMode getMode() {
    return mode;
  }

  public ActionDescriptor getDescriptor() {
    return descriptor;
  }

  public TableVersionStamp getPinnedVersion() {
    return pinnedVersion;
  }

  public long getPlannedProcessId() {
    return plannedProcessId;
  }

  public boolean isRequiresCentralCommit() {
    return requiresCentralCommit;
  }

  public List<StagedTaskDescriptor<?, ?, ?>> getTasks() {
    return tasks;
  }

  @Nullable
  public ExternalAsyncJobSpec getExternalJobSpec() {
    return externalJobSpec;
  }

  @Nullable
  public LocalMaintenanceSpec getLocalMaintenanceSpec() {
    return localMaintenanceSpec;
  }

  public Map<String, Long> getFromSequence() {
    return fromSequence;
  }

  public Map<String, Long> getToSequence() {
    return toSequence;
  }

  public int getMaxTaskRetries() {
    return maxTaskRetries;
  }

  @Nullable
  public OptimizingType getOptimizingType() {
    return optimizingType;
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) {
      return true;
    }
    if (!(o instanceof TableActionPlan)) {
      return false;
    }
    TableActionPlan that = (TableActionPlan) o;
    return plannedProcessId == that.plannedProcessId
        && requiresCentralCommit == that.requiresCentralCommit
        && maxTaskRetries == that.maxTaskRetries
        && optimizingType == that.optimizingType
        && status == that.status
        && mode == that.mode
        && descriptor.equals(that.descriptor)
        && pinnedVersion.equals(that.pinnedVersion)
        && tasks.equals(that.tasks)
        && Objects.equals(externalJobSpec, that.externalJobSpec)
        && Objects.equals(localMaintenanceSpec, that.localMaintenanceSpec)
        && fromSequence.equals(that.fromSequence)
        && toSequence.equals(that.toSequence);
  }

  @Override
  public int hashCode() {
    return Objects.hash(
        status,
        mode,
        descriptor,
        pinnedVersion,
        plannedProcessId,
        requiresCentralCommit,
        tasks,
        externalJobSpec,
        localMaintenanceSpec,
        fromSequence,
        toSequence,
        maxTaskRetries,
        optimizingType);
  }

  @Override
  public String toString() {
    return "TableActionPlan{"
        + "status="
        + status
        + ", mode="
        + mode
        + ", descriptor="
        + descriptor
        + ", pinnedVersion="
        + pinnedVersion
        + ", plannedProcessId="
        + plannedProcessId
        + ", requiresCentralCommit="
        + requiresCentralCommit
        + ", taskCount="
        + tasks.size()
        + ", hasExternalJobSpec="
        + (externalJobSpec != null)
        + ", hasLocalMaintenanceSpec="
        + (localMaintenanceSpec != null)
        + ", maxTaskRetries="
        + maxTaskRetries
        + '}';
  }
}
