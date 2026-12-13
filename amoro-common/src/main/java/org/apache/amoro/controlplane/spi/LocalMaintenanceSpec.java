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

import org.apache.amoro.shade.guava32.com.google.common.base.Preconditions;

import javax.annotation.Nullable;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;

/**
 * Immutable execution payload for {@link ExecutionMode#LOCAL_AMS_MAINTENANCE} plans.
 *
 * <p>Enforces strict mutual exclusion between {@link StandardMaintenanceOp} (delegated to {@code
 * TableMaintainer}) and {@link LocalActionTask} (lightweight format-supplied local work), while
 * carrying completion watermark directives and process parameters without duplicating capability,
 * concurrency, or action-name fields already owned by {@link ExecutionRequirement} and {@link
 * ActionDescriptor}.
 */
public final class LocalMaintenanceSpec {

  @Nullable private final StandardMaintenanceOp standardOp;
  @Nullable private final LocalActionTask customTask;
  private final CleanupTimestampField timestampField;
  @Nullable private final Long timestampOverrideMillis;
  private final Map<String, String> processParameters;

  private LocalMaintenanceSpec(
      @Nullable StandardMaintenanceOp standardOp,
      @Nullable LocalActionTask customTask,
      @Nullable CleanupTimestampField timestampField,
      @Nullable Long timestampOverrideMillis,
      @Nullable Map<String, String> processParameters) {
    Preconditions.checkArgument(
        (standardOp != null) != (customTask != null),
        "Exactly one of standardOp or customTask must be non-null");
    if (timestampOverrideMillis != null) {
      Preconditions.checkArgument(
          timestampOverrideMillis >= 0L,
          "timestampOverrideMillis must be >= 0, got %s",
          timestampOverrideMillis);
    }
    this.standardOp = standardOp;
    this.customTask = customTask;
    this.timestampField = timestampField != null ? timestampField : CleanupTimestampField.NONE;
    this.timestampOverrideMillis = timestampOverrideMillis;
    Map<String, String> copy = new LinkedHashMap<>();
    SpiContextSupport.copyProperties(processParameters, copy);
    this.processParameters = SpiContextSupport.immutableProperties(copy);
  }

  /** Creates a local maintenance payload backed by a {@link StandardMaintenanceOp}. */
  public static LocalMaintenanceSpec standard(StandardMaintenanceOp standardOp) {
    return standard(standardOp, CleanupTimestampField.NONE, null, null);
  }

  /**
   * Creates a local maintenance payload backed by a {@link StandardMaintenanceOp} and updates
   * {@code timestampField} upon successful completion.
   */
  public static LocalMaintenanceSpec standard(
      StandardMaintenanceOp standardOp, @Nullable CleanupTimestampField timestampField) {
    return standard(standardOp, timestampField, null, null);
  }

  /** Creates a full local maintenance payload backed by a {@link StandardMaintenanceOp}. */
  public static LocalMaintenanceSpec standard(
      StandardMaintenanceOp standardOp,
      @Nullable CleanupTimestampField timestampField,
      @Nullable Long timestampOverrideMillis,
      @Nullable Map<String, String> processParameters) {
    Objects.requireNonNull(standardOp, "standardOp must not be null");
    return new LocalMaintenanceSpec(
        standardOp, null, timestampField, timestampOverrideMillis, processParameters);
  }

  /** Creates a local maintenance payload backed by a lightweight {@link LocalActionTask}. */
  public static LocalMaintenanceSpec custom(LocalActionTask customTask) {
    return custom(customTask, CleanupTimestampField.NONE, null, null);
  }

  /**
   * Creates a local maintenance payload backed by a {@link LocalActionTask} and updates {@code
   * timestampField} upon successful completion.
   */
  public static LocalMaintenanceSpec custom(
      LocalActionTask customTask, @Nullable CleanupTimestampField timestampField) {
    return custom(customTask, timestampField, null, null);
  }

  /** Creates a full local maintenance payload backed by a lightweight {@link LocalActionTask}. */
  public static LocalMaintenanceSpec custom(
      LocalActionTask customTask,
      @Nullable CleanupTimestampField timestampField,
      @Nullable Long timestampOverrideMillis,
      @Nullable Map<String, String> processParameters) {
    Objects.requireNonNull(customTask, "customTask must not be null");
    return new LocalMaintenanceSpec(
        null, customTask, timestampField, timestampOverrideMillis, processParameters);
  }

  @Nullable
  public StandardMaintenanceOp getStandardOp() {
    return standardOp;
  }

  @Nullable
  public LocalActionTask getCustomTask() {
    return customTask;
  }

  public boolean isStandardOp() {
    return standardOp != null;
  }

  public CleanupTimestampField getTimestampField() {
    return timestampField;
  }

  @Nullable
  public Long getTimestampOverrideMillis() {
    return timestampOverrideMillis;
  }

  public Map<String, String> getProcessParameters() {
    return processParameters;
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) {
      return true;
    }
    if (!(o instanceof LocalMaintenanceSpec)) {
      return false;
    }
    LocalMaintenanceSpec that = (LocalMaintenanceSpec) o;
    return standardOp == that.standardOp
        && Objects.equals(customTask, that.customTask)
        && timestampField == that.timestampField
        && Objects.equals(timestampOverrideMillis, that.timestampOverrideMillis)
        && processParameters.equals(that.processParameters);
  }

  @Override
  public int hashCode() {
    return Objects.hash(
        standardOp, customTask, timestampField, timestampOverrideMillis, processParameters);
  }

  @Override
  public String toString() {
    return "LocalMaintenanceSpec{"
        + (standardOp != null
            ? "standardOp=" + standardOp
            : "customTask=" + customTask.getClass().getName())
        + ", timestampField="
        + timestampField
        + ", timestampOverrideMillis="
        + timestampOverrideMillis
        + ", processParameters="
        + processParameters
        + '}';
  }
}
