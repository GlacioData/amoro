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

import java.io.Serializable;
import java.util.Objects;

/**
 * Immutable discriminated requirement bound to a necessary {@link TableActionEvaluation} so
 * arbitration verifies channel prerequisites, concurrency limits, and {@link VersionPin} exclusion
 * capabilities prior to admitting an action into {@code PLANNING}.
 */
public final class ExecutionRequirement implements Serializable {

  private static final long serialVersionUID = 1L;

  private final ExecutionMode mode;
  @Nullable private final CapabilityTag requiredCapability;
  @Nullable private final String engineName;
  private final int concurrencyLimit;
  private final PinExclusionCapability pinCapability;

  private ExecutionRequirement(
      ExecutionMode mode,
      @Nullable CapabilityTag requiredCapability,
      @Nullable String engineName,
      int concurrencyLimit,
      PinExclusionCapability pinCapability) {
    this.mode = Objects.requireNonNull(mode, "ExecutionMode must not be null");
    this.pinCapability =
        Objects.requireNonNull(pinCapability, "PinExclusionCapability must not be null");
    Preconditions.checkArgument(
        mode == ExecutionMode.LOCAL_AMS_MAINTENANCE || pinCapability == PinExclusionCapability.NONE,
        "PinExclusionCapability.%s is only allowed for LOCAL_AMS_MAINTENANCE",
        pinCapability);
    Preconditions.checkArgument(
        concurrencyLimit >= 0, "concurrencyLimit must be >= 0, got %s", concurrencyLimit);

    switch (mode) {
      case OPTIMIZER_TASKS:
        this.requiredCapability =
            Objects.requireNonNull(
                requiredCapability, "OPTIMIZER_TASKS requires a non-null CapabilityTag");
        Preconditions.checkArgument(
            engineName == null, "OPTIMIZER_TASKS must not specify an engineName");
        Preconditions.checkArgument(
            concurrencyLimit == 0, "OPTIMIZER_TASKS must have concurrencyLimit == 0");
        this.engineName = null;
        this.concurrencyLimit = 0;
        break;
      case LOCAL_AMS_MAINTENANCE:
        Preconditions.checkArgument(
            requiredCapability == null,
            "LOCAL_AMS_MAINTENANCE must not specify a requiredCapability");
        Preconditions.checkArgument(
            engineName == null, "LOCAL_AMS_MAINTENANCE must not specify an engineName");
        this.requiredCapability = null;
        this.engineName = null;
        this.concurrencyLimit = concurrencyLimit;
        break;
      case EXTERNAL_ASYNC_ENGINE:
        Preconditions.checkArgument(
            requiredCapability == null,
            "EXTERNAL_ASYNC_ENGINE must not specify a requiredCapability");
        Preconditions.checkArgument(
            engineName != null && !engineName.trim().isEmpty(),
            "EXTERNAL_ASYNC_ENGINE requires a non-blank engineName");
        Preconditions.checkArgument(
            concurrencyLimit == 0, "EXTERNAL_ASYNC_ENGINE must have concurrencyLimit == 0");
        this.requiredCapability = null;
        this.engineName = engineName.trim();
        this.concurrencyLimit = 0;
        break;
      default:
        throw new IllegalArgumentException("Unsupported ExecutionMode: " + mode);
    }
  }

  /**
   * Creates an {@link ExecutionMode#OPTIMIZER_TASKS} requirement targeting optimizer nodes with
   * {@code requiredCapability}.
   */
  public static ExecutionRequirement optimizerTasks(CapabilityTag requiredCapability) {
    Objects.requireNonNull(requiredCapability, "requiredCapability must not be null");
    return new ExecutionRequirement(
        ExecutionMode.OPTIMIZER_TASKS, requiredCapability, null, 0, PinExclusionCapability.NONE);
  }

  /**
   * Creates a {@link ExecutionMode#LOCAL_AMS_MAINTENANCE} requirement with explicit action
   * concurrency limit ({@code 0} for pool-default) and {@link PinExclusionCapability}.
   */
  public static ExecutionRequirement localMaintenance(
      int concurrencyLimit, PinExclusionCapability pinCapability) {
    Preconditions.checkArgument(
        concurrencyLimit >= 0, "concurrencyLimit must be >= 0, got %s", concurrencyLimit);
    Objects.requireNonNull(pinCapability, "pinCapability must not be null");
    return new ExecutionRequirement(
        ExecutionMode.LOCAL_AMS_MAINTENANCE, null, null, concurrencyLimit, pinCapability);
  }

  /**
   * Creates a {@link ExecutionMode#LOCAL_AMS_MAINTENANCE} requirement defaulting to conservative
   * {@link PinExclusionCapability#NONE}.
   */
  public static ExecutionRequirement localMaintenance(int concurrencyLimit) {
    return localMaintenance(concurrencyLimit, PinExclusionCapability.NONE);
  }

  /**
   * Creates an {@link ExecutionMode#EXTERNAL_ASYNC_ENGINE} requirement targeting {@code engineName}
   * with explicit {@link PinExclusionCapability}.
   */
  public static ExecutionRequirement externalAsyncEngine(
      String engineName, PinExclusionCapability pinCapability) {
    Preconditions.checkArgument(
        engineName != null && !engineName.trim().isEmpty(), "engineName must not be blank");
    Objects.requireNonNull(pinCapability, "pinCapability must not be null");
    return new ExecutionRequirement(
        ExecutionMode.EXTERNAL_ASYNC_ENGINE, null, engineName.trim(), 0, pinCapability);
  }

  /**
   * Creates an {@link ExecutionMode#EXTERNAL_ASYNC_ENGINE} requirement targeting {@code engineName}
   * defaulting to conservative {@link PinExclusionCapability#NONE}.
   */
  public static ExecutionRequirement externalAsyncEngine(String engineName) {
    return externalAsyncEngine(engineName, PinExclusionCapability.NONE);
  }

  public ExecutionMode getMode() {
    return mode;
  }

  @Nullable
  public CapabilityTag getRequiredCapability() {
    return requiredCapability;
  }

  @Nullable
  public String getEngineName() {
    return engineName;
  }

  public int getConcurrencyLimit() {
    return concurrencyLimit;
  }

  public PinExclusionCapability getPinCapability() {
    return pinCapability;
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) {
      return true;
    }
    if (!(o instanceof ExecutionRequirement)) {
      return false;
    }
    ExecutionRequirement that = (ExecutionRequirement) o;
    return concurrencyLimit == that.concurrencyLimit
        && mode == that.mode
        && Objects.equals(requiredCapability, that.requiredCapability)
        && Objects.equals(engineName, that.engineName)
        && pinCapability == that.pinCapability;
  }

  @Override
  public int hashCode() {
    return Objects.hash(mode, requiredCapability, engineName, concurrencyLimit, pinCapability);
  }

  @Override
  public String toString() {
    return "ExecutionRequirement{"
        + "mode="
        + mode
        + ", requiredCapability="
        + requiredCapability
        + ", engineName='"
        + engineName
        + '\''
        + ", concurrencyLimit="
        + concurrencyLimit
        + ", pinCapability="
        + pinCapability
        + '}';
  }
}
