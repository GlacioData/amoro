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

import org.apache.amoro.AmoroTable;
import org.apache.amoro.OptimizerProperties;
import org.apache.amoro.TableRuntime;
import org.apache.amoro.optimizing.FormatTableAnalysis;
import org.apache.amoro.shade.guava32.com.google.common.base.Preconditions;

import javax.annotation.Nullable;

import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/**
 * Immutable parameter object supplied to {@link FormatLifecyclePlugin#plan(ActionPlanContext)} to
 * construct a {@link TableActionPlan} for an admitted {@link ActionDescriptor}.
 */
public final class ActionPlanContext {

  private final TableRuntime tableRuntime;
  @Nullable private final AmoroTable<?> table;
  private final ActionDescriptor descriptor;
  private final long processId;
  private final double availableCores;
  private final long maxInputSizePerThread;
  private final TableVersionStamp expectedPinnedVersion;
  private final List<VersionPin> activePins;
  @Nullable private final FormatTableAnalysis reusableAnalysis;
  @Nullable private final ExecutionRequirement admittedRequirement;
  private final long planTimeMillis;
  private final Map<String, String> properties;

  private ActionPlanContext(Builder builder) {
    this.tableRuntime =
        Objects.requireNonNull(builder.tableRuntime, "tableRuntime must not be null");
    this.table = builder.table;
    this.descriptor = Objects.requireNonNull(builder.descriptor, "descriptor must not be null");
    Preconditions.checkArgument(
        builder.processId >= 0L, "processId must be >= 0, got %s", builder.processId);
    Preconditions.checkArgument(
        builder.availableCores >= 0.0D,
        "availableCores must be >= 0, got %s",
        builder.availableCores);

    Preconditions.checkArgument(
        builder.planTimeMillis >= 0L,
        "planTimeMillis must be >= 0, got %s",
        builder.planTimeMillis);
    this.processId = builder.processId;
    this.availableCores = builder.availableCores;
    this.maxInputSizePerThread = builder.maxInputSizePerThread;
    this.expectedPinnedVersion =
        Objects.requireNonNull(
            builder.expectedPinnedVersion, "expectedPinnedVersion must not be null");
    this.activePins = SpiContextSupport.immutablePins(builder.activePins);
    this.reusableAnalysis = builder.reusableAnalysis;
    this.admittedRequirement = builder.admittedRequirement;
    this.planTimeMillis = builder.planTimeMillis;
    this.properties = SpiContextSupport.immutableProperties(builder.properties);
  }

  /** Creates a new builder for {@link ActionPlanContext}. */
  public static Builder builder(TableRuntime tableRuntime, ActionDescriptor descriptor) {
    return new Builder(tableRuntime, descriptor);
  }

  /**
   * Returns a builder initialized with all current context values for creating targeted variants.
   */
  public Builder toBuilder() {
    return new Builder(tableRuntime, descriptor)
        .table(table)
        .processId(processId)
        .availableCores(availableCores)
        .maxInputSizePerThread(maxInputSizePerThread)
        .expectedPinnedVersion(expectedPinnedVersion)
        .activePins(activePins)
        .reusableAnalysis(reusableAnalysis)
        .admittedRequirement(admittedRequirement)
        .planTimeMillis(planTimeMillis)
        .properties(properties);
  }

  public TableRuntime getTableRuntime() {
    return tableRuntime;
  }

  @Nullable
  public AmoroTable<?> getTable() {
    return table;
  }

  public ActionDescriptor getDescriptor() {
    return descriptor;
  }

  public long getProcessId() {
    return processId;
  }

  public double getAvailableCores() {
    return availableCores;
  }

  public long getMaxInputSizePerThread() {
    return maxInputSizePerThread;
  }

  /**
   * Expected version stamp pinned prior to entering {@code PLANNING} ({@link
   * TableVersionStamp#empty()} if no drift fence applies). Planners detecting drift return {@link
   * TableActionPlan.PlanStatus#REPLAN_REQUIRED}.
   */
  public TableVersionStamp getExpectedPinnedVersion() {
    return expectedPinnedVersion;
  }

  public List<VersionPin> getActivePins() {
    return activePins;
  }

  public boolean hasActivePins() {
    return !activePins.isEmpty();
  }

  /** Returns all exact version IDs currently pinned in {@code domain}. */
  public Set<Long> pinnedVersionIds(String domain) {
    return SpiContextSupport.pinnedVersionIds(activePins, domain);
  }

  /**
   * Returns the minimum monotonic {@code retentionOrderMillis} pinned in {@code domain}, or {@link
   * Long#MAX_VALUE} when no pin is active in that domain.
   */
  public long minRetentionOrderMillis(String domain) {
    return SpiContextSupport.minRetentionOrderMillis(activePins, domain);
  }

  @Nullable
  public FormatTableAnalysis getReusableAnalysis() {
    return reusableAnalysis;
  }

  /**
   * Returns the {@link ExecutionRequirement} admitted during arbitration for this planning cycle,
   * or {@code null} when invoked outside requirement-admitted scheduling.
   */
  @Nullable
  public ExecutionRequirement getAdmittedRequirement() {
    return admittedRequirement;
  }

  public long getPlanTimeMillis() {
    return planTimeMillis;
  }

  public Map<String, String> getProperties() {
    return properties;
  }

  /** Builder for {@link ActionPlanContext}. */
  public static final class Builder {
    private final TableRuntime tableRuntime;
    private final ActionDescriptor descriptor;
    @Nullable private AmoroTable<?> table;
    private long processId = 0L;
    private double availableCores = 1.0D;
    private long maxInputSizePerThread = OptimizerProperties.MAX_INPUT_FILE_SIZE_PER_THREAD_DEFAULT;
    private TableVersionStamp expectedPinnedVersion = TableVersionStamp.empty();
    private final List<VersionPin> activePins = new ArrayList<>();
    @Nullable private FormatTableAnalysis reusableAnalysis;
    @Nullable private ExecutionRequirement admittedRequirement;
    private long planTimeMillis = 0L;
    private final Map<String, String> properties = new LinkedHashMap<>();

    private Builder(TableRuntime tableRuntime, ActionDescriptor descriptor) {
      this.tableRuntime = tableRuntime;
      this.descriptor = descriptor;
    }

    public Builder table(@Nullable AmoroTable<?> table) {
      this.table = table;
      return this;
    }

    public Builder processId(long processId) {
      this.processId = processId;
      return this;
    }

    public Builder availableCores(double availableCores) {
      this.availableCores = availableCores;
      return this;
    }

    public Builder maxInputSizePerThread(long maxInputSizePerThread) {
      this.maxInputSizePerThread = maxInputSizePerThread;
      return this;
    }

    public Builder expectedPinnedVersion(TableVersionStamp expectedPinnedVersion) {
      this.expectedPinnedVersion =
          Objects.requireNonNull(expectedPinnedVersion, "expectedPinnedVersion must not be null");
      return this;
    }

    public Builder activePins(@Nullable Collection<VersionPin> activePins) {
      SpiContextSupport.copyPins(activePins, this.activePins);
      return this;
    }

    public Builder reusableAnalysis(@Nullable FormatTableAnalysis reusableAnalysis) {
      this.reusableAnalysis = reusableAnalysis;
      return this;
    }

    public Builder admittedRequirement(@Nullable ExecutionRequirement admittedRequirement) {
      this.admittedRequirement = admittedRequirement;
      return this;
    }

    public Builder planTimeMillis(long planTimeMillis) {
      this.planTimeMillis = planTimeMillis;
      return this;
    }

    public Builder properties(@Nullable Map<String, String> properties) {
      SpiContextSupport.copyProperties(properties, this.properties);
      return this;
    }

    public ActionPlanContext build() {
      return new ActionPlanContext(this);
    }
  }
}
