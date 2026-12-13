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

import org.apache.amoro.Action;
import org.apache.amoro.AmoroTable;
import org.apache.amoro.OptimizerProperties;
import org.apache.amoro.TableRuntime;
import org.apache.amoro.optimizing.OptimizationContext;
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
 * Immutable parameter object supplied to {@link FormatLifecyclePlugin#evaluate(ActionEvalContext)}
 * carrying active {@link VersionPin} boundaries, {@link TableVersionStamp} coordinates, and runtime
 * evaluation hints without parameter telescoping.
 */
public final class ActionEvalContext {

  private final TableRuntime tableRuntime;
  @Nullable private final AmoroTable<?> table;
  @Nullable private final OptimizationContext optimizationContext;
  private final TableActionClass actionClass;
  @Nullable private final String actionName;
  @Nullable private final String explicitActionKey;
  private final String actionKey;
  @Nullable private final Action legacyAction;
  private final List<VersionPin> activePins;
  private final TableVersionStamp observedVersion;
  private final TableVersionStamp lastReconciledVersion;
  private final double availableCores;
  private final long maxInputSizePerThread;
  private final long evaluateTimeMillis;
  private final boolean forceEvaluate;
  private final Map<String, String> properties;

  private ActionEvalContext(Builder builder) {
    this.tableRuntime =
        Objects.requireNonNull(builder.tableRuntime, "tableRuntime must not be null");
    this.table = builder.table;
    this.optimizationContext =
        builder.optimizationContext != null
            ? builder.optimizationContext
            : (builder.tableRuntime instanceof OptimizationContext
                ? (OptimizationContext) builder.tableRuntime
                : null);
    this.actionClass = Objects.requireNonNull(builder.actionClass, "actionClass must not be null");
    this.actionName = normalizeActionName(builder.actionName);
    this.legacyAction = builder.legacyAction;
    if (this.legacyAction != null && this.actionName != null) {
      Preconditions.checkArgument(
          this.legacyAction.getName().equalsIgnoreCase(this.actionName),
          "ActionEvalContext actionName '%s' conflicts with legacyAction '%s'",
          this.actionName,
          this.legacyAction.getName());
    }
    this.explicitActionKey = builder.explicitActionKey;
    this.actionKey =
        this.explicitActionKey != null
            ? this.explicitActionKey
            : canonicalActionKey(this.actionClass, this.actionName, this.legacyAction);
    this.activePins = SpiContextSupport.immutablePins(builder.activePins);
    this.observedVersion =
        Objects.requireNonNull(builder.observedVersion, "observedVersion must not be null");
    this.lastReconciledVersion =
        Objects.requireNonNull(
            builder.lastReconciledVersion, "lastReconciledVersion must not be null");
    Preconditions.checkArgument(
        builder.availableCores >= 0.0D,
        "availableCores must be >= 0, got %s",
        builder.availableCores);
    Preconditions.checkArgument(
        builder.maxInputSizePerThread >= 0L,
        "maxInputSizePerThread must be >= 0, got %s",
        builder.maxInputSizePerThread);
    Preconditions.checkArgument(
        builder.evaluateTimeMillis >= 0L,
        "evaluateTimeMillis must be >= 0, got %s",
        builder.evaluateTimeMillis);
    this.availableCores = builder.availableCores;
    this.maxInputSizePerThread = builder.maxInputSizePerThread;
    this.evaluateTimeMillis = builder.evaluateTimeMillis;
    this.forceEvaluate = builder.forceEvaluate;
    this.properties = SpiContextSupport.immutableProperties(builder.properties);
  }

  /** Creates a new builder for {@link ActionEvalContext}. */
  public static Builder builder(TableRuntime tableRuntime, TableActionClass actionClass) {
    return new Builder(tableRuntime, actionClass);
  }

  private static @Nullable String normalizeActionName(@Nullable String actionName) {
    if (actionName == null) {
      return null;
    }
    String trimmed = actionName.trim();
    Preconditions.checkArgument(!trimmed.isEmpty(), "actionName must not be blank");
    return trimmed;
  }

  private static @Nullable String normalizeActionKey(@Nullable String actionKey) {
    if (actionKey == null) {
      return null;
    }
    String trimmed = actionKey.trim();
    Preconditions.checkArgument(!trimmed.isEmpty(), "actionKey must not be blank");
    return trimmed;
  }

  private static String canonicalActionKey(
      TableActionClass actionClass, @Nullable String actionName, @Nullable Action legacyAction) {
    String resolvedName;
    if (actionName != null) {
      resolvedName = actionName;
    } else if (legacyAction != null) {
      resolvedName = legacyAction.getName();
    } else {
      resolvedName = actionClass.defaultActionName();
    }
    return actionClass.name() + ":" + resolvedName;
  }

  /**
   * Returns a builder initialized with all current context values for creating targeted variants.
   */
  public Builder toBuilder() {
    return new Builder(tableRuntime, actionClass)
        .table(table)
        .optimizationContext(optimizationContext)
        .actionName(actionName)
        .legacyAction(legacyAction)
        .actionKey(explicitActionKey)
        .activePins(activePins)
        .observedVersion(observedVersion)
        .lastReconciledVersion(lastReconciledVersion)
        .availableCores(availableCores)
        .maxInputSizePerThread(maxInputSizePerThread)
        .evaluateTimeMillis(evaluateTimeMillis)
        .forceEvaluate(forceEvaluate)
        .properties(properties);
  }

  /** Returns a copy of this context targeting a specific concrete {@code actionName}. */
  public ActionEvalContext withActionName(@Nullable String actionName) {
    return toBuilder().actionName(actionName).build();
  }

  public TableRuntime getTableRuntime() {
    return tableRuntime;
  }

  @Nullable
  public AmoroTable<?> getTable() {
    return table;
  }

  @Nullable
  public OptimizationContext getOptimizationContext() {
    return optimizationContext;
  }

  public TableActionClass getActionClass() {
    return actionClass;
  }

  @Nullable
  public String getActionName() {
    return actionName;
  }

  /**
   * Returns the deterministic stable action identity key ({@code actionClass:actionName} by
   * default, or the explicit builder override if supplied).
   */
  public String getActionKey() {
    return actionKey;
  }

  @Nullable
  public Action getLegacyAction() {
    return legacyAction;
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

  public TableVersionStamp getObservedVersion() {
    return observedVersion;
  }

  public TableVersionStamp getLastReconciledVersion() {
    return lastReconciledVersion;
  }

  public double getAvailableCores() {
    return availableCores;
  }

  public long getMaxInputSizePerThread() {
    return maxInputSizePerThread;
  }

  public long getEvaluateTimeMillis() {
    return evaluateTimeMillis;
  }

  public boolean isForceEvaluate() {
    return forceEvaluate;
  }

  public Map<String, String> getProperties() {
    return properties;
  }

  /** Builder for {@link ActionEvalContext}. */
  public static final class Builder {
    private final TableRuntime tableRuntime;
    private final TableActionClass actionClass;
    @Nullable private AmoroTable<?> table;
    @Nullable private OptimizationContext optimizationContext;
    @Nullable private String actionName;
    @Nullable private String explicitActionKey;
    @Nullable private Action legacyAction;
    private final List<VersionPin> activePins = new ArrayList<>();
    private TableVersionStamp observedVersion = TableVersionStamp.empty();
    private TableVersionStamp lastReconciledVersion = TableVersionStamp.empty();
    private double availableCores = 1.0D;
    private long maxInputSizePerThread = OptimizerProperties.MAX_INPUT_FILE_SIZE_PER_THREAD_DEFAULT;
    private long evaluateTimeMillis = 0L;
    private boolean forceEvaluate = false;
    private final Map<String, String> properties = new LinkedHashMap<>();

    private Builder(TableRuntime tableRuntime, TableActionClass actionClass) {
      this.tableRuntime = tableRuntime;
      this.actionClass = actionClass;
    }

    public Builder table(@Nullable AmoroTable<?> table) {
      this.table = table;
      return this;
    }

    public Builder optimizationContext(@Nullable OptimizationContext optimizationContext) {
      this.optimizationContext = optimizationContext;
      return this;
    }

    /**
     * Sets the target concrete action name and resets any prior explicit {@code actionKey} override
     * so the canonical key is recomputed unless {@link #actionKey(String)} is called afterward.
     */
    public Builder actionName(@Nullable String actionName) {
      this.actionName = normalizeActionName(actionName);
      this.explicitActionKey = null;
      return this;
    }

    /**
     * Overrides the deterministic {@code actionKey} carried by this evaluation request, or clears
     * any explicit override back to {@code actionClass:actionName} when {@code null}.
     */
    public Builder actionKey(@Nullable String actionKey) {
      this.explicitActionKey = normalizeActionKey(actionKey);
      return this;
    }

    /**
     * Sets the legacy action hint and resets any prior explicit {@code actionKey} override so the
     * canonical key is recomputed unless {@link #actionKey(String)} is called afterward.
     */
    public Builder legacyAction(@Nullable Action legacyAction) {
      this.legacyAction = legacyAction;
      this.explicitActionKey = null;
      return this;
    }

    public Builder activePins(@Nullable Collection<VersionPin> activePins) {
      SpiContextSupport.copyPins(activePins, this.activePins);
      return this;
    }

    public Builder observedVersion(TableVersionStamp observedVersion) {
      this.observedVersion =
          Objects.requireNonNull(observedVersion, "observedVersion must not be null");
      return this;
    }

    public Builder lastReconciledVersion(TableVersionStamp lastReconciledVersion) {
      this.lastReconciledVersion =
          Objects.requireNonNull(lastReconciledVersion, "lastReconciledVersion must not be null");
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

    public Builder evaluateTimeMillis(long evaluateTimeMillis) {
      this.evaluateTimeMillis = evaluateTimeMillis;
      return this;
    }

    public Builder forceEvaluate(boolean forceEvaluate) {
      this.forceEvaluate = forceEvaluate;
      return this;
    }

    public Builder properties(@Nullable Map<String, String> properties) {
      SpiContextSupport.copyProperties(properties, this.properties);
      return this;
    }

    public ActionEvalContext build() {
      return new ActionEvalContext(this);
    }
  }
}
