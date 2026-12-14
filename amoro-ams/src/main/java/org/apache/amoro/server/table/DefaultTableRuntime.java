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

package org.apache.amoro.server.table;

import org.apache.amoro.AmoroTable;
import org.apache.amoro.api.BlockableOperation;
import org.apache.amoro.config.OptimizingConfig;
import org.apache.amoro.config.TableConfiguration;
import org.apache.amoro.controlplane.spi.TableActionClass;
import org.apache.amoro.metrics.MetricRegistry;
import org.apache.amoro.optimizing.FormatTableAnalysis;
import org.apache.amoro.optimizing.OptimizationContext;
import org.apache.amoro.optimizing.OptimizingType;
import org.apache.amoro.optimizing.PendingInputResult;
import org.apache.amoro.optimizing.TableRuntimeOptimizingState;
import org.apache.amoro.process.ProcessStatus;
import org.apache.amoro.server.AmoroServiceConstants;
import org.apache.amoro.server.controlplane.optimizing.ManagedOptimizingProcess;
import org.apache.amoro.server.controlplane.optimizing.ManagedOptimizingProcessView;
import org.apache.amoro.server.controlplane.optimizing.OptimizingProjectionPolicy;
import org.apache.amoro.server.optimizing.OptimizingProcess;
import org.apache.amoro.server.optimizing.OptimizingStatus;
import org.apache.amoro.server.optimizing.TaskRuntime;
import org.apache.amoro.server.persistence.NestedSqlSession;
import org.apache.amoro.server.persistence.TableRuntimeState;
import org.apache.amoro.server.persistence.mapper.OptimizerMapper;
import org.apache.amoro.server.persistence.mapper.OptimizingProcessMapper;
import org.apache.amoro.server.persistence.mapper.TableBlockerMapper;
import org.apache.amoro.server.persistence.mapper.TableRuntimeMapper;
import org.apache.amoro.server.resource.OptimizerInstance;
import org.apache.amoro.server.table.blocker.TableBlocker;
import org.apache.amoro.shade.guava32.com.google.common.collect.Lists;
import org.apache.amoro.table.FormatPendingInput;
import org.apache.amoro.table.StateKey;
import org.apache.amoro.table.TableCleanupState;
import org.apache.amoro.table.TableRuntimeStore;
import org.apache.amoro.table.TableRuntimeStore.TableRuntimeOperation;
import org.apache.amoro.table.TableSummary;
import org.apache.amoro.table.health.TableAnalysisKey;
import org.apache.amoro.table.health.TableHealthDetails;
import org.apache.amoro.table.health.TableHealthStructure;
import org.apache.amoro.table.health.TableHealthSupport;
import org.apache.amoro.utils.SnowflakeIdGenerator;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import java.util.function.IntSupplier;
import java.util.function.LongPredicate;
import java.util.function.Supplier;

/** Default table runtime implementation. */
public class DefaultTableRuntime extends AbstractTableRuntime implements OptimizationContext {

  private static final Logger LOG = LoggerFactory.getLogger(DefaultTableRuntime.class);

  protected static final StateKey<TableRuntimeOptimizingState> OPTIMIZING_STATE_KEY =
      StateKey.stateKey("optimizing_state")
          .jsonType(TableRuntimeOptimizingState.class)
          .defaultValue(new TableRuntimeOptimizingState());

  /** Default format-neutral pending-input key. */
  public static final StateKey<FormatPendingInput.EmptyFormatPendingInput>
      DEFAULT_PENDING_INPUT_KEY =
          StateKey.stateKey("pending_input")
              .jsonType(FormatPendingInput.EmptyFormatPendingInput.class)
              .defaultValue(new FormatPendingInput.EmptyFormatPendingInput());

  @SuppressWarnings("unchecked")
  private final StateKey<FormatPendingInput> pendingInputKey;

  public static final StateKey<TableCleanupState> CLEANUP_STATE_KEY = TableCleanupState.KEY;

  protected static final StateKey<Long> PROCESS_ID_KEY =
      StateKey.stateKey("process_id").longType().defaultValue(0L);

  static final StateKey<Long> LEGACY_COMMIT_GUARD_KEY =
      StateKey.stateKey("optimizing_commit_guard").longType().defaultValue(0L);

  public static final List<StateKey<?>> REQUIRED_STATES =
      Lists.newArrayList(
          OPTIMIZING_STATE_KEY, PROCESS_ID_KEY, CLEANUP_STATE_KEY, LEGACY_COMMIT_GUARD_KEY);
  private final TableOptimizingMetrics optimizingMetrics;
  private final TableOrphanFilesCleaningMetrics orphanFilesCleaningMetrics;
  protected final TableSummaryMetrics tableSummaryMetrics;
  private volatile long lastPlanTime;
  private volatile long latestRefreshInterval = AmoroServiceConstants.INVALID_TIME;
  private volatile boolean latestEvaluatedNeedOptimizing = true;
  private volatile TableAnalysisKey currentAnalysisKey;
  private volatile TableAnalysisKey deferredPlanningKey;
  private volatile RuntimeEvaluationDeadline evaluationDeadline;
  // A retry of the same snapshot remains relevant when an older planning pass finishes.
  private volatile RuntimeEvaluationDeadline planningRetryDeadline;
  private final AtomicReference<FormatTableAnalysis> tableAnalysisSlot = new AtomicReference<>();
  private final RuntimeHealthState runtimeHealthState;
  private final TableHealthSupport healthSupport;
  private final java.util.concurrent.locks.ReentrantLock healthEvaluationLock =
      new java.util.concurrent.locks.ReentrantLock();
  private final ThreadLocal<Long> healthAttempt = new ThreadLocal<>();
  protected volatile OptimizingProcess optimizingProcess;
  private volatile QuotaVisibility quotaVisibility;
  private Long corruptedProcessCloseReservation;
  private final List<TaskRuntime.TaskQuota> taskQuotas = new CopyOnWriteArrayList<>();
  private volatile java.util.function.ToLongFunction<String> maxInputSizePerThreadResolver;

  private final Supplier<AmoroTable<?>> loader;

  public DefaultTableRuntime(
      TableRuntimeStore store,
      Supplier<AmoroTable<?>> loader,
      StateKey<? extends FormatPendingInput> pendingInputKey) {
    super(store);
    this.pendingInputKey = (StateKey<FormatPendingInput>) pendingInputKey;
    this.optimizingMetrics =
        new TableOptimizingMetrics(store.getTableIdentifier(), store.getGroupName());
    if (store instanceof DefaultTableRuntimeStore) {
      DefaultTableRuntimeStore runtimeStore = (DefaultTableRuntimeStore) store;
      OptimizingStatus initialStatus = OptimizingStatus.ofCode(runtimeStore.getStatusCode());
      if (initialStatus != null) {
        this.optimizingMetrics.statusChanged(initialStatus, runtimeStore.getStatusCodeUpdateTime());
      }
    }
    this.orphanFilesCleaningMetrics =
        new TableOrphanFilesCleaningMetrics(store.getTableIdentifier());
    this.healthSupport =
        TableFormatSupports.instance().healthSupport(store.getTableIdentifier().getFormat());
    this.runtimeHealthState = new RuntimeHealthState(healthSupport);
    this.tableSummaryMetrics = new TableSummaryMetrics(store.getTableIdentifier());
    this.loader = loader;
  }

  /** Convenience constructor using the default Iceberg pending-input key. */
  public DefaultTableRuntime(TableRuntimeStore store, Supplier<AmoroTable<?>> loader) {
    this(store, loader, DEFAULT_PENDING_INPUT_KEY);
  }

  public void recover(OptimizingProcess optimizingProcess) {
    OptimizingProcess canonical = attachRecoveredProcess(optimizingProcess);
    if (canonical == optimizingProcess && optimizingProcess.getStatus() == ProcessStatus.SUCCESS) {
      completeProcess(optimizingProcess, true);
    }
  }

  public OptimizingProcess attachRecoveredProcess(OptimizingProcess optimizingProcess) {
    if (!Objects.equals(optimizingProcess.getProcessId(), getProcessId())) {
      throw new IllegalStateException("Table runtime and processing are not matched!");
    }
    return attachOptimizingProcessIfAbsent(optimizingProcess);
  }

  /**
   * Publish one Amoro-owned in-memory process instance for a durable process id.
   *
   * <p>The monitor protects only local publication state. Callers must not perform database work or
   * invoke a process lifecycle method while holding it.
   */
  private synchronized OptimizingProcess attachOptimizingProcessIfAbsent(
      OptimizingProcess candidate) {
    if (Objects.equals(corruptedProcessCloseReservation, candidate.getProcessId())) {
      throw new IllegalStateException(
          "The optimizing process is reserved for corrupted recovery closure");
    }
    if (optimizingProcess == null) {
      optimizingProcess = candidate;
      return candidate;
    }
    if (optimizingProcess.getProcessId() == candidate.getProcessId()) {
      return optimizingProcess;
    }
    throw new OptimizingOwnerConflictException(
        "attach", getTableIdentifier(), candidate.getProcessId(), optimizingProcess.getProcessId());
  }

  public synchronized boolean reserveCorruptedProcessClose(long processId) {
    // Reservation and normal attachment share this short monitor. The database close runs after
    // this method returns, so no persistence or process lifecycle call occurs under the monitor.
    if (optimizingProcess != null) {
      if (optimizingProcess.getProcessId() == processId) {
        return false;
      }
      throw new OptimizingOwnerConflictException(
          "reserve corrupted process close",
          getTableIdentifier(),
          processId,
          optimizingProcess.getProcessId());
    }
    if (corruptedProcessCloseReservation != null) {
      throw new IllegalStateException("Another corrupted process closure is already reserved");
    }
    corruptedProcessCloseReservation = processId;
    return true;
  }

  public synchronized void releaseCorruptedProcessClose(long processId) {
    if (Objects.equals(corruptedProcessCloseReservation, processId)) {
      corruptedProcessCloseReservation = null;
    }
  }

  @Override
  public void registerMetric(MetricRegistry metricRegistry) {
    this.optimizingMetrics.register(metricRegistry);
    this.orphanFilesCleaningMetrics.register(metricRegistry);
    this.tableSummaryMetrics.register(metricRegistry);
  }

  public TableOrphanFilesCleaningMetrics getOrphanFilesCleaningMetrics() {
    return orphanFilesCleaningMetrics;
  }

  @Override
  public long getFullRetryNotBefore() {
    return store().getState(OPTIMIZING_STATE_KEY).getFullRetryNotBefore();
  }

  public void completeSkippedFull(
      long processId, FullCompactionCompletion.Decision decision, Map<String, String> summary) {
    completeSkippedFull(processId, decision, summary, TableActionClass.REWRITE_DATA);
  }

  public void completeSkippedFull(
      long processId,
      FullCompactionCompletion.Decision decision,
      Map<String, String> summary,
      @Nullable TableActionClass actionClass) {
    if (!OptimizingProjectionPolicy.allowOptimizingWatermarkUpdate(actionClass)
        || !OptimizingProjectionPolicy.allowStatusProjection(actionClass)) {
      return;
    }
    if (!(store() instanceof DefaultTableRuntimeStore)) {
      throw new IllegalStateException("FULL skip requires a persisted runtime");
    }
    store()
        .synchronizedInvoke(
            () -> {
              new FullCompactionCompletion()
                  .complete((DefaultTableRuntimeStore) store(), processId, decision, summary);
              if (getProcessId() == 0L) {
                invalidateCurrentAnalysisKey();
              }
            });
  }

  public long getCurrentSnapshotId() {
    return store().getState(OPTIMIZING_STATE_KEY).getCurrentSnapshotId();
  }

  public long getCurrentChangeSnapshotId() {
    return store().getState(OPTIMIZING_STATE_KEY).getCurrentChangeSnapshotId();
  }

  public long getLastPlanTime() {
    return lastPlanTime;
  }

  public void setLastPlanTime(long lastPlanTime) {
    this.lastPlanTime = lastPlanTime;
  }

  public long getLatestRefreshInterval() {
    return latestRefreshInterval;
  }

  public void setLatestRefreshInterval(long latestRefreshInterval) {
    this.latestRefreshInterval = latestRefreshInterval;
  }

  public boolean getLatestEvaluatedNeedOptimizing() {
    return this.latestEvaluatedNeedOptimizing;
  }

  public void setLatestEvaluatedNeedOptimizing(boolean latestEvaluatedNeedOptimizing) {
    this.latestEvaluatedNeedOptimizing = latestEvaluatedNeedOptimizing;
  }

  public OptimizingStatus getOptimizingStatus() {
    return OptimizingStatus.ofCode(getStatusCode());
  }

  /** @return a defensive snapshot of the current persisted table summary, if available. */
  public TableSummary getCurrentTableSummary() {
    return store() instanceof DefaultTableRuntimeStore
        ? ((DefaultTableRuntimeStore) store()).getTableSummary()
        : null;
  }

  /**
   * Notify the optimizing metrics after a status-code update has been committed to the store.
   * Invoked from the store's status-change handler callback; no-op when the committed update didn't
   * actually change the status.
   *
   * @param originalStatus the status before the committed update.
   */
  void onStatusPersisted(OptimizingStatus originalStatus) {
    OptimizingStatus currentStatus = getOptimizingStatus();
    if (currentStatus == null || currentStatus == originalStatus) {
      return;
    }
    TableRuntimeStore store = store();
    long updateTime =
        store instanceof DefaultTableRuntimeStore
            ? ((DefaultTableRuntimeStore) store).getStatusCodeUpdateTime()
            : System.currentTimeMillis();
    optimizingMetrics.statusChanged(currentStatus, updateTime);
  }

  public long getLastMajorOptimizingTime() {
    return store().getState(OPTIMIZING_STATE_KEY).getLastMajorOptimizingTime();
  }

  public long getLastFullOptimizingTime() {
    return store().getState(OPTIMIZING_STATE_KEY).getLastFullOptimizingTime();
  }

  public long getLastMinorOptimizingTime() {
    return store().getState(OPTIMIZING_STATE_KEY).getLastMinorOptimizingTime();
  }

  public long getLastOptimizedChangeSnapshotId() {
    return store().getState(OPTIMIZING_STATE_KEY).getLastOptimizedChangeSnapshotId();
  }

  @Override
  public long getLastOptimizedSnapshotId() {
    return store().getState(OPTIMIZING_STATE_KEY).getLastOptimizedSnapshotId();
  }

  public void setMaxInputSizePerThreadResolver(
      java.util.function.ToLongFunction<String> maxInputSizePerThreadResolver) {
    this.maxInputSizePerThreadResolver = maxInputSizePerThreadResolver;
  }

  @Override
  public long getMaxInputSizePerThread() {
    java.util.function.ToLongFunction<String> resolver = this.maxInputSizePerThreadResolver;
    if (resolver != null) {
      return resolver.applyAsLong(getGroupName());
    }
    return org.apache.amoro.OptimizerProperties.MAX_INPUT_FILE_SIZE_PER_THREAD_DEFAULT;
  }

  public OptimizingConfig getOptimizingConfig() {
    return getTableConfiguration().getOptimizingConfig();
  }

  public FormatPendingInput getPendingInput() {
    return store().getState(pendingInputKey);
  }

  /** Returns the latest scan-free analysis key observed during {@link #refresh(AmoroTable)}. */
  public Optional<TableAnalysisKey> getCurrentAnalysisKey() {
    return Optional.ofNullable(currentAnalysisKey);
  }

  /**
   * Atomically consumes the in-memory analysis when it belongs to the requested planning key. Every
   * call consumes the one-shot slot; any key mismatch drops the consumed object.
   */
  public Optional<FormatTableAnalysis> takeTableAnalysis(TableAnalysisKey expectedKey) {
    Objects.requireNonNull(expectedKey, "Expected analysis key must not be null");
    FormatTableAnalysis analysis = tableAnalysisSlot.getAndSet(null);
    if (analysis == null
        || currentAnalysisKey == null
        || !expectedKey.equals(currentAnalysisKey)
        || !expectedKey.equals(analysis.key())) {
      return Optional.empty();
    }
    return Optional.of(analysis);
  }

  /** Shares the per-table scan budget with background historical health evaluation. */
  boolean runHealthComparison(Runnable work) {
    if (!healthEvaluationLock.tryLock()) {
      return false;
    }
    try {
      work.run();
      return true;
    } finally {
      healthEvaluationLock.unlock();
    }
  }

  /** Returns the format health result produced during this runtime process, if any. */
  public Optional<RuntimeHealthSnapshot> getRuntimeHealthSnapshot() {
    return runtimeHealthState.snapshot(currentAnalysisKey);
  }

  /**
   * Writes a planner fallback analysis only when its key is still the runtime's current key.
   *
   * @return true if the summary was persisted
   */
  public boolean updateTableSummaryIfCurrent(FormatTableAnalysis analysis) {
    return updateTableSummaryIfCurrent(analysis, false);
  }

  public boolean updateTableSummaryIfCurrent(
      FormatTableAnalysis analysis, @Nullable TableActionClass actionClass) {
    return OptimizingProjectionPolicy.allowPendingAndMetricsUpdate(actionClass)
        && updateTableSummaryIfCurrent(analysis, false);
  }

  /**
   * Re-checks the table's metadata-only key after a planner fallback scan, then persists the
   * analysis only if that freshly observed key is still identical.
   */
  public boolean updateTableSummaryIfCurrent(AmoroTable<?> table, FormatTableAnalysis analysis) {
    Objects.requireNonNull(table, "Table must not be null");
    refreshCurrentAnalysisKey(table);
    return updateTableSummaryIfCurrent(analysis, false);
  }

  public boolean updateTableSummaryIfCurrent(
      AmoroTable<?> table, FormatTableAnalysis analysis, @Nullable TableActionClass actionClass) {
    if (!OptimizingProjectionPolicy.allowPendingAndMetricsUpdate(actionClass)) {
      return false;
    }
    return updateTableSummaryIfCurrent(table, analysis);
  }

  private boolean updateTableSummaryIfCurrent(
      FormatTableAnalysis analysis, boolean clearPendingSummary) {
    Objects.requireNonNull(analysis, "Table analysis must not be null");
    verifyAnalysis(analysis);
    AtomicBoolean updated = new AtomicBoolean(false);
    store()
        .synchronizedInvoke(
            () -> {
              if (!Objects.equals(currentAnalysisKey, analysis.key())) {
                return;
              }
              if (tableSummaryChanged(
                  getCurrentTableSummary(),
                  analysis.pendingInput(),
                  analysis.healthDetails(),
                  clearPendingSummary)) {
                persistFullTableSummary(
                    analysis.pendingInput(), analysis.healthDetails(), clearPendingSummary);
              }
              if (recordRuntimeHealth(analysis)) {
                refreshSummaryMetrics(analysis.pendingInput(), analysis);
              }
              updated.set(true);
            });
    return updated.get();
  }

  /** Clears the current key and any unconsumed structural facts. */
  public void invalidateCurrentAnalysisKey() {
    store()
        .synchronizedInvoke(
            () -> {
              currentAnalysisKey = null;
              evaluationDeadline = null;
              clearTableAnalysis();
            });
  }

  /** Returns whether the current key has no deterministic in-process result and needs one scan. */
  public boolean shouldEvaluateCurrentAnalysis() {
    TableAnalysisKey key = currentAnalysisKey;
    if (key == null) {
      return false;
    }
    return runtimeHealthState.shouldEvaluate(key);
  }

  /** Planning-only changes need fresh decisions without invalidating structural health. */
  public boolean shouldEvaluateCurrentPlanningAnalysis() {
    return shouldEvaluateCurrentPlanningAnalysis(System.currentTimeMillis());
  }

  boolean shouldEvaluateCurrentPlanningAnalysis(long now) {
    return needsPlanningAnalysis() || isEvaluationDeadlineDue(now);
  }

  private boolean needsPlanningAnalysis() {
    TableAnalysisKey key = currentAnalysisKey;
    // Source:
    // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/operation/BaseAppendFileStoreWrite.java#L187-L222
    // Native rewriting does not schedule AMS work. Publishing health during PLANNING must
    // not consume a newer demand key. Retry it once idle, without polling busy tables or
    // bypassing health-scan failure backoff. No persistent state or new timer is needed.
    return key != null
        && (runtimeHealthState.shouldEvaluateAnalysis(key)
            || (isIdle()
                && key.equals(deferredPlanningKey)
                && runtimeHealthState.hasSuccessfulAnalysis(key)));
  }

  public boolean hasPlanningRetryForCurrentAnalysis() {
    RuntimeEvaluationDeadline deadline = planningRetryDeadline;
    return deadline != null && deadline.matchesKey(currentAnalysisKey);
  }

  private boolean isEvaluationDeadlineDue(long now) {
    if (evaluationDeadline == null && planningRetryDeadline == null) {
      return false;
    }
    AtomicBoolean due = new AtomicBoolean(false);
    store()
        .synchronizedInvoke(
            () -> {
              RuntimeEvaluationDeadline retry = planningRetryDeadline;
              if (retry != null
                  && retry.matchesKey(currentAnalysisKey)
                  && getOptimizingConfig().isEnabled()) {
                if (getProcessId() == 0L
                    && (isIdle() || getOptimizingStatus() == OptimizingStatus.PENDING)) {
                  due.set(retry.isDue(now));
                }
                return;
              }
              if (evaluationDeadline == null) {
                return;
              }
              if (currentAnalysisKey == null
                  || !isIdle()
                  || !getOptimizingConfig().isEnabled()
                  || !evaluationDeadline.matches(
                      currentAnalysisKey, getLastMinorOptimizingTime(), getLastPlanTime())
                  || getProcessId() != 0L) {
                evaluationDeadline = null;
                return;
              }
              // A timer must not bypass a failed scan's existing retry backoff.
              due.set(
                  runtimeHealthState.hasSuccessfulAnalysis(currentAnalysisKey)
                      && evaluationDeadline.isDue(now));
            });
    return due.get();
  }

  // ---- OptimizationContext implementation ----

  @Override
  public boolean isIdle() {
    return getOptimizingStatus() == OptimizingStatus.IDLE;
  }

  @Override
  public void updateNonMaintainedSnapshotTime(long timestampMillis) {
    optimizingMetrics.nonMaintainedSnapshotTime(timestampMillis);
  }

  @Override
  public void updateLastOptimizingSnapshotTime(long timestampMillis) {
    optimizingMetrics.lastOptimizingSnapshotTime(timestampMillis);
  }

  public void updateLastOptimizingSnapshotTime(
      long timestampMillis, @Nullable TableActionClass actionClass) {
    if (OptimizingProjectionPolicy.allowOptimizingWatermarkUpdate(actionClass)) {
      updateLastOptimizingSnapshotTime(timestampMillis);
    }
  }

  /**
   * Evaluate pending input and transition state if necessary.
   *
   * <p>Called by {@code TableRuntimeRefreshExecutor} when a snapshot change is detected. Uses
   * {@link AmoroTable#evaluatePendingInput} for format-specific evaluation. Each format's
   * AmoroTable implementation provides its own evaluation logic.
   *
   * @param table the current AmoroTable for evaluation
   * @param maxPendingPartitions max partitions to scan when evaluating pending input
   * @return true if optimizing demand exists, false otherwise
   */
  public boolean evaluatePendingInputAndTransition(AmoroTable<?> table, int maxPendingPartitions) {
    return evaluatePendingInputAndTransition(table, maxPendingPartitions, false);
  }

  /**
   * Evaluate pending input and optionally bypass format scheduling shortcuts when the persisted
   * health result for the current analysis key is absent or stale.
   */
  public boolean evaluatePendingInputAndTransition(
      AmoroTable<?> table, int maxPendingPartitions, boolean forceHealthEvaluation) {
    if (!healthSupport.enabled()) {
      return evaluatePendingInputAndTransitionInternal(
          table, maxPendingPartitions, forceHealthEvaluation);
    }
    // A refresh already in flight owns this pass; the normal scheduler retries the latest input.
    if (!healthEvaluationLock.tryLock()) {
      return !isIdle();
    }
    healthAttempt.set(runtimeHealthState.beginAttempt());
    TableAnalysisKey attemptedKey = currentAnalysisKey;
    try {
      return evaluatePendingInputAndTransitionInternal(
          table, maxPendingPartitions, forceHealthEvaluation);
    } catch (RuntimeException failure) {
      runtimeHealthState.fail(attemptedKey, healthAttempt.get());
      throw failure;
    } finally {
      healthAttempt.remove();
      healthEvaluationLock.unlock();
    }
  }

  private boolean evaluatePendingInputAndTransitionInternal(
      AmoroTable<?> table, int maxPendingPartitions, boolean forceHealthEvaluation) {
    TableAnalysisKey expectedKey = currentAnalysisKey;
    OptimizingConfig config = getOptimizingConfig();
    Map<String, String> refreshableConfig =
        table.supportsPendingInputRefresh() ? new HashMap<>(getTableConfig()) : null;
    long evaluationPlanTime = getLastPlanTime();
    long evaluationMinorTime = getLastMinorOptimizingTime();

    if (!config.isEnabled() && !config.isTableSummaryEnabled()) {
      if (refreshableConfig != null) {
        return applyRefreshableEvaluation(
            Optional.empty(), refreshableConfig, evaluationPlanTime, evaluationMinorTime);
      }
      clearTableAnalysis();
      clearPendingSummary();
      return false;
    }

    Optional<PendingInputResult> result;
    try {
      result =
          forceHealthEvaluation
              ? table.evaluatePendingInput(this, maxPendingPartitions, true)
              : table.evaluatePendingInput(this, maxPendingPartitions);
    } catch (Throwable throwable) {
      clearTableAnalysis();
      throw throwable;
    }
    if (!result.isPresent()) {
      if (refreshableConfig != null) {
        return applyRefreshableEvaluation(
            result, refreshableConfig, evaluationPlanTime, evaluationMinorTime);
      }
      clearTableAnalysis();
      boolean idle = isIdle();
      if (config.isEnabled() && idle) {
        optimizingNotNecessary();
      } else if (!config.isEnabled()) {
        clearPendingSummary();
      }
      return !idle;
    }

    PendingInputResult evalResult = result.get();
    Optional<FormatTableAnalysis> tableAnalysis = evalResult.tableAnalysis();
    try {
      tableAnalysis.ifPresent(this::verifyAnalysis);
    } catch (Throwable throwable) {
      clearTableAnalysis();
      throw throwable;
    }

    if (expectedKey != null) {
      refreshCurrentAnalysisKey(table);
      if (!tableAnalysis.isPresent()
          || !Objects.equals(expectedKey, currentAnalysisKey)
          || !expectedKey.equals(tableAnalysis.get().key())) {
        // Keep a complete scanned snapshot as historical display data, never as planner input.
        // A clock/config transition may make the result equal the NEW current key although
        // this attempt began with the old key. Recording it would consume planning demand
        // without ever applying pending input. Keep the previous health until the next pass.
        tableAnalysis
            .filter(analysis -> !analysis.key().equals(currentAnalysisKey))
            .ifPresent(this::recordRuntimeHealth);
        clearTableAnalysis();
        return !isIdle();
      }
    }
    if (tableAnalysis.isPresent() && healthSupport.enabled() && currentAnalysisKey == null) {
      clearTableAnalysis();
      return !isIdle();
    }

    if (refreshableConfig != null) {
      return applyRefreshableEvaluation(
          result, refreshableConfig, evaluationPlanTime, evaluationMinorTime);
    }

    if (!config.isEnabled()) {
      persistEvaluationSummaryAndClear(evalResult, true);
      return false;
    }

    if (!isIdle()) {
      persistEvaluationSummaryAndClear(evalResult);
      return true;
    }

    if (evalResult.optimizingNecessary()) {
      return transitionToPending(evalResult);
    } else {
      persistEvaluationSummaryAndClear(evalResult);
      optimizingNotNecessary();
      return false;
    }
  }

  /**
   * Recheck state after scanning so refresh cannot revoke a concurrently planned or running
   * process.
   */
  private boolean applyRefreshableEvaluation(
      Optional<PendingInputResult> result,
      Map<String, String> evaluatedConfig,
      long evaluatedPlanTime,
      long evaluatedMinorTime) {
    AtomicBoolean necessary = new AtomicBoolean(!isIdle());
    store()
        .synchronizedInvoke(
            () -> {
              OptimizingStatus status = getOptimizingStatus();
              if (!evaluatedConfig.equals(getTableConfig())
                  || (result.isPresent()
                      && !analysisMatchesCurrentOrLegacy(
                          result.get().tableAnalysis().orElse(null)))) {
                return;
              }
              PendingInputResult evaluation = result.orElse(null);
              boolean planningRetry =
                  evaluation != null
                      && evaluation.planningRetry()
                      && getOptimizingConfig().isEnabled();
              planningRetryDeadline =
                  planningRetry
                      ? RuntimeEvaluationDeadline.planningRetry(
                          evaluation.tableAnalysis().get().key(), evaluation.nextEvaluationTime())
                      : null;
              if (planningRetry) {
                deferredPlanningKey = null;
              }
              if ((status != OptimizingStatus.IDLE && status != OptimizingStatus.PENDING)
                  || getProcessId() != 0L
                  || evaluatedPlanTime != getLastPlanTime()) {
                // Process state only blocks demand changes; health facts for the same analysis key
                // use the existing publication path.
                result.ifPresent(this::persistEvaluationSummaryAndClear);
                result
                    .filter(PendingInputResult::optimizingNecessary)
                    .flatMap(PendingInputResult::tableAnalysis)
                    .ifPresent(analysis -> deferredPlanningKey = analysis.key());
                return;
              }
              if (evaluation != null) {
                if (getOptimizingConfig().isEnabled() && evaluation.optimizingNecessary()) {
                  necessary.set(transitionToPending(evaluation, true));
                  return;
                }
                persistEvaluationSummaryAndClear(evaluation, true);
              }
              clearTableAnalysis();
              store()
                  .begin()
                  .updateState(pendingInputKey, ignored -> pendingInputKey.getDefaultValue())
                  .updateState(
                      OPTIMIZING_STATE_KEY,
                      state -> {
                        if (getOptimizingConfig().isEnabled() && !planningRetry) {
                          state.setLastOptimizedSnapshotId(state.getCurrentSnapshotId());
                          state.setLastOptimizedChangeSnapshotId(
                              state.getCurrentChangeSnapshotId());
                        }
                        return state;
                      })
                  .updateTableSummary(
                      summary -> {
                        summary.setPendingFileSize(0L);
                        summary.setPendingFileCount(0);
                      })
                  .updateStatusCode(ignored -> OptimizingStatus.IDLE.getCode())
                  .commit();
              deferredPlanningKey = null;
              evaluationDeadline = null;
              if (!planningRetry
                  && getOptimizingConfig().isEnabled()
                  && result.isPresent()
                  && !result.get().optimizingNecessary()
                  && result.get().nextEvaluationTime() > 0L
                  && result.get().tableAnalysis().isPresent()
                  && evaluatedMinorTime == getLastMinorOptimizingTime()) {
                evaluationDeadline =
                    new RuntimeEvaluationDeadline(
                        result.get().tableAnalysis().get().key(),
                        result.get().nextEvaluationTime(),
                        evaluatedMinorTime,
                        evaluatedPlanTime);
              }
              necessary.set(false);
            });
    return necessary.get();
  }

  private volatile boolean managedLifecycle;
  private volatile long managedProcessId = -1L;
  private volatile Runnable managedRefresh = () -> {};

  public void bindManagedRefresh(Runnable refresh) {
    this.managedRefresh = refresh;
  }

  private volatile Runnable managedEvaluation = () -> {};
  private volatile LongPredicate managedEvaluationAwait =
      ignored -> {
        managedEvaluation.run();
        return false;
      };
  private Runnable managedDrop = () -> {};
  private volatile boolean disposed;

  public void bindManagedDrop(Runnable afterDrop) {
    Runnable action = afterDrop == null ? () -> {} : afterDrop;
    boolean runNow;
    synchronized (this) {
      runNow = disposed;
      managedDrop = runNow ? () -> {} : action;
    }
    if (runNow) {
      action.run();
    }
  }

  public void refreshManagedLifecycle() {
    managedRefresh.run();
  }

  public void bindManagedEvaluation(Runnable evaluation) {
    managedEvaluation = evaluation;
    managedEvaluationAwait =
        ignored -> {
          evaluation.run();
          return false;
        };
  }

  public void bindManagedEvaluation(Runnable evaluation, LongPredicate evaluationAwait) {
    managedEvaluation = evaluation;
    managedEvaluationAwait = evaluationAwait;
  }

  public void requestManagedEvaluation() {
    managedEvaluation.run();
  }

  public boolean requestManagedEvaluationAndAwait(long timeoutMillis) {
    return managedEvaluationAwait.test(timeoutMillis);
  }

  public boolean isManagedEvaluationDeadlineDue() {
    return isEvaluationDeadlineDue(System.currentTimeMillis());
  }

  public void enableManagedLifecycle() {
    managedLifecycle = true;
  }

  public boolean hasManagedLifecycle() {
    return managedLifecycle;
  }

  /** The lifecycle publisher calls this only after the owning transaction commits. */
  public synchronized void publishManagedProcess(OptimizingProcess process) {
    optimizingProcess = process;
    if (process != null) {
      managedProcessId = process.getProcessId();
    }
    quotaVisibility = resolveQuotaVisibility(process);
  }

  /** Publishes a managed process along with explicit action-class quota visibility. */
  public synchronized void publishManagedProcess(
      OptimizingProcess process, @Nullable TableActionClass actionClass) {
    optimizingProcess = process;
    if (process != null) {
      managedProcessId = process.getProcessId();
    }
    quotaVisibility =
        process == null
            ? null
            : new QuotaVisibility(
                process, OptimizingProjectionPolicy.allowUserVisibleQuotaPublication(actionClass));
  }

  /** Projects the durable managed process id even while no live attempt handle is mounted. */
  public void publishManagedProcessId(long processId) {
    managedProcessId = processId;
  }

  /**
   * Updates a runtime-owned state in the caller's fenced transaction. The updater must only
   * transform the supplied value. The committed projection is published after the row unlocks.
   */
  public <T> void writeManagedState(
      NestedSqlSession session, StateKey<T> key, Function<T, T> updater) {
    ((DefaultTableRuntimeStore) store()).writeManagedState(session, key, updater);
  }

  /** Persists the legacy history projection while the controller holds the runtime row fence. */
  public void persistManagedCompletion(
      NestedSqlSession session,
      long processId,
      OptimizingType type,
      long planTime,
      long targetSnapshot,
      long targetChangeSnapshot,
      boolean success,
      long staleSkippedAt) {
    persistManagedCompletion(
        session,
        processId,
        TableActionClass.REWRITE_DATA,
        type,
        planTime,
        targetSnapshot,
        targetChangeSnapshot,
        success,
        staleSkippedAt);
  }

  /**
   * Persists optimizing history and pending projections only when permitted by {@link
   * OptimizingProjectionPolicy}.
   */
  public void persistManagedCompletion(
      NestedSqlSession session,
      long processId,
      @Nullable TableActionClass actionClass,
      @Nullable OptimizingType type,
      long planTime,
      long targetSnapshot,
      long targetChangeSnapshot,
      boolean success,
      long staleSkippedAt) {
    boolean allowWatermark = OptimizingProjectionPolicy.allowOptimizingWatermarkUpdate(actionClass);
    boolean allowPendingAndMetrics =
        OptimizingProjectionPolicy.allowPendingAndMetricsUpdate(actionClass);
    if (!allowWatermark && !allowPendingAndMetrics) {
      return;
    }
    TableRuntimeMapper mapper = getMapper(session, TableRuntimeMapper.class);
    long tableId = getTableIdentifier().getId();
    DefaultTableRuntimeStore runtimeStore = (DefaultTableRuntimeStore) store();
    if (allowWatermark) {
      TableRuntimeState state = mapper.getCurrentState(tableId, OPTIMIZING_STATE_KEY.getKey());
      if (state == null) {
        return;
      }
      TableRuntimeOptimizingState optimizing =
          OPTIMIZING_STATE_KEY.deserialize(state.getStateValue());
      if (staleSkippedAt > 0L) {
        FullCompactionCompletion.advanceRetry(
            optimizing,
            processId,
            new FullCompactionCompletion.Decision(
                staleSkippedAt,
                getOptimizingConfig().getFullSkipRetryInitialDelayMs(),
                getOptimizingConfig().getFullSkipRetryMaxDelayMs()));
      } else {
        recordCompletion(optimizing, type, planTime, targetSnapshot, targetChangeSnapshot, success);
      }
      runtimeStore.persistManagedState(
          session, mapper, state, OPTIMIZING_STATE_KEY.serialize(optimizing));
      TableRuntimeState owner = mapper.getCurrentState(tableId, PROCESS_ID_KEY.getKey());
      if (owner != null && Long.toString(processId).equals(owner.getStateValue())) {
        runtimeStore.persistManagedState(session, mapper, owner, "0");
      }
    }
    if (allowPendingAndMetrics) {
      TableRuntimeState pending = mapper.getCurrentState(tableId, pendingInputKey.getKey());
      if (pending != null) {
        String empty = pendingInputKey.serialize(pendingInputKey.getDefaultValue());
        if (!Objects.equals(pending.getStateValue(), empty)) {
          runtimeStore.persistManagedState(session, mapper, pending, empty);
        }
      }
      NestedSqlSession.registerAfterCommit(
          () -> {
            invalidateCurrentAnalysisKey();
            if (type != null) {
              optimizingMetrics.processComplete(type, success, planTime);
            }
          });
    }
  }

  public long shardEpoch() {
    return store() instanceof DefaultTableRuntimeStore
        ? ((DefaultTableRuntimeStore) store()).shardEpoch()
        : 0L;
  }

  public long getProcessId() {
    OptimizingProcess active = optimizingProcess;
    if (active != null) {
      return active.getProcessId();
    }
    if (managedLifecycle && managedProcessId >= 0L) {
      return managedProcessId;
    }
    TableRuntimeStore runtimeStore = store();
    Long processId =
        runtimeStore instanceof DefaultTableRuntimeStore
            ? ((DefaultTableRuntimeStore) runtimeStore).getCommittedState(PROCESS_ID_KEY)
            : runtimeStore.getState(PROCESS_ID_KEY);
    return processId == null ? 0L : processId;
  }

  public boolean tryAcquireProcessOwner(long processId) {
    return compareAndSetProcessOwner(0L, processId);
  }

  public boolean tryReleaseProcessOwner(long processId) {
    return compareAndSetProcessOwner(processId, 0L);
  }

  public boolean normalizeProcessOwner(long processId) {
    return compareAndSetProcessOwner(processId, 0L);
  }

  private boolean compareAndSetProcessOwner(long expected, long next) {
    long tableId = getTableIdentifier().getId();
    String key = PROCESS_ID_KEY.getKey();
    return updateAs(
            TableRuntimeMapper.class,
            mapper -> {
              TableRuntimeState current = mapper.getState(tableId, key);
              if (current == null || current.getStateValue() == null) {
                return expected == 0L && next == 0L ? 1 : 0;
              }
              if (!String.valueOf(expected).equals(current.getStateValue())
                  || mapper.setStateValueIfVersion(
                          tableId, key, current.getStateVersion(), String.valueOf(next))
                      != 1) {
                return 0;
              }
              if (store() instanceof DefaultTableRuntimeStore) {
                TableRuntimeState committed = new TableRuntimeState();
                committed.setTableId(tableId);
                committed.setStateId(current.getStateId());
                committed.setStateKey(key);
                committed.setStateValue(String.valueOf(next));
                committed.setStateVersion(current.getStateVersion() + 1);
                NestedSqlSession.registerAfterCommit(
                    () -> ((DefaultTableRuntimeStore) store()).publishCommittedState(committed));
              }
              return 1;
            })
        == 1L;
  }

  public OptimizingProcess getOptimizingProcess() {
    return optimizingProcess;
  }

  public synchronized void detachOptimizingProcess(OptimizingProcess process) {
    if (optimizingProcess == process) {
      optimizingProcess = null;
      quotaVisibility = null;
    }
  }

  public void addTaskQuota(TaskRuntime.TaskQuota taskQuota) {
    addTaskQuota(taskQuota, TableActionClass.REWRITE_DATA);
  }

  public void addTaskQuota(
      TaskRuntime.TaskQuota taskQuota, @Nullable TableActionClass actionClass) {
    if (!OptimizingProjectionPolicy.allowUserVisibleQuotaPublication(actionClass)) {
      return;
    }
    doAsIgnoreError(OptimizingProcessMapper.class, mapper -> mapper.insertTaskQuota(taskQuota));
    publishTaskQuota(taskQuota, actionClass);
  }

  public void publishTaskQuota(TaskRuntime.TaskQuota taskQuota) {
    publishTaskQuota(taskQuota, TableActionClass.REWRITE_DATA);
  }

  public void publishTaskQuota(
      TaskRuntime.TaskQuota taskQuota, @Nullable TableActionClass actionClass) {
    if (!OptimizingProjectionPolicy.allowUserVisibleQuotaPublication(actionClass)) {
      return;
    }
    taskQuotas.add(taskQuota);
    long validTime = System.currentTimeMillis() - AmoroServiceConstants.QUOTA_LOOK_BACK_TIME;
    this.taskQuotas.removeIf(task -> task.checkExpired(validTime));
  }

  /**
   * TODO: this is not final solution
   *
   * @param startTimeMills
   */
  public void resetTaskQuotas(long startTimeMills) {
    store()
        .synchronizedInvoke(
            () -> {
              long minProcessId = SnowflakeIdGenerator.getMinSnowflakeId(startTimeMills);
              taskQuotas.clear();
              taskQuotas.addAll(
                  getAs(
                      OptimizingProcessMapper.class,
                      mapper ->
                          mapper.selectTaskQuotasByTime(
                              getTableIdentifier().getId(), minProcessId)));
            });
  }

  public double calculateQuotaOccupy() {
    return calculateQuotaOccupy(this::getThreadCount);
  }

  /** Calculates quota using a lazily supplied resource count for this scheduling round. */
  public double calculateQuotaOccupy(IntSupplier threadCount) {
    double targetQuota = getOptimizingConfig().getTargetQuota();
    int targetQuotaLimit =
        targetQuota > 1 ? (int) targetQuota : (int) Math.ceil(targetQuota * threadCount.getAsInt());
    return (double) getQuotaTime() / AmoroServiceConstants.QUOTA_LOOK_BACK_TIME / targetQuotaLimit;
  }

  public boolean isAllowPartialCommit() {
    return getOptimizingConfig().isAllowPartialCommit();
  }

  public void setPendingInput(FormatPendingInput pendingInput) {
    setPendingInput(pendingInput, TableActionClass.REWRITE_DATA);
  }

  public void setPendingInput(
      FormatPendingInput pendingInput, @Nullable TableActionClass actionClass) {
    if (!OptimizingProjectionPolicy.allowPendingAndMetricsUpdate(actionClass)) {
      return;
    }
    TableRuntimeOperation operation =
        store()
            .begin()
            .updateState(pendingInputKey, i -> pendingInput)
            .updateTableSummary(
                summary -> {
                  summary.setTotalFileSize(pendingInput.getTotalFileSize());
                  summary.setTotalFileCount(pendingInput.getTotalFileCount());
                  summary.setPendingFileSize(pendingInput.getTotalFileSize());
                  summary.setPendingFileCount(pendingInput.getTotalFileCount());
                });
    if (OptimizingProjectionPolicy.allowStatusProjection(actionClass)) {
      operation.updateStatusCode(
          code -> {
            if (code == OptimizingStatus.IDLE.getCode()) {
              LOG.info(
                  "{} status changed from idle to pending with pendingInput {}",
                  getTableIdentifier(),
                  pendingInput);
              return OptimizingStatus.PENDING.getCode();
            }
            return code;
          });
    }
    operation.commit();
  }

  public void setTableSummary(FormatPendingInput tableSummary) {
    persistFullTableSummary(tableSummary, null);
    tableSummaryMetrics.refresh(tableSummary);
  }

  public DefaultTableRuntime refresh(AmoroTable<?> table) {
    Map<String, String> tableConfig = table.properties();
    TableConfiguration newConfiguration = TableConfigurations.parseTableConfig(tableConfig);
    String newGroupName = newConfiguration.getOptimizingConfig().getOptimizerGroup();

    AtomicBoolean groupChanged = new AtomicBoolean();
    AtomicReference<OptimizingProcess> previousProcess = new AtomicReference<>();
    store()
        .synchronizedInvoke(
            () -> {
              String oldGroupName = getGroupName();
              TableRuntimeOptimizingState snapshots = store().getState(OPTIMIZING_STATE_KEY);
              boolean snapshotsChanged = refreshSnapshots(table, snapshots);
              groupChanged.set(!Objects.equals(oldGroupName, newGroupName));
              if (groupChanged.get()) {
                previousProcess.set(getOptimizingProcess());
              }
              if (snapshotsChanged
                  || groupChanged.get()
                  || !Objects.equals(store().getTableConfig(), tableConfig)) {
                TableRuntimeOperation operation =
                    store()
                        .begin()
                        .updateTableConfig(
                            config -> {
                              config.clear();
                              config.putAll(tableConfig);
                            })
                        .updateGroup(g -> newGroupName);
                if (snapshotsChanged) {
                  // A managed completion may have advanced history since the snapshot probe.
                  operation.updateState(
                      OPTIMIZING_STATE_KEY,
                      latest -> {
                        latest.setCurrentSnapshotId(snapshots.getCurrentSnapshotId());
                        latest.setCurrentChangeSnapshotId(snapshots.getCurrentChangeSnapshotId());
                        return latest;
                      });
                }
                operation.commit();
              }
              NestedSqlSession.registerAfterCommit(() -> refreshCurrentAnalysisKey(table));
            });
    if (groupChanged.get()) {
      NestedSqlSession.registerAfterCommit(
          () -> {
            if (Objects.equals(getGroupName(), newGroupName)) {
              optimizingMetrics.optimizerGroupChanged(newGroupName);
              OptimizingProcess oldProcess = previousProcess.get();
              if (!managedLifecycle && oldProcess != null && oldProcess == getOptimizingProcess()) {
                oldProcess.close(false);
              }
            }
          });
    }
    if (managedLifecycle) {
      NestedSqlSession.registerAfterCommit(this::refreshManagedLifecycle);
    }
    return this;
  }

  public void beginPlanning() {
    beginPlanning(TableActionClass.REWRITE_DATA);
  }

  public void beginPlanning(@Nullable TableActionClass actionClass) {
    if (!OptimizingProjectionPolicy.allowStatusProjection(actionClass)) {
      return;
    }
    store().begin().updateStatusCode(code -> OptimizingStatus.PLANNING.getCode()).commit();
  }

  public void planFailed() {
    planFailed(TableActionClass.REWRITE_DATA);
  }

  public void planFailed(@Nullable TableActionClass actionClass) {
    if (!OptimizingProjectionPolicy.allowStatusProjection(actionClass)) {
      return;
    }
    clearTableAnalysis();
    store().begin().updateStatusCode(code -> OptimizingStatus.PENDING.getCode()).commit();
  }

  public void beginProcess(OptimizingProcess optimizingProcess) {
    beginProcess(optimizingProcess, TableActionClass.REWRITE_DATA);
  }

  public void beginProcess(
      OptimizingProcess optimizingProcess, @Nullable TableActionClass actionClass) {
    if (!OptimizingProjectionPolicy.allowStatusProjection(actionClass)) {
      return;
    }
    clearTableAnalysis();
    Objects.requireNonNull(optimizingProcess, "optimizingProcess is null when beginning process");
    if (!tryAcquireProcessOwner(optimizingProcess.getProcessId())) {
      throw new OptimizingOwnerConflictException(
          "acquire", getTableIdentifier(), optimizingProcess.getProcessId(), getProcessId());
    }
    if (attachOptimizingProcessIfAbsent(optimizingProcess) != optimizingProcess) {
      throw new OptimizingOwnerConflictException(
          "publish",
          getTableIdentifier(),
          optimizingProcess.getProcessId(),
          this.optimizingProcess.getProcessId());
    }

    TableRuntimeOperation operation =
        store()
            .begin()
            .updateStatusCode(
                code ->
                    OptimizingStatus.ofOptimizingType(optimizingProcess.getOptimizingType())
                        .getCode());
    if (OptimizingProjectionPolicy.allowPendingAndMetricsUpdate(actionClass)) {
      operation.updateState(pendingInputKey, any -> pendingInputKey.getDefaultValue());
    }
    operation.commit();
  }

  public void completeProcess(boolean success) {
    completeProcess(success, TableActionClass.REWRITE_DATA);
  }

  public void completeProcess(boolean success, @Nullable TableActionClass actionClass) {
    if (!OptimizingProjectionPolicy.allowStatusProjection(actionClass)
        || !OptimizingProjectionPolicy.allowOptimizingWatermarkUpdate(actionClass)) {
      return;
    }
    completeProcess(
        Objects.requireNonNull(
            optimizingProcess, "optimizingProcess is null when completing table process"),
        success);
  }

  public void completeProcess(OptimizingProcess process, boolean success) {
    completeProcess(process, success, false);
  }

  public void completeProcess(
      OptimizingProcess process, boolean success, @Nullable TableActionClass actionClass) {
    if (!OptimizingProjectionPolicy.allowStatusProjection(actionClass)
        || !OptimizingProjectionPolicy.allowOptimizingWatermarkUpdate(actionClass)) {
      return;
    }
    completeProcess(process, success, false);
  }

  public void completeProcessStrict(OptimizingProcess process, boolean success) {
    completeProcess(process, success, true);
  }

  public void completeProcessStrict(
      OptimizingProcess process, boolean success, @Nullable TableActionClass actionClass) {
    if (!OptimizingProjectionPolicy.allowStatusProjection(actionClass)
        || !OptimizingProjectionPolicy.allowOptimizingWatermarkUpdate(actionClass)) {
      return;
    }
    completeProcess(process, success, true);
  }

  private void completeProcess(OptimizingProcess process, boolean success, boolean strict) {
    Objects.requireNonNull(process, "process is null when completing table process");
    try (NestedSqlSession session = beginSession()) {
      try {
        completeProcessInTransaction(process, success, strict);
        session.commit();
      } catch (RuntimeException | Error failure) {
        rollbackAfterFailure(session, failure);
        throw failure;
      }
    }
  }

  private void completeProcessInTransaction(
      OptimizingProcess process, boolean success, boolean strict) {
    if (!tryReleaseProcessOwner(process.getProcessId())) {
      long currentOwner = getProcessId();
      if (!strict && currentOwner != process.getProcessId()) {
        LOG.warn(
            "Skip completing process {} for table {} because current owner is {}",
            process.getProcessId(),
            getTableIdentifier(),
            currentOwner);
        return;
      }
      throw new OptimizingOwnerConflictException(
          "release", getTableIdentifier(), process.getProcessId(), currentOwner);
    }
    OptimizingType processType = process.getOptimizingType();
    long planTime = process.getPlanTime();

    NestedSqlSession.registerAfterCommit(
        () -> {
          detachOptimizingProcess(process);
          invalidateCurrentAnalysisKey();
          optimizingMetrics.processComplete(processType, success, planTime);
        });
    store()
        .begin()
        .updateState(
            OPTIMIZING_STATE_KEY,
            state -> {
              recordCompletion(
                  state,
                  processType,
                  planTime,
                  process.getTargetSnapshotId(),
                  process.getTargetChangeSnapshotId(),
                  success);
              return state;
            })
        .updateTableSummary(
            summary -> {
              summary.setPendingFileSize(0L);
              summary.setPendingFileCount(0);
            })
        .updateStatusCode(code -> OptimizingStatus.IDLE.getCode())
        .commit();
  }

  private static void recordCompletion(
      TableRuntimeOptimizingState state,
      @Nullable OptimizingType type,
      long planTime,
      long targetSnapshot,
      long targetChangeSnapshot,
      boolean success) {
    if (success) {
      state.setLastOptimizedSnapshotId(targetSnapshot);
      state.setLastOptimizedChangeSnapshotId(targetChangeSnapshot);
    }
    if (type == null) {
      return;
    }
    switch (type) {
      case MINOR:
        state.setLastMinorOptimizingTime(planTime);
        break;
      case MAJOR:
        state.setLastMajorOptimizingTime(planTime);
        break;
      case FULL:
        state.setLastFullOptimizingTime(planTime);
        if (success) {
          state.setFullStaleSkipCount(0L);
          state.setFullRetryNotBefore(0L);
        }
        break;
      default:
        throw new IllegalArgumentException("Unsupported optimizing type " + type);
    }
  }

  /**
   * Resets the table to IDLE from any non-IDLE state. This is used both when planning determines
   * that optimization is unnecessary (from PLANNING state) and during startup recovery to reset
   * tables with unrecoverable processes (from any processing state).
   */
  public void completeEmptyProcess() {
    completeEmptyProcess(TableActionClass.REWRITE_DATA);
  }

  public void completeEmptyProcess(@Nullable TableActionClass actionClass) {
    if (!OptimizingProjectionPolicy.allowStatusProjection(actionClass)
        || !OptimizingProjectionPolicy.allowPendingAndMetricsUpdate(actionClass)) {
      return;
    }
    invalidateCurrentAnalysisKey();
    OptimizingProcess expectedProcess = getOptimizingProcess();
    OptimizingStatus originalStatus = getOptimizingStatus();
    if (originalStatus == OptimizingStatus.IDLE) {
      return;
    }
    long processId = getProcessId();
    if (processId != 0L && !normalizeProcessOwner(processId)) {
      throw new IllegalStateException(
          String.format(
              "failed to normalize optimizing owner for table %s, expected owner %d, current owner %d",
              getTableIdentifier(), processId, getProcessId()));
    }
    store()
        .begin()
        .updateStatusCode(code -> OptimizingStatus.IDLE.getCode())
        .updateState(
            OPTIMIZING_STATE_KEY,
            state -> {
              state.setLastOptimizedSnapshotId(state.getCurrentSnapshotId());
              state.setLastOptimizedChangeSnapshotId(state.getCurrentChangeSnapshotId());
              return state;
            })
        .updateTableSummary(
            summary -> {
              summary.setPendingFileSize(0L);
              summary.setPendingFileCount(0);
            })
        .updateState(pendingInputKey, any -> pendingInputKey.getDefaultValue())
        .commit();
    if (expectedProcess != null) {
      detachOptimizingProcess(expectedProcess);
    }
  }

  public void optimizingNotNecessary() {
    optimizingNotNecessary(TableActionClass.REWRITE_DATA);
  }

  public void optimizingNotNecessary(@Nullable TableActionClass actionClass) {
    if (!OptimizingProjectionPolicy.allowPendingAndMetricsUpdate(actionClass)
        || !OptimizingProjectionPolicy.allowOptimizingWatermarkUpdate(actionClass)) {
      return;
    }
    clearTableAnalysis();
    if (getOptimizingStatus() == OptimizingStatus.IDLE) {
      store()
          .begin()
          .updateState(
              OPTIMIZING_STATE_KEY,
              state -> {
                state.setLastOptimizedSnapshotId(state.getCurrentSnapshotId());
                state.setLastOptimizedChangeSnapshotId(state.getCurrentChangeSnapshotId());
                return state;
              })
          .updateTableSummary(
              summary -> {
                summary.setPendingFileSize(0L);
                summary.setPendingFileCount(0);
              })
          .commit();
    }
  }

  public void beginCommitting() {
    beginCommitting(TableActionClass.REWRITE_DATA);
  }

  public void beginCommitting(@Nullable TableActionClass actionClass) {
    if (!OptimizingProjectionPolicy.allowStatusProjection(actionClass)) {
      return;
    }
    store().begin().updateStatusCode(code -> OptimizingStatus.COMMITTING.getCode()).commit();
  }

  @Override
  public void unregisterMetric() {
    tableSummaryMetrics.unregister();
    orphanFilesCleaningMetrics.unregister();
    optimizingMetrics.unregister();
  }

  @Override
  public void dispose() {
    if (NestedSqlSession.hasActiveSession()) {
      super.dispose();
      NestedSqlSession.registerAfterCommit(this::completeInMemoryDisposal);
      return;
    }
    super.dispose();
    completeInMemoryDisposal();
  }

  private void completeInMemoryDisposal() {
    runtimeHealthState.clear();
    deferredPlanningKey = null;
    planningRetryDeadline = null;
    invalidateCurrentAnalysisKey();
    unregisterMetric();
    // The process reference is volatile. Closing takes the process lock and may reenter the store.
    OptimizingProcess processToClose = optimizingProcess;
    if (!managedLifecycle && processToClose != null) {
      processToClose.close(false);
    }
    Runnable afterDrop;
    synchronized (this) {
      disposed = true;
      afterDrop = managedDrop;
      managedDrop = () -> {};
    }
    afterDrop.run();
  }

  @Override
  public AmoroTable<?> loadTable() {
    return loader.get();
  }

  /**
   * Check if operation are blocked now.
   *
   * @param operation - operation to check
   * @return true if blocked
   */
  public boolean isBlocked(BlockableOperation operation) {
    List<TableBlocker> tableBlockers =
        getAs(
            TableBlockerMapper.class,
            mapper ->
                mapper.selectBlockers(
                    getTableIdentifier().getCatalog(),
                    getTableIdentifier().getDatabase(),
                    getTableIdentifier().getTableName(),
                    System.currentTimeMillis()));
    return TableBlocker.conflict(operation, tableBlockers);
  }

  private long getQuotaTime() {
    long calculatingEndTime = System.currentTimeMillis();
    long calculatingStartTime = calculatingEndTime - AmoroServiceConstants.QUOTA_LOOK_BACK_TIME;
    taskQuotas.removeIf(task -> task.checkExpired(calculatingStartTime));
    long finishedTaskQuotaTime =
        taskQuotas.stream()
            .mapToLong(taskQuota -> taskQuota.getQuotaTime(calculatingStartTime))
            .sum();
    OptimizingProcess process = optimizingProcess;
    if (process == null || !isUserVisibleQuotaProcess(process)) {
      return finishedTaskQuotaTime;
    }
    return finishedTaskQuotaTime
        + process.getRunningQuotaTime(calculatingStartTime, calculatingEndTime);
  }

  @Nullable
  private QuotaVisibility resolveQuotaVisibility(@Nullable OptimizingProcess process) {
    if (process == null) {
      return null;
    }
    if (process instanceof ManagedOptimizingProcessView) {
      return new QuotaVisibility(
          process,
          ManagedOptimizingProcess.allowsUserVisibleQuota(
              getTableIdentifier().getId(), process.getProcessId()));
    }
    return new QuotaVisibility(process, true);
  }

  private boolean isUserVisibleQuotaProcess(OptimizingProcess process) {
    QuotaVisibility cached = quotaVisibility;
    if (cached != null && cached.process == process) {
      return cached.visible;
    }
    if (process instanceof ManagedOptimizingProcessView) {
      return ManagedOptimizingProcess.allowsUserVisibleQuota(
          getTableIdentifier().getId(), process.getProcessId());
    }
    return true;
  }

  private static final class QuotaVisibility {
    private final OptimizingProcess process;
    private final boolean visible;

    private QuotaVisibility(OptimizingProcess process, boolean visible) {
      this.process = process;
      this.visible = visible;
    }
  }

  private int getThreadCount() {
    List<OptimizerInstance> instances = getAs(OptimizerMapper.class, OptimizerMapper::selectAll);
    if (instances == null || instances.isEmpty()) {
      return 1;
    }
    String groupName = getGroupName();
    return Math.max(
        instances.stream()
            .filter(instance -> Objects.equals(groupName, instance.getGroupName()))
            .mapToInt(OptimizerInstance::getThreadCount)
            .sum(),
        1);
  }

  private boolean refreshSnapshots(AmoroTable<?> amoroTable, TableRuntimeOptimizingState state) {
    tableSummaryMetrics.refreshSnapshots(amoroTable);
    amoroTable.refreshOptimizingMetrics(this);
    return amoroTable.refreshOptimizingState(state);
  }

  private boolean transitionToPending(PendingInputResult evalResult) {
    return transitionToPending(evalResult, false);
  }

  private boolean transitionToPending(PendingInputResult evalResult, boolean refreshPending) {
    AtomicBoolean transitioned = new AtomicBoolean(false);
    FormatTableAnalysis analysis = evalResult.tableAnalysis().orElse(null);
    try {
      store()
          .synchronizedInvoke(
              () -> {
                if (!isIdle()
                    && !(refreshPending && getOptimizingStatus() == OptimizingStatus.PENDING)) {
                  if (!analysisMatchesCurrentOrLegacy(analysis)) {
                    return;
                  }
                  persistFullTableSummary(
                      evalResult.pendingInput(),
                      analysis == null ? null : analysis.healthDetails());
                  if (recordRuntimeHealth(analysis)) {
                    refreshSummaryMetrics(evalResult.pendingInput(), analysis);
                  }
                  return;
                }
                if (!analysisMatchesCurrentOrLegacy(analysis)) {
                  return;
                }
                if (analysis != null && currentAnalysisKey != null) {
                  tableAnalysisSlot.set(analysis);
                }
                try {
                  store()
                      .begin()
                      .updateState(pendingInputKey, ignored -> evalResult.optimizingPendingInput())
                      .updateStatusCode(ignored -> OptimizingStatus.PENDING.getCode())
                      .updateTableSummary(
                          summary -> {
                            updateFullSummary(
                                summary,
                                evalResult.pendingInput(),
                                analysis == null ? null : analysis.healthDetails());
                            summary.setPendingFileSize(
                                evalResult.optimizingPendingInput().getTotalFileSize());
                            summary.setPendingFileCount(
                                evalResult.optimizingPendingInput().getTotalFileCount());
                          })
                      .commit();
                  deferredPlanningKey = null;
                  if (recordRuntimeHealth(analysis)) {
                    refreshSummaryMetrics(evalResult.pendingInput(), analysis);
                  }
                  evaluationDeadline = null;
                  transitioned.set(true);
                } catch (Throwable throwable) {
                  if (analysis != null) {
                    tableAnalysisSlot.compareAndSet(analysis, null);
                  }
                  throw throwable;
                }
              });
    } catch (Throwable throwable) {
      clearTableAnalysis();
      throw throwable;
    }
    if (!transitioned.get()) {
      clearTableAnalysis();
      return !isIdle();
    }
    return true;
  }

  private void persistEvaluationSummary(
      PendingInputResult evalResult, boolean clearPendingSummary) {
    Optional<FormatTableAnalysis> analysis = evalResult.tableAnalysis();
    if (analysis.isPresent() && (healthSupport.enabled() || currentAnalysisKey != null)) {
      boolean summaryUpdated = updateTableSummaryIfCurrent(analysis.get(), clearPendingSummary);
      if (!summaryUpdated && clearPendingSummary) {
        // Disabling optimization must retain the legacy unconditional pending-summary clear even
        // when a concurrent metadata change makes the scanned health analysis stale.
        clearPendingSummary();
      }
    } else {
      TableHealthDetails healthDetails =
          analysis.map(FormatTableAnalysis::healthDetails).orElse(null);
      persistFullTableSummary(evalResult.pendingInput(), healthDetails, clearPendingSummary);
      tableSummaryMetrics.refresh(evalResult.pendingInput());
    }
  }

  private boolean analysisMatchesCurrentOrLegacy(FormatTableAnalysis analysis) {
    TableAnalysisKey key = currentAnalysisKey;
    if (key != null) {
      return analysis != null && key.equals(analysis.key());
    }
    return analysis == null || !healthSupport.enabled();
  }

  private void refreshSummaryMetrics(FormatPendingInput input, FormatTableAnalysis analysis) {
    tableSummaryMetrics.refresh(
        input,
        analysis == null
            || !healthSupport.enabled()
            || input.getHealthScore() >= 0
            || analysis.healthDetails().getStructure() != null);
  }

  private boolean recordRuntimeHealth(FormatTableAnalysis analysis) {
    if (analysis == null || !healthSupport.enabled()) {
      return true;
    }

    Long attempt = healthAttempt.get();
    if (runtimeHealthState.update(
        analysis,
        attempt == null ? runtimeHealthState.beginAttempt() : attempt,
        currentAnalysisKey)) {
      return true;
    }

    TableHealthDetails details = analysis.healthDetails();
    LOG.warn(
        "Retain previous successful format health result for {} after evaluation {} failed with {}",
        getTableIdentifier(),
        details.getEvaluationKey(),
        details.getReasonCodes());
    return false;
  }

  private void persistEvaluationSummaryAndClear(PendingInputResult evalResult) {
    persistEvaluationSummaryAndClear(evalResult, false);
  }

  private void persistEvaluationSummaryAndClear(
      PendingInputResult evalResult, boolean clearPendingSummary) {
    try {
      persistEvaluationSummary(evalResult, clearPendingSummary);
    } finally {
      clearTableAnalysis();
    }
  }

  private void persistFullTableSummary(
      FormatPendingInput tableSummary, TableHealthDetails healthDetails) {
    persistFullTableSummary(tableSummary, healthDetails, false);
  }

  private void persistFullTableSummary(
      FormatPendingInput tableSummary,
      TableHealthDetails healthDetails,
      boolean clearPendingSummary) {
    store()
        .begin()
        .updateTableSummary(
            summary -> {
              updateFullSummary(summary, tableSummary, healthDetails);
              if (clearPendingSummary) {
                summary.setPendingFileSize(0L);
                summary.setPendingFileCount(0);
              }
            })
        .commit();
  }

  private void clearPendingSummary() {
    store()
        .begin()
        .updateTableSummary(
            summary -> {
              summary.setPendingFileSize(0L);
              summary.setPendingFileCount(0);
            })
        .commit();
  }

  private boolean tableSummaryChanged(
      TableSummary existing,
      FormatPendingInput tableSummary,
      TableHealthDetails healthDetails,
      boolean clearPendingSummary) {
    if (existing == null) {
      return true;
    }
    TableSummary candidate = existing.copy();
    updateFullSummary(candidate, tableSummary, healthDetails);
    if (clearPendingSummary) {
      candidate.setPendingFileSize(0L);
      candidate.setPendingFileCount(0);
    }
    return existing.getTotalFileSize() != candidate.getTotalFileSize()
        || existing.getTotalFileCount() != candidate.getTotalFileCount()
        || existing.getHealthScore() != candidate.getHealthScore()
        || existing.getSmallFileScore() != candidate.getSmallFileScore()
        || existing.getEqualityDeleteScore() != candidate.getEqualityDeleteScore()
        || existing.getPositionalDeleteScore() != candidate.getPositionalDeleteScore()
        || existing.getPendingFileSize() != candidate.getPendingFileSize()
        || existing.getPendingFileCount() != candidate.getPendingFileCount()
        || !healthDetailsSemanticallyEqual(
            existing.getHealthDetails(), candidate.getHealthDetails());
  }

  static boolean healthDetailsSemanticallyEqual(TableHealthDetails a, TableHealthDetails b) {
    if (a == b) {
      return true;
    }
    if (a == null || b == null) {
      return false;
    }
    return Objects.equals(a.getFormulaVersion(), b.getFormulaVersion())
        && Objects.equals(a.getSnapshotId(), b.getSnapshotId())
        && Objects.equals(a.getChangeSnapshotId(), b.getChangeSnapshotId())
        && Objects.equals(a.getSchemaId(), b.getSchemaId())
        && Objects.equals(a.getScoringConfigFingerprint(), b.getScoringConfigFingerprint())
        && Objects.equals(a.getEvaluationKey(), b.getEvaluationKey())
        && Objects.equals(a.getComponents(), b.getComponents())
        && Objects.equals(a.getMetrics(), b.getMetrics())
        && Objects.equals(a.getReasonCodes(), b.getReasonCodes())
        && healthStructureSemanticallyEqual(a.getStructure(), b.getStructure());
  }

  private static boolean healthStructureSemanticallyEqual(
      TableHealthStructure a, TableHealthStructure b) {
    if (a == b) {
      return true;
    }
    if (a == null || b == null) {
      return false;
    }
    // evaluatedAtMillis is volatile wall-clock observation time and must not dirty table_summary.
    return a.getSnapshotTimeMillis() == b.getSnapshotTimeMillis()
        && Objects.equals(a.getTableShape(), b.getTableShape())
        && Objects.equals(a.getAvailability(), b.getAvailability())
        && Objects.equals(a.getTotalUnits(), b.getTotalUnits())
        && Objects.equals(a.getAffectedUnits(), b.getAffectedUnits())
        && Objects.equals(a.getSevereUnits(), b.getSevereUnits())
        && Objects.equals(a.getBands(), b.getBands())
        && Objects.equals(a.getProblems(), b.getProblems());
  }

  private void updateFullSummary(
      TableSummary summary, FormatPendingInput tableSummary, TableHealthDetails healthDetails) {
    // A failed format health read cannot replace a previously verified summary with zero
    // placeholders.
    if (healthDetails != null
        && healthSupport.enabled()
        && tableSummary.getHealthScore() < 0
        && summary.getHealthDetails() != null
        && summary.getHealthScore() >= 0) {
      return;
    }
    summary.setHealthScore(tableSummary.getHealthScore());
    boolean unknown =
        healthDetails != null
            && healthSupport.enabled()
            && tableSummary.getHealthScore() < 0
            && healthDetails.getStructure() == null;
    summary.setTotalFileCount(unknown ? -1 : tableSummary.getTotalFileCount());
    summary.setTotalFileSize(unknown ? -1 : tableSummary.getTotalFileSize());
    summary.setHealthDetails(healthDetails);
    if (tableSummary.hasDetailedBreakdown()) {
      summary.setSmallFileScore(tableSummary.getSmallFileScore());
      summary.setEqualityDeleteScore(tableSummary.getEqualityDeleteScore());
      summary.setPositionalDeleteScore(tableSummary.getPositionalDeleteScore());
    }
  }

  private void refreshCurrentAnalysisKey(AmoroTable<?> table) {
    store()
        .synchronizedInvoke(
            () -> {
              try {
                Optional<TableAnalysisKey> analysisKey = table.currentAnalysisKey(this);
                updateCurrentAnalysisKey(analysisKey == null ? null : analysisKey.orElse(null));
              } catch (RuntimeException throwable) {
                LOG.warn(
                    "Failed to determine the current analysis key for {}",
                    getTableIdentifier(),
                    throwable);
                updateCurrentAnalysisKey(null);
                clearTableAnalysis();
              }
            });
  }

  private void updateCurrentAnalysisKey(TableAnalysisKey analysisKey) {
    if (!Objects.equals(currentAnalysisKey, analysisKey)) {
      currentAnalysisKey = analysisKey;
      evaluationDeadline = null;
      RuntimeEvaluationDeadline retry = planningRetryDeadline;
      if (analysisKey != null && retry != null && !retry.matchesKey(analysisKey)) {
        planningRetryDeadline = null;
      }
      clearTableAnalysis();
    }
  }

  private void clearTableAnalysis() {
    tableAnalysisSlot.set(null);
  }

  private void verifyAnalysis(FormatTableAnalysis analysis) {
    Objects.requireNonNull(analysis.key(), "Table analysis key must not be null");
    Objects.requireNonNull(
        analysis.pendingInput(), "Table analysis pending input must not be null");
    TableHealthDetails healthDetails =
        Objects.requireNonNull(
            analysis.healthDetails(), "Table analysis health details must not be null");
    if (!analysis.key().encoded().equals(healthDetails.getEvaluationKey())) {
      throw new IllegalArgumentException("Table analysis key and health details are inconsistent");
    }
  }
}
