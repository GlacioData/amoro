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

package org.apache.amoro.server.scheduler.inline;

import org.apache.amoro.AmoroTable;
import org.apache.amoro.TableRuntime;
import org.apache.amoro.config.OptimizingConfig;
import org.apache.amoro.server.scheduler.PeriodicTableScheduler;
import org.apache.amoro.server.table.DefaultTableRuntime;
import org.apache.amoro.server.table.TableService;
import org.apache.amoro.shade.guava32.com.google.common.annotations.VisibleForTesting;
import org.apache.amoro.shade.guava32.com.google.common.base.Preconditions;

import java.util.Optional;

/** Executor that refreshes table runtimes and evaluates optimizing status periodically. */
public class TableRuntimeRefreshExecutor extends PeriodicTableScheduler {

  // 1 minutes
  private final long interval;
  private final int maxPendingPartitions;

  public TableRuntimeRefreshExecutor(
      TableService tableService, int poolSize, long interval, int maxPendingPartitions) {
    super(tableService, poolSize);
    this.interval = interval;
    this.maxPendingPartitions = maxPendingPartitions;
  }

  @Override
  protected boolean enabled(TableRuntime tableRuntime) {
    return tableRuntime instanceof DefaultTableRuntime;
  }

  @Override
  protected long getNextExecutingTime(TableRuntime tableRuntime) {
    DefaultTableRuntime defaultTableRuntime = (DefaultTableRuntime) tableRuntime;

    if (defaultTableRuntime.getOptimizingConfig().isRefreshTableAdaptiveEnabled(interval)) {
      long newInterval = defaultTableRuntime.getLatestRefreshInterval();
      if (newInterval > 0) {
        return newInterval;
      }
    }

    return Math.min(
        defaultTableRuntime.getOptimizingConfig().getMinorLeastInterval() * 4L / 5, interval);
  }

  @Override
  protected long getExecutorDelay() {
    return 0;
  }

  @Override
  public void execute(TableRuntime tableRuntime) {
    try {
      Preconditions.checkArgument(tableRuntime instanceof DefaultTableRuntime);
      DefaultTableRuntime defaultTableRuntime = (DefaultTableRuntime) tableRuntime;

      long lastOptimizedSnapshotId = defaultTableRuntime.getLastOptimizedSnapshotId();
      long lastOptimizedChangeSnapshotId = defaultTableRuntime.getLastOptimizedChangeSnapshotId();
      AmoroTable<?> table = loadTable(tableRuntime);
      Optional<? extends AmoroTable<?>> refreshed = table.refreshCatalogTable();
      if (refreshed.isPresent()) {
        table = refreshed.get();
      }
      defaultTableRuntime.refresh(table);

      OptimizingConfig optimizingConfig = defaultTableRuntime.getOptimizingConfig();
      boolean tableSummaryOnly =
          !optimizingConfig.isEnabled() && optimizingConfig.isTableSummaryEnabled();

      boolean snapshotChanged =
          lastOptimizedSnapshotId != defaultTableRuntime.getCurrentSnapshotId()
              || lastOptimizedChangeSnapshotId != defaultTableRuntime.getCurrentChangeSnapshotId();

      boolean keyBasedEvaluation = defaultTableRuntime.getCurrentAnalysisKey().isPresent();
      boolean healthNeedsEvaluation =
          keyBasedEvaluation && defaultTableRuntime.shouldEvaluateCurrentAnalysis();
      // Planning inputs may change while the structural health result remains reusable.
      boolean planningNeedsEvaluation =
          keyBasedEvaluation && defaultTableRuntime.shouldEvaluateCurrentPlanningAnalysis();
      boolean retryUnoptimizedSnapshot =
          optimizingConfig.isEnabled()
              && defaultTableRuntime.isIdle()
              && snapshotChanged
              && !defaultTableRuntime.hasPlanningRetryForCurrentAnalysis();
      boolean formatEvaluation =
          table.shouldEvaluatePendingInput(
              defaultTableRuntime,
              defaultTableRuntime.getOptimizingStatus()
                  == org.apache.amoro.server.optimizing.OptimizingStatus.PENDING,
              System.currentTimeMillis());
      boolean shouldEvaluate =
          formatEvaluation
              || (keyBasedEvaluation
                  ? planningNeedsEvaluation || retryUnoptimizedSnapshot
                  : snapshotChanged);

      boolean hasOptimizingDemand = false;
      if (shouldEvaluate && (!defaultTableRuntime.hasManagedLifecycle() || tableSummaryOnly)) {
        hasOptimizingDemand =
            defaultTableRuntime.evaluatePendingInputAndTransition(
                table, maxPendingPartitions, healthNeedsEvaluation);
      } else if (defaultTableRuntime.hasManagedLifecycle()
          && optimizingConfig.isEnabled()
          && (shouldEvaluate || defaultTableRuntime.isManagedEvaluationDeadlineDue())) {
        if (shouldEvaluate) {
          defaultTableRuntime.requestManagedEvaluationAndAwait(30_000L);
        } else {
          defaultTableRuntime.requestManagedEvaluation();
        }
      } else {
        logger.debug(
            "{} has no new table analysis input", defaultTableRuntime.getTableIdentifier());
      }

      org.apache.amoro.server.table.TableHealthComparisonService.instance()
          .refresh(defaultTableRuntime, table);

      // Update adaptive interval according to evaluated result.
      // Skip adaptive interval for table-summary-only mode to maintain fixed collection interval.
      if (!tableSummaryOnly
          && defaultTableRuntime.getOptimizingConfig().isRefreshTableAdaptiveEnabled(interval)) {
        // A keyed format can skip an unchanged analysis without producing a new demand signal.
        // Preserve the previous result in that case so a pending table is not mistaken for
        // healthy. Legacy formats without an analysis key retain the original false-on-skip
        // behavior.
        if (!defaultTableRuntime.hasManagedLifecycle() && (shouldEvaluate || !keyBasedEvaluation)) {
          defaultTableRuntime.setLatestEvaluatedNeedOptimizing(hasOptimizingDemand);
        }
        long newInterval = getAdaptiveExecutingInterval(defaultTableRuntime);
        defaultTableRuntime.setLatestRefreshInterval(newInterval);
      }
    } catch (Throwable throwable) {
      logger.error("Refreshing table {} failed.", tableRuntime.getTableIdentifier(), throwable);
    }
  }

  /**
   * Calculate adaptive execution interval based on table optimization status.
   *
   * <p>Uses AIMD (Additive Increase Multiplicative Decrease) algorithm inspired by TCP congestion
   * control:
   *
   * <ul>
   *   <li>If table does not need to be optimized: additive increase - gradually extend interval to
   *       reduce resource consumption
   *   <li>If table needs optimization: multiplicative decrease - rapidly reduce interval for quick
   *       response
   * </ul>
   *
   * <p>Interval is bounded by [interval_min, interval_max] and kept in memory only (resets to
   * interval_min on restart).
   *
   * @param tableRuntime The table runtime information containing current status and configuration
   * @return The next execution interval in milliseconds
   */
  @VisibleForTesting
  public long getAdaptiveExecutingInterval(DefaultTableRuntime tableRuntime) {
    final long minInterval = interval;
    final long maxInterval =
        tableRuntime.getOptimizingConfig().getRefreshTableAdaptiveMaxIntervalMs();
    long currentInterval = tableRuntime.getLatestRefreshInterval();

    // Initialize interval on first run or after restart
    if (currentInterval == 0) {
      currentInterval = minInterval;
    }

    // Determine whether table needs optimization
    boolean needOptimizing = tableRuntime.getLatestEvaluatedNeedOptimizing();

    long nextInterval;
    if (needOptimizing) {
      nextInterval = decreaseInterval(currentInterval, minInterval);
      logger.debug(
          "Table {} needs optimization, decreasing interval from {}ms to {}ms",
          tableRuntime.getTableIdentifier(),
          currentInterval,
          nextInterval);
    } else {
      nextInterval = increaseInterval(tableRuntime, currentInterval, maxInterval);
      logger.debug(
          "Table {} does not need optimization, increasing interval from {}ms to {}ms",
          tableRuntime.getTableIdentifier(),
          currentInterval,
          nextInterval);
    }

    return nextInterval;
  }

  /**
   * Decrease interval when table needs optimization.
   *
   * <p>Uses multiplicative decrease (halving) inspired by TCP Fast Recovery algorithm for rapid
   * response to table health issues.
   *
   * @param currentInterval Current refresh interval in milliseconds
   * @param minInterval Minimum allowed interval in milliseconds
   * @return New interval after decrease.
   */
  private long decreaseInterval(long currentInterval, long minInterval) {
    long newInterval = currentInterval / 2;
    long boundedInterval = Math.max(newInterval, minInterval);
    if (newInterval < minInterval) {
      logger.debug(
          "Interval reached minimum boundary: attempted {}ms, capped at {}ms",
          newInterval,
          minInterval);
    }

    return boundedInterval;
  }

  /**
   * Increase interval when table does not need optimization.
   *
   * <p>Uses additive increase inspired by TCP Congestion Avoidance algorithm for gradual and stable
   * growth.
   *
   * @param tableRuntime The table runtime information containing configuration
   * @param currentInterval Current refresh interval in milliseconds
   * @param maxInterval Maximum allowed interval in milliseconds
   * @return New interval after increase.
   */
  private long increaseInterval(
      DefaultTableRuntime tableRuntime, long currentInterval, long maxInterval) {
    long step = tableRuntime.getOptimizingConfig().getRefreshTableAdaptiveIncreaseStepMs();
    long newInterval = currentInterval + step;
    long boundedInterval = Math.min(newInterval, maxInterval);
    if (newInterval > maxInterval) {
      logger.debug(
          "Interval reached maximum boundary: currentInterval is {}ms, attempted {}ms, capped at {}ms",
          currentInterval,
          newInterval,
          maxInterval);
    }

    return boundedInterval;
  }
}
