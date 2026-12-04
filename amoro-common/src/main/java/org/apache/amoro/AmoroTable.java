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

package org.apache.amoro;

import org.apache.amoro.optimizing.OptimizationContext;
import org.apache.amoro.optimizing.PendingInputResult;
import org.apache.amoro.optimizing.TableRuntimeOptimizingState;
import org.apache.amoro.table.TableIdentifier;
import org.apache.amoro.table.health.TableAnalysisKey;

import java.util.Map;
import java.util.Optional;

public interface AmoroTable<T> {

  /** Optional format-owned Tag mutation capability; existing formats remain read-only. */
  default Optional<org.apache.amoro.table.tag.TableTagOperations> tagOperations() {
    return Optional.empty();
  }

  /**
   * Whether refresh may replace demand that has not started executing; AMS validates status and
   * ownership.
   */
  default boolean supportsPendingInputRefresh() {
    return false;
  }

  /** Format hook for time-driven evaluation. Inspect existing state without reading lake files. */
  default boolean shouldEvaluatePendingInput(
      OptimizationContext context, boolean pending, long now) {
    return false;
  }

  /** Returns the {@link TableIdentifier} of this table */
  TableIdentifier id();

  /** Returns the name of this table */
  default String name() {
    return id().toString();
  }

  /** Returns the {@link TableFormat} of this table */
  TableFormat format();

  /** Returns the properties of this table */
  Map<String, String> properties();

  /** Returns the original of this table */
  T originalTable();

  /**
   * Checks catalog metadata at the table runtime refresh boundary and returns a replacement when
   * the loaded table is stale. Formats can also use this before publishing changes that depend on
   * current table metadata.
   */
  default Optional<? extends AmoroTable<T>> refreshCatalogTable() {
    return Optional.empty();
  }

  /** Returns the current snapshot of this table */
  TableSnapshot currentSnapshot();

  /**
   * Refresh optimizing-related snapshot IDs into the given state. Returns true if any snapshot ID
   * changed.
   *
   * <p>Default implementation reads a single snapshot via {@link #currentSnapshot()} and parses its
   * ID as a long. Formats with dual snapshots (e.g., keyed MixedTable) must override this method.
   */
  default boolean refreshOptimizingState(TableRuntimeOptimizingState state) {
    TableSnapshot snapshot = currentSnapshot();
    long currentId = TableRuntimeOptimizingState.INVALID_SNAPSHOT_ID;
    if (snapshot != null) {
      try {
        currentId = Long.parseLong(snapshot.id());
      } catch (NumberFormatException e) {
        return false;
      }
    }
    if (currentId != state.getCurrentSnapshotId()) {
      state.setCurrentSnapshotId(currentId);
      return true;
    }
    return false;
  }

  /**
   * Evaluate whether optimizing is needed for this table.
   *
   * <p>Default returns empty (no evaluation). Format-specific implementations override to provide
   * file scanning and evaluator logic.
   */
  default Optional<PendingInputResult> evaluatePendingInput(
      OptimizationContext context, int maxPendingPartitions) {
    return Optional.empty();
  }

  /**
   * Evaluate pending input, optionally bypassing format-specific scheduling shortcuts so a missing
   * or stale health summary can be rebuilt.
   *
   * <p>The default delegates to the legacy overload to preserve compatibility with format plugins
   * that do not distinguish health evaluation from optimizing evaluation.
   */
  default Optional<PendingInputResult> evaluatePendingInput(
      OptimizationContext context, int maxPendingPartitions, boolean forceHealthEvaluation) {
    return evaluatePendingInput(context, maxPendingPartitions);
  }

  /**
   * Return the current format-specific analysis key without scanning table files.
   *
   * <p>Formats that do not support key-based health evaluation keep the existing refresh gate by
   * returning empty.
   */
  default Optional<TableAnalysisKey> currentAnalysisKey(OptimizationContext context) {
    return Optional.empty();
  }

  /** Returns the number of snapshots for metrics. Default returns 0. */
  default long snapshotCount() {
    return 0;
  }

  /**
   * Refresh format-specific optimizing metrics after snapshot state is updated.
   *
   * <p>Default is no-op. Iceberg-based formats override to compute non-maintained and optimizing
   * snapshot timestamps from Iceberg Snapshot objects.
   */
  default void refreshOptimizingMetrics(OptimizationContext context) {}
}
