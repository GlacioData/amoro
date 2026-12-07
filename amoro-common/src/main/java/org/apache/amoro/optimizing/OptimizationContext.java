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

package org.apache.amoro.optimizing;

import org.apache.amoro.ServerTableIdentifier;
import org.apache.amoro.config.OptimizingConfig;
import org.apache.amoro.table.FormatPendingInput;

import java.util.Collections;
import java.util.Map;

/**
 * Read-only context provided to {@code AmoroTable.evaluatePendingInput()} during refresh
 * evaluation. Implemented by {@code DefaultTableRuntime} in amoro-ams.
 */
public interface OptimizationContext {

  ServerTableIdentifier getTableIdentifier();

  OptimizingConfig getOptimizingConfig();

  /**
   * Table configuration visible to this scheduling attempt, used by format policies to validate
   * persisted demand.
   */
  default Map<String, String> getTableConfig() {
    return Collections.emptyMap();
  }

  boolean isIdle();

  long getLastPlanTime();

  long getLastMinorOptimizingTime();

  long getLastFullOptimizingTime();

  long getLastMajorOptimizingTime();

  /** Earliest allowed FULL retry after a safe skip; absent on older runtime implementations. */
  default long getFullRetryNotBefore() {
    return 0L;
  }

  /** Return the existing optimizing checkpoint used by scheduling. */
  default long getLastOptimizedSnapshotId() {
    return TableRuntimeOptimizingState.INVALID_SNAPSHOT_ID;
  }

  /** Return the current base/single snapshot ID tracked by this table runtime. */
  default long getCurrentSnapshotId() {
    return TableRuntimeOptimizingState.INVALID_SNAPSHOT_ID;
  }

  /** Return the current change snapshot ID tracked by this table runtime. */
  default long getCurrentChangeSnapshotId() {
    return TableRuntimeOptimizingState.INVALID_SNAPSHOT_ID;
  }

  /** Return the pending optimizing input cached on this table runtime, if any. */
  default FormatPendingInput getPendingInput() {
    return FormatPendingInput.EMPTY;
  }

  /**
   * Effective optimizer-group per-thread input size limit in bytes, or {@code <= 0L} when unbound
   * (for example standalone unit tests or unstubbed mocks).
   */
  default long getMaxInputSizePerThread() {
    return 0L;
  }

  /**
   * Record a non-maintained snapshot timestamp for optimizing lag metrics. Only meaningful for
   * Iceberg-based formats; other formats can ignore this.
   */
  default void updateNonMaintainedSnapshotTime(long timestampMillis) {}

  /**
   * Record the latest optimizing snapshot timestamp. Only meaningful for Iceberg-based formats;
   * other formats can ignore this.
   */
  default void updateLastOptimizingSnapshotTime(long timestampMillis) {}
}
