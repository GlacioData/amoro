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

import org.apache.amoro.shade.jackson2.com.fasterxml.jackson.annotation.JsonFormat;

/**
 * Closed algebraic classification of table lifecycle actions managed across all lakehouse formats
 * (Iceberg, Mixed-Format, Paimon, Hudi, Lance).
 *
 * <p>Each action class carries a stable single-bit mask (`bit 0..4`) for O(1) active-action
 * tracking in compact resident control envelopes.
 */
@JsonFormat(shape = JsonFormat.Shape.STRING)
public enum TableActionClass {
  /** Data compaction, clustering, or fragment rewrite. */
  REWRITE_DATA(1, "rewrite-data"),

  /** Vector, scalar, lookup, or statistics index construction and incremental maintenance. */
  BUILD_INDEX(1 << 1, "build-index"),

  /** Snapshot, manifest, or historical table version expiration and tag lifecycle pruning. */
  EXPIRE_VERSIONS(1 << 2, "expire-versions"),

  /** Unreferenced data, delete, or index file garbage collection. */
  RECLAIM_STORAGE(1 << 3, "reclaim-storage"),

  /** External catalog metadata synchronization (e.g., Hive metastore sync). */
  SYNC_METADATA(1 << 4, "sync-metadata");

  private final int bitMask;
  private final String defaultActionName;

  TableActionClass(int bitMask, String defaultActionName) {
    this.bitMask = bitMask;
    this.defaultActionName = defaultActionName;
  }

  /** Returns the stable single-bit mask assigned to this action class. */
  public int bitMask() {
    return bitMask;
  }

  /** Returns the canonical action name used when a plugin exposes a single action per class. */
  public String defaultActionName() {
    return defaultActionName;
  }

  /** Returns {@code true} if this bit mask includes this action class. */
  public boolean matchesMask(int activeActionMask) {
    return (activeActionMask & bitMask) != 0;
  }

  /**
   * Returns {@code true} for user-facing table optimization lanes ({@link #REWRITE_DATA} and {@link
   * #BUILD_INDEX}), distinguishing optimizing metrics and quotas from background maintenance.
   */
  public boolean isOptimizingLane() {
    return this == REWRITE_DATA || this == BUILD_INDEX;
  }
}
