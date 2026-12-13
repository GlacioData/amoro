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

package org.apache.amoro.maintainer;

import org.apache.amoro.config.TableConfiguration;
import org.apache.amoro.controlplane.spi.VersionPin;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Set;

/**
 * Context interface for table maintainer operations.
 *
 * <p>Provides necessary configuration and runtime information for table maintenance without
 * depending on AMS-specific implementations.
 */
public interface TableMaintainerContext {

  /**
   * Get the table configuration.
   *
   * @return table configuration containing all maintenance-related settings
   */
  TableConfiguration getTableConfiguration();

  /**
   * Get the metrics collector for maintenance operations.
   *
   * @return metrics collector, may return NoopMaintainerMetrics if metrics not supported
   */
  MaintainerMetrics getMetrics();

  /**
   * Get optimizing process information if available.
   *
   * @return optimizing information, may return EmptyOptimizingInfo if no optimizing process
   */
  OptimizingInfo getOptimizingInfo();

  /**
   * Get Hive table/partition location paths if the table is a Hive-backed table.
   *
   * <p>This is used to exclude Hive-managed files from being cleaned during maintenance operations.
   * For non-Hive tables, returns an empty set.
   *
   * @return set of Hive location paths, or empty set if not a Hive table
   */
  Set<String> getHiveLocationPaths();

  /**
   * Returns active pinned version IDs held by in-flight control-plane actions in the default/base
   * domain that maintenance expiration must retain.
   *
   * @return set of pinned version IDs, or an empty set if none are pinned
   */
  default Set<Long> getPinnedVersionIds() {
    return Collections.emptySet();
  }

  /**
   * Returns active pinned version IDs in {@code versionDomain} held by in-flight control-plane
   * actions that maintenance expiration must retain.
   *
   * @param versionDomain version domain identifier (for example {@code default}, {@code base}, or
   *     {@code change})
   * @return ordered set of pinned version IDs in {@code versionDomain}, or an empty set if none
   */
  default Set<Long> getPinnedVersionIds(String versionDomain) {
    return getPinnedVersionIds();
  }

  /**
   * Returns active immutable {@link VersionPin} views across all version domains held by in-flight
   * control-plane actions that maintenance expiration must retain.
   *
   * <p>Each returned {@link VersionPin} preserves {@code processId}, {@code actionClass}, {@code
   * versionDomain}, {@code pinnedVersionId}, and {@code retentionOrderMillis} (including
   * conservative {@code 0} lower bounds when an action's creation or snapshot timestamp is
   * unknown).
   *
   * @return immutable list of active {@link VersionPin}s, or an empty list if none are active
   */
  default List<VersionPin> getActiveVersionPins() {
    return Collections.emptyList();
  }

  /**
   * Returns active immutable {@link VersionPin} views in {@code versionDomain} held by in-flight
   * control-plane actions that maintenance expiration must retain.
   *
   * <p>The default implementation filters {@link #getActiveVersionPins()} by trimmed {@code
   * versionDomain} (matching {@link VersionPin#getVersionDomain()}) and returns an unmodifiable
   * list, returning an empty list when {@code versionDomain} is {@code null} or blank.
   *
   * @param versionDomain version domain identifier (for example {@code default}, {@code base}, or
   *     {@code change})
   * @return immutable list of active {@link VersionPin}s matching {@code versionDomain}, or an
   *     empty list if none match or {@code versionDomain} is {@code null} or blank
   */
  default List<VersionPin> getActiveVersionPins(String versionDomain) {
    if (versionDomain == null) {
      return Collections.emptyList();
    }
    String normalizedDomain = versionDomain.trim();
    if (normalizedDomain.isEmpty()) {
      return Collections.emptyList();
    }
    List<VersionPin> activePins = getActiveVersionPins();
    if (activePins == null || activePins.isEmpty()) {
      return Collections.emptyList();
    }
    List<VersionPin> filtered = new ArrayList<>();
    for (VersionPin pin : activePins) {
      if (pin != null && normalizedDomain.equals(pin.getVersionDomain())) {
        filtered.add(pin);
      }
    }
    return filtered.isEmpty() ? Collections.emptyList() : Collections.unmodifiableList(filtered);
  }
}
