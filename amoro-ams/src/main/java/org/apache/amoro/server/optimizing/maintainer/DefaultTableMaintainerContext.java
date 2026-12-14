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

package org.apache.amoro.server.optimizing.maintainer;

import org.apache.amoro.config.TableConfiguration;
import org.apache.amoro.controlplane.spi.TableVersionStamp;
import org.apache.amoro.controlplane.spi.VersionPin;
import org.apache.amoro.maintainer.MaintainerMetrics;
import org.apache.amoro.maintainer.OptimizingInfo;
import org.apache.amoro.maintainer.TableMaintainerContext;
import org.apache.amoro.server.controlplane.persistence.VersionPinStore;
import org.apache.amoro.server.optimizing.OptimizingProcess;
import org.apache.amoro.server.optimizing.OptimizingStatus;
import org.apache.amoro.server.table.DefaultTableRuntime;
import org.apache.amoro.server.table.TableOrphanFilesCleaningMetrics;

import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;

/**
 * Format-agnostic {@link TableMaintainerContext} implementation for AMS adapting {@link
 * DefaultTableRuntime} and production {@link VersionPinStore} pins.
 */
public class DefaultTableMaintainerContext implements TableMaintainerContext {

  private static final String UNINITIALIZED_PERSISTENCE_MESSAGE =
      "Persistent configuration is not initialized yet.";

  private final DefaultTableRuntime tableRuntime;
  private final VersionPinStore versionPins;

  public DefaultTableMaintainerContext(DefaultTableRuntime tableRuntime) {
    this(tableRuntime, new VersionPinStore());
  }

  public DefaultTableMaintainerContext(
      DefaultTableRuntime tableRuntime, VersionPinStore versionPins) {
    this.tableRuntime = tableRuntime;
    this.versionPins = versionPins;
  }

  @Override
  public TableConfiguration getTableConfiguration() {
    return tableRuntime.getTableConfiguration();
  }

  @Override
  public MaintainerMetrics getMetrics() {
    TableOrphanFilesCleaningMetrics metrics = tableRuntime.getOrphanFilesCleaningMetrics();
    return new MaintainerMetrics() {
      @Override
      public void recordOrphanDataFilesCleaned(int expected, int cleaned) {
        metrics.completeOrphanDataFiles(expected, cleaned);
      }

      @Override
      public void recordOrphanMetadataFilesCleaned(int expected, int cleaned) {
        metrics.completeOrphanMetadataFiles(expected, cleaned);
      }
    };
  }

  @Override
  public OptimizingInfo getOptimizingInfo() {
    return new DefaultOptimizingInfo();
  }

  @Override
  public Set<String> getHiveLocationPaths() {
    return Collections.emptySet();
  }

  @Override
  public Set<Long> getPinnedVersionIds() {
    return getPinnedVersionIds(TableVersionStamp.DEFAULT_DOMAIN);
  }

  @Override
  public Set<Long> getPinnedVersionIds(String versionDomain) {
    List<VersionPin> pins = getActiveVersionPins(versionDomain);
    if (pins.isEmpty()) {
      return Collections.emptySet();
    }
    Set<Long> ordered = new LinkedHashSet<>();
    for (VersionPin pin : pins) {
      ordered.add(pin.getPinnedVersionId());
    }
    return Collections.unmodifiableSet(ordered);
  }

  @Override
  public List<VersionPin> getActiveVersionPins() {
    return loadActivePins(null);
  }

  @Override
  public List<VersionPin> getActiveVersionPins(String versionDomain) {
    String domain = versionDomain == null ? "" : versionDomain.trim();
    return domain.isEmpty() ? Collections.emptyList() : loadActivePins(domain);
  }

  private List<VersionPin> loadActivePins(String domain) {
    if (versionPins == null
        || tableRuntime == null
        || tableRuntime.getTableIdentifier() == null
        || tableRuntime.getTableIdentifier().getId() == null) {
      return Collections.emptyList();
    }
    long tableId = tableRuntime.getTableIdentifier().getId();
    List<VersionPin> pins;
    try {
      // Pins may have been written by another store instance or shard owner.
      versionPins.evictCache(tableId);
      pins = versionPins.loadOrGetActivePins(tableId);
    } catch (IllegalStateException e) {
      if (UNINITIALIZED_PERSISTENCE_MESSAGE.equals(e.getMessage())) {
        return Collections.emptyList();
      }
      throw e;
    }
    if (pins == null || pins.isEmpty()) {
      return Collections.emptyList();
    }
    // Keep the immutable pin itself, including its original domain and zero retention floor.
    List<VersionPin> selected = new ArrayList<>(pins.size());
    for (VersionPin pin : pins) {
      if (pin != null && (domain == null || matchesDomain(pin, domain))) {
        selected.add(pin);
      }
    }
    return Collections.unmodifiableList(selected);
  }

  private static boolean matchesDomain(VersionPin pin, String requestedDomain) {
    String pinDomain = pin.getVersionDomain();
    if (TableVersionStamp.DEFAULT_DOMAIN.equals(requestedDomain)
        || TableVersionStamp.BASE_DOMAIN.equals(requestedDomain)) {
      return TableVersionStamp.DEFAULT_DOMAIN.equals(pinDomain)
          || TableVersionStamp.BASE_DOMAIN.equals(pinDomain);
    }
    return requestedDomain.equals(pinDomain);
  }

  /** OptimizingInfo implementation based on DefaultTableRuntime and active {@link VersionPin}s. */
  private class DefaultOptimizingInfo implements OptimizingInfo {

    @Override
    public boolean isProcessing() {
      OptimizingStatus status = tableRuntime.getOptimizingStatus();
      return status.isProcessing()
          || status == OptimizingStatus.PLANNING
          || !getActiveVersionPins().isEmpty();
    }

    @Override
    public long getTargetSnapshotId() {
      OptimizingStatus status = tableRuntime.getOptimizingStatus();
      OptimizingProcess process = tableRuntime.getOptimizingProcess();
      long target = Long.MAX_VALUE;
      if (process != null && (status.isProcessing() || status == OptimizingStatus.PLANNING)) {
        target = process.getTargetSnapshotId();
      } else if (status == OptimizingStatus.PLANNING) {
        long planningSnapshot = tableRuntime.getCurrentSnapshotId();
        if (planningSnapshot > 0) {
          target = planningSnapshot;
        }
      }
      if (target != Long.MAX_VALUE) {
        return target;
      }

      List<VersionPin> pins = getActiveVersionPins(TableVersionStamp.DEFAULT_DOMAIN);
      if (pins.isEmpty()) {
        return Long.MAX_VALUE;
      }
      return pins.stream()
          .min(
              Comparator.comparingLong(
                  pin -> {
                    long order = pin.getRetentionOrderMillis();
                    return order == TableVersionStamp.UNKNOWN_ORDER ? Long.MAX_VALUE : order;
                  }))
          .map(VersionPin::getPinnedVersionId)
          .orElse(Long.MAX_VALUE);
    }
  }
}
