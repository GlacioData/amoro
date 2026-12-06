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

import org.apache.amoro.AmoroTable;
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
import org.apache.amoro.server.utils.HiveLocationUtil;
import org.apache.amoro.table.MixedTable;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.Table;

import java.util.Collections;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * Default implementation of TableMaintainerContext for AMS. Adapts DefaultTableRuntime to
 * TableMaintainerContext interface.
 */
public class DefaultTableMaintainerContext implements TableMaintainerContext {

  private final DefaultTableRuntime tableRuntime;
  private final MixedTable mixedTable;
  private final VersionPinStore versionPins;

  public DefaultTableMaintainerContext(DefaultTableRuntime tableRuntime) {
    this(tableRuntime, null, null);
  }

  public DefaultTableMaintainerContext(DefaultTableRuntime tableRuntime, MixedTable mixedTable) {
    this(tableRuntime, mixedTable, null);
  }

  public DefaultTableMaintainerContext(
      DefaultTableRuntime tableRuntime, MixedTable mixedTable, VersionPinStore versionPins) {
    this.tableRuntime = tableRuntime;
    this.mixedTable = mixedTable;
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
    // Use HiveLocationUtil to get Hive location paths
    if (mixedTable == null) {
      return Collections.emptySet();
    }
    return HiveLocationUtil.getHiveLocation(mixedTable);
  }

  /** OptimizingInfo implementation based on DefaultTableRuntime. */
  private class DefaultOptimizingInfo implements OptimizingInfo {

    @Override
    public boolean isProcessing() {
      OptimizingStatus status = tableRuntime.getOptimizingStatus();
      return status.isProcessing() || status == OptimizingStatus.PLANNING || !pinnedIds().isEmpty();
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

      Set<Long> pins = pinnedIds();
      if (pins.isEmpty()) {
        return target;
      }

      // Snapshot IDs are opaque. Use the oldest timestamp across the legacy target and exact pins.
      Table table = snapshotTable();
      Snapshot oldest = target == Long.MAX_VALUE ? null : table.snapshot(target);
      for (long id : pins) {
        Snapshot pinned = table.snapshot(id);
        if (pinned == null) {
          // Expiration must stop when the pinned floor cannot be resolved.
          throw new IllegalStateException(
              "Cannot resolve pinned snapshot " + id + " in " + table.name());
        }
        if (oldest == null || pinned.timestampMillis() < oldest.timestampMillis()) {
          oldest = pinned;
        }
      }
      return oldest.snapshotId();
    }

    private Set<Long> pinnedIds() {
      if (versionPins == null) {
        return Collections.emptySet();
      }
      long tableId = tableRuntime.getTableIdentifier().getId();
      // Pins may have been written by another store instance or shard owner.
      versionPins.evictCache(tableId);
      return versionPins.loadOrGetActivePins(tableId).stream()
          .filter(
              pin ->
                  TableVersionStamp.DEFAULT_DOMAIN.equals(pin.getVersionDomain())
                      || TableVersionStamp.BASE_DOMAIN.equals(pin.getVersionDomain()))
          .map(VersionPin::getPinnedVersionId)
          .collect(Collectors.toSet());
    }

    private Table snapshotTable() {
      if (mixedTable != null) {
        return mixedTable.isKeyedTable()
            ? mixedTable.asKeyedTable().baseTable()
            : mixedTable.asUnkeyedTable();
      }
      AmoroTable<?> table = tableRuntime.loadTable();
      return (Table) table.originalTable();
    }
  }
}
