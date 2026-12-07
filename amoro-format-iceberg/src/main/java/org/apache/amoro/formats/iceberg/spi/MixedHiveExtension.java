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

package org.apache.amoro.formats.iceberg.spi;

import org.apache.amoro.ServerTableIdentifier;
import org.apache.amoro.TableRuntime;
import org.apache.amoro.config.OptimizingConfig;
import org.apache.amoro.optimizing.RewriteStageTask;
import org.apache.amoro.optimizing.plan.AbstractOptimizingEvaluator;
import org.apache.amoro.optimizing.plan.AbstractOptimizingPlanner;
import org.apache.amoro.process.ExecuteEngine;
import org.apache.amoro.process.TableProcess;
import org.apache.amoro.table.MixedTable;
import org.apache.amoro.table.TableSnapshot;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.expressions.Expression;

import javax.annotation.Nullable;

import java.util.Collection;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.function.BiConsumer;

/**
 * Internal SPI implemented by {@code amoro-mixed-hive} so {@code amoro-format-iceberg} can support
 * Mixed-Hive planning, commit synchronization, and Hive location exclusions without compile-time
 * dependency cycles.
 */
public interface MixedHiveExtension {

  /** Returns {@code true} if {@code table} is backed by Hive metadata/locations. */
  boolean isHiveTable(MixedTable table);

  /** Returns normalized URI paths of Hive table/partitions to exclude from orphan/snapshot GC. */
  Set<String> getHiveLocations(MixedTable table);

  /** Creates a Mixed-Hive optimizing evaluator. */
  AbstractOptimizingEvaluator createEvaluator(
      ServerTableIdentifier identifier,
      OptimizingConfig config,
      MixedTable table,
      TableSnapshot snapshot,
      int maxPendingPartitions,
      long lastMinorOptimizingTime,
      long lastFullOptimizingTime,
      long lastMajorOptimizingTime);

  /** Creates a Mixed-Hive optimizing planner. */
  AbstractOptimizingPlanner createPlanner(
      ServerTableIdentifier identifier,
      OptimizingConfig config,
      MixedTable table,
      TableSnapshot snapshot,
      Expression partitionFilter,
      long processId,
      double availableCore,
      long maxInputSizePerThread,
      long lastMinorOptimizingTime,
      long lastFullOptimizingTime,
      long lastMajorOptimizingTime);

  /**
   * Moves newly optimized target data files to Hive locations when required, returning the updated
   * {@link DataFile} list or {@code null} when no move was needed.
   */
  @Nullable
  List<DataFile> moveFilesToHiveIfNeeded(
      MixedTable table, Collection<RewriteStageTask> tasks, boolean moveFileToHive);

  /** Sets Hive commit properties on the Iceberg snapshot update when committing a Hive table. */
  void configureHiveCommitProperties(
      MixedTable table, boolean moveFileToHive, BiConsumer<String, String> propertySetter);

  /** Triggers Hive commit synchronization for the given table runtime. */
  Optional<TableProcess> triggerHiveCommitSync(
      TableRuntime tableRuntime, ExecuteEngine localEngine);

  /** Recovers a persisted Hive commit synchronization process for the given table runtime. */
  TableProcess recoverHiveCommitSync(TableRuntime tableRuntime, ExecuteEngine localEngine);

  /**
   * Idempotently reconciles Hive Metastore partition/table locations with the committed Iceberg
   * base store properties (after an Iceberg commit published while HMS sync was interrupted).
   */
  default void syncHiveMetadataIdempotently(MixedTable table) {}
}
