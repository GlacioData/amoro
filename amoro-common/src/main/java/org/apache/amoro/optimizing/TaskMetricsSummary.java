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

import org.apache.amoro.process.StagedTaskDescriptor;
import org.apache.amoro.table.descriptor.FilesStatistics;

import java.util.Collection;
import java.util.Map;

/**
 * Format-agnostic task-level metrics summary abstraction that lives in {@code amoro-common} so that
 * {@link StagedTaskDescriptor#toMetricsSummary()} can declare a return type without dragging
 * Iceberg/Paimon types across the module boundary.
 *
 * <p>The Iceberg {@code MetricsSummary} implements this interface directly; other formats (such as
 * Paimon or Lance) expose compatible keys via {@link #summaryAsMap(boolean)} so downstream
 * aggregation and dashboard projections can treat every format uniformly.
 */
public interface TaskMetricsSummary {

  // Canonical detailed dashboard/process summary keys.
  String INPUT_DATA_FILES = "input-data-files(rewrite)";
  String INPUT_DATA_SIZE = "input-data-size(rewrite)";
  String INPUT_DATA_RECORDS = "input-data-records(rewrite)";
  String INPUT_READ_ONLY_DATA_FILES = "input-data-files(read-only)";
  String INPUT_READ_ONLY_DATA_SIZE = "input-data-size(read-only)";
  String INPUT_READ_ONLY_DATA_RECORDS = "input-data-records(read-only)";
  String INPUT_EQ_DELETE_FILES = "input-equality-delete-files";
  String INPUT_EQ_DELETE_SIZE = "input-equality-delete-size";
  String INPUT_EQ_DELETE_RECORDS = "input-equality-delete-records";
  String INPUT_POS_DELETE_FILES = "input-position-delete-files";
  String INPUT_POS_DELETE_SIZE = "input-position-delete-size";
  String INPUT_POS_DELETE_RECORDS = "input-position-delete-records";
  String OUTPUT_DATA_FILES = "output-data-files";
  String OUTPUT_DATA_SIZE = "output-data-size";
  String OUTPUT_DATA_RECORDS = "output-data-records";
  String OUTPUT_DELETE_FILES = "output-delete-files";
  String OUTPUT_DELETE_SIZE = "output-delete-size";
  String OUTPUT_DELETE_RECORDS = "output-delete-records";

  // Aggregate-path keys (no format suffix). New formats' summaryAsMap() should use these keys
  // so that summary aggregation can read them uniformly.
  String AGG_INPUT_DATA_RECORDS = "input-data-records";
  String AGG_OUTPUT_DATA_RECORDS = "output-data-records";

  String AGG_INPUT_DATA_FILES = "input-data-files";
  String AGG_INPUT_DATA_SIZE = "input-data-size";
  String AGG_OUTPUT_DATA_FILES = "output-data-files";
  String AGG_OUTPUT_DATA_SIZE = "output-data-size";

  /** Returns an empty immutable {@link TaskMetricsSummary}. */
  static TaskMetricsSummary empty() {
    return CommonTaskMetricsSummary.EMPTY;
  }

  /** Reconstructs a normalized summary from a persisted {@code summaryAsMap(false)} map. */
  static TaskMetricsSummary fromMap(Map<String, String> summary) {
    return CommonTaskMetricsSummary.fromMap(summary);
  }

  /** Aggregates any mix of {@link TaskMetricsSummary} instances across formats. */
  static TaskMetricsSummary aggregate(Collection<? extends TaskMetricsSummary> taskSummaries) {
    return CommonTaskMetricsSummary.aggregate(taskSummaries);
  }

  /**
   * Serialize the summary as a flat {@code key -> stringified value} map, the canonical shape
   * persisted in process tables and rendered by the dashboard.
   *
   * @param humanReadable when {@code true}, byte counts may be pretty-printed (e.g. {@code 1.2 GB})
   *     instead of raw byte numbers; when {@code false}, emit raw numeric strings
   */
  Map<String, String> summaryAsMap(boolean humanReadable);

  /** Returns total input file count and byte size (including read-only and delete inputs). */
  default FilesStatistics getInputFilesStatistics() {
    return CommonTaskMetricsSummary.fromMap(summaryAsMap(false)).getInputFilesStatistics();
  }

  /** Returns input file count and byte size actively rewritten/compacted. */
  default FilesStatistics getOptimizingFilesStatistics() {
    return CommonTaskMetricsSummary.fromMap(summaryAsMap(false)).getOptimizingFilesStatistics();
  }

  /** Returns total output file count and byte size across data and delete files. */
  default FilesStatistics getOutputFilesStatistics() {
    return CommonTaskMetricsSummary.fromMap(summaryAsMap(false)).getOutputFilesStatistics();
  }
}
