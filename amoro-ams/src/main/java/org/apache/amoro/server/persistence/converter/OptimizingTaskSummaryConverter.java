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

package org.apache.amoro.server.persistence.converter;

import org.apache.amoro.optimizing.CommonTaskMetricsSummary;
import org.apache.amoro.optimizing.TaskMetricsSummary;

import java.sql.CallableStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.Collections;
import java.util.concurrent.ConcurrentHashMap;

/** Reads format-specific history summaries without applying execution recovery admission rules. */
public class OptimizingTaskSummaryConverter extends JsonObjectConverter<TaskMetricsSummary> {

  /**
   * Converters keyed by resolved summary type so unknown historical factory names share the
   * normalized fallback converter instead of accumulating entries for arbitrary strings.
   */
  private static final ConcurrentHashMap<
          Class<? extends TaskMetricsSummary>, JsonObjectConverter<? extends TaskMetricsSummary>>
      SUMMARY_CONVERTERS = new ConcurrentHashMap<>();

  public OptimizingTaskSummaryConverter() {
    super(TaskMetricsSummary.class);
  }

  @Override
  public TaskMetricsSummary getNullableResult(ResultSet rs, String column) throws SQLException {
    return adapt(summaryConverter(rs).getNullableResult(rs, column));
  }

  @Override
  public TaskMetricsSummary getNullableResult(ResultSet rs, int column) throws SQLException {
    return adapt(summaryConverter(rs).getNullableResult(rs, column));
  }

  @Override
  public TaskMetricsSummary getNullableResult(CallableStatement cs, int column) {
    throw new UnsupportedOperationException("Task history requires ResultSet properties");
  }

  private JsonObjectConverter<? extends TaskMetricsSummary> summaryConverter(ResultSet rs)
      throws SQLException {
    Class<? extends TaskMetricsSummary> summaryClass =
        TaskRecoveryRegistry.instance()
            .historySummaryClass(TaskRecoveryRegistry.readFactoryImpl(rs));
    return SUMMARY_CONVERTERS.computeIfAbsent(summaryClass, JsonObjectConverter::new);
  }

  /**
   * Normalizes format-specific historical summaries (such as Paimon's {@code PaimonMetricsSummary})
   * into {@link CommonTaskMetricsSummary} so dashboard projections render canonical {@code
   * input-data-files(rewrite)} keys and human-readable byte sizes identically across formats.
   */
  static CommonTaskMetricsSummary adapt(TaskMetricsSummary summary) {
    if (summary == null || summary instanceof CommonTaskMetricsSummary) {
      return (CommonTaskMetricsSummary) summary;
    }
    return CommonTaskMetricsSummary.aggregate(Collections.singletonList(summary));
  }
}
