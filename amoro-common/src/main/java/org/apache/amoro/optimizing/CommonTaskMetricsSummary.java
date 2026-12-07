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

import org.apache.amoro.shade.guava32.com.google.common.base.MoreObjects;
import org.apache.amoro.shade.jackson2.com.fasterxml.jackson.annotation.JsonAlias;
import org.apache.amoro.shade.jackson2.com.fasterxml.jackson.annotation.JsonAutoDetect;
import org.apache.amoro.shade.jackson2.com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import org.apache.amoro.table.descriptor.FilesStatistics;
import org.apache.amoro.table.descriptor.FilesStatisticsBuilder;
import org.apache.amoro.utils.CommonUtil;

import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;

/**
 * Format-agnostic {@link TaskMetricsSummary} implementation shared across AMS dashboard, optimizing
 * process aggregation, and history views without referencing format-specific summary classes.
 */
@JsonIgnoreProperties(ignoreUnknown = true)
@JsonAutoDetect(
    fieldVisibility = JsonAutoDetect.Visibility.ANY,
    getterVisibility = JsonAutoDetect.Visibility.NONE,
    isGetterVisibility = JsonAutoDetect.Visibility.NONE)
public final class CommonTaskMetricsSummary implements TaskMetricsSummary {

  public static final CommonTaskMetricsSummary EMPTY = new CommonTaskMetricsSummary();

  private int rewriteDataFileCnt;
  private long rewriteDataSize;
  private long rewriteDataRecordCnt;

  @JsonAlias("rewritePosDataFileCnt")
  private int readOnlyDataFileCnt;

  @JsonAlias("rewritePosDataSize")
  private long readOnlyDataSize;

  @JsonAlias("rewritePosDataRecordCnt")
  private long readOnlyDataRecordCnt;

  private int eqDeleteFileCnt;
  private long equalityDeleteSize;
  private long eqDeleteRecordCnt;
  private int posDeleteFileCnt;
  private long positionDeleteSize;
  private long posDeleteRecordCnt;
  private int newDataFileCnt;
  private long newDataSize;
  private long newDataRecordCnt;
  private int newDeleteFileCnt;
  private long newDeleteSize;
  private long newDeleteRecordCnt;

  public CommonTaskMetricsSummary() {
    this(0, 0L, 0L, 0, 0L, 0L, 0, 0L, 0L, 0, 0L, 0L, 0, 0L, 0L, 0, 0L, 0L);
  }

  private CommonTaskMetricsSummary(
      int rewriteDataFileCnt,
      long rewriteDataSize,
      long rewriteDataRecordCnt,
      int readOnlyDataFileCnt,
      long readOnlyDataSize,
      long readOnlyDataRecordCnt,
      int eqDeleteFileCnt,
      long equalityDeleteSize,
      long eqDeleteRecordCnt,
      int posDeleteFileCnt,
      long positionDeleteSize,
      long posDeleteRecordCnt,
      int newDataFileCnt,
      long newDataSize,
      long newDataRecordCnt,
      int newDeleteFileCnt,
      long newDeleteSize,
      long newDeleteRecordCnt) {
    this.rewriteDataFileCnt = rewriteDataFileCnt;
    this.rewriteDataSize = rewriteDataSize;
    this.rewriteDataRecordCnt = rewriteDataRecordCnt;
    this.readOnlyDataFileCnt = readOnlyDataFileCnt;
    this.readOnlyDataSize = readOnlyDataSize;
    this.readOnlyDataRecordCnt = readOnlyDataRecordCnt;
    this.eqDeleteFileCnt = eqDeleteFileCnt;
    this.equalityDeleteSize = equalityDeleteSize;
    this.eqDeleteRecordCnt = eqDeleteRecordCnt;
    this.posDeleteFileCnt = posDeleteFileCnt;
    this.positionDeleteSize = positionDeleteSize;
    this.posDeleteRecordCnt = posDeleteRecordCnt;
    this.newDataFileCnt = newDataFileCnt;
    this.newDataSize = newDataSize;
    this.newDataRecordCnt = newDataRecordCnt;
    this.newDeleteFileCnt = newDeleteFileCnt;
    this.newDeleteSize = newDeleteSize;
    this.newDeleteRecordCnt = newDeleteRecordCnt;
  }

  public static CommonTaskMetricsSummary ofStats(
      int rewriteDataFileCnt,
      long rewriteDataSize,
      long rewriteDataRecordCnt,
      int newDataFileCnt,
      long newDataSize,
      long newDataRecordCnt) {
    return new CommonTaskMetricsSummary(
        Math.max(0, rewriteDataFileCnt),
        Math.max(0L, rewriteDataSize),
        Math.max(0L, rewriteDataRecordCnt),
        0,
        0L,
        0L,
        0,
        0L,
        0L,
        0,
        0L,
        0L,
        Math.max(0, newDataFileCnt),
        Math.max(0L, newDataSize),
        Math.max(0L, newDataRecordCnt),
        0,
        0L,
        0L);
  }

  /** Reconstructs a normalized summary from its persisted string map representation. */
  public static CommonTaskMetricsSummary fromMap(Map<String, String> summary) {
    if (summary == null || summary.isEmpty()) {
      return EMPTY;
    }
    boolean hasRewriteKeys =
        summary.containsKey(INPUT_DATA_FILES)
            || summary.containsKey(INPUT_DATA_SIZE)
            || summary.containsKey(INPUT_DATA_RECORDS);
    int rewriteFiles =
        clampPositiveInt(
            parseLongOr(summary.get(hasRewriteKeys ? INPUT_DATA_FILES : AGG_INPUT_DATA_FILES), 0L));
    long rewriteBytes =
        Math.max(
            0L,
            parseLongOr(summary.get(hasRewriteKeys ? INPUT_DATA_SIZE : AGG_INPUT_DATA_SIZE), 0L));
    long rewriteRecords =
        Math.max(
            0L,
            parseLongOr(
                summary.get(hasRewriteKeys ? INPUT_DATA_RECORDS : AGG_INPUT_DATA_RECORDS), 0L));

    int readOnlyFiles = clampPositiveInt(parseLongOr(summary.get(INPUT_READ_ONLY_DATA_FILES), 0L));
    long readOnlyBytes = Math.max(0L, parseLongOr(summary.get(INPUT_READ_ONLY_DATA_SIZE), 0L));
    long readOnlyRecords = Math.max(0L, parseLongOr(summary.get(INPUT_READ_ONLY_DATA_RECORDS), 0L));

    int eqDelFiles = clampPositiveInt(parseLongOr(summary.get(INPUT_EQ_DELETE_FILES), 0L));
    long eqDelBytes = Math.max(0L, parseLongOr(summary.get(INPUT_EQ_DELETE_SIZE), 0L));
    long eqDelRecords = Math.max(0L, parseLongOr(summary.get(INPUT_EQ_DELETE_RECORDS), 0L));

    int posDelFiles = clampPositiveInt(parseLongOr(summary.get(INPUT_POS_DELETE_FILES), 0L));
    long posDelBytes = Math.max(0L, parseLongOr(summary.get(INPUT_POS_DELETE_SIZE), 0L));
    long posDelRecords = Math.max(0L, parseLongOr(summary.get(INPUT_POS_DELETE_RECORDS), 0L));

    int outDataFiles = clampPositiveInt(parseLongOr(summary.get(OUTPUT_DATA_FILES), 0L));
    long outDataBytes = Math.max(0L, parseLongOr(summary.get(OUTPUT_DATA_SIZE), 0L));
    long outDataRecords = Math.max(0L, parseLongOr(summary.get(OUTPUT_DATA_RECORDS), 0L));

    int outDelFiles = clampPositiveInt(parseLongOr(summary.get(OUTPUT_DELETE_FILES), 0L));
    long outDelBytes = Math.max(0L, parseLongOr(summary.get(OUTPUT_DELETE_SIZE), 0L));
    long outDelRecords = Math.max(0L, parseLongOr(summary.get(OUTPUT_DELETE_RECORDS), 0L));

    return new CommonTaskMetricsSummary(
        rewriteFiles,
        rewriteBytes,
        rewriteRecords,
        readOnlyFiles,
        readOnlyBytes,
        readOnlyRecords,
        eqDelFiles,
        eqDelBytes,
        eqDelRecords,
        posDelFiles,
        posDelBytes,
        posDelRecords,
        outDataFiles,
        outDataBytes,
        outDataRecords,
        outDelFiles,
        outDelBytes,
        outDelRecords);
  }

  /** Aggregates any mix of format-specific {@link TaskMetricsSummary} instances. */
  public static CommonTaskMetricsSummary aggregate(
      Collection<? extends TaskMetricsSummary> taskSummaries) {
    if (taskSummaries == null || taskSummaries.isEmpty()) {
      return EMPTY;
    }
    long rewriteFiles = 0L;
    long rewriteBytes = 0L;
    long rewriteRecords = 0L;
    long readOnlyFiles = 0L;
    long readOnlyBytes = 0L;
    long readOnlyRecords = 0L;
    long eqDelFiles = 0L;
    long eqDelBytes = 0L;
    long eqDelRecords = 0L;
    long posDelFiles = 0L;
    long posDelBytes = 0L;
    long posDelRecords = 0L;
    long outDataFiles = 0L;
    long outDataBytes = 0L;
    long outDataRecords = 0L;
    long outDelFiles = 0L;
    long outDelBytes = 0L;
    long outDelRecords = 0L;

    for (TaskMetricsSummary item : taskSummaries) {
      if (item == null) {
        continue;
      }
      CommonTaskMetricsSummary s =
          item instanceof CommonTaskMetricsSummary
              ? (CommonTaskMetricsSummary) item
              : fromMap(item.summaryAsMap(false));
      rewriteFiles += s.rewriteDataFileCnt;
      rewriteBytes += s.rewriteDataSize;
      rewriteRecords += s.rewriteDataRecordCnt;
      readOnlyFiles += s.readOnlyDataFileCnt;
      readOnlyBytes += s.readOnlyDataSize;
      readOnlyRecords += s.readOnlyDataRecordCnt;
      eqDelFiles += s.eqDeleteFileCnt;
      eqDelBytes += s.equalityDeleteSize;
      eqDelRecords += s.eqDeleteRecordCnt;
      posDelFiles += s.posDeleteFileCnt;
      posDelBytes += s.positionDeleteSize;
      posDelRecords += s.posDeleteRecordCnt;
      outDataFiles += s.newDataFileCnt;
      outDataBytes += s.newDataSize;
      outDataRecords += s.newDataRecordCnt;
      outDelFiles += s.newDeleteFileCnt;
      outDelBytes += s.newDeleteSize;
      outDelRecords += s.newDeleteRecordCnt;
    }

    return new CommonTaskMetricsSummary(
        clampPositiveInt(rewriteFiles),
        rewriteBytes,
        rewriteRecords,
        clampPositiveInt(readOnlyFiles),
        readOnlyBytes,
        readOnlyRecords,
        clampPositiveInt(eqDelFiles),
        eqDelBytes,
        eqDelRecords,
        clampPositiveInt(posDelFiles),
        posDelBytes,
        posDelRecords,
        clampPositiveInt(outDataFiles),
        outDataBytes,
        outDataRecords,
        clampPositiveInt(outDelFiles),
        outDelBytes,
        outDelRecords);
  }

  @Override
  public Map<String, String> summaryAsMap(boolean humanReadable) {
    Map<String, String> summary = new LinkedHashMap<>();
    put(summary, INPUT_DATA_FILES, rewriteDataFileCnt, false);
    put(summary, INPUT_DATA_SIZE, rewriteDataSize, humanReadable);
    put(summary, INPUT_DATA_RECORDS, rewriteDataRecordCnt, false);
    putIfPositive(summary, INPUT_READ_ONLY_DATA_FILES, readOnlyDataFileCnt, false);
    putIfPositive(summary, INPUT_READ_ONLY_DATA_SIZE, readOnlyDataSize, humanReadable);
    putIfPositive(summary, INPUT_READ_ONLY_DATA_RECORDS, readOnlyDataRecordCnt, false);
    putIfPositive(summary, INPUT_EQ_DELETE_FILES, eqDeleteFileCnt, false);
    putIfPositive(summary, INPUT_EQ_DELETE_SIZE, equalityDeleteSize, humanReadable);
    putIfPositive(summary, INPUT_EQ_DELETE_RECORDS, eqDeleteRecordCnt, false);
    putIfPositive(summary, INPUT_POS_DELETE_FILES, posDeleteFileCnt, false);
    putIfPositive(summary, INPUT_POS_DELETE_SIZE, positionDeleteSize, humanReadable);
    putIfPositive(summary, INPUT_POS_DELETE_RECORDS, posDeleteRecordCnt, false);
    put(summary, OUTPUT_DATA_FILES, newDataFileCnt, false);
    put(summary, OUTPUT_DATA_SIZE, newDataSize, humanReadable);
    put(summary, OUTPUT_DATA_RECORDS, newDataRecordCnt, false);
    putIfPositive(summary, OUTPUT_DELETE_FILES, newDeleteFileCnt, false);
    putIfPositive(summary, OUTPUT_DELETE_SIZE, newDeleteSize, humanReadable);
    putIfPositive(summary, OUTPUT_DELETE_RECORDS, newDeleteRecordCnt, false);
    return summary;
  }

  @Override
  public FilesStatistics getInputFilesStatistics() {
    FilesStatisticsBuilder builder = new FilesStatisticsBuilder();
    builder.addFiles(equalityDeleteSize, eqDeleteFileCnt);
    builder.addFiles(positionDeleteSize, posDeleteFileCnt);
    builder.addFiles(rewriteDataSize, rewriteDataFileCnt);
    builder.addFiles(readOnlyDataSize, readOnlyDataFileCnt);
    return builder.build();
  }

  @Override
  public FilesStatistics getOptimizingFilesStatistics() {
    FilesStatisticsBuilder builder = new FilesStatisticsBuilder();
    builder.addFiles(equalityDeleteSize, eqDeleteFileCnt);
    builder.addFiles(positionDeleteSize, posDeleteFileCnt);
    builder.addFiles(rewriteDataSize, rewriteDataFileCnt);
    return builder.build();
  }

  @Override
  public FilesStatistics getOutputFilesStatistics() {
    FilesStatisticsBuilder builder = new FilesStatisticsBuilder();
    builder.addFiles(newDataSize, newDataFileCnt);
    builder.addFiles(newDeleteSize, newDeleteFileCnt);
    return builder.build();
  }

  public int getRewriteDataFileCnt() {
    return rewriteDataFileCnt;
  }

  public long getRewriteDataSize() {
    return rewriteDataSize;
  }

  public long getRewriteDataRecordCnt() {
    return rewriteDataRecordCnt;
  }

  public int getReadOnlyDataFileCnt() {
    return readOnlyDataFileCnt;
  }

  public long getReadOnlyDataSize() {
    return readOnlyDataSize;
  }

  public long getReadOnlyDataRecordCnt() {
    return readOnlyDataRecordCnt;
  }

  public int getEqDeleteFileCnt() {
    return eqDeleteFileCnt;
  }

  public long getEqualityDeleteSize() {
    return equalityDeleteSize;
  }

  public long getEqDeleteRecordCnt() {
    return eqDeleteRecordCnt;
  }

  public int getPosDeleteFileCnt() {
    return posDeleteFileCnt;
  }

  public long getPositionDeleteSize() {
    return positionDeleteSize;
  }

  public long getPosDeleteRecordCnt() {
    return posDeleteRecordCnt;
  }

  public int getNewDataFileCnt() {
    return newDataFileCnt;
  }

  public long getNewDataSize() {
    return newDataSize;
  }

  public long getNewDataRecordCnt() {
    return newDataRecordCnt;
  }

  public int getNewDeleteFileCnt() {
    return newDeleteFileCnt;
  }

  public long getNewDeleteSize() {
    return newDeleteSize;
  }

  public long getNewDeleteRecordCnt() {
    return newDeleteRecordCnt;
  }

  private static void putIfPositive(
      Map<String, String> summary, String key, long value, boolean humanReadable) {
    if (value > 0L) {
      put(summary, key, value, humanReadable);
    }
  }

  private static void put(
      Map<String, String> summary, String key, long value, boolean humanReadable) {
    summary.put(key, humanReadable ? CommonUtil.byteToXB(value) : String.valueOf(value));
  }

  private static long parseLongOr(String value, long fallback) {
    if (value == null || value.isEmpty()) {
      return fallback;
    }
    try {
      return Long.parseLong(value.trim());
    } catch (NumberFormatException e) {
      return fallback;
    }
  }

  private static int clampPositiveInt(long value) {
    if (value <= 0L) {
      return 0;
    }
    return value > Integer.MAX_VALUE ? Integer.MAX_VALUE : (int) value;
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) {
      return true;
    }
    if (!(o instanceof CommonTaskMetricsSummary)) {
      return false;
    }
    CommonTaskMetricsSummary that = (CommonTaskMetricsSummary) o;
    return rewriteDataFileCnt == that.rewriteDataFileCnt
        && rewriteDataSize == that.rewriteDataSize
        && rewriteDataRecordCnt == that.rewriteDataRecordCnt
        && readOnlyDataFileCnt == that.readOnlyDataFileCnt
        && readOnlyDataSize == that.readOnlyDataSize
        && readOnlyDataRecordCnt == that.readOnlyDataRecordCnt
        && eqDeleteFileCnt == that.eqDeleteFileCnt
        && equalityDeleteSize == that.equalityDeleteSize
        && eqDeleteRecordCnt == that.eqDeleteRecordCnt
        && posDeleteFileCnt == that.posDeleteFileCnt
        && positionDeleteSize == that.positionDeleteSize
        && posDeleteRecordCnt == that.posDeleteRecordCnt
        && newDataFileCnt == that.newDataFileCnt
        && newDataSize == that.newDataSize
        && newDataRecordCnt == that.newDataRecordCnt
        && newDeleteFileCnt == that.newDeleteFileCnt
        && newDeleteSize == that.newDeleteSize
        && newDeleteRecordCnt == that.newDeleteRecordCnt;
  }

  @Override
  public int hashCode() {
    return Objects.hash(
        rewriteDataFileCnt,
        rewriteDataSize,
        rewriteDataRecordCnt,
        readOnlyDataFileCnt,
        readOnlyDataSize,
        readOnlyDataRecordCnt,
        eqDeleteFileCnt,
        equalityDeleteSize,
        eqDeleteRecordCnt,
        posDeleteFileCnt,
        positionDeleteSize,
        posDeleteRecordCnt,
        newDataFileCnt,
        newDataSize,
        newDataRecordCnt,
        newDeleteFileCnt,
        newDeleteSize,
        newDeleteRecordCnt);
  }

  @Override
  public String toString() {
    return MoreObjects.toStringHelper(this)
        .add("rewriteDataFileCnt", rewriteDataFileCnt)
        .add("rewriteDataSize", rewriteDataSize)
        .add("rewriteDataRecordCnt", rewriteDataRecordCnt)
        .add("readOnlyDataFileCnt", readOnlyDataFileCnt)
        .add("readOnlyDataSize", readOnlyDataSize)
        .add("readOnlyDataRecordCnt", readOnlyDataRecordCnt)
        .add("eqDeleteFileCnt", eqDeleteFileCnt)
        .add("equalityDeleteSize", equalityDeleteSize)
        .add("eqDeleteRecordCnt", eqDeleteRecordCnt)
        .add("posDeleteFileCnt", posDeleteFileCnt)
        .add("positionDeleteSize", positionDeleteSize)
        .add("posDeleteRecordCnt", posDeleteRecordCnt)
        .add("newDataFileCnt", newDataFileCnt)
        .add("newDataSize", newDataSize)
        .add("newDataRecordCnt", newDataRecordCnt)
        .add("newDeleteFileCnt", newDeleteFileCnt)
        .add("newDeleteSize", newDeleteSize)
        .add("newDeleteRecordCnt", newDeleteRecordCnt)
        .toString();
  }
}
