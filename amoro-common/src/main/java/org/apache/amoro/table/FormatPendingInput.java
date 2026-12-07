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

package org.apache.amoro.table;

/**
 * Format-agnostic pending input abstraction for table optimization.
 *
 * <p>Core methods expose file totals meaningful across all lake formats, while optional default
 * breakdown accessors allow AMS metrics and table summaries to inspect delete-file and health-score
 * dimensions without depending on format-specific implementations.
 */
public interface FormatPendingInput extends TableSummaryProvider {

  /** Singleton empty pending input representing an uncalculated / zero-pending state. */
  FormatPendingInput EMPTY = new EmptyFormatPendingInput();

  /**
   * Whether confirmed time-driven demand remains valid; inspect in-memory state without file I/O.
   */
  default boolean canPlanWithoutSnapshotChange(
      org.apache.amoro.optimizing.OptimizationContext context, long now) {
    return false;
  }

  long getDataFileSize();

  int getDataFileCount();

  /** Returns physical records reported by the current table files when available. */
  default long getTotalFileRecords() {
    return 0L;
  }

  /**
   * Whether this pending input carries format-specific file/delete breakdown metrics and sub-score
   * details.
   */
  default boolean hasDetailedBreakdown() {
    return false;
  }

  /** Returns records contained in data files when reported by the format. */
  default long getDataFileRecords() {
    return 0L;
  }

  /** Returns the count of equality delete files when applicable to the format. */
  default int getEqualityDeleteFileCount() {
    return 0;
  }

  /** Returns total bytes of equality delete files when applicable to the format. */
  default long getEqualityDeleteBytes() {
    return 0L;
  }

  /** Returns records in equality delete files when applicable to the format. */
  default long getEqualityDeleteFileRecords() {
    return 0L;
  }

  /** Returns the count of positional delete files when applicable to the format. */
  default int getPositionalDeleteFileCount() {
    return 0;
  }

  /** Returns total bytes of positional delete files when applicable to the format. */
  default long getPositionalDeleteBytes() {
    return 0L;
  }

  /** Returns records in positional delete files when applicable to the format. */
  default long getPositionalDeleteFileRecords() {
    return 0L;
  }

  /** Returns the count of dangling delete files when applicable to the format. */
  default int getDanglingDeleteFileCount() {
    return 0;
  }

  /** Returns the small-file health sub-score when reported by the format. */
  default int getSmallFileScore() {
    return 0;
  }

  /** Returns the equality-delete health sub-score when reported by the format. */
  default int getEqualityDeleteScore() {
    return 0;
  }

  /** Returns the positional-delete health sub-score when reported by the format. */
  default int getPositionalDeleteScore() {
    return 0;
  }

  /** Concrete empty {@link FormatPendingInput} implementation safe for JSON deserialization. */
  final class EmptyFormatPendingInput implements FormatPendingInput {

    public EmptyFormatPendingInput() {}

    @Override
    public long getDataFileSize() {
      return 0L;
    }

    @Override
    public int getDataFileCount() {
      return 0;
    }

    @Override
    public int getHealthScore() {
      return -1;
    }

    @Override
    public int getTotalFileCount() {
      return 0;
    }

    @Override
    public long getTotalFileSize() {
      return 0L;
    }

    @Override
    public boolean equals(Object obj) {
      return obj instanceof EmptyFormatPendingInput;
    }

    @Override
    public int hashCode() {
      return EmptyFormatPendingInput.class.hashCode();
    }
  }
}
