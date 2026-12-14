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

import org.apache.amoro.exception.OptimizingCommitException;

/**
 * Internal abstraction for committing optimizing results, used by {@code FormatLifecyclePlugin}
 * implementations. Each format module provides its own committer implementation (e.g.,
 * UnKeyedTableCommit, KeyedTableCommit for Iceberg).
 */
public interface TableOptimizingCommitter {

  /** Inspect existing publication only; REPLAN does not assert that publication never occurred. */
  enum ReconciliationResult {
    PUBLISHED,
    REPLAN
  }

  /**
   * After the caller fences old commits, reconcile results without publishing or deleting old
   * outputs. Propagate I/O failures; callers must retain the process owner until reconciliation
   * succeeds.
   */
  default ReconciliationResult reconcile() throws OptimizingCommitException {
    throw new UnsupportedOperationException("Read-only commit reconciliation is not supported");
  }

  /** Describes whether a commit is a normal first attempt or a replay after AMS recovery. */
  enum CommitMode {
    NORMAL,
    RECOVERY_REPLAY
  }

  /** Commit the optimizing results to the table. */
  void commit() throws OptimizingCommitException;

  /**
   * Commit the optimizing results using the requested mode.
   *
   * <p>The default implementation preserves compatibility for format committers that do not need
   * recovery-specific behavior.
   */
  default void commit(CommitMode mode) throws OptimizingCommitException {
    commit();
  }
}
