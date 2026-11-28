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

package org.apache.amoro.formats.paimon.optimizing;

import org.apache.amoro.shade.guava32.com.google.common.collect.ImmutableMap;
import org.apache.paimon.CoreOptions;
import org.apache.paimon.table.FileStoreTable;

import java.util.Map;

/**
 * Shared option overrides for committers that publish prepared messages without native maintenance.
 */
public final class PaimonCommitOptions {

  // Paimon 1.4.2 TableCommitImpl creates a single-thread "expire-main-thread" executor whenever
  // snapshot.expire.execution-mode != SYNC, even when write-only=true disables expiration itself
  // (TableCommitImpl.java#L118-L124, AbstractFileStoreTable.java#L469-L508). Force both write-only
  // and sync expire mode via copyWithoutTimeTravel (AbstractFileStoreTable.java#L328-L379).
  // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/table/sink/TableCommitImpl.java#L118-L124
  private static final Map<String, String> COMMIT_ONLY_OVERRIDES =
      ImmutableMap.of(
          CoreOptions.WRITE_ONLY.key(),
          "true",
          CoreOptions.SNAPSHOT_EXPIRE_EXECUTION_MODE.key(),
          CoreOptions.ExpireExecutionMode.SYNC.toString());

  private PaimonCommitOptions() {}

  /**
   * Avoids an unused expiration executor for write-only append tables. Paimon may run native
   * maintenance at commit time when {@code write-only} was disabled while an append task was in
   * flight. See Paimon 1.4.2 {@code AbstractFileStoreTable#newCommit} and {@code #snapshotExpire}.
   */
  // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/table/AbstractFileStoreTable.java#L469-L507
  public static <T extends FileStoreTable> T appendCommitTable(T table) {
    if (table == null) {
      return null;
    }
    CoreOptions options = table.coreOptions();
    if (options == null
        || !options.writeOnly()
        || options.toConfiguration().get(CoreOptions.SNAPSHOT_EXPIRE_EXECUTION_MODE)
            == CoreOptions.ExpireExecutionMode.SYNC) {
      return table;
    }
    return commitOnlyCopy(table);
  }

  /**
   * Unconditionally creates an isolated commit-only copy via {@code copyWithoutTimeTravel} (falling
   * back to {@code table} only for unit-test mocks returning {@code null}).
   */
  @SuppressWarnings("unchecked")
  public static <T extends FileStoreTable> T commitOnlyCopy(T table) {
    if (table == null) {
      return null;
    }
    T copied = (T) table.copyWithoutTimeTravel(COMMIT_ONLY_OVERRIDES);
    return copied != null ? copied : table;
  }
}
