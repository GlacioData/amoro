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

package org.apache.amoro.server.controlplane.persistence;

import org.apache.amoro.exception.RuntimeStateConflictException;
import org.apache.amoro.server.persistence.NestedSqlSession;
import org.apache.amoro.server.persistence.PersistentBase;
import org.apache.amoro.server.persistence.TableRuntimeMeta;
import org.apache.amoro.server.persistence.mapper.TableRuntimeMapper;

import java.util.Objects;
import java.util.function.ToIntFunction;

/** Gates runtime projections on a successful, committed ownership and version check. */
public class VersionedTableControlStore extends PersistentBase {
  public void updateRuntimeCas(
      TableRuntimeMeta updatedMeta,
      long expectedShardEpoch,
      long expectedStateVersion,
      Runnable afterCommitProjection) {
    update(
        updatedMeta.getTableId(),
        mapper ->
            mapper.updateRuntimeIfVersion(updatedMeta, expectedShardEpoch, expectedStateVersion),
        afterCommitProjection);
  }

  public void advanceShardEpochCas(
      long tableId, long expectedShardEpoch, long newShardEpoch, Runnable afterCommitProjection) {
    if (newShardEpoch <= expectedShardEpoch) {
      throw new IllegalArgumentException("new shard epoch must exceed the expected epoch");
    }
    update(
        tableId,
        mapper -> mapper.updateShardEpochIfMatch(tableId, expectedShardEpoch, newShardEpoch),
        afterCommitProjection);
  }

  private void update(
      long tableId, ToIntFunction<TableRuntimeMapper> write, Runnable afterCommitProjection) {
    Objects.requireNonNull(afterCommitProjection, "afterCommitProjection");
    doAs(
        TableRuntimeMapper.class,
        mapper -> {
          if (write.applyAsInt(mapper) != 1) {
            throw new RuntimeStateConflictException(tableId, "table_runtime");
          }
          NestedSqlSession.registerAfterCommit(afterCommitProjection);
        });
  }
}
