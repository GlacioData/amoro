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

package org.apache.amoro.server.controlplane.commit;

import org.apache.amoro.exception.RuntimeStateConflictException;
import org.apache.amoro.server.persistence.NestedSqlSession;
import org.apache.amoro.server.persistence.PersistentBase;
import org.apache.amoro.server.persistence.mapper.TableMetaMapper;
import org.apache.amoro.server.persistence.mapper.TableRuntimeMapper;
import org.apache.amoro.table.TableIdentifier;

import javax.annotation.Nullable;

import java.util.function.Function;

/** Serializes state changes with shard handoff and, when needed, blocker acquisition. */
public final class FencedTableTransaction extends PersistentBase {
  public <T> T execute(long tableId, long shardEpoch, Function<NestedSqlSession, T> action) {
    return execute(tableId, shardEpoch, null, action);
  }

  public <T> T execute(
      long tableId,
      long shardEpoch,
      @Nullable TableIdentifier identifier,
      Function<NestedSqlSession, T> action) {
    try (NestedSqlSession session = beginSession()) {
      try {
        if (identifier != null) {
          getMapper(session, TableMetaMapper.class)
              .lockTableIdentifier(
                  identifier.getCatalog(), identifier.getDatabase(), identifier.getTableName());
        }
        TableRuntimeMapper mapper = getMapper(session, TableRuntimeMapper.class);
        mapper.lockRuntimeRow(tableId);
        Long actualEpoch = mapper.selectShardEpoch(tableId);
        if (actualEpoch == null || actualEpoch != shardEpoch) {
          throw new RuntimeStateConflictException(tableId, "table_runtime");
        }
        T result = action.apply(session);
        session.commit();
        return result;
      } catch (RuntimeException | Error failure) {
        try {
          session.rollback();
        } catch (RuntimeException | Error rollbackFailure) {
          failure.addSuppressed(rollbackFailure);
        }
        throw failure;
      }
    }
  }
}
