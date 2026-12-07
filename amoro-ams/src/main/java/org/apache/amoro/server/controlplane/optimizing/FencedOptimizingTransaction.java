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

package org.apache.amoro.server.controlplane.optimizing;

import org.apache.amoro.exception.RuntimeStateConflictException;
import org.apache.amoro.server.persistence.NestedSqlSession;
import org.apache.amoro.server.persistence.PersistenceFailureReporter;
import org.apache.amoro.server.persistence.PersistentBase;
import org.apache.amoro.server.persistence.mapper.TableRuntimeMapper;

import java.util.function.Function;

/** Starts each task or recovery write by locking the table row at the expected shard epoch. */
final class FencedOptimizingTransaction extends PersistentBase {
  <T> T execute(long tableId, long epoch, Function<NestedSqlSession, T> action) {
    try (NestedSqlSession session = beginSession()) {
      try {
        if (getMapper(session, TableRuntimeMapper.class).lockTableRuntimeAtEpoch(tableId, epoch)
            != 1) {
          throw new RuntimeStateConflictException(tableId, "shard_epoch");
        }
        T result = action.apply(session);
        session.commit();
        return result;
      } catch (RuntimeException | Error failure) {
        PersistenceFailureReporter.record(PersistenceFailureReporter.Phase.STATEMENT, failure);
        rollbackAfterFailure(session, failure);
        throw failure;
      }
    }
  }
}
