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
import java.util.function.Supplier;

/**
 * Locks the optional identifier before the runtime row. Check bucket ownership before entering:
 * shard handoff locks the bucket first. Callbacks may check local ownership and mutate child rows,
 * but must defer JVM runtime locks to after-commit projections.
 */
public final class FencedTableTransaction extends PersistentBase {
  private static final NestedSqlSession.TransactionLocal<RuntimeFence> FENCE =
      new NestedSqlSession.TransactionLocal<>();
  private static final ThreadLocal<PublicationGuard> PUBLICATION_GUARD = new ThreadLocal<>();

  // The synchronous commit coordinator opens independent transactions around native I/O.
  // Check before each one, including retries of an already known publication outcome.
  public static <T> T withPublicationGuard(
      long tableId, long shardEpoch, Runnable checkOwnership, Supplier<T> publication) {
    PublicationGuard previous = PUBLICATION_GUARD.get();
    PUBLICATION_GUARD.set(
        (id, epoch) -> {
          if (id == tableId && epoch == shardEpoch) {
            checkOwnership.run();
          }
        });
    try {
      return publication.get();
    } finally {
      if (previous == null) {
        PUBLICATION_GUARD.remove();
      } else {
        PUBLICATION_GUARD.set(previous);
      }
    }
  }

  private interface PublicationGuard {
    void check(long tableId, long shardEpoch);
  }

  public static boolean hasRuntimeLock() {
    return FENCE.get() != null;
  }

  /** Rejects writes through a different session, table or runtime incarnation. */
  public static void requireFence(NestedSqlSession session, long tableId, long shardEpoch) {
    RuntimeFence fence = FENCE.get();
    if (fence == null
        || fence.session != session
        || fence.tableId != tableId
        || fence.epoch != shardEpoch) {
      throw new RuntimeStateConflictException(tableId, "table_runtime");
    }
  }

  public <T> T execute(long tableId, long shardEpoch, Function<NestedSqlSession, T> action) {
    return execute(tableId, shardEpoch, null, action);
  }

  public <T> T execute(
      long tableId,
      long shardEpoch,
      @Nullable TableIdentifier identifier,
      Function<NestedSqlSession, T> action) {
    PublicationGuard guard = PUBLICATION_GUARD.get();
    if (guard != null && !NestedSqlSession.hasActiveSession()) {
      guard.check(tableId, shardEpoch);
    }
    try (NestedSqlSession session = beginSession()) {
      try {
        if (hasRuntimeLock()) {
          requireFence(session, tableId, shardEpoch);
          if (identifier != null) {
            throw new IllegalStateException("Cannot lock an identifier after the runtime row");
          }
          T result = action.apply(session);
          session.commit();
          return result;
        }
        if (identifier != null) {
          getMapper(session, TableMetaMapper.class)
              .lockTableIdentifier(
                  identifier.getCatalog(), identifier.getDatabase(), identifier.getTableName());
        }
        TableRuntimeMapper mapper = getMapper(session, TableRuntimeMapper.class);
        if (mapper.lockTableRuntimeAtEpoch(tableId, shardEpoch) != 1) {
          throw new RuntimeStateConflictException(tableId, "table_runtime");
        }
        FENCE.set(new RuntimeFence(session, tableId, shardEpoch));
        T result = action.apply(session);
        session.commit();
        return result;
      } catch (RuntimeException | Error failure) {
        rollbackAfterFailure(session, failure);
        throw failure;
      }
    }
  }

  private static final class RuntimeFence {
    private final NestedSqlSession session;
    private final long tableId;
    private final long epoch;

    private RuntimeFence(NestedSqlSession session, long tableId, long epoch) {
      this.session = session;
      this.tableId = tableId;
      this.epoch = epoch;
    }
  }
}
