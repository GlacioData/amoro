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
import org.apache.amoro.server.persistence.TableRuntimeState;
import org.apache.amoro.server.persistence.mapper.TableRuntimeMapper;
import org.apache.amoro.shade.guava32.com.google.common.cache.Cache;
import org.apache.amoro.shade.guava32.com.google.common.cache.CacheBuilder;
import org.apache.amoro.shade.jackson2.com.fasterxml.jackson.core.JsonParser;
import org.apache.amoro.shade.jackson2.com.fasterxml.jackson.core.JsonProcessingException;
import org.apache.amoro.shade.jackson2.com.fasterxml.jackson.databind.DeserializationFeature;
import org.apache.amoro.shade.jackson2.com.fasterxml.jackson.databind.JsonNode;
import org.apache.amoro.shade.jackson2.com.fasterxml.jackson.databind.ObjectMapper;

import java.sql.SQLException;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Deque;
import java.util.HashMap;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import java.util.function.UnaryOperator;

/** Shared CAS and committed-cache lifecycle for control-plane runtime state rows. */
abstract class VersionedRuntimeStateStore<T> extends PersistentBase {
  protected static final ObjectMapper JSON =
      new ObjectMapper()
          .enable(JsonParser.Feature.STRICT_DUPLICATE_DETECTION)
          .enable(DeserializationFeature.FAIL_ON_READING_DUP_TREE_KEY)
          .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
          .enable(DeserializationFeature.FAIL_ON_NUMBERS_FOR_ENUMS);

  private static final long MISSING_VERSION = -1L;
  private static final long MAX_CACHED_TABLES = 65_536;

  private final String stateKey;
  private final T emptyValue;
  private final Cache<Long, AtomicReference<CachedState<T>>> cache =
      CacheBuilder.newBuilder().maximumSize(MAX_CACHED_TABLES).build();
  private final NestedSqlSession.TransactionLocal<Map<Long, CachedState<T>>> pending =
      new NestedSqlSession.TransactionLocal<>();

  VersionedRuntimeStateStore(String stateKey, T emptyValue) {
    this.stateKey = stateKey;
    this.emptyValue = emptyValue;
  }

  final T loadOrGet(long tableId) {
    CachedState<T> local = pendingState(tableId);
    if (local != null) {
      return local.value;
    }
    AtomicReference<CachedState<T>> slot = cacheSlot(tableId);
    CachedState<T> cached = slot.get();
    if (cached != null) {
      return cached.value;
    }
    return inTransaction(
        mapper -> {
          CachedState<T> loaded = load(mapper, tableId);
          NestedSqlSession.registerAfterCommit(() -> publish(slot, loaded));
          return loaded.value;
        });
  }

  final T mutate(long tableId, Long expectedShardEpoch, UnaryOperator<T> mutation) {
    return inTransaction(
        mapper -> {
          if (expectedShardEpoch != null) {
            // Connector/J can report zero changed rows for a successful no-op update.
            mapper.lockRuntimeRow(tableId);
            Long actualEpoch = mapper.selectShardEpoch(tableId);
            if (actualEpoch == null || actualEpoch.longValue() != expectedShardEpoch.longValue()) {
              evictCache(tableId);
              throw new RuntimeStateConflictException(tableId, stateKey);
            }
          }
          AtomicReference<CachedState<T>> slot = cacheSlot(tableId);
          CachedState<T> current = pendingState(tableId);
          boolean fromCache = false;
          if (current == null) {
            current = slot.get();
            fromCache = current != null;
          }
          if (current == null) {
            current = load(mapper, tableId);
          }
          T updated;
          try {
            updated = mutation.apply(current.value);
          } catch (IllegalStateException | IllegalArgumentException rejected) {
            if (!fromCache) {
              throw rejected;
            }
            cache.asMap().remove(tableId, slot);
            current = load(mapper, tableId);
            updated = mutation.apply(current.value);
            slot = cacheSlot(tableId);
          }
          String serialized = serialize(updated);
          if (current.version == MISSING_VERSION) {
            try {
              mapper.saveState(tableId, stateKey, serialized);
            } catch (RuntimeException failure) {
              if (isDuplicateKey(failure)) {
                RuntimeStateConflictException conflict = conflict(tableId, slot);
                conflict.addSuppressed(failure);
                throw conflict;
              }
              throw failure;
            }
          } else if (mapper.setStateValueIfVersion(tableId, stateKey, current.version, serialized)
              != 1) {
            throw conflict(tableId, slot);
          }
          CachedState<T> committed = new CachedState<>(updated, current.version + 1);
          Map<Long, CachedState<T>> changes = pending.get();
          if (changes == null) {
            changes = new HashMap<>();
            pending.set(changes);
          }
          changes.put(tableId, committed);
          AtomicReference<CachedState<T>> writeSlot = slot;
          NestedSqlSession.registerAfterCommit(
              () ->
                  cache
                      .asMap()
                      .computeIfPresent(
                          tableId,
                          (id, currentSlot) -> {
                            // Discard a cold read that raced eviction and this commit.
                            if (currentSlot != writeSlot) {
                              return null;
                            }
                            publish(writeSlot, committed);
                            return writeSlot;
                          }));
          return updated;
        });
  }

  public final void evictCache(long tableId) {
    cache.invalidate(tableId);
  }

  protected abstract T decode(JsonNode json);

  protected Object encode(T value) {
    return value;
  }

  protected static <E> E readValue(JsonNode node, Class<E> type) {
    if (node == null || node.isNull()) {
      throw new IllegalArgumentException("Missing control-plane state element");
    }
    return JSON.convertValue(node, type);
  }

  protected static <E> List<E> readList(JsonNode json, String field, Class<E> type) {
    JsonNode array = json.isArray() ? json : json.get(field);
    if (array == null || !array.isArray()) {
      throw new IllegalArgumentException("Expected a JSON array for " + field);
    }
    List<E> values = new ArrayList<>(array.size());
    array.forEach(node -> values.add(readValue(node, type)));
    return Collections.unmodifiableList(values);
  }

  private <R> R inTransaction(Function<TableRuntimeMapper, R> work) {
    try (NestedSqlSession session = beginSession()) {
      try {
        R result = work.apply(getMapper(session, TableRuntimeMapper.class));
        session.commit();
        return result;
      } catch (RuntimeException | Error failure) {
        rollbackAfterFailure(session, failure);
        throw failure;
      }
    }
  }

  private CachedState<T> load(TableRuntimeMapper mapper, long tableId) {
    TableRuntimeState row = mapper.getCurrentState(tableId, stateKey);
    if (row == null) {
      return new CachedState<>(emptyValue, MISSING_VERSION);
    }
    try {
      JsonNode tree = JSON.readTree(row.getStateValue());
      if (tree == null || tree.isNull()) {
        throw new IllegalArgumentException("Expected persisted JSON");
      }
      return new CachedState<>(decode(tree), row.getStateVersion());
    } catch (JsonProcessingException | IllegalArgumentException failure) {
      throw new IllegalArgumentException("Invalid " + stateKey + " for table " + tableId, failure);
    }
  }

  private String serialize(T value) {
    try {
      return JSON.writeValueAsString(encode(value));
    } catch (JsonProcessingException failure) {
      throw new IllegalArgumentException("Cannot serialize " + stateKey, failure);
    }
  }

  private AtomicReference<CachedState<T>> cacheSlot(long tableId) {
    try {
      return cache.get(tableId, AtomicReference::new);
    } catch (ExecutionException failure) {
      throw new IllegalStateException("Cannot allocate a cache slot for " + stateKey, failure);
    }
  }

  private CachedState<T> pendingState(long tableId) {
    Map<Long, CachedState<T>> changes = pending.get();
    return changes == null ? null : changes.get(tableId);
  }

  private void publish(AtomicReference<CachedState<T>> slot, CachedState<T> committed) {
    slot.accumulateAndGet(
        committed, (old, next) -> old == null || old.version < next.version ? next : old);
  }

  private RuntimeStateConflictException conflict(
      long tableId, AtomicReference<CachedState<T>> slot) {
    cache.asMap().remove(tableId, slot);
    return new RuntimeStateConflictException(tableId, stateKey);
  }

  static boolean isDuplicateKey(Throwable failure) {
    Deque<Throwable> remaining = new ArrayDeque<>();
    Set<Throwable> seen = Collections.newSetFromMap(new IdentityHashMap<>());
    remaining.add(failure);
    while (!remaining.isEmpty()) {
      Throwable cause = remaining.removeFirst();
      if (!seen.add(cause)) {
        continue;
      }
      if (cause instanceof SQLException) {
        SQLException sql = (SQLException) cause;
        if (sql.getErrorCode() == 1062 || "23505".equals(sql.getSQLState())) {
          return true;
        }
        if (sql.getNextException() != null) {
          remaining.addLast(sql.getNextException());
        }
      }
      if (cause.getCause() != null) {
        remaining.addLast(cause.getCause());
      }
    }
    return false;
  }

  private static final class CachedState<T> {
    private final T value;
    private final long version;

    private CachedState(T value, long version) {
      this.value = value;
      this.version = version;
    }
  }
}
