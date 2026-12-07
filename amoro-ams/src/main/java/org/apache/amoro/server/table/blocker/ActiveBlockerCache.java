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

package org.apache.amoro.server.table.blocker;

import org.apache.amoro.api.BlockableOperation;
import org.apache.amoro.server.persistence.SqlSessionFactoryProvider;
import org.apache.amoro.server.persistence.mapper.TableBlockerMapper;
import org.apache.amoro.table.TableIdentifier;
import org.apache.ibatis.session.SqlSession;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.LongFunction;
import java.util.function.LongSupplier;

/**
 * Short-TTL in-memory cache of active {@link TableBlocker} rows backed by {@code
 * TableBlockerMapper.selectAllBlockers(now)} (indexed by {@code idx_blocker_expiration}).
 *
 * <p>Packs {@code (generation, snapshot)} into a single {@link AtomicReference} so {@link
 * #invalidate()} atomically advances generation and clears the cached snapshot, and concurrent
 * reloads publish via CAS (retrying fresh if an invalidation raced with the DB query). Returned
 * {@link TableBlocker} entries are defensive copies so callers cannot mutate cached state.
 */
public class ActiveBlockerCache {

  public static final long DEFAULT_TTL_MILLIS = 1_500L;

  private final long ttlMillis;
  private final long ttlNanos;
  private final LongSupplier wallClockMillis;
  private final LongSupplier monoClockNanos;
  private final LongFunction<List<TableBlocker>> loader;
  private final Object refreshLock = new Object();
  private final AtomicReference<CacheState> state = new AtomicReference<>(new CacheState(0L, null));

  public ActiveBlockerCache() {
    this(DEFAULT_TTL_MILLIS);
  }

  public ActiveBlockerCache(long ttlMillis) {
    this(ttlMillis, System::currentTimeMillis, System::nanoTime, null);
  }

  public ActiveBlockerCache(
      long ttlMillis,
      LongSupplier wallClockMillis,
      LongSupplier monoClockNanos,
      LongFunction<List<TableBlocker>> loader) {
    if (ttlMillis < 0L) {
      throw new IllegalArgumentException("ttlMillis must be >= 0, got " + ttlMillis);
    }
    this.ttlMillis = ttlMillis;
    this.ttlNanos = TimeUnit.MILLISECONDS.toNanos(ttlMillis);
    this.wallClockMillis = Objects.requireNonNull(wallClockMillis, "wallClockMillis");
    this.monoClockNanos = Objects.requireNonNull(monoClockNanos, "monoClockNanos");
    this.loader = loader != null ? loader : ActiveBlockerCache::loadCommittedBlockers;
  }

  private static List<TableBlocker> loadCommittedBlockers(long now) {
    // Open an independent auto-commit session instead of joining any thread-local NestedSqlSession
    // so uncommitted or rolled-back blockers never pollute the node-global cache.
    try (SqlSession session = SqlSessionFactoryProvider.getInstance().get().openSession(true)) {
      return session.getMapper(TableBlockerMapper.class).selectAllBlockers(now);
    }
  }

  /**
   * Returns defensive copies of all currently active blockers, refreshing from DB only on cache
   * miss or expiry.
   */
  public List<TableBlocker> getActiveBlockers() {
    Snapshot current = getOrRefreshSnapshot();
    long now = wallClockMillis.getAsLong();
    return copyUnexpired(current.allBlockers, now);
  }

  /** Returns defensive copies of active blockers for the given table. */
  public List<TableBlocker> getActiveBlockers(TableIdentifier tableIdentifier) {
    Objects.requireNonNull(tableIdentifier, "tableIdentifier");
    Snapshot current = getOrRefreshSnapshot();
    long now = wallClockMillis.getAsLong();
    List<TableBlocker> tableBlockers =
        current.byTable.getOrDefault(tableIdentifier, Collections.emptyList());
    return copyUnexpired(tableBlockers, now);
  }

  /** Returns whether the given table currently has an active blocker conflicting with operation. */
  public boolean isBlocked(TableIdentifier tableIdentifier, BlockableOperation operation) {
    Objects.requireNonNull(tableIdentifier, "tableIdentifier");
    Objects.requireNonNull(operation, "operation");
    Snapshot current = getOrRefreshSnapshot();
    long now = wallClockMillis.getAsLong();
    List<TableBlocker> tableBlockers =
        current.byTable.getOrDefault(tableIdentifier, Collections.emptyList());
    for (TableBlocker blocker : tableBlockers) {
      if (blocker.getExpirationTime() > now && TableBlocker.conflict(operation, blocker)) {
        return true;
      }
    }
    return false;
  }

  /** Atomically advances the generation and clears the cached snapshot. */
  public void invalidate() {
    state.updateAndGet(prev -> new CacheState(prev.generation + 1L, null));
  }

  public void invalidate(TableIdentifier tableIdentifier) {
    Objects.requireNonNull(tableIdentifier, "tableIdentifier");
    // The snapshot is loaded as a unit, so invalidate all rows atomically.
    invalidate();
  }

  public long getTtlMillis() {
    return ttlMillis;
  }

  private Snapshot getOrRefreshSnapshot() {
    if (ttlNanos == 0L) {
      long queryMillis = wallClockMillis.getAsLong();
      return buildSnapshot(loader.apply(queryMillis), monoClockNanos.getAsLong());
    }
    long nowNanos = monoClockNanos.getAsLong();
    CacheState current = state.get();
    if (current.snapshot != null && !current.snapshot.isExpired(nowNanos, ttlNanos)) {
      return current.snapshot;
    }
    synchronized (refreshLock) {
      while (true) {
        nowNanos = monoClockNanos.getAsLong();
        current = state.get();
        if (current.snapshot != null && !current.snapshot.isExpired(nowNanos, ttlNanos)) {
          return current.snapshot;
        }
        long queryMillis = wallClockMillis.getAsLong();
        List<TableBlocker> loaded = loader.apply(queryMillis);
        Snapshot refreshed = buildSnapshot(loaded, monoClockNanos.getAsLong());
        CacheState next = new CacheState(current.generation, refreshed);
        if (state.compareAndSet(current, next)) {
          return refreshed;
        }
      }
    }
  }

  private static Snapshot buildSnapshot(List<TableBlocker> loaded, long loadedAtNanos) {
    if (loaded == null || loaded.isEmpty()) {
      return new Snapshot(Collections.emptyList(), Collections.emptyMap(), loadedAtNanos);
    }
    List<TableBlocker> all = new ArrayList<>(loaded.size());
    Map<TableIdentifier, List<TableBlocker>> grouped = new HashMap<>();
    for (TableBlocker raw : loaded) {
      if (raw == null) {
        continue;
      }
      TableBlocker copied = copyBlocker(raw);
      all.add(copied);
      TableIdentifier id =
          TableIdentifier.of(copied.getCatalog(), copied.getDatabase(), copied.getTableName());
      grouped.computeIfAbsent(id, k -> new ArrayList<>()).add(copied);
    }
    Map<TableIdentifier, List<TableBlocker>> immutableByTable = new HashMap<>(grouped.size());
    for (Map.Entry<TableIdentifier, List<TableBlocker>> entry : grouped.entrySet()) {
      immutableByTable.put(entry.getKey(), Collections.unmodifiableList(entry.getValue()));
    }
    return new Snapshot(
        Collections.unmodifiableList(all),
        Collections.unmodifiableMap(immutableByTable),
        loadedAtNanos);
  }

  private static List<TableBlocker> copyUnexpired(List<TableBlocker> blockers, long nowMillis) {
    if (blockers.isEmpty()) {
      return Collections.emptyList();
    }
    List<TableBlocker> active = new ArrayList<>(blockers.size());
    for (TableBlocker blocker : blockers) {
      if (blocker.getExpirationTime() > nowMillis) {
        active.add(copyBlocker(blocker));
      }
    }
    return active.isEmpty() ? Collections.emptyList() : Collections.unmodifiableList(active);
  }

  private static TableBlocker copyBlocker(TableBlocker source) {
    TableBlocker copy = new TableBlocker();
    copy.setCatalog(source.getCatalog());
    copy.setDatabase(source.getDatabase());
    copy.setTableName(source.getTableName());
    copy.setBlockerId(source.getBlockerId());
    copy.setOperations(
        source.getOperations() == null
            ? Collections.emptyList()
            : new ArrayList<>(source.getOperations()));
    copy.setCreateTime(source.getCreateTime());
    copy.setExpirationTime(source.getExpirationTime());
    copy.setPrevBlockerId(source.getPrevBlockerId());
    copy.setProperties(
        source.getProperties() == null ? null : new HashMap<>(source.getProperties()));
    return copy;
  }

  private static final class CacheState {
    private final long generation;
    private final Snapshot snapshot;

    private CacheState(long generation, Snapshot snapshot) {
      this.generation = generation;
      this.snapshot = snapshot;
    }
  }

  private static final class Snapshot {
    private final List<TableBlocker> allBlockers;
    private final Map<TableIdentifier, List<TableBlocker>> byTable;
    private final long loadedAtNanos;

    private Snapshot(
        List<TableBlocker> allBlockers,
        Map<TableIdentifier, List<TableBlocker>> byTable,
        long loadedAtNanos) {
      this.allBlockers = allBlockers;
      this.byTable = byTable;
      this.loadedAtNanos = loadedAtNanos;
    }

    private boolean isExpired(long nowNanos, long ttlNanos) {
      return nowNanos - loadedAtNanos >= ttlNanos;
    }
  }
}
