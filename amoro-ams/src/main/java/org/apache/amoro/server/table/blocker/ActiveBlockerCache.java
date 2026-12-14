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
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Executor;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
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
 *
 * <p>Mailbox threads MUST use {@link #lookupNonBlocking} / {@link #isBlockedNonBlocking} so cache
 * misses and TTL expirations trigger a single-flight asynchronous refresh on a bounded executor and
 * conservatively treat only {@link BlockableOperation#OPTIMIZE} as blocked until the refresh lands.
 */
public class ActiveBlockerCache {

  private static final Logger LOG = LoggerFactory.getLogger(ActiveBlockerCache.class);

  public static final long DEFAULT_TTL_MILLIS = 1_500L;
  private static final int MAX_INVALIDATE_CAS_RETRIES = 32;

  /** Cache freshness state returned by non-blocking mailbox blocker lookups. */
  public enum BlockerState {
    /** Snapshot is non-null and within the configured TTL. */
    FRESH,
    /** Snapshot is missing or expired; callers must not block and should scope conservatively. */
    UNKNOWN_REFRESHING
  }

  /** Immutable non-blocking lookup outcome for mailbox and control-plane callers. */
  public static final class BlockerLookupResult {
    private static final BlockerLookupResult UNKNOWN_SCHEDULED =
        new BlockerLookupResult(BlockerState.UNKNOWN_REFRESHING, Collections.emptyList(), true);
    private static final BlockerLookupResult UNKNOWN_UNSCHEDULED =
        new BlockerLookupResult(BlockerState.UNKNOWN_REFRESHING, Collections.emptyList(), false);

    private final BlockerState state;
    private final List<TableBlocker> blockers;
    private final boolean refreshScheduled;

    private BlockerLookupResult(
        BlockerState state, List<TableBlocker> blockers, boolean refreshScheduled) {
      this.state = state;
      this.blockers = blockers;
      this.refreshScheduled = refreshScheduled;
    }

    public static BlockerLookupResult fresh(List<TableBlocker> blockers) {
      Objects.requireNonNull(blockers, "blockers");
      return new BlockerLookupResult(
          BlockerState.FRESH,
          blockers.isEmpty() ? Collections.emptyList() : Collections.unmodifiableList(blockers),
          false);
    }

    public static BlockerLookupResult unknownRefreshing(boolean refreshScheduled) {
      return refreshScheduled ? UNKNOWN_SCHEDULED : UNKNOWN_UNSCHEDULED;
    }

    public BlockerState getState() {
      return state;
    }

    public boolean isKnownFresh() {
      return state == BlockerState.FRESH;
    }

    public boolean isUnknownRefreshing() {
      return state == BlockerState.UNKNOWN_REFRESHING;
    }

    public boolean isRefreshScheduled() {
      return refreshScheduled;
    }

    public List<TableBlocker> getBlockers() {
      return blockers;
    }

    public Optional<List<TableBlocker>> toOptional() {
      return isKnownFresh() ? Optional.of(blockers) : Optional.empty();
    }

    /**
     * Checks whether {@code operation} is blocked under conservative unknown-blocker scoping: while
     * {@link BlockerState#UNKNOWN_REFRESHING}, optimizing operations are conservatively blocked
     * whereas non-optimizing operations remain unaffected.
     */
    public boolean isBlockedConservative(BlockableOperation operation) {
      Objects.requireNonNull(operation, "operation");
      if (state == BlockerState.UNKNOWN_REFRESHING) {
        return operation == BlockableOperation.OPTIMIZE;
      }
      for (TableBlocker blocker : blockers) {
        if (blocker.getOperations() != null && TableBlocker.conflict(operation, blocker)) {
          return true;
        }
      }
      return false;
    }
  }

  private final long ttlMillis;
  private final long ttlNanos;
  private final LongSupplier wallClockMillis;
  private final LongSupplier monoClockNanos;
  private final LongFunction<List<TableBlocker>> loader;
  private final Object refreshLock = new Object();
  private final AtomicReference<CacheState> state = new AtomicReference<>(new CacheState(0L, null));
  private final AtomicBoolean refreshInFlight = new AtomicBoolean();
  private final AtomicBoolean refreshDirty = new AtomicBoolean();
  private final CopyOnWriteArrayList<Runnable> refreshListeners = new CopyOnWriteArrayList<>();
  private final ConcurrentLinkedQueue<Runnable> pendingRefreshCallbacks =
      new ConcurrentLinkedQueue<>();
  @Nullable private volatile Executor defaultAsyncRefreshExecutor;

  public ActiveBlockerCache() {
    this(DEFAULT_TTL_MILLIS);
  }

  public ActiveBlockerCache(long ttlMillis) {
    this(ttlMillis, System::currentTimeMillis, System::nanoTime, null, null);
  }

  public ActiveBlockerCache(
      long ttlMillis,
      LongSupplier wallClockMillis,
      LongSupplier monoClockNanos,
      LongFunction<List<TableBlocker>> loader) {
    this(ttlMillis, wallClockMillis, monoClockNanos, loader, null);
  }

  public ActiveBlockerCache(
      long ttlMillis,
      LongSupplier wallClockMillis,
      LongSupplier monoClockNanos,
      LongFunction<List<TableBlocker>> loader,
      @Nullable Executor defaultAsyncRefreshExecutor) {
    if (ttlMillis < 0L) {
      throw new IllegalArgumentException("ttlMillis must be >= 0, got " + ttlMillis);
    }
    this.ttlMillis = ttlMillis;
    this.ttlNanos = TimeUnit.MILLISECONDS.toNanos(ttlMillis);
    this.wallClockMillis = Objects.requireNonNull(wallClockMillis, "wallClockMillis");
    this.monoClockNanos = Objects.requireNonNull(monoClockNanos, "monoClockNanos");
    this.loader = loader != null ? loader : ActiveBlockerCache::loadCommittedBlockers;
    this.defaultAsyncRefreshExecutor = defaultAsyncRefreshExecutor;
  }

  public void bindAsyncRefreshExecutor(@Nullable Executor executor) {
    this.defaultAsyncRefreshExecutor = executor;
  }

  public void addRefreshListener(Runnable listener) {
    refreshListeners.addIfAbsent(Objects.requireNonNull(listener, "listener"));
  }

  public void removeRefreshListener(Runnable listener) {
    if (listener != null) {
      refreshListeners.remove(listener);
    }
  }

  public boolean hasFreshSnapshot() {
    return ttlNanos > 0L && isSnapshotFresh(state.get(), monoClockNanos.getAsLong());
  }

  public boolean isRefreshInFlight() {
    return refreshInFlight.get();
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

  /**
   * Performs a zero-I/O, lock-free blocker lookup for mailbox threads. When the snapshot is null
   * (cold/invalidated) or expired, triggers at most one coalesced single-flight asynchronous
   * refresh on {@code asyncRefreshExecutor} (or the bound default executor) and returns {@link
   * BlockerState#UNKNOWN_REFRESHING}.
   */
  public BlockerLookupResult lookupNonBlocking(
      TableIdentifier tableIdentifier, @Nullable Executor asyncRefreshExecutor) {
    return lookupNonBlocking(tableIdentifier, asyncRefreshExecutor, null);
  }

  /**
   * Non-blocking lookup variant accepting an optional one-shot callback invoked when an async
   * refresh attempt completes and publishes or settles.
   */
  public BlockerLookupResult lookupNonBlocking(
      TableIdentifier tableIdentifier,
      @Nullable Executor asyncRefreshExecutor,
      @Nullable Runnable onRefreshed) {
    Objects.requireNonNull(tableIdentifier, "tableIdentifier");
    if (ttlNanos > 0L) {
      CacheState current = state.get();
      if (isSnapshotFresh(current, monoClockNanos.getAsLong())) {
        List<TableBlocker> tableBlockers =
            current.snapshot.byTable.getOrDefault(tableIdentifier, Collections.emptyList());
        return BlockerLookupResult.fresh(copyUnexpired(tableBlockers, wallClockMillis.getAsLong()));
      }
    }
    Executor target =
        asyncRefreshExecutor != null ? asyncRefreshExecutor : this.defaultAsyncRefreshExecutor;
    if (target == null) {
      return BlockerLookupResult.unknownRefreshing(false);
    }
    if (onRefreshed != null) {
      pendingRefreshCallbacks.offer(onRefreshed);
    }
    refreshDirty.set(true);
    if (ttlNanos > 0L) {
      CacheState current = state.get();
      if (isSnapshotFresh(current, monoClockNanos.getAsLong())) {
        if (onRefreshed != null) {
          pendingRefreshCallbacks.remove(onRefreshed);
        }
        refreshDirty.compareAndSet(true, false);
        List<TableBlocker> tableBlockers =
            current.snapshot.byTable.getOrDefault(tableIdentifier, Collections.emptyList());
        return BlockerLookupResult.fresh(copyUnexpired(tableBlockers, wallClockMillis.getAsLong()));
      }
    }
    if (!refreshInFlight.compareAndSet(false, true)) {
      return BlockerLookupResult.unknownRefreshing(true);
    }
    try {
      target.execute(() -> runAsyncRefresh(target));
      return BlockerLookupResult.unknownRefreshing(true);
    } catch (RejectedExecutionException rejected) {
      if (onRefreshed != null) {
        pendingRefreshCallbacks.remove(onRefreshed);
      }
      refreshInFlight.set(false);
      notifyRefreshListeners();
      return BlockerLookupResult.unknownRefreshing(false);
    } catch (RuntimeException | Error failure) {
      if (onRefreshed != null) {
        pendingRefreshCallbacks.remove(onRefreshed);
      }
      refreshInFlight.set(false);
      notifyRefreshListeners();
      throw failure;
    }
  }

  /**
   * Non-blocking optional wrapper returning active blockers only when the cached snapshot is fresh.
   */
  public Optional<List<TableBlocker>> getCachedActiveBlockersNonBlocking(
      TableIdentifier tableIdentifier, @Nullable Executor asyncRefreshExecutor) {
    return lookupNonBlocking(tableIdentifier, asyncRefreshExecutor).toOptional();
  }

  /**
   * Non-blocking blocker conflict check for mailbox threads with conservative unknown-blocker
   * scoping.
   */
  public boolean isBlockedNonBlocking(
      TableIdentifier tableIdentifier,
      BlockableOperation operation,
      @Nullable Executor asyncRefreshExecutor) {
    return lookupNonBlocking(tableIdentifier, asyncRefreshExecutor)
        .isBlockedConservative(operation);
  }

  /** Atomically advances the generation and clears the cached snapshot. */
  public void invalidate() {
    refreshDirty.set(true);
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
    if (isSnapshotFresh(current, nowNanos)) {
      return current.snapshot;
    }
    Snapshot published = null;
    Snapshot result;
    synchronized (refreshLock) {
      while (true) {
        nowNanos = monoClockNanos.getAsLong();
        current = state.get();
        if (isSnapshotFresh(current, nowNanos)) {
          result = current.snapshot;
          break;
        }
        long queryMillis = wallClockMillis.getAsLong();
        List<TableBlocker> loaded = loader.apply(queryMillis);
        Snapshot refreshed = buildSnapshot(loaded, monoClockNanos.getAsLong());
        CacheState next = new CacheState(current.generation, refreshed);
        if (state.compareAndSet(current, next)) {
          published = refreshed;
          result = refreshed;
          break;
        }
      }
    }
    if (published != null) {
      notifyRefreshListeners();
    }
    return result;
  }

  private void runAsyncRefresh(Executor executor) {
    boolean completedNormally = false;
    boolean freshAvailable = false;
    try {
      refreshDirty.set(false);
      if (ttlNanos == 0L) {
        long queryMillis = wallClockMillis.getAsLong();
        buildSnapshot(loader.apply(queryMillis), monoClockNanos.getAsLong());
        completedNormally = true;
        freshAvailable = true;
      } else {
        freshAvailable = refreshSnapshotIfNeeded();
        completedNormally = freshAvailable;
      }
    } catch (RuntimeException failure) {
      LOG.warn("Asynchronous active blocker cache refresh failed", failure);
    } finally {
      refreshInFlight.set(false);
    }
    boolean willReschedule =
        completedNormally
            && refreshDirty.get()
            && (ttlNanos == 0L || !isSnapshotFresh(state.get(), monoClockNanos.getAsLong()));
    if (freshAvailable || !willReschedule) {
      notifyRefreshListeners();
    }
    if (willReschedule && refreshInFlight.compareAndSet(false, true)) {
      try {
        executor.execute(() -> runAsyncRefresh(executor));
      } catch (RejectedExecutionException rejected) {
        refreshInFlight.set(false);
        notifyRefreshListeners();
      } catch (RuntimeException | Error failure) {
        refreshInFlight.set(false);
        notifyRefreshListeners();
        throw failure;
      }
    }
  }

  private boolean refreshSnapshotIfNeeded() {
    long nowNanos = monoClockNanos.getAsLong();
    CacheState current = state.get();
    if (isSnapshotFresh(current, nowNanos)) {
      return true;
    }
    synchronized (refreshLock) {
      int attempts = 0;
      while (true) {
        nowNanos = monoClockNanos.getAsLong();
        current = state.get();
        if (isSnapshotFresh(current, nowNanos)) {
          return true;
        }
        long queryMillis = wallClockMillis.getAsLong();
        List<TableBlocker> loaded = loader.apply(queryMillis);
        Snapshot refreshed = buildSnapshot(loaded, monoClockNanos.getAsLong());
        CacheState next = new CacheState(current.generation, refreshed);
        if (state.compareAndSet(current, next)) {
          return true;
        }
        if (++attempts >= MAX_INVALIDATE_CAS_RETRIES) {
          return false;
        }
      }
    }
  }

  private void notifyRefreshListeners() {
    drainPendingRefreshCallbacks();
    for (Runnable listener : refreshListeners) {
      try {
        listener.run();
      } catch (RuntimeException failure) {
        LOG.warn("Blocker cache refresh listener failed", failure);
      }
    }
  }

  private void drainPendingRefreshCallbacks() {
    Runnable callback;
    while ((callback = pendingRefreshCallbacks.poll()) != null) {
      try {
        callback.run();
      } catch (RuntimeException failure) {
        LOG.warn("Blocker cache refresh callback failed", failure);
      }
    }
  }

  private boolean isSnapshotFresh(@Nullable CacheState cacheState, long nowNanos) {
    return cacheState != null
        && cacheState.snapshot != null
        && !cacheState.snapshot.isExpired(nowNanos, ttlNanos);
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
