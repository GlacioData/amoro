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

package org.apache.amoro.server.table;

import org.apache.amoro.ServerTableIdentifier;
import org.apache.amoro.TableRuntime;
import org.apache.amoro.config.TableConfiguration;
import org.apache.amoro.exception.AmoroRuntimeException;
import org.apache.amoro.exception.PersistenceException;
import org.apache.amoro.exception.RuntimeStateConflictException;
import org.apache.amoro.server.controlplane.commit.FencedTableTransaction;
import org.apache.amoro.server.controlplane.optimizing.ManagedProcessFinalizer;
import org.apache.amoro.server.controlplane.persistence.ActionLaneStore;
import org.apache.amoro.server.controlplane.persistence.CommitReceiptStore;
import org.apache.amoro.server.controlplane.persistence.VersionPinStore;
import org.apache.amoro.server.controlplane.reconcile.TableTransitions;
import org.apache.amoro.server.optimizing.OptimizingStatus;
import org.apache.amoro.server.persistence.NestedSqlSession;
import org.apache.amoro.server.persistence.PersistentBase;
import org.apache.amoro.server.persistence.TableRuntimeMeta;
import org.apache.amoro.server.persistence.TableRuntimeState;
import org.apache.amoro.server.persistence.mapper.TableMetaMapper;
import org.apache.amoro.server.persistence.mapper.TableRuntimeMapper;
import org.apache.amoro.shade.guava32.com.google.common.base.Preconditions;
import org.apache.amoro.shade.guava32.com.google.common.collect.ImmutableList;
import org.apache.amoro.shade.guava32.com.google.common.collect.Lists;
import org.apache.amoro.shade.guava32.com.google.common.collect.Sets;
import org.apache.amoro.table.StateKey;
import org.apache.amoro.table.TableRuntimeStore;
import org.apache.amoro.table.TableSummary;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.math.BigDecimal;
import java.util.ArrayDeque;
import java.util.Collections;
import java.util.Deque;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.BiConsumer;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.stream.Collectors;

/** Default table runtime store implementation. */
public class DefaultTableRuntimeStore extends PersistentBase implements TableRuntimeStore {
  private static final Logger LOG = LoggerFactory.getLogger(DefaultTableRuntimeStore.class);

  /** Control-plane state keys preserved across runtime initialization. */
  public static final Set<String> PROTECTED_STATE_KEYS =
      Collections.unmodifiableSet(
          Sets.newHashSet(
              TableTransitions.STATE_KEY,
              VersionPinStore.STATE_KEY,
              CommitReceiptStore.STATE_KEY,
              ActionLaneStore.STATE_KEY));

  // An operation may reenter this lock from synchronizedInvoke. Releasing only the operation's
  // hold does not make handler invocation safe: handlers enter the optimizing scheduler/process
  // locks,
  // while process paths acquire the locks in the opposite process-lock -> table-lock direction.
  // Keep committed callbacks synchronous, but defer them until the outermost table-lock hold is
  // fully released so the reverse table-lock -> process-lock edge cannot be formed.
  private final ReentrantLock tableLock = new ReentrantLock();
  private final ThreadLocal<Deque<Runnable>> deferredRuntimeHandlerCallbacks =
      ThreadLocal.withInitial(ArrayDeque::new);
  private static final ThreadLocal<Long> EXPECTED_DROP_EPOCH = new ThreadLocal<>();
  private final ServerTableIdentifier tableIdentifier;
  private final TableRuntimeMeta meta;
  private final NestedSqlSession.TransactionLocal<RuntimeProjection> pendingProjection =
      new NestedSqlSession.TransactionLocal<>();
  private final Map<String, TableRuntimeState> states = new ConcurrentHashMap<>();
  private final Map<String, ParsedStateEntry> parsedStates = new ConcurrentHashMap<>();
  private volatile CachedTableConfiguration cachedTableConfiguration;

  private TableRuntimeHandler runtimeHandler;
  private TableRuntime tableRuntime;

  public DefaultTableRuntimeStore(
      ServerTableIdentifier tableIdentifier,
      TableRuntimeMeta meta,
      List<StateKey<?>> requiredStates,
      List<TableRuntimeState> restoredStates) {
    Preconditions.checkNotNull(tableIdentifier, "ServerTableIdentifier must not be null.");
    Preconditions.checkNotNull(meta, "TableRuntimeMeta must not be null.");
    Preconditions.checkNotNull(requiredStates, "requiredStates must not be null.");
    Preconditions.checkNotNull(restoredStates, "restoredStates must not be null.");
    this.tableIdentifier = tableIdentifier;
    this.meta = meta;
    restoreStates(requiredStates, restoredStates);
  }

  public void setTableRuntime(TableRuntime tableRuntime) {
    this.tableRuntime = tableRuntime;
  }

  public void setRuntimeHandler(TableRuntimeHandler runtimeHandler) {
    this.runtimeHandler = runtimeHandler;
  }

  @Override
  public ServerTableIdentifier getTableIdentifier() {
    return tableIdentifier;
  }

  @Override
  public String getGroupName() {
    return currentMeta().getGroupName();
  }

  @Override
  public Map<String, String> getTableConfig() {
    return currentMeta().getTableConfig();
  }

  /**
   * Returns a cached parsed {@link TableConfiguration} for the committed table configuration,
   * re-parsing only when the underlying table config changes.
   */
  public TableConfiguration getTableConfiguration() {
    RuntimeProjection pending = pendingProjection.get();
    if (pending != null && pending.meta != null) {
      return resolveTableConfiguration(pending.meta.getTableConfig());
    }
    Map<String, String> currentConfig = meta.getTableConfig();
    CachedTableConfiguration cached = cachedTableConfiguration;
    if (cached != null && cached.sourceConfig == currentConfig) {
      return cached.configuration;
    }
    TableConfiguration parsed =
        TableConfigurations.parseTableConfig(
            currentConfig == null ? Collections.emptyMap() : currentConfig);
    cachedTableConfiguration = new CachedTableConfiguration(currentConfig, parsed);
    return parsed;
  }

  private TableConfiguration resolveTableConfiguration(Map<String, String> config) {
    CachedTableConfiguration cached = cachedTableConfiguration;
    if (cached != null && Objects.equals(cached.sourceConfig, config)) {
      return cached.configuration;
    }
    return TableConfigurations.parseTableConfig(config == null ? Collections.emptyMap() : config);
  }

  @Override
  public int getStatusCode() {
    return currentMeta().getStatusCode();
  }

  /** @return the persisted timestamp when the status code was last updated. */
  public long getStatusCodeUpdateTime() {
    return currentMeta().getStatusCodeUpdateTime();
  }

  /** @return a defensive snapshot of the committed runtime summary, if initialized. */
  public TableSummary getTableSummary() {
    TableSummary summary = currentMeta().getTableSummary();
    return summary == null ? null : summary.copy();
  }

  @Override
  public <T> T getState(StateKey<T> key) {
    Preconditions.checkNotNull(key, "TableRuntime state key cannot be null");
    String stateKey = key.getKey();
    RuntimeProjection pending = pendingProjection.get();
    if (pending != null && pending.states.containsKey(stateKey)) {
      TableRuntimeState pendingState = pending.states.get(stateKey);
      Preconditions.checkNotNull(pendingState, "TableRuntime state %s not initialized", key);
      return key.deserialize(pendingState.getStateValue());
    }
    return getCommittedState(key);
  }

  @SuppressWarnings("unchecked")
  <T> T getCommittedState(StateKey<T> key) {
    String stateKey = key.getKey();
    TableRuntimeState tableState = states.get(stateKey);
    Preconditions.checkNotNull(tableState, "TableRuntime state %s not initialized", key);
    ParsedStateEntry cached = parsedStates.get(stateKey);
    if (cached != null && cached.matches(key, tableState)) {
      return (T) cached.parsedValue;
    }
    T parsed = key.deserialize(tableState.getStateValue());
    if (isCacheableImmutableValue(parsed)) {
      parsedStates.put(
          stateKey,
          new ParsedStateEntry(
              key, tableState.getStateValue(), tableState.getStateVersion(), parsed));
    }
    return parsed;
  }

  private static boolean isCacheableImmutableValue(Object value) {
    if (value == null) {
      return true;
    }
    Class<?> type = value.getClass();
    return type == String.class
        || type == Long.class
        || type == Integer.class
        || type == Boolean.class
        || type == Double.class
        || type == BigDecimal.class
        || value instanceof Enum<?>;
  }

  private TableRuntimeMeta currentMeta() {
    RuntimeProjection pending = pendingProjection.get();
    return pending != null && pending.meta != null ? pending.meta : meta;
  }

  /** Called only by the controller while its transaction owns this runtime row. */
  <T> void writeManagedState(NestedSqlSession session, StateKey<T> key, Function<T, T> updater) {
    long tableId = tableIdentifier.getId();
    FencedTableTransaction.requireFence(session, tableId, shardEpoch());
    String name = key.getKey();
    Preconditions.checkArgument(
        states.containsKey(name) && !PROTECTED_STATE_KEYS.contains(name),
        "Not a runtime-managed state key: %s",
        name);
    TableRuntimeMapper mapper = getMapper(session, TableRuntimeMapper.class);
    TableRuntimeState state = mapper.getCurrentState(tableId, name);
    if (state == null) {
      throw new RuntimeStateConflictException(tableId, name);
    }
    String value = key.serialize(updater.apply(key.deserialize(state.getStateValue())));
    persistManagedState(session, mapper, state, value);
  }

  // Completion and recovery also hold the runtime row and always require a version CAS.
  void persistManagedState(
      NestedSqlSession session, TableRuntimeMapper mapper, TableRuntimeState state, String value) {
    Preconditions.checkArgument(
        state.getTableId() == tableIdentifier.getId(), "Wrong runtime table");
    TableRuntimeState committed = copyState(state);
    committed.setStateValue(value);
    persistState(mapper, committed);
    session.afterCommitProjection(() -> publishCommittedState(committed));
  }

  private void persistState(TableRuntimeMapper mapper, TableRuntimeState state) {
    long tableId = tableIdentifier.getId();
    String key = state.getStateKey();
    String value = state.getStateValue();
    long version = state.getStateVersion();
    // Independent owner updates can advance a child row without locking table_runtime.
    if (mapper.setStateValueIfVersion(tableId, key, version, value) != 1) {
      throw new RuntimeStateConflictException(tableId, key);
    }
    state.setStateVersion(version + 1);
  }

  @Override
  public void synchronizedInvoke(Runnable runnable) {
    Preconditions.checkState(
        !FencedTableTransaction.hasRuntimeLock(), "Runtime row already locked");
    Throwable actionFailure = null;
    tableLock.lock();
    try {
      runnable.run();
    } catch (Throwable throwable) {
      actionFailure = throwable;
    } finally {
      tableLock.unlock();
    }

    Throwable callbackFailure = null;
    try {
      drainRuntimeHandlerCallbacksIfUnlocked();
    } catch (Throwable throwable) {
      callbackFailure = throwable;
    }
    if (actionFailure != null) {
      if (callbackFailure != null && callbackFailure != actionFailure) {
        actionFailure.addSuppressed(callbackFailure);
      }
      rethrow(actionFailure);
    }
    if (callbackFailure != null) {
      rethrow(callbackFailure);
    }
  }

  /** Publishes only already committed skip state, while holding the existing runtime lock. */
  void publishSkippedCompletion(
      TableRuntimeMeta committed, List<TableRuntimeState> committedStates) {
    Preconditions.checkState(tableLock.isHeldByCurrentThread(), "runtime lock is required");
    Preconditions.checkState(!NestedSqlSession.hasActiveSession(), "transaction must be closed");
    OptimizingStatus previous = OptimizingStatus.ofCode(meta.getStatusCode());
    publishMeta(committed);
    committedStates.forEach(this::publishStateLocked);
    TableRuntimeHandler handler = runtimeHandler;
    TableRuntime runtime = tableRuntime;
    if (handler != null && runtime != null && previous != OptimizingStatus.IDLE) {
      dispatchOrDeferRuntimeHandlerCallback(() -> handler.handleTableChanged(runtime, previous));
    }
  }

  /**
   * Publishes an already committed state snapshot (e.g. {@code process_id}) into the store's
   * in-memory cache. Validates {@code tableId}, rejects version regressions, and stores a private
   * defensive copy under {@code tableLock}.
   *
   * @return {@code true} if published, {@code false} if rejected as a version regression.
   */
  public boolean publishCommittedState(TableRuntimeState committedState) {
    Preconditions.checkNotNull(committedState, "committedState must not be null.");
    Preconditions.checkState(!NestedSqlSession.hasActiveSession(), "transaction must be closed");
    tableLock.lock();
    try {
      return publishStateLocked(committedState);
    } finally {
      tableLock.unlock();
    }
  }

  public long shardEpoch() {
    return meta.getShardEpoch();
  }

  /** Publish the row written by the lifecycle transaction without another database write. */
  public void publishControlProjection(TableRuntimeMeta committed) {
    synchronizedInvoke(
        () -> {
          if (committed.getStateVersion() < meta.getStateVersion()) {
            return;
          }
          OptimizingStatus previous = OptimizingStatus.ofCode(meta.getStatusCode());
          publishMeta(committed);
          if (runtimeHandler != null
              && tableRuntime != null
              && !Objects.equals(previous, OptimizingStatus.ofCode(meta.getStatusCode()))) {
            dispatchOrDeferRuntimeHandlerCallback(
                () -> runtimeHandler.handleTableChanged(tableRuntime, previous));
          }
        });
  }

  private boolean publishStateLocked(TableRuntimeState incoming) {
    Preconditions.checkState(tableLock.isHeldByCurrentThread(), "runtime lock is required");
    Preconditions.checkNotNull(incoming, "committedState must not be null.");
    Preconditions.checkArgument(
        incoming.getTableId() == tableIdentifier.getId(),
        "State tableId %s does not match store tableId %s",
        incoming.getTableId(),
        tableIdentifier.getId());
    String stateKey = incoming.getStateKey();
    Preconditions.checkNotNull(stateKey, "stateKey must not be null.");
    TableRuntimeState existing = states.get(stateKey);
    if (existing != null && incoming.getStateVersion() < existing.getStateVersion()) {
      return false;
    }
    states.put(stateKey, copyState(incoming));
    parsedStates.remove(stateKey);
    return true;
  }

  private static TableRuntimeState copyState(TableRuntimeState source) {
    TableRuntimeState copy = new TableRuntimeState();
    copy.setStateId(source.getStateId());
    copy.setTableId(source.getTableId());
    copy.setStateKey(source.getStateKey());
    copy.setStateValue(source.getStateValue());
    copy.setStateVersion(source.getStateVersion());
    return copy;
  }

  private void publishMeta(TableRuntimeMeta committed) {
    Map<String, String> previousConfig = meta.getTableConfig();
    Map<String, String> nextConfig = committed.getTableConfig();
    meta.setGroupName(committed.getGroupName());
    meta.setStatusCodeWithUpdateTime(
        committed.getStatusCode(), committed.getStatusCodeUpdateTime());
    meta.setTableSummary(committed.getTableSummary());
    if (!Objects.equals(previousConfig, nextConfig)) {
      meta.setTableConfig(nextConfig == null ? new HashMap<>() : new HashMap<>(nextConfig));
      cachedTableConfiguration = null;
    }
    meta.setBucketId(committed.getBucketId());
    meta.setShardEpoch(committed.getShardEpoch());
    meta.setStateVersion(committed.getStateVersion());
  }

  private void dispatchOrDeferRuntimeHandlerCallback(Runnable callback) {
    if (callback != null) {
      deferredRuntimeHandlerCallbacks.get().addLast(callback);
    }
    drainRuntimeHandlerCallbacksIfUnlocked();
  }

  private void drainRuntimeHandlerCallbacksIfUnlocked() {
    if (tableLock.isHeldByCurrentThread() || NestedSqlSession.hasActiveSession()) {
      return;
    }

    Deque<Runnable> callbacks = deferredRuntimeHandlerCallbacks.get();
    // Remove before invoking handlers so a reentrant operation gets an independent queue and so
    // both normal and exceptional callback paths release thread-local references.
    deferredRuntimeHandlerCallbacks.remove();
    Throwable callbackFailure = null;
    while (!callbacks.isEmpty()) {
      try {
        callbacks.removeFirst().run();
      } catch (Throwable throwable) {
        if (callbackFailure == null) {
          callbackFailure = throwable;
        } else if (callbackFailure != throwable) {
          callbackFailure.addSuppressed(throwable);
        }
      }
    }
    if (callbackFailure != null) {
      rethrow(callbackFailure);
    }
  }

  private static void rethrow(Throwable throwable) {
    if (throwable instanceof RuntimeException) {
      throw (RuntimeException) throwable;
    }
    if (throwable instanceof Error) {
      throw (Error) throwable;
    }
    throw new IllegalStateException(throwable);
  }

  static void withExpectedDropEpoch(long expectedShardEpoch, Runnable action) {
    Long previous = EXPECTED_DROP_EPOCH.get();
    EXPECTED_DROP_EPOCH.set(expectedShardEpoch);
    try {
      action.run();
    } finally {
      if (previous == null) {
        EXPECTED_DROP_EPOCH.remove();
      } else {
        EXPECTED_DROP_EPOCH.set(previous);
      }
    }
  }

  @Override
  public void dispose() {
    Long overrideEpoch = EXPECTED_DROP_EPOCH.get();
    dispose(overrideEpoch != null ? overrideEpoch : shardEpoch());
  }

  /**
   * Disposes persisted runtime state while fencing against concurrent shard migration or remaining
   * blocking control-plane work at {@code expectedShardEpoch}.
   */
  public void dispose(long expectedShardEpoch) {
    Preconditions.checkState(
        !tableLock.isHeldByCurrentThread(), "Cannot dispose runtime while holding tableLock");
    doAsTransaction(
        () -> doAs(TableMetaMapper.class, m -> m.deleteTableIdById(tableIdentifier.getId())),
        () -> {
          long id = tableIdentifier.getId();
          try (NestedSqlSession session = beginSession()) {
            ManagedProcessFinalizer.closeDroppedTable(session, id, expectedShardEpoch);
            if (expectedShardEpoch >= 0L) {
              getMapper(session, TableRuntimeMapper.class).deleteRuntime(id);
            }
            session.commit();
          }
        },
        () -> doAs(TableRuntimeMapper.class, m -> m.removeAllTableStates(tableIdentifier.getId())));
  }

  @Override
  public TableRuntimeOperation begin() {
    return new TableRuntimeOperationImpl();
  }

  protected void restoreStates(
      List<StateKey<?>> requiredStates, List<TableRuntimeState> restoredStates) {
    Map<String, TableRuntimeState> stateMap =
        restoredStates.stream()
            .collect(Collectors.toMap(TableRuntimeState::getStateKey, Function.identity()));

    requiredStates.forEach(
        key -> {
          if (stateMap.containsKey(key.getKey())) {
            states.put(key.getKey(), copyState(stateMap.get(key.getKey())));
            parsedStates.remove(key.getKey());
            stateMap.remove(key.getKey());
          } else {
            try {
              doAs(
                  TableRuntimeMapper.class,
                  mapper ->
                      mapper.saveState(
                          tableIdentifier.getId(), key.getKey(), key.serializeDefault()));
            } catch (PersistenceException failure) {
              // Concurrent AMS instances may initialize the new commit state; accept only an
              // existing row for this table and key.
              if ((!DefaultTableRuntime.LEGACY_COMMIT_GUARD_KEY.getKey().equals(key.getKey())
                      && !key.usesOptimisticConcurrency())
                  || (key.usesOptimisticConcurrency() && !isDuplicateState(failure))
                  || getAs(
                          TableRuntimeMapper.class,
                          mapper -> mapper.getState(tableIdentifier.getId(), key.getKey()))
                      == null) {
                throw failure;
              }
            }
            TableRuntimeState state =
                getAs(
                    TableRuntimeMapper.class,
                    m -> m.getState(tableIdentifier.getId(), key.getKey()));
            Preconditions.checkNotNull(state, "State %s initialize failed", key.getKey());
            states.put(key.getKey(), copyState(state));
            parsedStates.remove(key.getKey());
          }
        });

    // These rows are owned by the control-plane stores, not the format runtime's state keys.
    PROTECTED_STATE_KEYS.forEach(stateMap::remove);
    if (!stateMap.isEmpty()) {
      LOG.warn("Found {} useless runtime states for {}", stateMap.size(), tableIdentifier);
      stateMap.forEach(
          (k, s) -> {
            LOG.warn("Remove useless runtime state {} for {}", k, tableIdentifier);
            doAs(TableRuntimeMapper.class, m -> m.removeState(s.getStateId()));
          });
    }
  }

  private static boolean isDuplicateState(Throwable failure) {
    for (Throwable cause = failure; cause != null; cause = cause.getCause()) {
      if (cause instanceof java.sql.SQLException) {
        java.sql.SQLException sql = (java.sql.SQLException) cause;
        // MySQL duplicate key; Derby's duplicate SQLState is retained for the existing test
        // fixture.
        if (sql.getErrorCode() == 1062 || "23505".equals(sql.getSQLState())) {
          return true;
        }
      }
    }
    return false;
  }

  private static final class CachedTableConfiguration {
    private final Map<String, String> sourceConfig;
    private final TableConfiguration configuration;

    private CachedTableConfiguration(
        Map<String, String> sourceConfig, TableConfiguration configuration) {
      this.sourceConfig = sourceConfig;
      this.configuration = configuration;
    }
  }

  private static final class ParsedStateEntry {
    private final StateKey<?> key;
    private final String rawValue;
    private final long stateVersion;
    private final Object parsedValue;

    private ParsedStateEntry(
        StateKey<?> key, String rawValue, long stateVersion, Object parsedValue) {
      this.key = key;
      this.rawValue = rawValue;
      this.stateVersion = stateVersion;
      this.parsedValue = parsedValue;
    }

    private boolean matches(StateKey<?> requestedKey, TableRuntimeState state) {
      return key == requestedKey
          && stateVersion == state.getStateVersion()
          && Objects.equals(rawValue, state.getStateValue());
    }
  }

  private static final class RuntimeProjection {
    private TableRuntimeMeta meta;
    private final Map<String, TableRuntimeState> states = new HashMap<>();
  }

  private class TableRuntimeOperationImpl implements TableRuntimeOperation {

    private TableRuntimeMeta oldMeta;
    private OptimizingStatus initialMetaStatus;
    private boolean statusCallbackAdded;
    private final List<Runnable> operations = Lists.newArrayList();
    private final Set<String> stateKeys = Sets.newHashSet();
    private final Map<String, TableRuntimeState> workingStates = new HashMap<>();
    private boolean metaOperation = false;
    private boolean metaDirty = false;

    private final List<BiConsumer<TableRuntimeHandler, TableRuntime>> handlerCallbacks =
        Lists.newArrayList();

    public TableRuntimeOperationImpl() {}

    @Override
    public <T> TableRuntimeOperation updateState(StateKey<T> key, Function<T, T> updater) {
      Preconditions.checkNotNull(key, "TableRuntime state key cannot be null");
      stateKeys.add(key.getKey());
      operations.add(
          () -> {
            TableRuntimeState state = workingStates.get(key.getKey());
            T oldValue = key.deserialize(state.getStateValue());
            state.setStateValue(key.serialize(updater.apply(oldValue)));
          });
      return this;
    }

    @Override
    public TableRuntimeOperation updateGroup(Function<String, String> updater) {
      operations.add(
          () -> {
            String newGroupName = updater.apply(oldMeta.getGroupName());
            if (!Objects.equals(oldMeta.getGroupName(), newGroupName)) {
              oldMeta.setGroupName(newGroupName);
              metaDirty = true;
            }
          });
      metaOperation = true;
      return this;
    }

    @Override
    public TableRuntimeOperation updateStatusCode(Function<Integer, Integer> updater) {
      operations.add(
          () -> {
            OptimizingStatus originalStatus = OptimizingStatus.ofCode(oldMeta.getStatusCode());
            Integer originalStatusCode = oldMeta.getStatusCode();
            Integer newStatusCode = updater.apply(originalStatusCode);
            metaDirty = true;
            if (Objects.equals(originalStatusCode, newStatusCode)) {
              return;
            }
            oldMeta.setStatusCode(newStatusCode);
            statusCallbackAdded = true;
            handlerCallbacks.add(
                (handler, runtime) -> handler.handleTableChanged(runtime, originalStatus));
          });
      metaOperation = true;
      return this;
    }

    @Override
    public TableRuntimeOperation updateTableConfig(Consumer<Map<String, String>> updater) {
      operations.add(
          () -> {
            Map<String, String> oldConfig = oldMeta.getTableConfig();
            Map<String, String> newConfig =
                oldConfig == null ? new HashMap<>() : new HashMap<>(oldConfig);
            updater.accept(newConfig);
            if (Objects.equals(oldConfig, newConfig)) {
              return;
            }
            TableConfiguration oldConfiguration = resolveTableConfiguration(oldConfig);
            oldMeta.setTableConfig(newConfig);
            metaDirty = true;
            handlerCallbacks.add(
                (handler, runtime) -> handler.handleTableChanged(runtime, oldConfiguration));
          });
      metaOperation = true;
      return this;
    }

    @Override
    public TableRuntimeOperation updateTableSummary(Consumer<TableSummary> updater) {
      operations.add(
          () -> {
            TableSummary summary = oldMeta.getTableSummary();
            updater.accept(summary);
            oldMeta.setTableSummary(summary);
            metaDirty = true;
          });
      metaOperation = true;
      return this;
    }

    @Override
    public void commit() {
      Preconditions.checkState(
          !FencedTableTransaction.hasRuntimeLock(),
          "Use writeManagedState under the runtime fence");
      tableLock.lock();
      boolean unlockOnCompletion = false;
      try (NestedSqlSession session = beginSession()) {
        try {
          initialMetaStatus = null;
          statusCallbackAdded = false;
          boolean lockedRuntimeRow = initializeWorkingSnapshot(session);
          metaDirty = false;
          handlerCallbacks.clear();
          operations.forEach(Runnable::run);
          if (!metaDirty && stateKeys.isEmpty()) {
            // A nested close leaves the row locked until the outer transaction completes.
            if (lockedRuntimeRow && session.isNested()) {
              session.afterCommit(tableLock::unlock);
              session.afterRollback(tableLock::unlock);
              unlockOnCompletion = true;
            }
            return;
          }
          RuntimeProjection projection = persist(session);
          if (projection.meta != null && initialMetaStatus != null && !statusCallbackAdded) {
            OptimizingStatus projectedStatus =
                OptimizingStatus.ofCode(projection.meta.getStatusCode());
            if (!Objects.equals(initialMetaStatus, projectedStatus)) {
              OptimizingStatus previousStatus = initialMetaStatus;
              handlerCallbacks.add(
                  (handler, runtime) -> handler.handleTableChanged(runtime, previousStatus));
            }
          }
          if (session.isNested()) {
            stageProjection(projection);
          }
          Runnable callback = runtimeHandlerCallback();
          // Serialize snapshots through publication. Completion runs on this thread after
          // the JDBC connection has been returned, so handlers can borrow their own connection.
          session.afterCommit(
              () -> {
                try {
                  makeVisible(projection);
                } finally {
                  tableLock.unlock();
                }
                dispatchOrDeferRuntimeHandlerCallback(callback);
              });
          session.afterRollback(tableLock::unlock);
          unlockOnCompletion = true;
          session.commit();
        } catch (Throwable t) {
          if (t instanceof RuntimeStateConflictException) {
            LOG.debug("Version-fenced runtime state update conflicted: {}", t.getMessage());
          } else {
            LOG.error("failed to commit operations", t);
          }
          if (!unlockOnCompletion && session.isNested()) {
            session.afterRollback(tableLock::unlock);
            unlockOnCompletion = true;
          }
          rollbackAfterFailure(session, t);
          throw AmoroRuntimeException.wrap(t, PersistenceException::new);
        }
      } finally {
        if (!unlockOnCompletion) {
          tableLock.unlock();
        }
      }
    }

    private boolean initializeWorkingSnapshot(NestedSqlSession session) {
      oldMeta = null;
      if (!metaOperation && stateKeys.isEmpty()) {
        return false;
      }
      long tableId = tableIdentifier.getId();
      TableRuntimeMapper mapper = getMapper(session, TableRuntimeMapper.class);
      RuntimeProjection pending = pendingProjection.get();
      TableRuntimeMeta snapshot = currentMeta();
      // A staged operation already holds both locks through completion.
      if (pending == null
          && mapper.lockTableRuntimeAtEpoch(tableId, snapshot.getShardEpoch()) != 1) {
        throw new RuntimeStateConflictException(tableId, "table_runtime");
      }
      if (metaOperation && (pending == null || pending.meta == null)) {
        TableRuntimeMeta dbMeta = mapper.selectRuntime(tableId);
        if (dbMeta == null || dbMeta.getShardEpoch() != snapshot.getShardEpoch()) {
          throw new RuntimeStateConflictException(tableId, "table_runtime");
        }
        if (dbMeta.getStateVersion() != snapshot.getStateVersion()) {
          initialMetaStatus = OptimizingStatus.ofCode(snapshot.getStatusCode());
          snapshot = dbMeta;
        }
      }
      if (metaOperation) {
        oldMeta = snapshot.copy();
      }
      workingStates.clear();
      for (String key : stateKeys) {
        Preconditions.checkState(
            states.containsKey(key), "TableRuntime state %s not initialized", key);
        // A managed writer may have committed while waiting for tableLock to publish its cache.
        TableRuntimeState state = mapper.getCurrentState(tableId, key);
        Preconditions.checkNotNull(state, "TableRuntime state %s not initialized", key);
        workingStates.put(key, copyState(state));
      }
      return pending == null;
    }

    private RuntimeProjection persist(NestedSqlSession session) {
      TableRuntimeMapper mapper = getMapper(session, TableRuntimeMapper.class);
      RuntimeProjection projection = new RuntimeProjection();
      if (metaDirty) {
        long version = oldMeta.getStateVersion();
        if (mapper.updateRuntimeIfVersion(oldMeta, oldMeta.getShardEpoch(), version) != 1) {
          throw new RuntimeStateConflictException(tableIdentifier.getId(), "table_runtime");
        }
        oldMeta.setStateVersion(version + 1);
        projection.meta = oldMeta;
      }
      for (String key : stateKeys) {
        TableRuntimeState state = workingStates.get(key);
        persistState(mapper, state);
        projection.states.put(key, state);
      }
      return projection;
    }

    private void stageProjection(RuntimeProjection projection) {
      RuntimeProjection pending = pendingProjection.get();
      if (pending == null) {
        pending = new RuntimeProjection();
        pendingProjection.set(pending);
      }
      if (projection.meta != null) {
        pending.meta = projection.meta.copy();
      }
      pending.states.putAll(projection.states);
    }

    private void makeVisible(RuntimeProjection projection) {
      Preconditions.checkState(tableLock.isHeldByCurrentThread(), "runtime lock is required");
      if (projection.meta != null) {
        publishMeta(projection.meta);
      }
      projection.states.values().forEach(DefaultTableRuntimeStore.this::publishStateLocked);
    }

    private Runnable runtimeHandlerCallback() {
      TableRuntimeHandler callbackHandler = runtimeHandler;
      TableRuntime callbackRuntime = tableRuntime;
      if (callbackHandler == null || callbackRuntime == null || handlerCallbacks.isEmpty()) {
        return null;
      }
      List<BiConsumer<TableRuntimeHandler, TableRuntime>> callbacks =
          ImmutableList.copyOf(handlerCallbacks);
      return () -> callbacks.forEach(callback -> callback.accept(callbackHandler, callbackRuntime));
    }
  }
}
