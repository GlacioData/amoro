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
import org.apache.amoro.server.controlplane.persistence.ActionLaneStore;
import org.apache.amoro.server.controlplane.persistence.CommitReceiptStore;
import org.apache.amoro.server.controlplane.persistence.VersionPinStore;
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

import java.util.ArrayDeque;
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

  // An operation may reenter this lock from synchronizedInvoke. Releasing only the operation's
  // hold does not make handler invocation safe: handlers enter OptimizingQueue/process locks,
  // while process paths acquire the locks in the opposite process-lock -> table-lock direction.
  // Keep committed callbacks synchronous, but defer them until the outermost table-lock hold is
  // fully released so the reverse table-lock -> process-lock edge cannot be formed.
  private final ReentrantLock tableLock = new ReentrantLock();
  private final ThreadLocal<Deque<Runnable>> deferredRuntimeHandlerCallbacks =
      ThreadLocal.withInitial(ArrayDeque::new);
  private final ServerTableIdentifier tableIdentifier;
  private final TableRuntimeMeta meta;
  private final NestedSqlSession.TransactionLocal<RuntimeProjection> pendingProjection =
      new NestedSqlSession.TransactionLocal<>();
  private final Map<String, TableRuntimeState> states = new ConcurrentHashMap<>();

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

  @Override
  public int getStatusCode() {
    return currentMeta().getStatusCode();
  }

  /** @return the persisted timestamp when the status code was last updated. */
  public long getStatusCodeUpdateTime() {
    return currentMeta().getStatusCodeUpdateTime();
  }

  @Override
  public <T> T getState(StateKey<T> key) {
    Preconditions.checkNotNull(key, "TableRuntime state key cannot be null");
    TableRuntimeState tableState = currentState(key.getKey());
    Preconditions.checkNotNull(tableState, "TableRuntime state %s not initialized", key);
    return key.deserialize(tableState.getStateValue());
  }

  private TableRuntimeMeta currentMeta() {
    RuntimeProjection pending = pendingProjection.get();
    return pending != null && pending.meta != null ? pending.meta : meta;
  }

  private TableRuntimeState currentState(String key) {
    RuntimeProjection pending = pendingProjection.get();
    return pending != null && pending.states.containsKey(key)
        ? pending.states.get(key)
        : states.get(key);
  }

  @Override
  public void synchronizedInvoke(Runnable runnable) {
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
    committedStates.forEach(state -> states.put(state.getStateKey(), state));
    TableRuntimeHandler handler = runtimeHandler;
    TableRuntime runtime = tableRuntime;
    if (handler != null && runtime != null && previous != OptimizingStatus.IDLE) {
      dispatchOrDeferRuntimeHandlerCallback(() -> handler.handleTableChanged(runtime, previous));
    }
  }

  private void publishMeta(TableRuntimeMeta committed) {
    meta.setGroupName(committed.getGroupName());
    meta.setStatusCode(committed.getStatusCode());
    meta.setStatusCodeUpdateTime(committed.getStatusCodeUpdateTime());
    meta.setTableSummary(committed.getTableSummary());
    meta.setTableConfig(committed.getTableConfig());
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

  @Override
  public void dispose() {
    doAsTransaction(
        () -> doAs(TableRuntimeMapper.class, m -> m.deleteRuntime(tableIdentifier.getId())),
        () -> doAs(TableRuntimeMapper.class, m -> m.removeAllTableStates(tableIdentifier.getId())),
        () -> doAs(TableMetaMapper.class, m -> m.deleteTableIdById(tableIdentifier.getId())));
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
            states.put(key.getKey(), stateMap.get(key.getKey()));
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
              if ((!OptimizingCommitGuard.STATE_KEY.getKey().equals(key.getKey())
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
            states.put(key.getKey(), state);
          }
        });

    // These rows are owned by the control-plane stores, not the format runtime's state keys.
    stateMap.remove(VersionPinStore.STATE_KEY);
    stateMap.remove(CommitReceiptStore.STATE_KEY);
    stateMap.remove(ActionLaneStore.STATE_KEY);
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

  private static final class RuntimeProjection {
    private TableRuntimeMeta meta;
    private final Map<String, TableRuntimeState> states = new HashMap<>();
  }

  private class TableRuntimeOperationImpl implements TableRuntimeOperation {

    private TableRuntimeMeta oldMeta;
    private final List<Runnable> operations = Lists.newArrayList();
    private final Set<String> stateKeys = Sets.newHashSet();
    private final Set<String> optimisticKeys = Sets.newHashSet();
    private final Map<String, Long> expectedVersions = new HashMap<>();
    private final Map<String, String> oldStates = new HashMap<>();
    private boolean metaOperation = false;

    private final List<BiConsumer<TableRuntimeHandler, TableRuntime>> handlerCallbacks =
        Lists.newArrayList();

    public TableRuntimeOperationImpl() {}

    @Override
    public <T> TableRuntimeOperation updateState(StateKey<T> key, Function<T, T> updater) {
      stateKeys.add(key.getKey());
      if (key.usesOptimisticConcurrency()) {
        optimisticKeys.add(key.getKey());
      }
      operations.add(
          () -> {
            Preconditions.checkNotNull(key, "TableRuntime state key cannot be null");
            Preconditions.checkNotNull(
                oldStates.containsKey(key.getKey()), "TableRuntime state %s not initialized", key);
            T oldValue = key.deserialize(oldStates.get(key.getKey()));
            T newValue = updater.apply(oldValue);
            String storedValue = key.serialize(newValue);
            oldStates.put(key.getKey(), storedValue);
          });
      return this;
    }

    @Override
    public TableRuntimeOperation updateGroup(Function<String, String> updater) {
      operations.add(
          () -> {
            String newGroupName = updater.apply(oldMeta.getGroupName());
            oldMeta.setGroupName(newGroupName);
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
            if (Objects.equals(originalStatusCode, newStatusCode)) {
              return;
            }
            oldMeta.setStatusCode(newStatusCode);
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
            TableConfiguration oldConfiguration =
                TableConfigurations.parseTableConfig(oldMeta.getTableConfig());
            Map<String, String> tableConfig = oldMeta.getTableConfig();
            updater.accept(tableConfig);
            oldMeta.setTableConfig(tableConfig);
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
          });
      metaOperation = true;
      return this;
    }

    @Override
    public void commit() {
      try (NestedSqlSession session = beginSession()) {
        tableLock.lock();
        boolean unlockOnCompletion = false;
        try {
          initializeWorkingSnapshot();
          handlerCallbacks.clear();
          operations.forEach(Runnable::run);
          RuntimeProjection projection = persist(session);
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
          rollbackAfterFailure(session, t);
          throw AmoroRuntimeException.wrap(t, PersistenceException::new);
        } finally {
          if (!unlockOnCompletion) {
            tableLock.unlock();
          }
        }
      }
    }

    private void initializeWorkingSnapshot() {
      oldMeta = metaOperation ? currentMeta().copy() : null;
      oldStates.clear();
      expectedVersions.clear();
      for (String key : stateKeys) {
        TableRuntimeState state =
            optimisticKeys.contains(key)
                ? getAs(
                    TableRuntimeMapper.class,
                    mapper -> mapper.getState(tableIdentifier.getId(), key))
                : currentState(key);
        Preconditions.checkNotNull(state, "TableRuntime state %s not initialized", key);
        oldStates.put(key, state.getStateValue());
        expectedVersions.put(key, state.getStateVersion());
      }
    }

    private RuntimeProjection persist(NestedSqlSession session) {
      TableRuntimeMapper mapper = getMapper(session, TableRuntimeMapper.class);
      RuntimeProjection projection = new RuntimeProjection();
      if (metaOperation) {
        long version = oldMeta.getStateVersion();
        if (mapper.updateRuntimeIfVersion(oldMeta, oldMeta.getShardEpoch(), version) != 1) {
          throw new RuntimeStateConflictException(tableIdentifier.getId(), "table_runtime");
        }
        oldMeta.setStateVersion(version + 1);
        projection.meta = oldMeta;
      }
      for (String key : stateKeys) {
        String value = oldStates.get(key);
        long version = expectedVersions.get(key);
        if (optimisticKeys.contains(key)) {
          if (mapper.setStateValueIfVersion(tableIdentifier.getId(), key, version, value) != 1) {
            throw new RuntimeStateConflictException(tableIdentifier.getId(), key);
          }
        } else {
          mapper.setStateValue(tableIdentifier.getId(), key, value);
        }
        TableRuntimeState state = new TableRuntimeState();
        state.setStateId(currentState(key).getStateId());
        state.setTableId(tableIdentifier.getId());
        state.setStateKey(key);
        state.setStateValue(value);
        state.setStateVersion(version + 1);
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
      states.putAll(projection.states);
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
