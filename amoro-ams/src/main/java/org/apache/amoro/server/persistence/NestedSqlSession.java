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

package org.apache.amoro.server.persistence;

import org.apache.amoro.shade.guava32.com.google.common.annotations.VisibleForTesting;
import org.apache.amoro.shade.guava32.com.google.common.base.Preconditions;
import org.apache.ibatis.session.SqlSession;

import java.io.Closeable;
import java.util.ArrayList;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.function.Supplier;

public final class NestedSqlSession implements Closeable {
  @VisibleForTesting private static final int MAX_NEST_BEGIN_COUNT = 5;

  @VisibleForTesting
  private static final ThreadLocal<NestedSqlSession> sessions = new ThreadLocal<>();

  private int nestCount = 0;
  private boolean isRollingback = false;
  private boolean committed;
  private SqlSession sqlSession;
  private List<Runnable> commitHooks;
  private List<Runnable> projectionHooks;
  private List<Runnable> rollbackHooks;
  private List<Runnable> closeHooks;
  private Map<TransactionLocal<?>, Object> transactionLocals;

  /** Read-only guard for completion paths that require a real top-level commit. */
  public static boolean hasActiveSession() {
    return sessions.get() != null;
  }

  public static NestedSqlSession openSession(Supplier<SqlSession> sessionSupplier) {
    NestedSqlSession session = sessions.get();
    if (session == null) {
      sessions.set(new NestedSqlSession(sessionSupplier.get()));
      return sessions.get();
    } else {
      return session.openNestedSession();
    }
  }

  SqlSession getSqlSession() {
    committed = false;
    return sqlSession;
  }

  public boolean isNested() {
    return nestCount > 0;
  }

  public boolean isCommitted() {
    return committed;
  }

  public void afterCommit(Runnable callback) {
    Objects.requireNonNull(callback, "callback");
    checkState(true);
    committed = false;
    if (commitHooks == null) {
      commitHooks = new ArrayList<>();
    }
    commitHooks.add(callback);
  }

  /** Publish versioned external projections after the normal commit hooks release their locks. */
  public void afterCommitProjection(Runnable callback) {
    Objects.requireNonNull(callback, "callback");
    checkState(true);
    committed = false;
    if (projectionHooks == null) {
      projectionHooks = new ArrayList<>();
    }
    projectionHooks.add(callback);
  }

  public void afterRollback(Runnable callback) {
    Objects.requireNonNull(callback, "callback");
    checkState(false);
    if (rollbackHooks == null) {
      rollbackHooks = new ArrayList<>();
    }
    rollbackHooks.add(callback);
  }

  public static void registerAfterCommit(Runnable callback) {
    Objects.requireNonNull(callback, "callback");
    NestedSqlSession session = sessions.get();
    if (session == null) {
      callback.run();
    } else {
      session.afterCommit(callback);
    }
  }

  public static void registerAfterRollback(Runnable callback) {
    Objects.requireNonNull(callback, "callback");
    NestedSqlSession session = sessions.get();
    if (session != null) {
      session.afterRollback(callback);
    }
  }

  /** An overlay visible only to the thread using the current transaction. */
  public static final class TransactionLocal<T> {
    @SuppressWarnings("unchecked")
    public T get() {
      NestedSqlSession session = sessions.get();
      return session == null || session.transactionLocals == null
          ? null
          : (T) session.transactionLocals.get(this);
    }

    public void set(T value) {
      NestedSqlSession session = Objects.requireNonNull(sessions.get(), "active session");
      session.checkState(true);
      if (session.transactionLocals == null) {
        session.transactionLocals = new IdentityHashMap<>();
      }
      session.transactionLocals.put(this, value);
    }
  }

  @VisibleForTesting
  NestedSqlSession(SqlSession sqlSession) {
    this.sqlSession = sqlSession;
  }

  NestedSqlSession openNestedSession() {
    checkState(true);
    Preconditions.checkState(
        nestCount < MAX_NEST_BEGIN_COUNT && nestCount >= 0,
        "openNestedSession() has not been properly called for nest count is " + nestCount);
    nestCount++;
    return this;
  }

  public void commit() {
    checkState(true);
    if (nestCount == 0) {
      sqlSession.commit(true);
      committed = true;
      if (commitHooks != null && projectionHooks != null) {
        commitHooks.addAll(projectionHooks);
      }
      completeOnClose(commitHooks == null ? projectionHooks : commitHooks);
    }
  }

  public void rollback() {
    checkState(false);
    isRollingback = true;
    if (nestCount == 0) {
      try {
        sqlSession.rollback(true);
        committed = false;
        completeOnClose(rollbackHooks);
      } finally {
        isRollingback = false;
      }
    }
  }

  private void completeOnClose(List<Runnable> hooks) {
    if (hooks != null) {
      if (closeHooks == null) {
        closeHooks = hooks;
      } else {
        closeHooks.addAll(hooks);
      }
    }
    commitHooks = null;
    projectionHooks = null;
    rollbackHooks = null;
    transactionLocals = null;
  }

  private static Throwable runHooks(List<Runnable> hooks, Throwable failure) {
    if (hooks != null) {
      for (Runnable hook : hooks) {
        try {
          hook.run();
        } catch (Throwable hookFailure) {
          if (failure == null) {
            failure = hookFailure;
          } else if (failure != hookFailure) {
            failure.addSuppressed(hookFailure);
          }
        }
      }
    }
    return failure;
  }

  private static void rethrow(Throwable failure) {
    if (failure instanceof RuntimeException) {
      throw (RuntimeException) failure;
    }
    if (failure instanceof Error) {
      throw (Error) failure;
    }
    if (failure != null) {
      throw new IllegalStateException(failure);
    }
  }

  private void checkState(boolean checkRollingback) {
    Preconditions.checkState(sqlSession != null, "session already closed");
    if (checkRollingback) {
      Preconditions.checkState(
          !isRollingback, "session is rolling back, can not execute operation");
    }
  }

  public void close() {
    if (nestCount > 0) {
      nestCount--;
    } else if (nestCount == 0 && sqlSession != null) {
      Throwable closeFailure = null;
      try {
        sqlSession.close();
      } catch (Throwable failure) {
        PersistenceFailureReporter.record(PersistenceFailureReporter.Phase.CLOSE, failure);
        closeFailure = failure;
      } finally {
        sqlSession = null;
        sessions.remove();
        nestCount = -1;
        isRollingback = false;
      }
      // Any hooks still pending belong to work without an acknowledged JDBC commit.
      completeOnClose(rollbackHooks);
      List<Runnable> hooks = closeHooks;
      closeHooks = null;
      rethrow(runHooks(hooks, closeFailure));
    }
  }
}
