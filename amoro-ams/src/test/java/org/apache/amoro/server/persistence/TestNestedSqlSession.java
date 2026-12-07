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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

import org.apache.ibatis.session.SqlSession;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;

import java.lang.reflect.Field;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;

public class TestNestedSqlSession {

  @Mock private SqlSession sqlSession;
  private NestedSqlSession nestedSession;

  @Test
  void commitAndRollbackHooksCanQueryThroughASingleConnectionPool() throws Exception {
    try (SingleConnectionDerby pool = new SingleConnectionDerby()) {
      List<Integer> counts = new ArrayList<>();
      int expected = pool.runtimeCount();
      pool.transaction(
          () -> {
            assertEquals(expected, pool.runtimeCount());
            NestedSqlSession.registerAfterCommit(() -> counts.add(pool.runtimeCount()));
          });
      try (NestedSqlSession session = pool.beginSession()) {
        assertEquals(expected, pool.runtimeCount());
        session.afterRollback(() -> counts.add(pool.runtimeCount()));
        session.rollback();
        assertEquals(Arrays.asList(expected), counts);
      }
      assertEquals(Arrays.asList(expected, expected), counts);
    }
  }

  @Test
  void projectionRunsOnlyAfterProcessUnlockAndRollbackDropsIt() {
    java.util.concurrent.locks.ReentrantLock process =
        new java.util.concurrent.locks.ReentrantLock();
    AtomicInteger published = new AtomicInteger();
    process.lock();
    try (NestedSqlSession session = NestedSqlSession.openSession(() -> mock(SqlSession.class))) {
      session.afterCommitProjection(
          () -> {
            assertFalse(process.isLocked());
            published.incrementAndGet();
          });
      session.afterCommit(process::unlock);
      session.commit();
    }
    assertEquals(1, published.get());

    try (NestedSqlSession session = NestedSqlSession.openSession(() -> mock(SqlSession.class))) {
      session.afterCommitProjection(published::incrementAndGet);
      session.rollback();
    }
    assertEquals(1, published.get());
  }

  @Test
  void topLevelCloseRunsEveryCommittedHookInOrder() {
    List<Integer> order = new ArrayList<>();
    RuntimeException first = new IllegalStateException("first hook");
    RuntimeException second = new IllegalArgumentException("second hook");
    try (NestedSqlSession outer = NestedSqlSession.openSession(() -> sqlSession)) {
      outer.afterCommit(
          () -> {
            assertFalse(NestedSqlSession.hasActiveSession());
            try (NestedSqlSession independent =
                NestedSqlSession.openSession(() -> mock(SqlSession.class))) {
              assertNotSame(outer, independent);
              independent.commit();
            }
            order.add(1);
            throw first;
          });
      try (NestedSqlSession inner = outer.openNestedSession()) {
        NestedSqlSession.registerAfterCommit(
            () -> {
              order.add(2);
              throw second;
            });
        inner.commit();
        assertEquals(0, order.size());
        verifyNoInteractions(sqlSession);
      }
      outer.commit();
      assertEquals(0, order.size());
      verify(sqlSession).commit(true);
      assertSame(first, assertThrows(RuntimeException.class, outer::close));
      verify(sqlSession).close();
      assertFalse(NestedSqlSession.hasActiveSession());
      assertEquals(Arrays.asList(second), Arrays.asList(first.getSuppressed()));
      assertEquals(Arrays.asList(1, 2), order);
    }
  }

  @Test
  void rollbackAndImplicitCloseDiscardCommitHooks() {
    List<Integer> order = new ArrayList<>();
    try (NestedSqlSession outer = NestedSqlSession.openSession(() -> sqlSession)) {
      try (NestedSqlSession inner = outer.openNestedSession()) {
        inner.afterCommit(() -> order.add(-1));
        NestedSqlSession.registerAfterRollback(
            () -> {
              assertFalse(NestedSqlSession.hasActiveSession());
              order.add(1);
            });
        inner.rollback();
        assertEquals(0, order.size());
        assertThrows(IllegalStateException.class, () -> inner.afterCommit(() -> {}));
      }
      outer.rollback();
      assertEquals(0, order.size());
      outer.afterCommit(() -> order.add(-2));
      outer.afterRollback(
          () -> {
            assertFalse(NestedSqlSession.hasActiveSession());
            verify(sqlSession).close();
            order.add(2);
          });
    }
    assertEquals(Arrays.asList(1, 2), order);
    verify(sqlSession).rollback(true);
  }

  @Test
  void jdbcCommitFailureLeavesOnlyRollbackHooksEligible() {
    List<String> callbacks = new ArrayList<>();
    RuntimeException failure = new IllegalStateException("commit failed");
    doThrow(failure).when(sqlSession).commit(true);
    try (NestedSqlSession session = NestedSqlSession.openSession(() -> sqlSession)) {
      session.afterCommit(() -> callbacks.add("commit"));
      session.afterRollback(() -> callbacks.add("rollback"));
      assertSame(failure, assertThrows(RuntimeException.class, session::commit));
      assertEquals(0, callbacks.size());
      session.rollback();
    }
    assertEquals(Arrays.asList("rollback"), callbacks);
  }

  @BeforeEach
  void setUp() {
    MockitoAnnotations.openMocks(this);
    nestedSession = new NestedSqlSession(sqlSession);
  }

  @AfterEach
  void tearDown() {
    nestedSession.close();
  }

  @Test
  void testGetSqlSession() {
    assertSame(sqlSession, nestedSession.getSqlSession());
  }

  @Test
  void testOpenSession() throws Exception {
    nestedSession.close();
    Supplier<SqlSession> supplier = mock(Supplier.class);
    when(supplier.get()).thenReturn(sqlSession);

    try (NestedSqlSession session = NestedSqlSession.openSession(supplier)) {
      assertNotNull(session);
      verify(supplier).get();
      assertEquals(0, getNestCount(session));
      verifyNoMoreInteractions(supplier);
    }
  }

  @Test
  void testClose() throws Exception {
    assertSame(nestedSession, nestedSession.openNestedSession());
    nestedSession.openNestedSession();
    nestedSession.openNestedSession();
    nestedSession.openNestedSession();
    nestedSession.openNestedSession();

    nestedSession.close();
    assertEquals(4, getNestCount(nestedSession));
    nestedSession.close();
    assertEquals(3, getNestCount(nestedSession));
    nestedSession.close();
    assertEquals(2, getNestCount(nestedSession));
    nestedSession.close();
    assertEquals(1, getNestCount(nestedSession));
    nestedSession.close();
    assertEquals(0, getNestCount(nestedSession));
    nestedSession.close();
    assertEquals(-1, getNestCount(nestedSession));
    verify(sqlSession).close();
    assertNull(nestedSession.getSqlSession());
  }

  @Test
  void closingFailureDoesNotPoisonNextSessionOnSameThread() {
    nestedSession.close();
    RuntimeException failure = new IllegalStateException("close failed");
    NestedSqlSession failed = NestedSqlSession.openSession(() -> sqlSession);
    doThrow(failure).doNothing().when(sqlSession).close();
    try {
      assertSame(failure, assertThrows(RuntimeException.class, failed::close));
      assertFalse(NestedSqlSession.hasActiveSession());
      try (NestedSqlSession fresh = NestedSqlSession.openSession(() -> mock(SqlSession.class))) {
        assertNotSame(failed, fresh);
      }
    } finally {
      // Also clean the unpatched implementation after the expected red assertion.
      failed.close();
    }
  }

  @Test
  void testCommitWithNestCountGreaterThanZero() {
    nestedSession.openNestedSession();
    nestedSession.commit();
    verifyNoInteractions(sqlSession);
    nestedSession.close();

    nestedSession.commit();
    verify(sqlSession).commit(true);
  }

  @Test
  void testCommitWithNestCountEqualToZero() {
    nestedSession.commit();
    verify(sqlSession).commit(true);
    verifyNoMoreInteractions(sqlSession);
  }

  @Test
  void testCloseAndCommit() {
    nestedSession.openNestedSession();
    nestedSession.openNestedSession();
    nestedSession.commit();
    nestedSession.close();
    verifyNoInteractions(sqlSession);

    nestedSession.commit();
    verifyNoInteractions(sqlSession);
    nestedSession.close();
    verifyNoInteractions(sqlSession);

    nestedSession.commit();
    nestedSession.close();
    verify(sqlSession).commit(true);
    verify(sqlSession).close();
    assertNull(nestedSession.getSqlSession());
  }

  @Test
  void testRollbackWithNestCountGreaterThanZero() {
    nestedSession.openNestedSession();
    nestedSession.rollback();
    verifyNoInteractions(sqlSession);
    nestedSession.close();

    nestedSession.rollback();
    verify(sqlSession).rollback(true);
  }

  @Test
  void testRollbackWithNestCountEqualToZero() {
    nestedSession.rollback();
    verify(sqlSession).rollback(true);
    verifyNoMoreInteractions(sqlSession);
  }

  @Test
  void testCloseAndRollback() {
    nestedSession.openNestedSession();
    nestedSession.openNestedSession();
    nestedSession.commit();
    nestedSession.close();
    verifyNoInteractions(sqlSession);

    nestedSession.rollback();
    verifyNoInteractions(sqlSession);
    nestedSession.close();
    verifyNoInteractions(sqlSession);

    nestedSession.rollback();
    verify(sqlSession).rollback(true);
    nestedSession.close();
    verify(sqlSession).close();
    assertNull(nestedSession.getSqlSession());
  }

  @Test
  void testBeginTransaction() throws Exception {
    assertSame(nestedSession, nestedSession.openNestedSession());
    assertEquals(1, getNestCount(nestedSession));

    nestedSession.openNestedSession();
    assertEquals(2, getNestCount(nestedSession));

    nestedSession.openNestedSession();
    assertEquals(3, getNestCount(nestedSession));

    nestedSession.openNestedSession();
    assertEquals(4, getNestCount(nestedSession));

    nestedSession.openNestedSession();
    assertThrows(IllegalStateException.class, nestedSession::openNestedSession);
  }

  private int getNestCount(NestedSqlSession nestedSession) throws Exception {
    Field field = NestedSqlSession.class.getDeclaredField("nestCount");
    field.setAccessible(true);
    return (int) field.get(nestedSession);
  }
}
