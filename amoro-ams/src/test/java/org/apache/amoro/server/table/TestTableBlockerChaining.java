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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.apache.amoro.ServerTableIdentifier;
import org.apache.amoro.TableFormat;
import org.apache.amoro.api.BlockableOperation;
import org.apache.amoro.api.Blocker;
import org.apache.amoro.api.TableIdentifier;
import org.apache.amoro.config.Configurations;
import org.apache.amoro.exception.BlockerConflictException;
import org.apache.amoro.server.persistence.PersistentBase;
import org.apache.amoro.server.persistence.SqlSessionFactoryProvider;
import org.apache.amoro.server.persistence.mapper.TableBlockerMapper;
import org.apache.amoro.server.persistence.mapper.TableMetaMapper;
import org.apache.amoro.server.table.blocker.TableBlocker;
import org.apache.ibatis.session.SqlSession;
import org.apache.ibatis.session.TransactionIsolationLevel;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

class TestTableBlockerChaining {
  private final DefaultTableManager manager = new DefaultTableManager(new Configurations(), null);
  private final BlockerRows rows = new BlockerRows();

  @BeforeAll
  static void initializeDerby() {
    new DerbyPersistence();
  }

  @Test
  void emptyChainAcquisitionWaitsForTheRemoteAnchorAcrossRootReplacement() throws Exception {
    ServerTableIdentifier identifier =
        ServerTableIdentifier.of("chain-catalog", "db", "remote", TableFormat.ICEBERG);
    TableIdentifier table = identifier.getIdentifier().buildTableIdentifier();
    rows.insertIdentifier(identifier);
    ExecutorService worker = Executors.newSingleThreadExecutor();
    CountDownLatch attempting = new CountDownLatch(1);
    try (SqlSession remote = remoteSession()) {
      // A separate AMS does not share the manager's in-JVM lock.
      lockAnchor(remote, identifier.getId());
      Future<Blocker> candidate =
          worker.submit(
              () -> {
                attempting.countDown();
                return block(manager, table, BlockableOperation.OPTIMIZE);
              });
      assertTrue(attempting.await(5, TimeUnit.SECONDS));
      // Without the database anchor, A can install its own root on the currently empty chain.
      assertThrows(TimeoutException.class, () -> candidate.get(400, TimeUnit.MILLISECONDS));
      TableBlockerMapper mapper = remote.getMapper(TableBlockerMapper.class);
      long now = System.currentTimeMillis();
      TableBlocker root =
          TableBlocker.buildTableBlocker(
              table,
              Collections.singletonList(BlockableOperation.BATCH_WRITE),
              Collections.emptyMap(),
              now,
              60_000,
              -1);
      mapper.insert(root);
      TableBlocker survivor =
          TableBlocker.buildTableBlocker(
              table,
              Collections.singletonList(BlockableOperation.OPTIMIZE),
              Collections.emptyMap(),
              now,
              60_000,
              root.getBlockerId());
      mapper.insert(survivor);
      mapper.deleteBlocker(root.getBlockerId());
      remote.commit(true);
      ExecutionException failure =
          assertThrows(ExecutionException.class, () -> candidate.get(5, TimeUnit.SECONDS));
      assertTrue(failure.getCause() instanceof BlockerConflictException);
      List<TableBlocker> remaining = rows.byTable(table);
      assertEquals(1, remaining.size());
      assertEquals(survivor.getBlockerId(), remaining.get(0).getBlockerId());
    } finally {
      worker.shutdownNow();
      assertTrue(worker.awaitTermination(5, TimeUnit.SECONDS));
      rows.byTable(table)
          .forEach(row -> manager.releaseBlocker(table, Long.toString(row.getBlockerId())));
      rows.deleteIdentifier(identifier.getId());
    }
  }

  @Test
  void releaseUsesTheSameDatabaseAnchorAsAcquisition() throws Exception {
    ServerTableIdentifier identifier =
        ServerTableIdentifier.of("chain-catalog", "db", "remote-release", TableFormat.ICEBERG);
    TableIdentifier table = identifier.getIdentifier().buildTableIdentifier();
    rows.insertIdentifier(identifier);
    Blocker blocker = block(manager, table, BlockableOperation.OPTIMIZE);
    ExecutorService worker = Executors.newSingleThreadExecutor();
    CountDownLatch attempting = new CountDownLatch(1);
    try (SqlSession remote = remoteSession()) {
      lockAnchor(remote, identifier.getId());
      Future<?> releasing =
          worker.submit(
              () -> {
                attempting.countDown();
                manager.releaseBlocker(table, blocker.getBlockerId());
              });
      assertTrue(attempting.await(5, TimeUnit.SECONDS));
      assertThrows(TimeoutException.class, () -> releasing.get(400, TimeUnit.MILLISECONDS));
      assertEquals(1, rows.byTable(table).size());
      remote.commit(true);
      releasing.get(5, TimeUnit.SECONDS);
      assertTrue(rows.byTable(table).isEmpty());
    } finally {
      worker.shutdownNow();
      assertTrue(worker.awaitTermination(5, TimeUnit.SECONDS));
      manager.releaseBlocker(table, blocker.getBlockerId());
      rows.deleteIdentifier(identifier.getId());
    }
  }

  private static SqlSession remoteSession() {
    return SqlSessionFactoryProvider.getInstance()
        .get()
        .openSession(TransactionIsolationLevel.READ_COMMITTED);
  }

  private static void lockAnchor(SqlSession remote, long tableId) throws SQLException {
    try (PreparedStatement anchor =
        remote
            .getConnection()
            .prepareStatement(
                "UPDATE table_identifier SET table_name = table_name WHERE table_id = ?")) {
      anchor.setLong(1, tableId);
      assertEquals(1, anchor.executeUpdate());
    }
  }

  @Test
  void nonConflictingBlockersPersistAndHydrateTheirPredecessor() {
    TableIdentifier table = new TableIdentifier("chain-catalog", "db", "chain");
    Blocker optimize = block(manager, table, BlockableOperation.OPTIMIZE);
    Blocker batch = block(manager, table, BlockableOperation.BATCH_WRITE);
    try {
      long firstId = Long.parseLong(optimize.getBlockerId());
      long secondId = Long.parseLong(batch.getBlockerId());
      assertEquals(-1, rows.byId(firstId).getPrevBlockerId());
      assertEquals(firstId, rows.byId(secondId).getPrevBlockerId());
      assertEquals(2, rows.byTable(table).size());
      assertTrue(rows.byTable(table).stream().anyMatch(row -> row.getPrevBlockerId() == firstId));
      assertTrue(
          rows.all().stream()
              .anyMatch(
                  row -> row.getBlockerId() == secondId && row.getPrevBlockerId() == firstId));
      assertThrows(
          BlockerConflictException.class, () -> block(manager, table, BlockableOperation.OPTIMIZE));
    } finally {
      manager.releaseBlocker(table, batch.getBlockerId());
      manager.releaseBlocker(table, optimize.getBlockerId());
    }
  }

  @Test
  void concurrentReleaseCannotAllowTwoConflictingAcquisitions() throws Exception {
    TableIdentifier table = new TableIdentifier("chain-catalog", "db", "race");
    DefaultTableManager peer = new DefaultTableManager(new Configurations(), null);
    Blocker batch = block(manager, table, BlockableOperation.BATCH_WRITE);
    ExecutorService workers = Executors.newFixedThreadPool(3);
    CountDownLatch ready = new CountDownLatch(3);
    CountDownLatch start = new CountDownLatch(1);
    try {
      Future<Boolean> first = workers.submit(() -> tryOptimize(manager, table, ready, start));
      Future<Boolean> second = workers.submit(() -> tryOptimize(peer, table, ready, start));
      Future<?> release =
          workers.submit(
              () -> {
                ready.countDown();
                assertTrue(start.await(5, TimeUnit.SECONDS));
                peer.releaseBlocker(table, batch.getBlockerId());
                return null;
              });
      assertTrue(ready.await(5, TimeUnit.SECONDS));
      start.countDown();
      assertTrue(first.get(10, TimeUnit.SECONDS) ^ second.get(10, TimeUnit.SECONDS));
      release.get(10, TimeUnit.SECONDS);
      List<TableBlocker> remaining = rows.byTable(table);
      assertEquals(1, remaining.size());
      assertEquals(Collections.singletonList("OPTIMIZE"), remaining.get(0).getOperations());
    } finally {
      start.countDown();
      workers.shutdownNow();
      assertTrue(workers.awaitTermination(10, TimeUnit.SECONDS));
      rows.byTable(table)
          .forEach(row -> manager.releaseBlocker(table, Long.toString(row.getBlockerId())));
    }
  }

  private static boolean tryOptimize(
      DefaultTableManager manager,
      TableIdentifier table,
      CountDownLatch ready,
      CountDownLatch start)
      throws InterruptedException {
    ready.countDown();
    assertTrue(start.await(5, TimeUnit.SECONDS));
    try {
      block(manager, table, BlockableOperation.OPTIMIZE);
      return true;
    } catch (BlockerConflictException expected) {
      return false;
    }
  }

  private static Blocker block(
      DefaultTableManager manager, TableIdentifier table, BlockableOperation operation) {
    return manager.block(table, Collections.singletonList(operation), Collections.emptyMap());
  }

  private static final class BlockerRows extends PersistentBase {
    void insertIdentifier(ServerTableIdentifier identifier) {
      doAs(TableMetaMapper.class, mapper -> mapper.insertTable(identifier));
    }

    void deleteIdentifier(long tableId) {
      doAs(TableMetaMapper.class, mapper -> mapper.deleteTableIdById(tableId));
    }

    TableBlocker byId(long blockerId) {
      return getAs(
          TableBlockerMapper.class,
          mapper -> mapper.selectBlocker(blockerId, System.currentTimeMillis()));
    }

    List<TableBlocker> byTable(TableIdentifier table) {
      return getAs(
          TableBlockerMapper.class,
          mapper ->
              mapper.selectBlockers(
                  table.getCatalog(),
                  table.getDatabase(),
                  table.getTableName(),
                  System.currentTimeMillis()));
    }

    List<TableBlocker> all() {
      return getAs(
          TableBlockerMapper.class, mapper -> mapper.selectAllBlockers(System.currentTimeMillis()));
    }
  }
}
