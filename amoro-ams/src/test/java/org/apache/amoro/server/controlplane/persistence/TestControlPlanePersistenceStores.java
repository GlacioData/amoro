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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.apache.amoro.controlplane.spi.ActionUrgency;
import org.apache.amoro.controlplane.spi.CommitReceipt;
import org.apache.amoro.controlplane.spi.TableActionClass;
import org.apache.amoro.controlplane.spi.VersionPin;
import org.apache.amoro.exception.PersistenceException;
import org.apache.amoro.exception.RuntimeStateConflictException;
import org.apache.amoro.process.ProcessStatus;
import org.apache.amoro.server.persistence.BucketShardEpochMeta;
import org.apache.amoro.server.persistence.NestedSqlSession;
import org.apache.amoro.server.persistence.PersistentBase;
import org.apache.amoro.server.persistence.SqlSessionFactoryProvider;
import org.apache.amoro.server.persistence.TableRuntimeMeta;
import org.apache.amoro.server.persistence.mapper.BucketShardEpochMapper;
import org.apache.amoro.server.persistence.mapper.OptimizingProcessMapper;
import org.apache.amoro.server.persistence.mapper.TableProcessMapper;
import org.apache.amoro.server.persistence.mapper.TableRuntimeMapper;
import org.apache.amoro.server.process.TableProcessMeta;
import org.apache.amoro.server.table.DerbyPersistence;
import org.apache.ibatis.datasource.unpooled.UnpooledDataSource;
import org.apache.ibatis.executor.Executor;
import org.apache.ibatis.io.Resources;
import org.apache.ibatis.jdbc.ScriptRunner;
import org.apache.ibatis.mapping.Environment;
import org.apache.ibatis.mapping.MappedStatement;
import org.apache.ibatis.plugin.Interceptor;
import org.apache.ibatis.plugin.Intercepts;
import org.apache.ibatis.plugin.Invocation;
import org.apache.ibatis.plugin.Signature;
import org.apache.ibatis.session.Configuration;
import org.apache.ibatis.session.SqlSession;
import org.apache.ibatis.session.SqlSessionFactory;
import org.apache.ibatis.session.SqlSessionFactoryBuilder;
import org.apache.ibatis.session.TransactionIsolationLevel;
import org.apache.ibatis.transaction.jdbc.JdbcTransactionFactory;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;

import java.io.Reader;
import java.io.StringReader;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.stream.Collectors;

class TestControlPlanePersistenceStores {
  // Original 1046a6659 definitions of the three tables altered by the migration.
  private static final String DERBY_BASELINE =
      "CREATE TABLE resource (\n"
          + "    resource_id               VARCHAR(100),\n"
          + "    resource_type             SMALLINT DEFAULT 0,\n"
          + "    container_name            VARCHAR(100),\n"
          + "    group_name                VARCHAR(50),\n"
          + "    thread_count              INT,\n"
          + "    total_memory              INT,\n"
          + "    start_time                TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,\n"
          + "    properties                CLOB(64m),\n"
          + "    CONSTRAINT resource_pk PRIMARY KEY (resource_id)\n"
          + ");\n"
          + "\n"
          + "CREATE TABLE table_runtime (\n"
          + "    table_id            BIGINT NOT NULL PRIMARY KEY,\n"
          + "    group_name          VARCHAR(64) NOT NULL,\n"
          + "    status_code         INTEGER NOT NULL DEFAULT 700,\n"
          + "    status_code_update_time TIMESTAMP DEFAULT CURRENT_TIMESTAMP,\n"
          + "    table_config        CLOB,\n"
          + "    table_summary       CLOB,\n"
          + "    bucket_id          VARCHAR(4)\n"
          + ");\n"
          + "\n"
          + "CREATE TABLE table_process (\n"
          + "    process_id       BIGINT NOT NULL PRIMARY KEY,\n"
          + "    table_id         BIGINT NOT NULL,\n"
          + "    external_process_identifier         VARCHAR(256) NOT NULL,\n"
          + "    status           VARCHAR(64) NOT NULL,\n"
          + "    process_type     VARCHAR(64) NOT NULL,\n"
          + "    process_stage    VARCHAR(64) NOT NULL,\n"
          + "    execution_engine VARCHAR(64) NOT NULL,\n"
          + "    retry_number     INT NOT NULL,\n"
          + "    create_time      TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,\n"
          + "    finish_time      TIMESTAMP DEFAULT NULL,\n"
          + "    fail_message     CLOB,\n"
          + "    process_parameters          CLOB(64m),\n"
          + "    summary          CLOB(64m)\n"
          + ");\n";

  // Pre-009 definitions of task_runtime and table_blocker altered by the 008 -> 009 upgrade.
  private static final String DERBY_008_OPTIMIZING_TABLES =
      "CREATE TABLE task_runtime (\n"
          + "    process_id      BIGINT NOT NULL,\n"
          + "    task_id         INT NOT NULL,\n"
          + "    retry_num       INT,\n"
          + "    table_id        BIGINT NOT NULL,\n"
          + "    partition_data  VARCHAR(128),\n"
          + "    create_time     TIMESTAMP,\n"
          + "    start_time      TIMESTAMP,\n"
          + "    end_time        TIMESTAMP,\n"
          + "    cost_time       BIGINT,\n"
          + "    status          VARCHAR(16),\n"
          + "    fail_reason     VARCHAR(4096),\n"
          + "    optimizer_token VARCHAR(50),\n"
          + "    thread_id       INT,\n"
          + "    rewrite_output  BLOB,\n"
          + "    metrics_summary CLOB(64m),\n"
          + "    properties      CLOB(64m),\n"
          + "    CONSTRAINT task_runtime_pk PRIMARY KEY (process_id, task_id)\n"
          + ");\n"
          + "\n"
          + "CREATE TABLE table_blocker (\n"
          + "    blocker_id        BIGINT NOT NULL GENERATED ALWAYS AS IDENTITY (START WITH 1, INCREMENT BY 1),\n"
          + "    catalog_name      VARCHAR(64) NOT NULL,\n"
          + "    db_name           VARCHAR(128) NOT NULL,\n"
          + "    table_name        VARCHAR(256) NOT NULL,\n"
          + "    operations        VARCHAR(128) NOT NULL,\n"
          + "    create_time       TIMESTAMP DEFAULT NULL,\n"
          + "    expiration_time   TIMESTAMP DEFAULT NULL,\n"
          + "    properties        CLOB(64m),\n"
          + "    prev_blocker_id   BIGINT NOT NULL DEFAULT -1,\n"
          + "    CONSTRAINT table_blocker_pk PRIMARY KEY (blocker_id)\n"
          + ");\n";

  private static final DerbyFixture DERBY = new DerbyFixture();
  private final Database database = new Database();

  @AfterAll
  static void cleanDatabase() {
    DERBY.clean();
  }

  @Test
  void standaloneDerbyMigrationUpgradesExistingRowsFromTheBaseline() throws Exception {
    UnpooledDataSource dataSource =
        new UnpooledDataSource(
            "org.apache.derby.jdbc.EmbeddedDriver",
            "jdbc:derby:memory:control-plane-migration;create=true",
            null,
            null);
    try (Connection conn = dataSource.getConnection()) {
      try (Reader baseline = new StringReader(DERBY_BASELINE)) {
        runScript(conn, baseline);
      }
      try (Statement sql = conn.createStatement()) {
        sql.executeUpdate(
            "INSERT INTO table_runtime (table_id, group_name, bucket_id) VALUES (1, 'old', 'p1')");
        sql.executeUpdate(
            "INSERT INTO table_process (process_id, table_id, external_process_identifier,"
                + " status, process_type, process_stage, execution_engine, retry_number)"
                + " VALUES (2, 1, 'legacy', 'RUNNING', 'FULL', 'running', 'AMORO', 0)");
        sql.executeUpdate("INSERT INTO resource (resource_id) VALUES ('old-resource')");
      }
      try (Reader migration =
          Resources.getResourceAsReader("derby/upgrade-control-plane-1.0.x.sql")) {
        runScript(conn, migration);
      }
      Configuration configuration =
          new Configuration(new Environment("migration", new JdbcTransactionFactory(), dataSource));
      configuration.setDatabaseId("derby");
      configuration.addMapper(TableRuntimeMapper.class);
      configuration.addMapper(TableProcessMapper.class);
      configuration.addMapper(BucketShardEpochMapper.class);
      try (SqlSession migrated =
          new SqlSessionFactoryBuilder().build(configuration).openSession(true)) {
        TableRuntimeMapper runtimes = migrated.getMapper(TableRuntimeMapper.class);
        List<TableRuntimeMeta> page =
            runtimes.selectRuntimesByBucketIdsAfterId(
                Collections.singletonList("p1"), false, 0, 10);
        assertEquals(1, page.size());
        assertEquals("old", page.get(0).getGroupName());
        assertEquals(0, page.get(0).getStateVersion());
        assertEquals(0, page.get(0).getShardEpoch());
        TableProcessMeta process = migrated.getMapper(TableProcessMapper.class).getProcessMeta(2);
        assertEquals(0, process.getStateVersion());
        assertEquals(TableActionClass.REWRITE_DATA, process.resolveActionClass());
        BucketShardEpochMeta bucket = new BucketShardEpochMeta();
        bucket.setClusterName("migration");
        bucket.setBucketId("p1");
        BucketShardEpochMapper epochs = migrated.getMapper(BucketShardEpochMapper.class);
        assertEquals(1, epochs.insertEpochRow(bucket));
        assertEquals(1, epochs.casAssignOwner("migration", "p1", "node", 0, 10));
        assertEquals(1, epochs.selectByClusterAndBucket("migration", "p1").getShardEpoch());
        try (Statement sql = migrated.getConnection().createStatement();
            ResultSet row =
                sql.executeQuery("SELECT resource_status, provision_deadline_ts FROM resource")) {
          assertTrue(row.next());
          assertEquals("AUTHENTICATED", row.getString(1));
          assertNull(row.getObject(2));
        }
      }
    }
  }

  @Test
  void optimizingControlPlaneDerbyMigrationUpgradesExisting008Schema() throws Exception {
    UnpooledDataSource dataSource =
        new UnpooledDataSource(
            "org.apache.derby.jdbc.EmbeddedDriver",
            "jdbc:derby:memory:optimizing-control-plane-migration;create=true",
            null,
            null);
    try (Connection conn = dataSource.getConnection()) {
      try (Reader baseline = new StringReader(DERBY_BASELINE);
          Reader controlPlane008 =
              Resources.getResourceAsReader("derby/upgrade-control-plane-1.0.x.sql");
          Reader optimizingTables = new StringReader(DERBY_008_OPTIMIZING_TABLES)) {
        runScript(conn, baseline);
        runScript(conn, controlPlane008);
        runScript(conn, optimizingTables);
      }
      try (Statement sql = conn.createStatement()) {
        sql.executeUpdate(
            "INSERT INTO task_runtime (process_id, task_id, retry_num, table_id, status)"
                + " VALUES (2, 1, 0, 1, 'PLANNED')");
      }
      try (Reader migration009 =
          Resources.getResourceAsReader("derby/upgrade-optimizing-control-plane-1.0.x.sql")) {
        runScript(conn, migration009);
      }
      try (Statement sql = conn.createStatement();
          ResultSet row =
              sql.executeQuery(
                  "SELECT attempt_id, timeout_retry_count FROM task_runtime"
                      + " WHERE process_id = 2 AND task_id = 1")) {
        assertTrue(row.next());
        assertEquals(0L, row.getLong(1));
        assertFalse(row.wasNull());
        assertEquals(0, row.getInt(2));
        assertFalse(row.wasNull());
      }
      boolean foundBlockerExpirationIndex = false;
      try (ResultSet indexes =
          conn.getMetaData().getIndexInfo(null, null, "TABLE_BLOCKER", false, false)) {
        while (indexes.next()) {
          String indexName = indexes.getString("INDEX_NAME");
          String columnName = indexes.getString("COLUMN_NAME");
          if ("IDX_BLOCKER_EXPIRATION".equalsIgnoreCase(indexName)
              && "EXPIRATION_TIME".equalsIgnoreCase(columnName)) {
            foundBlockerExpirationIndex = true;
            break;
          }
        }
      }
      assertTrue(foundBlockerExpirationIndex, "Expected idx_blocker_expiration on table_blocker");
      conn.commit();
    }
  }

  private static void runScript(Connection connection, Reader script) {
    ScriptRunner runner = new ScriptRunner(connection);
    runner.setStopOnError(true);
    runner.setLogWriter(null);
    runner.setErrorLogWriter(null);
    runner.runScript(script);
  }

  @Test
  void duplicateKeyCanBeBuriedAfterANonDuplicateSqlException() {
    SQLException driver = new SQLException("statement failed", "HY000");
    driver.setNextException(new SQLException("vendor details", "HY000"));
    assertFalse(VersionedRuntimeStateStore.isDuplicateKey(driver));
    driver.setNextException(new SQLException("duplicate runtime state", "23505"));
    assertTrue(VersionedRuntimeStateStore.isDuplicateKey(new IllegalStateException(driver)));
    assertTrue(
        VersionedRuntimeStateStore.isDuplicateKey(
            new SQLException(
                "driver error", "HY000", new SQLException("duplicate", "23000", 1062))));
  }

  @Test
  void staleEpochCannotWriteACommitReceipt() {
    long tableId = 20_071;
    insertRuntime(tableId, "e1");
    new VersionedTableControlStore().advanceShardEpochCas(tableId, 0, 7, () -> {});
    CommitReceiptStore receipts = new CommitReceiptStore();
    assertThrows(
        RuntimeStateConflictException.class,
        () -> receipts.bindEmpty(tableId, CommitReceipt.empty(1, 7, 10), 6L));
    assertFalse(receipts.loadOrGetReceipt(tableId).isBound());
    receipts.bindEmpty(tableId, CommitReceipt.empty(1, 7, 10), 7L);
    assertEquals(CommitReceipt.State.EMPTY, receipts.loadOrGetReceipt(tableId).getState());
    assertThrows(
        RuntimeStateConflictException.class,
        () -> receipts.markInFlight(tableId, 1, 7, "amoro-1", 11, 6L));
    receipts.markInFlight(tableId, 1, 7, "amoro-1", 11, 7L);
    assertEquals(CommitReceipt.State.IN_FLIGHT, receipts.loadOrGetReceipt(tableId).getState());
  }

  @Test
  void matchingEpochWritesWhenTheNoOpUpdateReportsZeroChangedRows() {
    long tableId = 20_074;
    long epoch = 700L;
    insertRuntime(tableId, "e3");
    new VersionedTableControlStore().advanceShardEpochCas(tableId, 0, epoch, () -> {});
    Configuration current = SqlSessionFactoryProvider.getInstance().get().getConfiguration();
    Configuration changedRows = new Configuration(current.getEnvironment());
    ChangedRowsInterceptor affectedRows = new ChangedRowsInterceptor();
    changedRows.addInterceptor(affectedRows);
    changedRows.addMapper(TableRuntimeMapper.class);
    SqlSessionFactory factory = new SqlSessionFactoryBuilder().build(changedRows);
    CommitReceiptStore receipts =
        new CommitReceiptStore() {
          @Override
          protected NestedSqlSession beginSession() {
            return NestedSqlSession.openSession(
                () -> factory.openSession(TransactionIsolationLevel.READ_COMMITTED));
          }
        };

    CommitReceipt receipt = CommitReceipt.empty(1, epoch, 10);
    receipts.bindEmpty(tableId, receipt, epoch);
    assertEquals(1, affectedRows.lockUpdates);
    assertEquals(receipt, new CommitReceiptStore().loadOrGetReceipt(tableId));
    TableRuntimeMeta runtime = runtime(tableId);
    assertEquals(epoch, runtime.getShardEpoch());
    assertEquals(1L, runtime.getStateVersion());
  }

  @Test
  void missingRuntimeRowRejectsAnEpochFencedWrite() {
    long tableId = 20_075;
    CommitReceiptStore receipts = new CommitReceiptStore();
    assertThrows(
        RuntimeStateConflictException.class,
        () -> receipts.bindEmpty(tableId, CommitReceipt.empty(1, 0, 10), 0L));
    assertNull(
        database.read(
            TableRuntimeMapper.class,
            mapper -> mapper.getState(tableId, CommitReceiptStore.STATE_KEY)));
  }

  @Test
  void versionPinsAndActionLanesUseTheSameEpochFence() {
    long tableId = 20_073;
    insertRuntime(tableId, "e2");
    new VersionedTableControlStore().advanceShardEpochCas(tableId, 0, 7, () -> {});
    VersionPinStore pins = new VersionPinStore();
    ActionLaneStore lanes = new ActionLaneStore();
    VersionPin pin = VersionPin.of(1, TableActionClass.REWRITE_DATA, 10, 20, 30);
    ActionLaneEntry entry = lane(1, TableActionClass.REWRITE_DATA);
    assertThrows(RuntimeStateConflictException.class, () -> pins.addPin(tableId, pin, 6L));
    assertThrows(RuntimeStateConflictException.class, () -> lanes.registerLane(tableId, entry, 6L));
    pins.addPin(tableId, pin, 7L);
    lanes.registerLane(tableId, entry, 7L);
    assertThrows(RuntimeStateConflictException.class, () -> pins.removePin(tableId, 1, 6L));
    assertThrows(RuntimeStateConflictException.class, () -> lanes.removeLane(tableId, 1, 6L));
    assertEquals(Collections.singletonList(pin), pins.loadOrGetActivePins(tableId));
    assertEquals(1, lanes.loadOrGetActiveLanes(tableId).size());
    pins.removePin(tableId, 1, 7L);
    lanes.removeLane(tableId, 1, 7L);
    assertTrue(pins.loadOrGetActivePins(tableId).isEmpty());
    assertTrue(lanes.loadOrGetActiveLanes(tableId).isEmpty());
  }

  @Test
  void legacyWritersInvalidateRuntimeAndProcessCasSnapshots() {
    long tableId = 20_072;
    TableRuntimeMeta snapshot = insertRuntime(tableId, "v1");
    database.write(
        TableRuntimeMapper.class,
        mapper -> {
          assertEquals(1, mapper.updateRuntime(snapshot.copy()));
          assertEquals(0, mapper.updateRuntimeIfVersion(snapshot, 0, 0));
          TableRuntimeMeta next = mapper.selectRuntime(tableId);
          assertEquals(1, next.getStateVersion());
          assertEquals(1, mapper.completeSkippedRuntime(next, next.getStatusCode()));
          assertEquals(0, mapper.updateRuntimeIfVersion(snapshot, 0, 1));
          assertEquals(2, next.getStateVersion());
        });

    long processId = 30_072;
    Map<String, String> empty = Collections.emptyMap();
    database.write(
        TableProcessMapper.class,
        mapper -> {
          mapper.insertProcess(
              tableId,
              processId,
              "legacy",
              ProcessStatus.RUNNING,
              "FULL",
              "running",
              "AMORO",
              0,
              10,
              empty,
              empty);
          mapper.updateProcess(
              tableId,
              processId,
              "legacy",
              ProcessStatus.RUNNING,
              "running",
              0,
              0,
              "",
              empty,
              empty);
          assertEquals(1, mapper.getProcessMeta(processId).getStateVersion());
          assertEquals(
              0,
              mapper.updateProcessIfVersion(
                  tableId,
                  processId,
                  "legacy",
                  ProcessStatus.SUCCESS,
                  "running",
                  0,
                  20,
                  "",
                  empty,
                  empty,
                  0));
          assertEquals(
              1, mapper.closeSkippedFull(tableId, processId, "running", 20, "", empty, empty));
          assertEquals(
              0,
              mapper.updateProcessIfVersion(
                  tableId,
                  processId,
                  "legacy",
                  ProcessStatus.SUCCESS,
                  "running",
                  0,
                  21,
                  "",
                  empty,
                  empty,
                  1));
          assertEquals(2, mapper.getProcessMeta(processId).getStateVersion());
        });
  }

  @Test
  void receiptTransitionRefreshesAStaleEmptyCacheOnItsFirstAttempt() {
    long tableId = 20_070;
    CommitReceiptStore first = new CommitReceiptStore();
    CommitReceiptStore second = new CommitReceiptStore();
    first.bindEmpty(tableId, CommitReceipt.empty(1, 7, 10));
    assertEquals(CommitReceipt.State.EMPTY, first.loadOrGetReceipt(tableId).getState());
    second.markInFlight(tableId, 1, 7, "amoro-1", 11);
    first.markCommitted(tableId, 1, 7, 12);
    assertEquals(
        CommitReceipt.State.COMMITTED,
        new CommitReceiptStore().loadOrGetReceipt(tableId).getState());
  }

  @Test
  void runtimeCasChecksBothFencesAndPublishesOnlyAfterCommit() {
    TableRuntimeMeta initial = insertRuntime(20_001, "a");
    TableRuntimeMeta updated = initial.copy();
    updated.setGroupName("new");
    VersionedTableControlStore store = new VersionedTableControlStore();
    AtomicInteger projections = new AtomicInteger();
    Runnable project =
        () -> {
          assertFalse(NestedSqlSession.hasActiveSession());
          projections.incrementAndGet();
        };
    assertThrows(
        RuntimeStateConflictException.class, () -> store.updateRuntimeCas(updated, 0, 1, project));
    assertThrows(
        RuntimeStateConflictException.class, () -> store.updateRuntimeCas(updated, 1, 0, project));
    assertEquals(0, projections.get());

    assertThrows(
        PersistenceException.class,
        () ->
            database.transaction(
                () -> {
                  store.updateRuntimeCas(updated, 0, 0, project);
                  assertEquals(0, projections.get());
                  throw new PersistenceException("rollback");
                }));
    assertEquals(0, runtime(20_001).getStateVersion());
    assertEquals(0, projections.get());

    store.updateRuntimeCas(updated, 0, 0, project);
    assertEquals("new", runtime(20_001).getGroupName());
    assertEquals(1, runtime(20_001).getStateVersion());
    store.advanceShardEpochCas(20_001, 0, 5, project);
    assertThrows(
        RuntimeStateConflictException.class, () -> store.updateRuntimeCas(updated, 0, 2, project));
    assertThrows(
        RuntimeStateConflictException.class,
        () -> store.advanceShardEpochCas(20_001, 0, 6, project));
    assertEquals(2, projections.get());
    assertEquals(5, runtime(20_001).getShardEpoch());
    assertEquals(2, runtime(20_001).getStateVersion());
  }

  @Test
  void bucketEpochHandoffRejectsAStaleOwner() {
    BucketShardEpochMeta row = new BucketShardEpochMeta();
    row.setClusterName("cluster");
    row.setBucketId("a");
    row.setUpdatedAt(10);
    database.write(
        BucketShardEpochMapper.class, mapper -> assertEquals(1, mapper.insertEpochRow(row)));
    database.write(
        BucketShardEpochMapper.class,
        mapper -> assertEquals(1, mapper.casAssignOwner("cluster", "a", "owner-a", 0, 11)));
    database.write(
        BucketShardEpochMapper.class,
        mapper -> assertEquals(1, mapper.casAssignOwner("cluster", "a", "owner-b", 1, 12)));
    database.write(
        BucketShardEpochMapper.class,
        mapper -> assertEquals(0, mapper.casAssignOwner("cluster", "a", "stale", 1, 13)));
    BucketShardEpochMeta stored =
        database.read(
            BucketShardEpochMapper.class,
            mapper -> mapper.selectByClusterAndBucket("cluster", "a"));
    assertEquals(2, stored.getShardEpoch());
    assertEquals("owner-b", stored.getOwnerNodeKey());
    assertEquals(12, stored.getUpdatedAt());
    assertEquals(
        1,
        database
            .read(BucketShardEpochMapper.class, mapper -> mapper.selectByCluster("cluster"))
            .size());
  }

  @Test
  void keysetPaginationIncludesExactlyTheSelectedBucketsAndOptionalNulls() {
    insertRuntime(20_011, "k1");
    insertRuntime(20_012, null);
    insertRuntime(20_013, "k2");
    insertRuntime(20_014, "k3");
    insertRuntime(20_015, "k1");
    assertEquals(
        Arrays.asList(20_011L, 20_013L), page(Arrays.asList("k1", "k2"), false, 20_010, 2));
    assertEquals(
        Collections.singletonList(20_015L), page(Arrays.asList("k1", "k2"), false, 20_013, 2));
    assertEquals(
        Arrays.asList(20_012L, 20_013L), page(Collections.singletonList("k2"), true, 20_011, 2));
    assertEquals(
        Collections.singletonList(20_012L), page(Collections.emptyList(), true, 20_011, 2));
    assertTrue(page(Collections.emptyList(), false, 20_011, 2).isEmpty());
  }

  @Test
  void existingBucketLoaderCrossesThePageBoundaryWithoutDroppingRows() {
    long firstId = 50_000L;
    int count = TableRuntimeMapper.BUCKET_RUNTIME_PAGE_SIZE + 1;
    database.write(
        TableRuntimeMapper.class,
        mapper -> {
          TableRuntimeMeta meta = new TableRuntimeMeta();
          meta.setGroupName("default");
          meta.setStatusCode(0);
          meta.setBucketId("page");
          for (int row = 0; row < count; row++) {
            meta.setTableId(firstId + row);
            mapper.insertRuntime(meta);
          }
        });
    List<TableRuntimeMeta> loaded =
        database.read(
            TableRuntimeMapper.class,
            mapper -> mapper.selectRuntimesByBucketIds(Collections.singletonList("page"), false));
    assertEquals(count, loaded.size());
    for (int row = 0; row < count; row++) {
      assertEquals(firstId + row, loaded.get(row).getTableId().longValue());
    }
  }

  @Test
  void onlyOneWorkerSchedulesAndBatchCancelPreservesTerminalTasks() throws Exception {
    long tableId = 20_020;
    long processId = 30_020;
    try (SqlSession session = factorySession();
        PreparedStatement insert =
            session
                .getConnection()
                .prepareStatement(
                    "INSERT INTO task_runtime (table_id, process_id, task_id, status) VALUES (?, ?, ?, ?)")) {
      List<String> statuses = Arrays.asList("PLANNED", "PLANNED", "ACKED", "SUCCESS", "FAILED");
      for (int i = 0; i < statuses.size(); i++) {
        insert.setLong(1, tableId);
        insert.setLong(2, processId);
        insert.setInt(3, i);
        insert.setString(4, statuses.get(i));
        insert.addBatch();
      }
      insert.executeBatch();
    }
    ExecutorService workers = Executors.newFixedThreadPool(2);
    CountDownLatch ready = new CountDownLatch(2);
    CountDownLatch go = new CountDownLatch(1);
    try {
      Future<Long> first = workers.submit(() -> schedule(ready, go, processId, "first"));
      Future<Long> second = workers.submit(() -> schedule(ready, go, processId, "second"));
      assertTrue(ready.await(5, TimeUnit.SECONDS));
      go.countDown();
      assertEquals(1L, first.get(10, TimeUnit.SECONDS) + second.get(10, TimeUnit.SECONDS));
      assertEquals(
          0L,
          (long)
              database.updateAs(
                  OptimizingProcessMapper.class,
                  mapper ->
                      mapper.scheduleTaskIfPlanned(
                          processId, 0, "late", 3, 101, Collections.emptyMap())));
    } finally {
      go.countDown();
      workers.shutdownNow();
    }

    assertEquals(
        3L,
        (long)
            database.updateAs(
                OptimizingProcessMapper.class,
                mapper -> mapper.cancelUnfinishedTasks(tableId, processId, 200, "test")));
    assertEquals(
        0L,
        (long)
            database.updateAs(
                OptimizingProcessMapper.class,
                mapper -> mapper.cancelUnfinishedTasks(tableId, processId, 300, "duplicate")));
    Map<Integer, String> statuses = new TreeMap<>();
    try (SqlSession session = factorySession();
        Statement statement = session.getConnection().createStatement();
        ResultSet rows =
            statement.executeQuery(
                "SELECT task_id, status, fail_reason, end_time FROM task_runtime WHERE process_id = 30020")) {
      while (rows.next()) {
        String status = rows.getString("status");
        statuses.put(rows.getInt("task_id"), status);
        if ("CANCELED".equals(status)) {
          assertEquals("test", rows.getString("fail_reason"));
          assertEquals(200L, rows.getTimestamp("end_time").getTime());
        }
      }
    }
    assertEquals(
        Arrays.asList("CANCELED", "CANCELED", "CANCELED", "SUCCESS", "FAILED"),
        new java.util.ArrayList<>(statuses.values()));
  }

  @Test
  void pinsAreExactPerDomainAndCacheHitsOpenNoDatabaseSession() {
    long tableId = 20_030;
    AtomicInteger sessions = new AtomicInteger();
    VersionPinStore pins =
        new VersionPinStore() {
          @Override
          protected NestedSqlSession beginSession() {
            sessions.incrementAndGet();
            return super.beginSession();
          }
        };
    VersionPin base = VersionPin.of(1, TableActionClass.REWRITE_DATA, "base", 900, 30, 100);
    VersionPin change = VersionPin.of(1, TableActionClass.REWRITE_DATA, "change", 12, 50, 100);
    VersionPin another = VersionPin.of(2, TableActionClass.BUILD_INDEX, "base", 998, 11, 100);
    pins.addPin(tableId, base);
    pins.addPin(tableId, change);
    pins.addPin(tableId, another);

    int beforeRead = sessions.get();
    assertSame(pins.loadOrGetActivePins(tableId), pins.loadOrGetActivePins(tableId));
    assertEquals(11L, pins.minRetentionOrderMillis(tableId, "base").getAsLong());
    assertEquals(50L, pins.minRetentionOrderMillis(tableId, "change").getAsLong());
    assertEquals(Collections.singleton(12L), pins.pinnedVersionIds(tableId, "change"));
    assertTrue(pins.pinnedVersionIds(tableId, "base").containsAll(Arrays.asList(900L, 998L)));
    assertEquals(2, pins.pinnedVersionIds(tableId, "base").size());
    assertEquals(beforeRead, sessions.get());

    new VersionPinStore().removePin(tableId, 1);
    assertThrows(RuntimeStateConflictException.class, () -> pins.addPin(tableId, base));
    assertEquals(Collections.singletonList(another), pins.loadOrGetActivePins(tableId));
    pins.removePin(tableId, 2);
    assertFalse(pins.minRetentionOrderMillis(tableId, "base").isPresent());
  }

  @Test
  void pinsAndReceiptsRejectDuplicateKeysAndTrailingTokens() {
    VersionPinStore pins = new VersionPinStore();
    CommitReceiptStore receipts = new CommitReceiptStore();
    seed(20_041, VersionPinStore.STATE_KEY, "{\"pins\":[],\"pins\":[]}");
    seed(20_042, VersionPinStore.STATE_KEY, "{\"pins\":[]} []");
    assertThrows(IllegalArgumentException.class, () -> pins.loadOrGetActivePins(20_041));
    assertThrows(IllegalArgumentException.class, () -> pins.loadOrGetActivePins(20_042));
    String receipt =
        "{\"processId\":1,\"shardEpoch\":2,\"state\":\"EMPTY\",\"commitToken\":\"amoro-1\",\"updatedAt\":3}";
    seed(
        20_043,
        CommitReceiptStore.STATE_KEY,
        receipt.replace("\"state\":", "\"state\":\"SEALED\",\"state\":"));
    seed(20_044, CommitReceiptStore.STATE_KEY, receipt + " {}");
    assertThrows(IllegalArgumentException.class, () -> receipts.loadOrGetReceipt(20_043));
    assertThrows(IllegalArgumentException.class, () -> receipts.loadOrGetReceipt(20_044));
  }

  @Test
  void receiptsEnforceOwnershipAndCannotReopenSealedProcesses() {
    long tableId = 20_050;
    CommitReceiptStore store = new CommitReceiptStore();
    CommitReceipt first = CommitReceipt.empty(1, 7, 10);
    database.transaction(
        () -> {
          store.bindEmpty(tableId, first);
          assertEquals(first, store.loadOrGetReceipt(tableId));
          store.markInFlight(tableId, 1, 7, "amoro-1", 11);
          store.markCommitted(tableId, 1, 7, 12);
        });
    assertEquals(
        CommitReceipt.State.COMMITTED,
        new CommitReceiptStore().loadOrGetReceipt(tableId).getState());
    assertThrows(IllegalStateException.class, () -> store.clearTerminalReceipt(tableId, 1, 6));
    store.clearTerminalReceipt(tableId, 1, 7);

    store.bindEmpty(tableId, CommitReceipt.empty(2, 8, 20));
    assertThrows(
        IllegalStateException.class, () -> store.markInFlight(tableId, 2, 7, "amoro-2", 21));
    assertThrows(IllegalStateException.class, () -> store.markInFlight(tableId, 2, 8, "wrong", 21));
    store.markSealed(tableId, 2, 8, "amoro-2", 22);
    assertThrows(
        IllegalStateException.class, () -> store.markInFlight(tableId, 2, 8, "amoro-2", 23));
    assertEquals(CommitReceipt.State.SEALED, store.loadOrGetReceipt(tableId).getState());
    store.clearTerminalReceipt(tableId, 2, 8);
    assertFalse(store.loadOrGetReceipt(tableId).isBound());
    store.evictCache(tableId);
    assertThrows(
        IllegalStateException.class, () -> store.markInFlight(tableId, 2, 8, "amoro-2", 24));
    assertThrows(
        IllegalStateException.class, () -> store.bindEmpty(tableId, CommitReceipt.empty(2, 9, 25)));

    store.markInFlight(tableId, 3, 8, "amoro-3", 30);
    store.markSealed(tableId, 3, 8, "amoro-3", 31);
    assertEquals(CommitReceipt.State.SEALED, store.loadOrGetReceipt(tableId).getState());
  }

  @Test
  void actionLaneCachePublishesOnlyCommittedStateAndInvalidatesAfterCasConflict() {
    long tableId = 20_060;
    ActionLaneStore lanes = new ActionLaneStore();
    ActionLaneEntry rewrite = lane(1, TableActionClass.REWRITE_DATA);
    ActionLaneEntry index = lane(2, TableActionClass.BUILD_INDEX);
    lanes.registerLane(tableId, rewrite);
    assertThrows(
        PersistenceException.class,
        () ->
            database.transaction(
                () -> {
                  lanes.registerLane(tableId, index);
                  assertEquals(2, lanes.loadOrGetActiveLanes(tableId).size());
                  throw new PersistenceException("rollback");
                }));
    assertEquals(Collections.singletonList(rewrite), lanes.loadOrGetActiveLanes(tableId));
    assertEquals(1, new ActionLaneStore().loadOrGetActiveLanes(tableId).size());

    ActionLaneStore other = new ActionLaneStore();
    other.registerLane(tableId, index);
    assertThrows(RuntimeStateConflictException.class, () -> lanes.removeLane(tableId, 1));
    assertEquals(2, lanes.loadOrGetActiveLanes(tableId).size());
    lanes.removeLane(tableId, 1);
    lanes.evictCache(tableId);
    List<ActionLaneEntry> active = lanes.loadOrGetActiveLanes(tableId);
    assertEquals(1, active.size());
    assertEquals(TableActionClass.BUILD_INDEX, active.get(0).getActionClass());
    assertEquals("test-engine", active.get(0).getExecutionEngine());
  }

  private static ActionLaneEntry lane(long processId, TableActionClass actionClass) {
    return new ActionLaneEntry(
        processId, actionClass, actionClass.name(), ActionUrgency.REWRITE, "test-engine", null, 10);
  }

  private long schedule(CountDownLatch ready, CountDownLatch go, long processId, String token)
      throws InterruptedException {
    ready.countDown();
    assertTrue(go.await(5, TimeUnit.SECONDS));
    return database.updateAs(
        OptimizingProcessMapper.class,
        mapper ->
            mapper.scheduleTaskIfPlanned(processId, 0, token, 1, 100, Collections.emptyMap()));
  }

  private TableRuntimeMeta insertRuntime(long id, String bucketId) {
    TableRuntimeMeta meta = new TableRuntimeMeta();
    meta.setTableId(id);
    meta.setGroupName("default");
    meta.setStatusCode(0);
    meta.setBucketId(bucketId);
    database.write(TableRuntimeMapper.class, mapper -> mapper.insertRuntime(meta));
    return meta;
  }

  private TableRuntimeMeta runtime(long id) {
    return database.read(TableRuntimeMapper.class, mapper -> mapper.selectRuntime(id));
  }

  private List<Long> page(List<String> buckets, boolean includeNull, long after, int limit) {
    List<TableRuntimeMeta> rows =
        database.read(
            TableRuntimeMapper.class,
            mapper -> mapper.selectRuntimesByBucketIdsAfterId(buckets, includeNull, after, limit));
    return rows.stream().map(TableRuntimeMeta::getTableId).collect(Collectors.toList());
  }

  private void seed(long tableId, String key, String json) {
    database.write(TableRuntimeMapper.class, mapper -> mapper.saveState(tableId, key, json));
  }

  private static SqlSession factorySession() {
    return SqlSessionFactoryProvider.getInstance().get().openSession(true);
  }

  @Intercepts(
      @Signature(
          type = Executor.class,
          method = "update",
          args = {MappedStatement.class, Object.class}))
  private static final class ChangedRowsInterceptor implements Interceptor {
    private int lockUpdates;

    @Override
    public Object intercept(Invocation invocation) throws Throwable {
      MappedStatement statement = (MappedStatement) invocation.getArgs()[0];
      Object count = invocation.proceed();
      if (statement
          .getBoundSql(invocation.getArgs()[1])
          .getSql()
          .startsWith("UPDATE table_runtime SET shard_epoch = shard_epoch ")) {
        // Execute the Derby lock, then report the changed-row count as Connector/J would.
        assertEquals(1, count);
        lockUpdates++;
        return 0;
      }
      return count;
    }
  }

  private static final class Database extends PersistentBase {
    <M> void write(Class<M> type, Consumer<M> consumer) {
      doAs(type, consumer);
    }

    <M, R> R read(Class<M> type, Function<M, R> reader) {
      return getAs(type, reader);
    }

    void transaction(Runnable operation) {
      doAsTransaction(operation);
    }
  }

  private static final class DerbyFixture extends DerbyPersistence {
    void clean() {
      super.after();
    }
  }
}
