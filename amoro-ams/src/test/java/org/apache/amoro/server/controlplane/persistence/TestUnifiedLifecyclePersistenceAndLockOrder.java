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
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import com.github.pagehelper.Page;
import com.github.pagehelper.PageHelper;
import org.apache.amoro.Action;
import org.apache.amoro.AmoroTable;
import org.apache.amoro.ServerTableIdentifier;
import org.apache.amoro.TableFormat;
import org.apache.amoro.TableRuntime;
import org.apache.amoro.config.Configurations;
import org.apache.amoro.controlplane.spi.ActionUrgency;
import org.apache.amoro.controlplane.spi.CapabilityTag;
import org.apache.amoro.controlplane.spi.CommitPublicationProbe.ProbeOutcome;
import org.apache.amoro.controlplane.spi.CommitReceipt;
import org.apache.amoro.controlplane.spi.ExecutionMode;
import org.apache.amoro.controlplane.spi.FormatLifecyclePlugin;
import org.apache.amoro.controlplane.spi.TableActionClass;
import org.apache.amoro.controlplane.spi.VersionPin;
import org.apache.amoro.exception.RuntimeStateConflictException;
import org.apache.amoro.maintainer.ExternalTableMetadataSnapshot;
import org.apache.amoro.optimizing.OptimizingType;
import org.apache.amoro.optimizing.TableRuntimeOptimizingState;
import org.apache.amoro.process.ExecuteEngine;
import org.apache.amoro.process.ExternalProcessIds;
import org.apache.amoro.process.LocalExecutionEngine;
import org.apache.amoro.process.ProcessEvent;
import org.apache.amoro.process.ProcessStatus;
import org.apache.amoro.process.TableProcess;
import org.apache.amoro.process.TableProcessStore;
import org.apache.amoro.server.controlplane.commit.FencedTableTransaction;
import org.apache.amoro.server.controlplane.dispatch.ReadyProcessRing;
import org.apache.amoro.server.controlplane.envelope.ControlPhase;
import org.apache.amoro.server.controlplane.envelope.TableControlEnvelope;
import org.apache.amoro.server.controlplane.optimizing.ManagedOptimizingProcess;
import org.apache.amoro.server.controlplane.optimizing.ManagedProcessFinalizer;
import org.apache.amoro.server.controlplane.persistence.ProcessChannelResolver.Outcome;
import org.apache.amoro.server.controlplane.persistence.ProcessChannelResolver.Resolution;
import org.apache.amoro.server.controlplane.reconcile.LifecycleCheckpoint;
import org.apache.amoro.server.controlplane.reconcile.LifecycleMetrics;
import org.apache.amoro.server.controlplane.reconcile.TableLifecycleController;
import org.apache.amoro.server.controlplane.reconcile.TableTransitions;
import org.apache.amoro.server.controlplane.scheduler.AsyncExternalActionTracker;
import org.apache.amoro.server.controlplane.scheduler.BoundedAsyncStagePools;
import org.apache.amoro.server.optimizing.OptimizingOwnership;
import org.apache.amoro.server.persistence.BucketShardEpochMeta;
import org.apache.amoro.server.persistence.NestedSqlSession;
import org.apache.amoro.server.persistence.SqlSessionFactoryProvider;
import org.apache.amoro.server.persistence.TableRuntimeMeta;
import org.apache.amoro.server.persistence.TableRuntimeState;
import org.apache.amoro.server.persistence.mapper.BucketShardEpochMapper;
import org.apache.amoro.server.persistence.mapper.OptimizingProcessMapper;
import org.apache.amoro.server.persistence.mapper.TableMetaMapper;
import org.apache.amoro.server.persistence.mapper.TableProcessMapper;
import org.apache.amoro.server.persistence.mapper.TableRuntimeMapper;
import org.apache.amoro.server.process.DefaultTableProcessStore;
import org.apache.amoro.server.process.TableProcessMeta;
import org.apache.amoro.server.table.DefaultTableRuntime;
import org.apache.amoro.server.table.DefaultTableRuntimeStore;
import org.apache.amoro.server.table.ExternalTableMetadataSyncerImpl;
import org.apache.amoro.server.table.TableMetadata;
import org.apache.amoro.table.StateKey;
import org.apache.amoro.table.TableIdentifier;
import org.apache.ibatis.datasource.unpooled.UnpooledDataSource;
import org.apache.ibatis.executor.statement.StatementHandler;
import org.apache.ibatis.io.Resources;
import org.apache.ibatis.jdbc.ScriptRunner;
import org.apache.ibatis.plugin.Interceptor;
import org.apache.ibatis.plugin.Intercepts;
import org.apache.ibatis.plugin.Invocation;
import org.apache.ibatis.plugin.Signature;
import org.apache.ibatis.session.SqlSession;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestReporter;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;
import org.mockito.MockedStatic;

import java.io.Reader;
import java.io.StringReader;
import java.lang.reflect.Field;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.stream.Collectors;

class TestUnifiedLifecyclePersistenceAndLockOrder {
  private static final String ENGINE = "sl-spark-http";
  private static final Database FRESH = new Database();

  private MockedStatic<SqlSessionFactoryProvider> binding;
  private SqlSession session;
  private TableProcessMapper processes;

  @BeforeAll
  static void initialize() throws Exception {
    FRESH.initialize(Resources.getResourceAsReader("derby/ams-derby-init.sql"));
    FRESH.provider.get().getConfiguration().addInterceptor(new SqlTrace());
    try (SqlSession db = FRESH.provider.get().openSession(true);
        Statement sql = db.getConnection().createStatement()) {
      sql.execute("CALL SYSCS_UTIL.SYSCS_SET_DATABASE_PROPERTY('derby.locks.waitTimeout', '12')");
    }
  }

  @AfterAll
  static void dropDatabase() {
    FRESH.close();
  }

  @BeforeEach
  void openSession() {
    binding = FRESH.bind();
    session = FRESH.provider.get().openSession(true);
    processes = session.getMapper(TableProcessMapper.class);
  }

  @AfterEach
  void closeSession() {
    try {
      session.close();
    } finally {
      binding.close();
    }
  }

  private static final class Database implements AutoCloseable {
    private final String url = "jdbc:derby:memory:lifecycle" + UUID.randomUUID();
    private final SqlSessionFactoryProvider provider = new SqlSessionFactoryProvider();

    void initialize(Reader ddl) throws Exception {
      UnpooledDataSource source =
          new UnpooledDataSource(
              "org.apache.derby.jdbc.EmbeddedDriver", url + ";create=true", null, null);
      try (Connection connection = source.getConnection()) {
        runScript(connection, ddl);
      }
      provider.init(source);
    }

    // Redirect only the calling thread. PersistentBase still opens real, independent transactions.
    MockedStatic<SqlSessionFactoryProvider> bind() {
      MockedStatic<SqlSessionFactoryProvider> scoped = mockStatic(SqlSessionFactoryProvider.class);
      scoped.when(SqlSessionFactoryProvider::getInstance).thenReturn(provider);
      return scoped;
    }

    @Override
    public void close() {
      // Derby signals a successful in-memory database drop with SQLState 08006.
      SQLException dropped =
          assertThrows(SQLException.class, () -> DriverManager.getConnection(url + ";drop=true"));
      assertEquals("08006", dropped.getSQLState(), dropped::getMessage);
    }
  }

  private static void runScript(Connection connection, Reader ddl) throws Exception {
    try (Reader script = ddl) {
      ScriptRunner runner = new ScriptRunner(connection);
      runner.setStopOnError(true);
      runner.setLogWriter(null);
      runner.setErrorLogWriter(null);
      runner.runScript(script);
    }
  }

  @ParameterizedTest
  @CsvSource({
    "101,PENDING,", "102,PENDING,'   '",
    "103,SUBMITTED,", "104,SUBMITTED,'   '",
    "105,RUNNING,", "106,RUNNING,'   '",
    "107,CANCELING,", "108,CANCELING,'   '",
    "109,UNKNOWN,", "110,UNKNOWN,'   '",
    "111,RUNNING,job-111", "112,CANCELING,job-112"
  })
  void recoveryAdoptsOnlyNonBlankPersistedIdentifiers(
      long id, ProcessStatus status, String externalId) {
    assertRecovery(
        id,
        status,
        externalId,
        "expire-snapshots",
        externalId != null && !externalId.trim().isEmpty());
  }

  @Test
  void unresolvedExternalActionWithAnIdentifierStillHoldsTheLane() {
    assertRecovery(115, ProcessStatus.RUNNING, "job-115", "unknown-legacy-action", false);
  }

  private void assertRecovery(
      long id, ProcessStatus status, String externalId, String type, boolean adopt) {
    insertRuntime(id, "r" + id);
    processes.insertProcess(
        id, id, externalId, status, type, "running", ENGINE, 0, 1L, Map.of(), Map.of());
    ActionLaneStore lanes = new ActionLaneStore();
    lanes.registerLane(
        id,
        new ActionLaneEntry(
            id,
            TableActionClass.EXPIRE_VERSIONS,
            "expire-snapshots",
            ActionUrgency.NORMAL_MAINTENANCE,
            ENGINE,
            null,
            1L),
        EPOCH);
    FormatLifecyclePlugin plugin = mock(FormatLifecyclePlugin.class);
    TableProcess process = mock(TableProcess.class);
    when(plugin.recoverExternalAction(any(), any())).thenReturn(Optional.of(process));
    AsyncExternalActionTracker tracker = mock(AsyncExternalActionTracker.class);
    AtomicBoolean tracked = new AtomicBoolean();
    when(tracker.isTracked(id, id)).thenAnswer(call -> tracked.get());
    when(tracker.adoptRecovered(eq(id), eq(id), any(), any(), any(), any(), any()))
        .thenAnswer(
            call -> {
              tracked.set(true);
              return true;
            });
    ExecuteEngine engine = mock(ExecuteEngine.class);
    TableTransitions transitions =
        new TableTransitions(
                new VersionPinStore(),
                lanes,
                new CommitReceiptStore(),
                new ReadyProcessRing(),
                tracker,
                mock(BoundedAsyncStagePools.class),
                name -> engine,
                1L)
            .enableUnifiedMaintenance(null, new LifecycleMetrics(), new Configurations());
    TableControlEnvelope envelope = new TableControlEnvelope(id, (byte) 1);
    envelope.setShardEpoch(EPOCH);
    TableLifecycleController controller =
        new TableLifecycleController(
            envelope,
            mock(TableRuntime.class),
            plugin,
            () -> null,
            () -> EPOCH,
            () -> false,
            ignored -> {},
            transitions);
    assertTrue(controller.reconcile().isRight());
    boolean resolved = !"unknown-legacy-action".equals(type);
    if (resolved) {
      ArgumentCaptor<TableProcessStore> storeCaptor =
          ArgumentCaptor.forClass(TableProcessStore.class);
      verify(tracker)
          .adoptRecovered(eq(id), eq(id), any(), storeCaptor.capture(), eq(engine), any(), any());
      String normalized =
          ExternalProcessIds.normalize(storeCaptor.getValue().getExternalProcessIdentifier());
      if (adopt) {
        assertEquals(externalId.trim(), normalized);
      } else {
        assertNull(normalized);
      }
    } else {
      assertTrue(controller.reconcile().isRight());
      verify(tracker, never()).adoptRecovered(eq(id), eq(id), any(), any(), any(), any(), any());
      assertTrue(
          LifecycleCheckpoint.decode(
                  session
                      .getMapper(TableRuntimeMapper.class)
                      .getCurrentState(id, TableTransitions.STATE_KEY))
              .isLegacyRecoveryBarrierActive());
    }
    verify(plugin, never()).recoverExternalAction(any(), any());
    verify(tracker, never()).adoptRecovered(eq(id), eq(id), any(), any(), any(), any());
    verify(tracker, never()).trackAndSubmit(eq(id), eq(id), any(), any(), any(), any());
    verify(tracker, never()).trackAndSubmit(eq(id), eq(id), any(), any(), any(), any(), any());
    verifyNoInteractions(engine);
    assertEquals(id, envelope.getActiveProcessId());
    assertEquals(ControlPhase.EXECUTING, envelope.getPhase());
    assertEquals(id, new ActionLaneStore().loadOrGetActiveLanes(id).get(0).getProcessId());
    session.clearCache();
    TableProcessMeta persisted = processes.getProcessMeta(id);
    assertEquals(status, persisted.getStatus());
    assertEquals(0, persisted.getStateVersion());
  }

  @Test
  void localCancellationToleratesMissingIdentifiers() {
    LocalExecutionEngine engine = new LocalExecutionEngine();
    assertEquals(ProcessStatus.UNKNOWN, engine.tryCancelTableProcess(null, null));
    assertEquals(ProcessStatus.UNKNOWN, engine.tryCancelTableProcess(null, ""));
  }

  @Test
  void dropCleanupSkipsUnknownActionsAndClosesOptimizingProcesses() {
    long id = 113;
    insert(id, 113, ProcessStatus.RUNNING, "legacy-unknown", null);
    insert(id, 114, ProcessStatus.RUNNING, "MAJOR", null);
    insertRuntime(id, "drop");
    new FencedTableTransaction()
        .execute(
            id,
            EPOCH,
            tx -> {
              ManagedProcessFinalizer.closeDroppedTable(tx, id);
              return null;
            });
    session.clearCache();
    assertEquals(ProcessStatus.RUNNING, processes.getProcessMeta(113).getStatus());
    assertEquals(ProcessStatus.CLOSED, processes.getProcessMeta(114).getStatus());
  }

  // Frozen table_process DDL from the 009 Derby init script, independent of the fresh schema.
  private static final String DERBY_009 =
      "CREATE TABLE table_process (\n"
          + "process_id BIGINT NOT NULL PRIMARY KEY,\n"
          + "table_id BIGINT NOT NULL,\n"
          + "external_process_identifier VARCHAR(256) NOT NULL,\n"
          + "status VARCHAR(64) NOT NULL,\n"
          + "process_type VARCHAR(64) NOT NULL,\n"
          + "process_stage VARCHAR(64) NOT NULL,\n"
          + "execution_engine VARCHAR(64) NOT NULL,\n"
          + "retry_number INT NOT NULL,\n"
          + "create_time TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,\n"
          + "finish_time TIMESTAMP DEFAULT NULL,\n"
          + "fail_message CLOB,\n"
          + "process_parameters CLOB(64m),\n"
          + "summary CLOB(64m),\n"
          + "state_version BIGINT NOT NULL DEFAULT 0,\n"
          + "action_class VARCHAR(32) DEFAULT NULL\n"
          + ");\n"
          + "CREATE INDEX table_process_table_idx ON table_process (table_id, create_time);\n"
          + "CREATE INDEX idx_table_status ON table_process (table_id, status);\n";

  private static final List<String> LEGACY_OPTIMIZING =
      List.of(
          "MINOR",
          "MAJOR",
          "FULL",
          "REWRITE",
          "REWRITE_DATA",
          "REWRITE-DATA",
          "BUILD_INDEX",
          "BUILD-INDEX");
  private static final List<String> LEGACY_MAINTENANCE =
      List.of("expire-snapshots", "clean-orphans", "sync-table-meta");
  private static final List<String> MAINTENANCE =
      List.of("EXPIRE_VERSIONS", "RECLAIM_STORAGE", "SYNC_METADATA");
  private static final Set<String> HISTORY_INDEXES =
      Set.of("IDX_TABLE_PROCESS_ID_DESC", "IDX_TABLE_ACTION_CLASS_PROCESS");

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void freshAndUpgradedHistoryPreserveMixedRowsAndPageInDerby(boolean upgrade, TestReporter report)
      throws Exception {
    try (Database history = new Database()) {
      history.initialize(
          upgrade
              ? new StringReader(DERBY_009)
              : Resources.getResourceAsReader("derby/ams-derby-init.sql"));
      try (SqlSession db = history.provider.get().openSession(false)) {
        Connection connection = db.getConnection();
        TableProcessMapper mapper = db.getMapper(TableProcessMapper.class);
        if (upgrade) {
          assertTrue(historyIndexes(connection).isEmpty());
          try (Statement sql = connection.createStatement()) {
            SQLException failure =
                assertThrows(
                    SQLException.class,
                    () ->
                        sql.executeUpdate(
                            "INSERT INTO table_process (table_id,process_id,external_process_identifier,status,"
                                + "process_type,process_stage,execution_engine,retry_number)"
                                + " VALUES (3,9999,NULL,'RUNNING','FULL','running','AMORO',0)"));
            assertEquals("23502", failure.getSQLState());
          }
        }
        List<Long> balanced = seedHistory(connection, 1, 0, 1200, 1, 2);
        List<Long> maintenanceHeavy = seedHistory(connection, 2, 1200, 6400, 12, 12);
        db.commit(true);
        if (upgrade) {
          runScript(
              connection, Resources.getResourceAsReader("derby/upgrade-unified-lifecycle-010.sql"));
        }
        assertEquals(HISTORY_INDEXES, historyIndexes(connection));
        mapper.insertProcess(
            3L,
            9999L,
            null,
            ProcessStatus.RUNNING,
            "FULL",
            "running",
            ENGINE,
            0,
            1,
            Map.of(),
            Map.of());
        assertNull(mapper.getProcessMeta(9999).getExternalProcessIdentifier());
        assertEquals("old-id", mapper.getProcessMeta(1).getExternalProcessIdentifier());
        mapper.updateProcess(
            1, 1, null, ProcessStatus.FAILED, "running", 0, 1, "failure-1", Map.of(), Map.of());
        db.commit(true);
        assertNull(mapper.getProcessMeta(1).getExternalProcessIdentifier());
        assertEquals(
            Set.of(1199L, 7596L),
            new HashSet<>(mapper.selectTableMaxOptimizingProcessIds(List.of(1L, 2L))));
        assertEquals(600, balanced.size());
        assertEquals(533, maintenanceHeavy.size());
        try (Statement sql = connection.createStatement()) {
          sql.execute("CALL SYSCS_UTIL.SYSCS_UPDATE_STATISTICS('APP','TABLE_PROCESS',NULL)");
          sql.execute("CALL SYSCS_UTIL.SYSCS_SET_RUNTIMESTATISTICS(1)");
          Map<String, String> scans = new LinkedHashMap<>();
          assertHistory(mapper, sql, 1, balanced, scans);
          assertHistory(mapper, sql, 2, maintenanceHeavy, scans);
          report.publishEntry(scans);
          assertTrue(
              scans.values().stream().anyMatch(scan -> scan.contains("INDEX SCAN")),
              scans::toString);
        } finally {
          db.rollback(true);
        }
      }
    }
  }

  private static Set<String> historyIndexes(Connection connection) throws SQLException {
    Set<String> indexes = new HashSet<>();
    try (Statement sql = connection.createStatement();
        ResultSet rows =
            sql.executeQuery(
                "SELECT c.conglomeratename FROM sys.sysconglomerates c JOIN sys.systables t "
                    + "ON c.tableid=t.tableid WHERE t.tablename='TABLE_PROCESS' AND c.isindex=true")) {
      while (rows.next()) {
        indexes.add(rows.getString(1));
      }
    }
    indexes.retainAll(HISTORY_INDEXES);
    return indexes;
  }

  private static List<Long> seedHistory(
      Connection connection, long tableId, int base, int rows, int firstOptimizingRow, int stride)
      throws SQLException {
    List<Long> expected = new ArrayList<>();
    try (PreparedStatement insert =
        connection.prepareStatement(
            "INSERT INTO table_process (table_id,process_id,external_process_identifier,status,"
                + "process_type,action_class,process_stage,execution_engine,retry_number,fail_message) "
                + "VALUES (?,?,'old-id',?,?,?,'running','AMORO',0,?)")) {
      for (int i = 1; i <= rows; i++) {
        long id = base + i;
        boolean optimizing = (i - firstOptimizingRow) % stride == 0;
        String type;
        String action = null;
        if (optimizing) {
          int slot = expected.size() % 10;
          if (slot < LEGACY_OPTIMIZING.size()) {
            type = LEGACY_OPTIMIZING.get(slot);
          } else {
            // Conflicting process_type proves that a non-null class always wins.
            type = "clean-orphans";
            action = slot == 8 ? "REWRITE_DATA" : "BUILD_INDEX";
          }
          expected.add(id);
        } else {
          int slot = (i - expected.size() - 1) % 7;
          type = slot < 3 ? LEGACY_MAINTENANCE.get(slot) : "FULL";
          if (slot >= 3) {
            action = slot == 6 ? "UNKNOWN_ACTION" : MAINTENANCE.get(slot - 3);
          }
        }
        insert.setLong(1, tableId);
        insert.setLong(2, id);
        boolean successful = id % 5 == 0;
        insert.setString(3, successful ? "SUCCESS" : "FAILED");
        insert.setString(4, type);
        insert.setString(5, action);
        insert.setString(6, successful ? null : "failure-" + id);
        insert.addBatch();
        if (i % 200 == 0 || i == rows) {
          insert.executeBatch();
        }
      }
    }
    Collections.reverse(expected);
    return expected;
  }

  private static List<Long> ids(List<TableProcessMeta> rows) {
    return rows.stream().map(TableProcessMeta::getProcessId).collect(Collectors.toList());
  }

  private static void assertHistory(
      TableProcessMapper mapper,
      Statement sql,
      long tableId,
      List<Long> expected,
      Map<String, String> scans)
      throws SQLException {
    assertEquals(expected, ids(mapper.listOptimizingProcessMeta(tableId, null, null)));
    assertEquals(
        expected, ids(mapper.listOptimizingProcessMetaWithoutFailMessage(tableId, null, null)));
    assertEquals(
        expected.size(),
        PageHelper.count(() -> mapper.listOptimizingProcessMeta(tableId, null, null)));
    scans.put("table " + tableId + " count", runtimeScan(sql, "COUNT("));
    List<Long> successes =
        expected.stream().filter(pid -> pid % 5 == 0).collect(Collectors.toList());
    assertEquals(
        successes, ids(mapper.listOptimizingProcessMeta(tableId, null, ProcessStatus.SUCCESS)));
    assertEquals(
        successes.get(0).longValue(),
        mapper.latestSuccessfulOptimizingProcess(tableId).getProcessId());
    for (int offset : List.of(0, 500)) {
      for (boolean includeMessage : List.of(true, false)) {
        try (Page<TableProcessMeta> page = PageHelper.offsetPage(offset, 20, true)) {
          List<TableProcessMeta> rows =
              includeMessage
                  ? mapper.listOptimizingProcessMeta(tableId, null, null)
                  : mapper.listOptimizingProcessMetaWithoutFailMessage(tableId, null, null);
          scans.put(
              "table " + tableId + " offset " + offset + " failMessage " + includeMessage,
              runtimeScan(sql, "FETCH NEXT"));
          assertEquals(expected.size(), page.getTotal());
          assertEquals(expected.subList(offset, offset + 20), ids(rows));
          for (TableProcessMeta row : rows) {
            assertEquals(
                includeMessage && row.getProcessId() % 5 != 0
                    ? "failure-" + row.getProcessId()
                    : null,
                row.getFailMessage());
          }
        }
      }
    }
  }

  // Derby keeps the plan of the last statement on this connection, including PageHelper's SQL.
  // https://db.apache.org/derby/docs/10.14/ref/rrefsqlj38831.html
  private static String runtimeScan(Statement sql, String fragment) throws SQLException {
    try (ResultSet rows = sql.executeQuery("VALUES SYSCS_UTIL.SYSCS_GET_RUNTIMESTATISTICS()")) {
      assertTrue(rows.next());
      String plan = rows.getString(1).toUpperCase(Locale.ROOT);
      assertTrue(plan.contains(fragment), plan);
      return plan.lines()
          .map(String::trim)
          .filter(line -> line.contains("SCAN RESULTSET FOR TABLE_PROCESS"))
          .findFirst()
          .orElseThrow(() -> new AssertionError(plan));
    }
  }

  @Test
  void latestSuccessfulOptimizingProcessIgnoresNewerMaintenanceAndFailedRewrites() {
    long table = 10;
    long pid = 10000;
    for (String type : LEGACY_MAINTENANCE) {
      insert(table, ++pid, ProcessStatus.SUCCESS, type, null);
    }
    assertNull(processes.latestSuccessfulOptimizingProcess(table));
    List<String> types = new ArrayList<>(LEGACY_OPTIMIZING);
    types.add("MiNoR");
    types.add("build-InDeX");
    types.addAll(List.of("explicit-rewrite", "explicit-index"));
    for (String type : types) {
      String action =
          type.equals("explicit-rewrite")
              ? "REWRITE_DATA"
              : type.equals("explicit-index") ? "BUILD_INDEX" : null;
      long winner = ++pid;
      insert(table, winner, ProcessStatus.SUCCESS, type, action);
      for (String maintenance : MAINTENANCE) {
        insert(table, ++pid, ProcessStatus.SUCCESS, "FULL", maintenance);
      }
      for (String legacy : LEGACY_MAINTENANCE) {
        insert(table, ++pid, ProcessStatus.SUCCESS, legacy, null);
      }
      insert(table, ++pid, ProcessStatus.SUCCESS, "MAJOR", "FUTURE_CLASS");
      insert(table, ++pid, ProcessStatus.FAILED, "FULL", null);
      insert(table + 1, ++pid, ProcessStatus.SUCCESS, "FULL", null);
      TableProcessMeta latest = processes.latestSuccessfulOptimizingProcess(table);
      assertEquals(winner, latest.getProcessId(), type);
      assertEquals(type, latest.getProcessType());
      assertEquals(action, latest.getActionClass());
    }
  }

  private void insert(long table, long pid, ProcessStatus status, String type, String action) {
    processes.insertProcessWithActionClass(
        table,
        pid,
        "job-" + pid,
        status,
        type,
        "running",
        ENGINE,
        0,
        1L,
        Map.of(),
        Map.of(),
        action);
  }

  private static final List<ProcessStatus> ACTIVE =
      List.of(
          ProcessStatus.PENDING,
          ProcessStatus.SUBMITTED,
          ProcessStatus.RUNNING,
          ProcessStatus.CANCELING,
          ProcessStatus.UNKNOWN);

  @Test
  void recoveryCursorSurvivesTerminalChangesBeforeAndAfterThePageBoundary() {
    List<Long> first = seedRecovery(21, 22000, 53);
    // A global process-id cursor would skip the entire second table.
    List<Long> second = seedRecovery(22, 21000, 13);
    insert(23, 23001, ProcessStatus.UNKNOWN, "FULL", null);
    assertTrue(processes.selectNonTerminalProcesses(List.of(), 0, 0, 7).isEmpty());
    assertEquals(first, drainPages(List.of(21L), 0, 0, 7));
    List<Long> tables = List.of(22L, 21L);
    List<Long> expected = new ArrayList<>(first);
    expected.addAll(second);
    assertEquals(expected, drainPages(tables, 0, 0, 7));

    List<TableProcessMeta> page = processes.selectNonTerminalProcesses(tables, 0, 0, 7);
    assertEquals(first.subList(0, 7), ids(page));
    TableProcessMeta cursor = page.get(page.size() - 1);
    long upcoming = first.get(8);
    try (SqlSession writer = FRESH.provider.get().openSession()) {
      TableProcessMapper mapper = writer.getMapper(TableProcessMapper.class);
      complete(mapper, 21, cursor.getProcessId());
      complete(mapper, 21, upcoming);
      writer.commit();
    }
    session.clearCache(); // The writer committed through a different session.
    List<Long> adopted = ids(page);
    adopted.addAll(drainPages(tables, cursor.getTableId(), cursor.getProcessId(), 7));
    expected.remove(Long.valueOf(upcoming));
    assertEquals(expected, adopted);
    assertEquals(adopted.size(), new HashSet<>(adopted).size());
    expected.remove(Long.valueOf(cursor.getProcessId()));
    assertEquals(expected, drainPages(tables, 0, 0, 7));

    // Exhausting a cursor finishes discovery. Only an empty rescan clears all live work.
    for (long pid : expected) {
      complete(processes, pid >= 22000 ? 21 : 22, pid);
    }
    assertTrue(processes.selectNonTerminalProcesses(tables, 0, 0, 7).isEmpty());
  }

  private List<Long> seedRecovery(long table, int base, int count) {
    List<Long> expected = new ArrayList<>();
    for (int n = 0; n < count; n++) {
      long pid = base + n * 2L;
      insert(table, pid, ACTIVE.get(n % ACTIVE.size()), "expire-snapshots", null);
      expected.add(pid);
    }
    int offset = 1;
    for (ProcessStatus terminal :
        List.of(
            ProcessStatus.SUCCESS,
            ProcessStatus.FAILED,
            ProcessStatus.KILLED,
            ProcessStatus.CLOSED,
            ProcessStatus.CANCELED)) {
      insert(table, base + offset, terminal, "FULL", null);
      offset += 2;
    }
    return expected;
  }

  private List<Long> drainPages(List<Long> tables, long afterTable, long afterPid, int limit) {
    List<Long> adopted = new ArrayList<>();
    do {
      List<TableProcessMeta> page =
          processes.selectNonTerminalProcesses(tables, afterTable, afterPid, limit);
      if (page.isEmpty()) {
        return adopted;
      }
      assertTrue(page.size() <= limit);
      for (TableProcessMeta row : page) {
        assertTrue(tables.contains(row.getTableId()));
        assertTrue(ACTIVE.contains(row.getStatus()));
        assertTrue(
            row.getTableId() > afterTable
                || (row.getTableId() == afterTable && row.getProcessId() > afterPid));
        afterTable = row.getTableId();
        afterPid = row.getProcessId();
        adopted.add(afterPid);
      }
    } while (true);
  }

  private static void complete(TableProcessMapper mapper, long table, long pid) {
    assertEquals(
        1,
        mapper.updateProcessIfVersion(
            table,
            pid,
            "job-" + pid,
            ProcessStatus.SUCCESS,
            "finished",
            0,
            2L,
            null,
            Map.of(),
            Map.of(),
            0));
  }

  @Test
  void terminalGcRechecksRetryBudgetAndEachOptimizingReferenceOnDelete() throws SQLException {
    long table = 30;
    for (long pid = 301; pid <= 306; pid++) {
      processes.insertProcess(
          table,
          pid,
          null,
          ProcessStatus.FAILED,
          "FULL",
          pid == 302 || pid == 306 ? "running" : "failed_terminal",
          ENGINE,
          pid == 306 ? 3 : 0,
          1L,
          Map.of(),
          Map.of());
    }
    try (Statement sql = session.getConnection().createStatement()) {
      sql.executeUpdate(
          "INSERT INTO optimizing_process_state (process_id,table_id,target_snapshot_id,target_change_snapshot_id) VALUES (303,30,1,2)");
      sql.executeUpdate("INSERT INTO task_runtime (process_id,table_id,task_id) VALUES (304,30,1)");
      sql.executeUpdate(
          "INSERT INTO optimizing_task_quota (process_id,table_id,task_id,retry_num) VALUES (305,30,1,0)");
    }
    assertEquals(
        List.of(301L, 303L, 304L, 305L, 306L),
        processes.selectExpiredTerminalIds(table, 306, 3, false, 10));
    assertEquals(List.of(301L, 306L), processes.selectExpiredTerminalIds(table, 306, 3, true, 10));
    List<Long> candidates = List.of(301L, 302L, 303L, 304L, 305L, 306L);
    assertEquals(2, processes.deleteExpiredTerminalProcesses(table, candidates, 3, true));
    assertNull(processes.getProcessMeta(301));
    assertNull(processes.getProcessMeta(306));
    assertEquals(
        List.of(305L, 304L, 303L, 302L), ids(processes.listProcessMeta(table, null, null)));
    assertEquals(3, processes.deleteExpiredTerminalProcesses(table, candidates, 3, false));
    assertEquals(List.of(302L), ids(processes.listProcessMeta(table, null, null)));
    assertEquals("running", processes.getProcessMeta(302).getProcessStage());
  }

  @ParameterizedTest
  @CsvSource({
    "401, COMPLETE_SUCCESS, SUCCESS, finished",
    "402, COMPLETE_FAILED, FAILED, failed_terminal",
    "403, CANCEL_REQUESTED, CANCELED, finished",
    "404, KILL_REQUESTED, KILLED, finished"
  })
  void cancellationAllowsOnlyRemoteCompletion(
      long pid, ProcessEvent event, ProcessStatus target, String stage) {
    insert(40, pid, ProcessStatus.RUNNING, "expire-snapshots", null);
    TableProcessMeta cached = processes.getProcessMeta(pid);
    DefaultTableProcessStore store = store(cached);
    assertTrue(transit(store, ProcessEvent.CANCEL_REQUESTED, ProcessStatus.CANCELING));
    assertFalse(transit(store, ProcessEvent.SUBMIT_REQUESTED, ProcessStatus.SUBMITTED));
    assertFalse(transit(store, ProcessEvent.RETRY_REQUESTED, ProcessStatus.PENDING));
    assertCommitted(store, cached, ProcessStatus.CANCELING, "canceling", 1);
    assertTrue(transit(store, event, target));
    assertCommitted(store, cached, target, stage, 2);
    assertEquals(0, store.getRetryNumber());
    assertFalse(transit(store, ProcessEvent.RETRY_REQUESTED, ProcessStatus.PENDING));
    // A reconstructed store has no in-memory latches to protect failed_terminal.
    DefaultTableProcessStore recovered = store(processes.getProcessMeta(pid));
    assertFalse(transit(recovered, ProcessEvent.RETRY_REQUESTED, ProcessStatus.PENDING));
    assertFalse(transit(recovered, ProcessEvent.COMPLETE_SUCCESS, ProcessStatus.SUCCESS));
    assertCommitted(store, cached, target, stage, 2);
  }

  @Test
  void submissionCannotRebaseOntoCancellationPublishedAfterValidation() throws Exception {
    long pid = 406;
    insert(40, pid, ProcessStatus.RUNNING, "expire-snapshots", null);
    TableProcessMeta cached = processes.getProcessMeta(pid);
    CountDownLatch validated = new CountDownLatch(1);
    CountDownLatch canceled = new CountDownLatch(1);
    DefaultTableProcessStore store =
        new DefaultTableProcessStore(
            pid, mock(TableRuntime.class), cached, Action.register(cached.getProcessType()), 3) {
          @Override
          protected boolean validTransition(
              TableProcessMeta base, ProcessEvent event, ProcessStatus target) {
            boolean valid = super.validTransition(base, event, target);
            assertTrue(valid);
            validated.countDown();
            await(canceled);
            return valid;
          }
        };
    ExecutorService worker = Executors.newSingleThreadExecutor();
    try {
      Runnable submit = () -> transit(store, ProcessEvent.SUBMIT_REQUESTED, ProcessStatus.RUNNING);
      Future<?> submission =
          worker.submit(
              () ->
                  runWorker(() -> assertThrows(RuntimeStateConflictException.class, submit::run)));
      await(validated);
      DefaultTableProcessStore other = store(cached.copy());
      assertTrue(transit(other, ProcessEvent.CANCEL_REQUESTED, ProcessStatus.CANCELING));
      session.clearCache();
      store.syncFromPersisted(processes.getProcessMeta(pid));
      canceled.countDown();
      submission.get(15, TimeUnit.SECONDS);
      assertCommitted(store, cached, ProcessStatus.CANCELING, "canceling", 1);
    } finally {
      canceled.countDown();
      worker.shutdownNow();
    }
  }

  @Test
  void retryPersistsSqlNullAndIncrementsOnlyTheAttemptAndVersion() {
    insert(40, 405, ProcessStatus.FAILED, "expire-snapshots", null);
    TableProcessMeta cached = processes.getProcessMeta(405);
    DefaultTableProcessStore store = store(cached);
    assertEquals("job-405", store.getExternalProcessIdentifier());
    assertTrue(transit(store, ProcessEvent.RETRY_REQUESTED, ProcessStatus.PENDING));
    session.clearCache();
    TableProcessMeta reloaded = processes.getProcessMeta(405);
    assertEquals(1, reloaded.getRetryNumber());
    assertEquals(1, store.getRetryNumber());
    assertNull(store.getExternalProcessIdentifier());
    assertNull(reloaded.getExternalProcessIdentifier());
    assertCommitted(store, cached, ProcessStatus.PENDING, "running", 1);
  }

  @ParameterizedTest
  @CsvSource({
    "411, CANCEL_REQUESTED, CANCELING, canceling",
    "412, KILL_REQUESTED, KILLED, running",
    "413, COMPLETE_FAILED, FAILED, failed_terminal"
  })
  void rollbackDiscardsPendingMetadataAndPriorityLatches(
      long pid, ProcessEvent event, ProcessStatus target, String stage) {
    insert(41, pid, ProcessStatus.RUNNING, "expire-snapshots", null);
    TableProcessMeta cached = processes.getProcessMeta(pid);
    DefaultTableProcessStore store = store(cached);
    SqlSession transaction = FRESH.provider.get().openSession();
    try (NestedSqlSession outer = NestedSqlSession.openSession(() -> transaction)) {
      if (target == ProcessStatus.FAILED) {
        assertTrue(transit(store, ProcessEvent.CANCEL_REQUESTED, ProcessStatus.CANCELING));
      }
      assertTrue(transit(store, event, target));
      assertEquals(target, store.getStatus());
      assertEquals(stage, store.getProcessStage());
      TableProcessMeta uncommitted =
          transaction.getMapper(TableProcessMapper.class).getProcessMeta(pid);
      assertEquals(target, uncommitted.getStatus());
      assertEquals(stage, uncommitted.getProcessStage());
      assertEquals(target == ProcessStatus.FAILED ? 2 : 1, uncommitted.getStateVersion());
      assertEquals(ProcessStatus.RUNNING, cached.getStatus());
      assertEquals("running", cached.getProcessStage());
      assertEquals(0, cached.getStateVersion());
      outer.rollback();
    }
    assertCommitted(store, cached, ProcessStatus.RUNNING, "running", 0);
    assertNull(store.getFailMessage());
    assertEquals(0, store.getFinishTime());
    assertEquals(Map.of(), store.getSummary());
    // A leaked high-priority latch would reject this lower-priority event.
    assertTrue(transit(store, ProcessEvent.COMPLETE_FAILED, ProcessStatus.FAILED));
    assertCommitted(store, cached, ProcessStatus.FAILED, "running", 1);
    assertTrue(transit(store, ProcessEvent.RETRY_REQUESTED, ProcessStatus.PENDING));
    assertCommitted(store, cached, ProcessStatus.PENDING, "running", 2);
  }

  private static DefaultTableProcessStore store(TableProcessMeta cached) {
    return new DefaultTableProcessStore(
        cached.getProcessId(),
        mock(TableRuntime.class),
        cached,
        Action.register(cached.getProcessType()),
        3);
  }

  private static boolean transit(
      DefaultTableProcessStore store, ProcessEvent event, ProcessStatus status) {
    return store.tryTransitState(
        status, event, null, "test reason", Map.of(), Map.of("result", status.name()));
  }

  private void assertCommitted(
      DefaultTableProcessStore store,
      TableProcessMeta cached,
      ProcessStatus status,
      String stage,
      long version) {
    assertEquals(status, store.getStatus());
    assertEquals(stage, store.getProcessStage());
    session.clearCache();
    TableProcessMeta persisted = processes.getProcessMeta(store.getProcessId());
    assertNotSame(cached, persisted);
    for (TableProcessMeta meta : List.of(cached, persisted)) {
      assertEquals(status, meta.getStatus());
      assertEquals(stage, meta.getProcessStage());
      assertEquals(version, meta.getStateVersion());
      assertEquals(store.getExternalProcessIdentifier(), meta.getExternalProcessIdentifier());
      assertEquals(store.getRetryNumber(), meta.getRetryNumber());
      assertEquals(store.getFailMessage(), meta.getFailMessage());
      assertEquals(store.getSummary(), meta.getSummary());
    }
  }

  private static final StateKey<Long> COUNTER =
      StateKey.stateKey("counter").longType().defaultValue(0L).withOptimisticConcurrency();
  private static final long EPOCH = 5L;
  private static final String EPOCH_LOCK =
      "update table_runtime set shard_epoch = shard_epoch where table_id = ? and shard_epoch = ?";

  private TableRuntimeMeta insertRuntime(long id, String bucket) {
    TableRuntimeMeta meta = new TableRuntimeMeta();
    meta.setTableId(id);
    meta.setBucketId(bucket);
    meta.setGroupName("default");
    meta.setStatusCode(700);
    meta.setShardEpoch(EPOCH);
    assertEquals(1, session.getMapper(TableRuntimeMapper.class).insertRuntime(meta));
    return meta;
  }

  private DefaultTableRuntime runtime(long id, String bucket) {
    return runtime(id, bucket, List.of(COUNTER));
  }

  private DefaultTableRuntime runtime(long id, String bucket, List<StateKey<?>> keys) {
    DefaultTableRuntimeStore store =
        new DefaultTableRuntimeStore(
            ServerTableIdentifier.of(id, "catalog", "db", "t" + id, TableFormat.ICEBERG),
            insertRuntime(id, bucket),
            keys,
            List.of());
    DefaultTableRuntime runtime = new DefaultTableRuntime(store, () -> null);
    store.setTableRuntime(runtime);
    return runtime;
  }

  private void assertCounter(DefaultTableRuntime runtime, long value, long version) {
    assertEquals(value, runtime.getState(COUNTER).longValue());
    session.clearCache();
    TableRuntimeState row =
        session
            .getMapper(TableRuntimeMapper.class)
            .getState(runtime.getTableIdentifier().getId(), COUNTER.getKey());
    assertEquals(Long.toString(value), row.getStateValue());
    assertEquals(version, row.getStateVersion());
  }

  @Test
  void refreshMergesSnapshotsWithManagedHistoryCommittedWhileWaitingForTheRow() throws Exception {
    long id = 54;
    DefaultTableRuntime runtime = runtime(id, "b4", DefaultTableRuntime.REQUIRED_STATES);
    AmoroTable<?> table = mock(AmoroTable.class);
    when(table.properties()).thenReturn(Map.of());
    when(table.refreshOptimizingState(any()))
        .thenAnswer(
            invocation -> {
              assertFalse(NestedSqlSession.hasActiveSession());
              TableRuntimeOptimizingState probe = invocation.getArgument(0);
              assertEquals(-1, probe.getLastOptimizedSnapshotId());
              probe.setCurrentSnapshotId(101);
              probe.setCurrentChangeSnapshotId(102);
              return true;
            });
    contend(
        rowLocked ->
            new FencedTableTransaction()
                .execute(
                    id,
                    EPOCH,
                    tx -> {
                      rowLocked.run();
                      runtime.persistManagedCompletion(
                          tx, 1, OptimizingType.FULL, 10, 11, 12, true, 0);
                      runtime.persistManagedCompletion(
                          tx, 2, OptimizingType.MINOR, 20, 21, 22, true, 0);
                      runtime.persistManagedCompletion(
                          tx, 3, OptimizingType.MAJOR, 30, 31, 32, true, 0);
                      runtime.persistManagedCompletion(
                          tx, 4, OptimizingType.FULL, 40, 41, 42, false, 50);
                      return null;
                    }),
        () -> runtime.refresh(table));

    StateKey<TableRuntimeOptimizingState> key =
        StateKey.stateKey("optimizing_state")
            .jsonType(TableRuntimeOptimizingState.class)
            .defaultValue(new TableRuntimeOptimizingState());
    TableRuntimeState row =
        session.getMapper(TableRuntimeMapper.class).getCurrentState(id, key.getKey());
    assertEquals(5, row.getStateVersion());
    for (TableRuntimeOptimizingState state :
        List.of(runtime.getState(key), key.deserialize(row.getStateValue()))) {
      assertEquals(101, state.getCurrentSnapshotId());
      assertEquals(102, state.getCurrentChangeSnapshotId());
      assertEquals(31, state.getLastOptimizedSnapshotId());
      assertEquals(32, state.getLastOptimizedChangeSnapshotId());
      assertEquals(10, state.getLastFullOptimizingTime());
      assertEquals(20, state.getLastMinorOptimizingTime());
      assertEquals(30, state.getLastMajorOptimizingTime());
      assertEquals(1, state.getFullStaleSkipCount());
      assertEquals(4, state.getLastFullStaleProcessId());
      assertEquals(
          50 + runtime.getOptimizingConfig().getFullSkipRetryInitialDelayMs(),
          state.getFullRetryNotBefore());
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void independentOwnerCasRejectsStalePublicAndManagedUpdates(boolean managed) throws Exception {
    long id = managed ? 55 : 56;
    StateKey<Long> key = StateKey.stateKey("process_id").longType().defaultValue(0L);
    assertFalse(key.usesOptimisticConcurrency());
    DefaultTableRuntime runtime = runtime(id, "cas", DefaultTableRuntime.REQUIRED_STATES);
    DefaultTableRuntimeStore store = (DefaultTableRuntimeStore) runtime.store();
    CountDownLatch loaded = new CountDownLatch(1);
    CountDownLatch changed = new CountDownLatch(1);
    Function<Long, Long> stale =
        value -> {
          assertEquals(0L, value.longValue());
          loaded.countDown();
          await(changed);
          return 99L;
        };
    ExecutorService worker = Executors.newSingleThreadExecutor();
    try {
      Runnable update =
          () -> {
            if (managed) {
              new FencedTableTransaction()
                  .execute(
                      id,
                      EPOCH,
                      tx -> {
                        runtime.writeManagedState(tx, key, stale);
                        return null;
                      });
            } else {
              runtime.updateState(key, stale);
            }
          };
      Future<?> write =
          worker.submit(
              () ->
                  runWorker(() -> assertThrows(RuntimeStateConflictException.class, update::run)));
      await(loaded);
      TableRuntimeMapper mapper = session.getMapper(TableRuntimeMapper.class);
      TableRuntimeState before = mapper.getCurrentState(id, key.getKey());
      assertEquals(1, mapper.setStateValueIfVersion(id, key.getKey(), 0, "42"));
      changed.countDown();
      write.get(15, TimeUnit.SECONDS);
      TableRuntimeState winner = mapper.getCurrentState(id, key.getKey());
      assertEquals("42", winner.getStateValue());
      assertEquals(1, winner.getStateVersion());
      assertEquals(0, runtime.getProcessId());
      assertTrue(store.publishCommittedState(before));
      assertTrue(store.publishCommittedState(winner));
      assertFalse(store.publishCommittedState(before));
      assertEquals(42, runtime.getProcessId());
    } finally {
      changed.countDown();
      worker.shutdownNow();
    }
  }

  private static ReentrantLock runtimeLock(DefaultTableRuntimeStore store) throws Exception {
    Field field = DefaultTableRuntimeStore.class.getDeclaredField("tableLock");
    field.setAccessible(true);
    return (ReentrantLock) field.get(store);
  }

  @Test
  void standaloneNoOpClosesSqlSessionBeforeUnlocking() throws Exception {
    long id = 60;
    SqlSession sql = spy(FRESH.provider.get().openSession());
    DefaultTableRuntimeStore store =
        new DefaultTableRuntimeStore(
            ServerTableIdentifier.of(id, "catalog", "db", "t60", TableFormat.ICEBERG),
            insertRuntime(id, "noop"),
            List.of(),
            List.of()) {
          @Override
          protected NestedSqlSession beginSession() {
            return NestedSqlSession.openSession(() -> sql);
          }
        };
    ReentrantLock lock = runtimeLock(store);
    doAnswer(
            invocation -> {
              invocation.callRealMethod();
              assertTrue(lock.isHeldByCurrentThread());
              return null;
            })
        .when(sql)
        .close();
    store.begin().updateGroup(group -> group).commit();
    verify(sql).close();
    assertFalse(lock.isLocked());
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void nestedNoOpHoldsJvmLockThroughOuterTransaction(boolean commit) throws Exception {
    long id = commit ? 57 : 58;
    DefaultTableRuntime runtime = runtime(id, "noop");
    ReentrantLock lock = runtimeLock((DefaultTableRuntimeStore) runtime.store());
    ExecutorService worker = Executors.newSingleThreadExecutor();
    try {
      Future<?> contender;
      try (NestedSqlSession outer =
          NestedSqlSession.openSession(() -> FRESH.provider.get().openSession())) {
        runtime.store().begin().updateGroup(group -> group).commit();
        assertTrue(lock.isHeldByCurrentThread());
        contender =
            worker.submit(() -> runWorker(() -> runtime.updateState(COUNTER, value -> value + 1)));
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (!lock.hasQueuedThreads()) {
          assertTrue(System.nanoTime() < deadline, "Writer did not wait for the JVM lock");
          Thread.sleep(5);
        }
        assertFalse(contender.isDone());
        if (commit) {
          outer.commit();
        } else {
          outer.rollback();
        }
      }
      assertFalse(lock.isHeldByCurrentThread());
      contender.get(15, TimeUnit.SECONDS);
      assertCounter(runtime, 1, 1);
    } finally {
      worker.shutdownNow();
    }
  }

  @Test
  void managedAndPublicUpdatesSerializeWithoutReenteringTheJvmLock() throws Exception {
    long id = 51;
    DefaultTableRuntime runtime = runtime(id, "b1");
    FencedTableTransaction fence = new FencedTableTransaction();
    assertCounter(runtime, 0, 0);
    SessionStatements statements =
        contend(
            rowLocked ->
                fence.execute(
                    id,
                    EPOCH,
                    tx -> {
                      assertTrue(FencedTableTransaction.hasRuntimeLock());
                      rowLocked.run();
                      // The public writer now holds tableLock and waits for this transaction's row.
                      runtime.writeManagedState(tx, COUNTER, value -> value + 10);
                      assertEquals(0L, runtime.getState(COUNTER).longValue());
                      return null;
                    }),
            () ->
                runtime.updateState(
                    COUNTER,
                    value -> {
                      assertEquals(10L, value.longValue());
                      return value + 1;
                    }));
    assertOrdered(
        statements.owner, EPOCH_LOCK, "from table_runtime_state", "update table_runtime_state");
    assertFalse(
        statements.owner.stream().anyMatch(sql -> sql.contains("bucket_shard_epoch")),
        statements.owner::toString);
    assertOrdered(
        statements.writer, EPOCH_LOCK, "from table_runtime_state", "update table_runtime_state");
    assertTrue(
        statements.writer.stream().anyMatch(sql -> sql.contains("and state_version = ?")),
        statements.writer::toString);
    assertCounter(runtime, 11, 2);
    // Exercise the managed projection as the last publisher as well.
    fence.execute(
        id,
        EPOCH,
        tx -> {
          runtime.writeManagedState(tx, COUNTER, value -> value + 100);
          assertEquals(11L, runtime.getState(COUNTER).longValue());
          return null;
        });
    assertCounter(runtime, 111, 3);
  }

  @Test
  void migrationWinsBeforeStaleWriterCanEvenReadChildState() throws Exception {
    long id = 52;
    DefaultTableRuntime runtime = runtime(id, "b2");
    insertBucket("b2");
    SessionStatements statements =
        contend(
            rowLocked -> {
              try (SqlSession migration = FRESH.provider.get().openSession(false)) {
                assertEquals(
                    1,
                    migration
                        .getMapper(BucketShardEpochMapper.class)
                        .casAssignOwner("cluster", "b2", "new-owner", EPOCH, 2L));
                assertEquals(
                    1,
                    migration
                        .getMapper(TableRuntimeMapper.class)
                        .updateShardEpochIfMatch(id, EPOCH, EPOCH + 1));
                rowLocked.run();
                migration.commit();
              }
            },
            () ->
                assertThrows(
                    RuntimeStateConflictException.class,
                    () ->
                        runtime.updateState(
                            COUNTER,
                            value -> {
                              throw new AssertionError("Stale owner reached the state updater");
                            })));
    assertOrdered(statements.owner, "update bucket_shard_epoch", "update table_runtime");
    assertOrdered(statements.writer, EPOCH_LOCK);
    assertFalse(
        statements.writer.stream().anyMatch(sql -> sql.contains("table_runtime_state")),
        statements.writer::toString);
    assertEquals(
        EPOCH + 1, session.getMapper(TableRuntimeMapper.class).selectShardEpoch(id).longValue());
    assertEquals(
        EPOCH + 1,
        session
            .getMapper(BucketShardEpochMapper.class)
            .selectByClusterAndBucket("cluster", "b2")
            .getShardEpoch());
    assertCounter(runtime, 0, 0);
  }

  private void insertBucket(String bucket) {
    BucketShardEpochMeta meta = new BucketShardEpochMeta();
    meta.setClusterName("cluster");
    meta.setBucketId(bucket);
    meta.setOwnerNodeKey("owner");
    meta.setShardEpoch(EPOCH);
    meta.setUpdatedAt(1L);
    assertEquals(1, session.getMapper(BucketShardEpochMapper.class).insertEpochRow(meta));
  }

  private static final class SessionStatements {
    private final List<String> owner;
    private final List<String> writer;

    SessionStatements(List<String> owner, List<String> writer) {
      this.owner = owner;
      this.writer = writer;
    }
  }

  // The observer never touches the data rows. Release the owner only on a real Derby wait.
  // https://db.apache.org/derby/docs/10.10/ref/rrefsyscsdiaglocktable.html
  private SessionStatements contend(Consumer<Runnable> owner, Runnable writer) throws Exception {
    ExecutorService workers = Executors.newFixedThreadPool(2);
    CountDownLatch locked = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    try {
      Future<List<String>> first =
          workers.submit(
              () ->
                  runWorker(
                      () ->
                          owner.accept(
                              () -> {
                                locked.countDown();
                                await(release);
                              })));
      await(locked);
      Future<List<String>> second = workers.submit(() -> runWorker(writer));
      long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
      try (Statement observer = session.getConnection().createStatement()) {
        while (true) {
          try (ResultSet waiting =
              observer.executeQuery(
                  "SELECT xid FROM syscs_diag.lock_table WHERE tablename='TABLE_RUNTIME' "
                      + "AND type='ROW' AND state='WAIT'")) {
            if (waiting.next()) {
              break;
            }
          }
          if (second.isDone()) {
            throw new AssertionError("Writer finished without waiting: " + second.get());
          }
          assertTrue(System.nanoTime() < deadline, "Writer never waited on table_runtime");
          Thread.sleep(10);
        }
      }
      release.countDown();
      return new SessionStatements(
          first.get(15, TimeUnit.SECONDS), second.get(15, TimeUnit.SECONDS));
    } finally {
      release.countDown();
      workers.shutdownNow();
      assertTrue(workers.awaitTermination(15, TimeUnit.SECONDS));
    }
  }

  private static List<String> runWorker(Runnable work) {
    try (MockedStatic<SqlSessionFactoryProvider> ignored = FRESH.bind()) {
      return SqlTrace.capture(work);
    }
  }

  private static void await(CountDownLatch latch) {
    try {
      assertTrue(latch.await(15, TimeUnit.SECONDS));
    } catch (InterruptedException interrupted) {
      Thread.currentThread().interrupt();
      throw new AssertionError(interrupted);
    }
  }

  @Test
  void nestedFenceUsesTheOuterTransactionAndRollsBackWithIt() {
    long id = 59;
    DefaultTableRuntime runtime = runtime(id, "nest");
    FencedTableTransaction fence = new FencedTableTransaction();
    List<String> statements =
        SqlTrace.capture(
            () -> {
              try (NestedSqlSession outer =
                  NestedSqlSession.openSession(() -> FRESH.provider.get().openSession())) {
                fence.execute(
                    id,
                    EPOCH,
                    tx ->
                        fence.execute(
                            id,
                            EPOCH,
                            nested -> {
                              runtime.writeManagedState(nested, COUNTER, value -> 1L);
                              return null;
                            }));
                outer.rollback();
              }
            });
    assertEquals(1, statements.stream().filter(sql -> sql.contains(EPOCH_LOCK)).count());
    assertCounter(runtime, 0, 0);
  }

  @ParameterizedTest
  @CsvSource({"61,false,UNKNOWN", "62,false,NOT_OWNED", "63,true,UNKNOWN", "64,true,NOT_OWNED"})
  void ownershipLossAfterPublicationDefersFinalizationWithoutRepeatingIo(
      long id, boolean probing, OptimizingOwnership lost) {
    long pid = 6100 + id;
    DefaultTableRuntime runtime = runtime(id, "pub");
    TableControlEnvelope envelope = new TableControlEnvelope(id, (byte) 1);
    envelope.setShardEpoch(EPOCH);
    processes.insertProcess(
        id,
        pid,
        null,
        ProcessStatus.RUNNING,
        "MAJOR",
        "committing",
        "AMORO",
        0,
        1L,
        Map.of(),
        Map.of());
    ActionLaneStore lanes = new ActionLaneStore();
    VersionPinStore pins = new VersionPinStore();
    CommitReceiptStore receipts = new CommitReceiptStore();
    lanes.registerLane(
        id,
        new ActionLaneEntry(
            pid, TableActionClass.REWRITE_DATA, "MAJOR", ActionUrgency.REWRITE, "AMORO", null, 1),
        EPOCH);
    pins.addPin(id, VersionPin.of(pid, TableActionClass.REWRITE_DATA, 41, 100, 1), EPOCH);
    if (probing) {
      receipts.markInFlight(
          id, pid, EPOCH, CommitReceipt.defaultCommitToken(pid), System.currentTimeMillis(), EPOCH);
    } else {
      receipts.bindEmpty(id, CommitReceipt.empty(pid, EPOCH, 1), EPOCH);
      session
          .getMapper(OptimizingProcessMapper.class)
          .insertInternalProcessState(id, pid, 41, -1, null, null);
      ManagedOptimizingProcess process = mock(ManagedOptimizingProcess.class);
      when(process.getEnvelope()).thenReturn(envelope);
      when(process.getProcessId()).thenReturn(pid);
      when(process.getShardEpoch()).thenReturn(EPOCH);
      when(process.getOptimizingType()).thenReturn(OptimizingType.MAJOR);
      when(process.getActionClass()).thenReturn(TableActionClass.REWRITE_DATA);
      when(process.getCapabilityTag()).thenReturn(CapabilityTag.CPU_GENERAL);
      new FencedTableTransaction()
          .execute(
              id,
              EPOCH,
              tx -> {
                TableTransitions.writeManagedPhase(
                    tx, process, ControlPhase.COMMITTING, false, null);
                return null;
              });
    }
    AtomicReference<OptimizingOwnership> ownership =
        new AtomicReference<>(OptimizingOwnership.OWNED);
    AtomicInteger commits = new AtomicInteger();
    AtomicInteger probes = new AtomicInteger();
    AtomicInteger deniedChecks = new AtomicInteger();
    FormatLifecyclePlugin plugin = mock(FormatLifecyclePlugin.class);
    AmoroTable<?> target = mock(AmoroTable.class);
    when(target.id()).thenReturn(TableIdentifier.of("catalog", "db", "t" + id));
    when(plugin.createCommitter(any()))
        .thenReturn(
            Optional.of(
                () -> {
                  commits.incrementAndGet();
                  ownership.set(lost);
                }));
    when(plugin.publicationProbe(TableFormat.ICEBERG))
        .thenReturn(
            (table, receipt) -> {
              probes.incrementAndGet();
              ownership.set(lost);
              return ProbeOutcome.PUBLISHED;
            });
    TableTransitions transitions =
        new TableTransitions(
            pins,
            lanes,
            receipts,
            new ReadyProcessRing(),
            mock(AsyncExternalActionTracker.class),
            mock(BoundedAsyncStagePools.class),
            name -> null,
            1L);
    TableLifecycleController controller =
        new TableLifecycleController(
            envelope,
            runtime,
            plugin,
            () -> target,
            () -> EPOCH,
            () -> false,
            ignored -> {},
            transitions);
    controller.bindOwnership(
        () -> {
          assertFalse(NestedSqlSession.hasActiveSession());
          if (ownership.get() == lost) {
            deniedChecks.incrementAndGet();
          }
          return ownership.get();
        });

    assertTrue(controller.reconcile().isLeft());
    assertEquals(lost, ownership.get());
    assertEquals(1, deniedChecks.get());
    // The publication guard must not leak into another transaction on the same worker.
    new FencedTableTransaction().execute(id, EPOCH, tx -> null);
    assertEquals(1, deniedChecks.get());
    session.clearCache();
    assertEquals(ProcessStatus.RUNNING, processes.getProcessMeta(pid).getStatus());
    assertTrue(new CommitReceiptStore().loadOrGetReceipt(id).isInFlight());
    assertEquals(pid, new VersionPinStore().loadOrGetActivePins(id).get(0).getProcessId());
    assertEquals(pid, new ActionLaneStore().loadOrGetActiveLanes(id).get(0).getProcessId());

    ownership.set(OptimizingOwnership.OWNED);
    assertTrue(controller.reconcile().isRight());
    session.clearCache();
    assertEquals(ProcessStatus.SUCCESS, processes.getProcessMeta(pid).getStatus());
    assertFalse(new CommitReceiptStore().loadOrGetReceipt(id).isBound());
    assertTrue(new VersionPinStore().loadOrGetActivePins(id).isEmpty());
    assertTrue(new ActionLaneStore().loadOrGetActiveLanes(id).isEmpty());
    assertEquals(probing ? 0 : 1, commits.get());
    assertEquals(probing ? 1 : 0, probes.get());
  }

  @Test
  void controllerChecksRealBucketOwnershipOnlyBeforeAcquiringTheRuntimeRow() {
    long id = 53;
    DefaultTableRuntime runtime = runtime(id, "b3");
    insertBucket("b3");
    TableControlEnvelope envelope = new TableControlEnvelope(id, (byte) 1);
    envelope.setShardEpoch(EPOCH);
    TableTransitions transitions =
        new TableTransitions(
            new VersionPinStore(),
            new ActionLaneStore(),
            new CommitReceiptStore(),
            new ReadyProcessRing(),
            mock(AsyncExternalActionTracker.class),
            mock(BoundedAsyncStagePools.class),
            name -> null,
            1L);
    TableLifecycleController controller =
        new TableLifecycleController(
            envelope,
            runtime,
            mock(FormatLifecyclePlugin.class),
            () -> null,
            () -> EPOCH,
            () ->
                session
                        .getMapper(BucketShardEpochMapper.class)
                        .selectByClusterAndBucket("cluster", "b3")
                        .getShardEpoch()
                    == EPOCH,
            () -> false,
            ignored -> {},
            transitions);
    List<String> statements =
        SqlTrace.capture(() -> assertFalse(controller.cancelUnmanagedProcess(777L)));
    assertOrdered(statements, "from bucket_shard_epoch", EPOCH_LOCK, "from table_runtime_state");
    assertEquals(1, statements.stream().filter(sql -> sql.contains("bucket_shard_epoch")).count());
  }

  // Observe executed SQL without replacing any mapper or lock operation.
  // https://mybatis.org/mybatis-3/configuration.html#plugins
  @Intercepts(
      @Signature(
          type = StatementHandler.class,
          method = "prepare",
          args = {Connection.class, Integer.class}))
  private static final class SqlTrace implements Interceptor {
    private static final ThreadLocal<List<String>> ACTIVE_SQL = new ThreadLocal<>();

    static List<String> capture(Runnable task) {
      List<String> statements = new ArrayList<>();
      ACTIVE_SQL.set(statements);
      try {
        task.run();
        return statements;
      } finally {
        ACTIVE_SQL.remove();
      }
    }

    @Override
    public Object intercept(Invocation invocation) throws Throwable {
      List<String> statements = ACTIVE_SQL.get();
      if (statements != null) {
        String sql =
            ((StatementHandler) invocation.getTarget())
                .getBoundSql()
                .getSql()
                .toLowerCase(Locale.ROOT)
                .replaceAll("\\s+", " ");
        statements.add(sql);
      }
      return invocation.proceed();
    }
  }

  private static void assertOrdered(List<String> statements, String... fragments) {
    int previous = -1;
    for (String fragment : fragments) {
      int index = 0;
      while (index < statements.size() && !statements.get(index).contains(fragment)) {
        index++;
      }
      assertTrue(
          index < statements.size() && index > previous,
          fragment + " out of order in " + statements);
      previous = index;
    }
  }

  @Test
  void metadataSyncFencesEpochAndRejectsAnotherTableBeforeAnySql() {
    TableMetaMapper tables = session.getMapper(TableMetaMapper.class);
    ServerTableIdentifier a = ServerTableIdentifier.of("catalog", "db", "a", TableFormat.PAIMON);
    ServerTableIdentifier b = ServerTableIdentifier.of("catalog", "db", "b", TableFormat.PAIMON);
    tables.insertTable(a);
    tables.insertTable(b);
    insertRuntime(a.getId(), "a");
    insertRuntime(b.getId(), "b");
    ExternalTableMetadataSyncerImpl sync = new ExternalTableMetadataSyncerImpl();
    assertThrows(
        RuntimeStateConflictException.class,
        () -> sync.syncFenced(a.getId(), 4L, snapshot(a, "stale")));
    assertEquals(0, tables.countTableMetaById(a.getId()).intValue());
    assertOrdered(
        SqlTrace.capture(() -> sync.syncFenced(a.getId(), 5L, snapshot(a, "a1"))),
        EPOCH_LOCK,
        "update table_metadata",
        "insert into table_metadata");
    sync.syncFenced(b.getId(), 5L, snapshot(b, "b1"));
    assertSnapshot(tables, a, "a1", 0);
    sync.syncFenced(a.getId(), 5L, snapshot(a, "a2"));
    assertSnapshot(tables, a, "a2", 1);
    assertThrows(
        RuntimeStateConflictException.class,
        () -> sync.syncFenced(a.getId(), 6L, snapshot(a, "wrong-epoch")));
    assertSnapshot(tables, a, "a2", 1);
    List<String> statements =
        SqlTrace.capture(
            () ->
                assertThrows(
                    IllegalArgumentException.class,
                    () -> sync.syncFenced(a.getId(), 5L, snapshot(b, "forged"))));
    assertTrue(statements.isEmpty(), statements::toString);
    assertSnapshot(tables, a, "a2", 1);
    assertSnapshot(tables, b, "b1", 0);
  }

  private static ExternalTableMetadataSnapshot snapshot(
      ServerTableIdentifier table, String version) {
    return ExternalTableMetadataSnapshot.builder(table)
        .snapshotId(version)
        .tableLocation("lake/" + version)
        .build();
  }

  private void assertSnapshot(
      TableMetaMapper tables, ServerTableIdentifier id, String version, long metaVersion) {
    session.clearCache();
    TableMetadata metadata = tables.selectTableMetaById(id.getId());
    assertEquals(id.getId(), metadata.getTableIdentifier().getId());
    assertEquals(version, metadata.getSnapshotId());
    assertEquals("lake/" + version, metadata.getTableLocation());
    assertEquals(metaVersion, metadata.getMetaVersion());
  }

  @ParameterizedTest
  @CsvSource({
    "REWRITE_DATA, MiNoR MaJoR FuLL ReWrItE ReWrite_Data ReWrite-Data",
    "BUILD_INDEX, Build_Index Build-Index",
    "EXPIRE_VERSIONS, Expire_Snapshots Expire-Snapshots Expire_Data Expire-Data "
        + "Auto_Create_Tags Auto-Create-Tags Prune_Versions Prune-Versions",
    "RECLAIM_STORAGE, Clean_Orphan_Files Clean-Orphan-Files Clean_Orphans Clean-Orphans "
        + "Clean_Dangling_Delete_Files Clean-Dangling-Delete-Files Reclaim_Storage Reclaim-Storage",
    "SYNC_METADATA, Sync_Hive_Metadata Sync-Hive-Metadata Sync_Hive_Tables Sync-Hive-Tables "
        + "Sync_Table_Meta Sync-Table-Meta"
  })
  void explicitClassWinsAndAllLegacySpellingsResolve(TableActionClass action, String aliases) {
    TableProcessMeta meta = TableProcessMeta.of(1, 2, "unknown", "AMORO", Map.of());
    meta.setActionClass(action.name());
    assertEquals(action, meta.resolveActionClass());
    meta.setProcessType(action == TableActionClass.REWRITE_DATA ? "expire-snapshots" : "FULL");
    assertEquals(action, meta.resolveActionClass());
    meta.setActionClass(null);
    for (String alias : aliases.split(" ")) {
      meta.setProcessType(alias);
      assertEquals(action, meta.resolveActionClass(), alias);
      assertResolution(
          meta, null, null, action, ExecutionMode.OPTIMIZER_TASKS, Outcome.RECOVER_OPTIMIZER_TASKS);
    }
  }

  @ParameterizedTest
  @CsvSource({
    "UNKNOWN_ACTION, FULL",
    "'', sync-table-meta",
    "rewrite_data, MINOR",
    ", UNKNOWN_TYPE",
    ", Clean-Orphan_Files",
    ", Sync_Hive-Tables",
    ","
  })
  void unrecognizedActionsHoldEvenWhenTheEngineIsKnown(String action, String type) {
    TableProcessMeta meta = TableProcessMeta.of(1, 2, type, ENGINE, Map.of());
    meta.setActionClass(action);
    meta.setExternalProcessIdentifier("job-1");
    assertTrue(meta.resolveActionClassOptional().isEmpty());
    assertThrows(IllegalArgumentException.class, meta::resolveActionClass);
    assertResolution(
        meta,
        TableFormat.PAIMON,
        null,
        null,
        ExecutionMode.EXTERNAL_ASYNC_ENGINE,
        Outcome.UNRESOLVED);
    meta.setExecutionEngine(null);
    assertResolution(meta, TableFormat.ICEBERG, null, null, null, Outcome.UNRESOLVED);
  }

  @Test
  void explicitEnginesOverrideFormatInferenceAndRemoteEvidence() {
    TableProcessMeta meta = TableProcessMeta.of(1, 2, "expire-snapshots", " AMORO ", Map.of());
    meta.setExternalProcessIdentifier("legacy-uuid");
    ProcessRecoveryEvidence evidence = ProcessRecoveryEvidence.of(1, 0, "key", "DISPATCHING");
    assertResolution(
        meta,
        TableFormat.ICEBERG,
        evidence,
        TableActionClass.EXPIRE_VERSIONS,
        ExecutionMode.OPTIMIZER_TASKS,
        Outcome.RECOVER_OPTIMIZER_TASKS);
    for (String engine : List.of("local", "LOCAL_AMS", " Local_AmS ")) {
      meta.setExecutionEngine(engine);
      assertResolution(
          meta,
          TableFormat.PAIMON,
          evidence,
          TableActionClass.EXPIRE_VERSIONS,
          ExecutionMode.LOCAL_AMS_MAINTENANCE,
          Outcome.RECOVER_LOCAL_MAINTENANCE);
    }
    meta.setExecutionEngine(ENGINE);
    meta.setExternalProcessIdentifier("  job-1  ");
    assertEquals("job-1", meta.normalizedExternalProcessIdentifier());
    meta.setStatus(ProcessStatus.RUNNING);
    assertExternal(meta, evidence, Outcome.TRACK_EXTERNAL);
    meta.setStatus(ProcessStatus.CANCELING);
    assertExternal(meta, evidence, Outcome.TRACK_CANCELING);
  }

  @Test
  void externalRecoveryRequiresIntentForExactlyThisProcessAndAttempt() {
    TableProcessMeta meta = TableProcessMeta.of(71, 2, "expire-snapshots", ENGINE, Map.of());
    meta.setRetryNumber(2);
    meta.setStatus(ProcessStatus.PENDING);
    String key = ProcessRecoveryEvidence.intentKey(2, 71, 2);
    assertEquals("amoro-2-71-r2", key);
    ProcessRecoveryEvidence prepared = ProcessRecoveryEvidence.of(71, 2, key, "PREPARED");
    ProcessRecoveryEvidence dispatching =
        ProcessRecoveryEvidence.of(71, 2, " " + key + " ", "DISPATCHING");
    assertEquals(71, prepared.getProcessId());
    assertEquals(2, prepared.getRetryNumber());
    assertEquals(key, prepared.getSubmitIntentKey());
    assertEquals("PREPARED", prepared.getRemoteSubmitState());
    assertTrue(prepared.matches(71, 2));
    assertFalse(ProcessRecoveryEvidence.none().matches(-1L, -1));
    List<ProcessRecoveryEvidence> insufficient =
        Arrays.asList(
            null,
            ProcessRecoveryEvidence.none(),
            ProcessRecoveryEvidence.of(70, 2, key, "PREPARED"),
            ProcessRecoveryEvidence.of(71, 1, key, "DISPATCHING"),
            ProcessRecoveryEvidence.of(71, 2, "amoro-2-71-r1", "PREPARED"),
            ProcessRecoveryEvidence.of(71, 2, "amoro-2-71-r1", "DISPATCHING"),
            ProcessRecoveryEvidence.of(71, 2, "amoro-3-71-r2", "PREPARED"),
            ProcessRecoveryEvidence.of(71, 2, null, "PREPARED"),
            ProcessRecoveryEvidence.of(71, 2, "", "DISPATCHING"),
            ProcessRecoveryEvidence.of(71, 2, "   ", "PREPARED"),
            ProcessRecoveryEvidence.of(71, 2, key, null),
            ProcessRecoveryEvidence.of(71, 2, key, "NONE"),
            ProcessRecoveryEvidence.of(71, 2, key, "TRACKING"),
            ProcessRecoveryEvidence.of(71, 2, key, "CANCELING"),
            ProcessRecoveryEvidence.of(71, 2, key, "UNKNOWN_SUBMIT_HOLD"));
    for (String absent : Arrays.asList(null, "", "  ", "\t\u00a0")) {
      meta.setExternalProcessIdentifier(absent);
      assertNull(meta.normalizedExternalProcessIdentifier());
      assertEquals(absent, meta.getExternalProcessIdentifier());
      assertExternal(meta, prepared, Outcome.RESUME_PREPARED);
      assertExternal(meta, dispatching, Outcome.PROBE_OR_RECOVER_DISPATCHING);
      for (ProcessRecoveryEvidence evidence : insufficient) {
        assertExternal(meta, evidence, Outcome.UNKNOWN_SUBMIT_HOLD);
      }
    }
    for (ProcessStatus status : ProcessStatus.values()) {
      if (status != ProcessStatus.PENDING) {
        meta.setStatus(status);
        assertExternal(meta, prepared, Outcome.UNKNOWN_SUBMIT_HOLD);
        assertExternal(meta, dispatching, Outcome.UNKNOWN_SUBMIT_HOLD);
      }
    }
  }

  private static void assertExternal(
      TableProcessMeta meta, ProcessRecoveryEvidence evidence, Outcome expected) {
    assertResolution(
        meta,
        TableFormat.ICEBERG,
        evidence,
        TableActionClass.EXPIRE_VERSIONS,
        ExecutionMode.EXTERNAL_ASYNC_ENGINE,
        expected);
  }

  @Test
  void absentEngineInfersOnlyUnambiguousLegacyActions() {
    for (String engine : Arrays.asList(null, "", " \t")) {
      TableProcessMeta meta = TableProcessMeta.of(1, 2, "FULL", engine, Map.of());
      assertResolution(
          meta,
          null,
          null,
          TableActionClass.REWRITE_DATA,
          ExecutionMode.OPTIMIZER_TASKS,
          Outcome.RECOVER_OPTIMIZER_TASKS);
      meta.setProcessType("build-index");
      assertResolution(
          meta,
          TableFormat.PAIMON,
          null,
          TableActionClass.BUILD_INDEX,
          ExecutionMode.OPTIMIZER_TASKS,
          Outcome.RECOVER_OPTIMIZER_TASKS);
      meta.setProcessType("expire-snapshots");
      assertResolution(
          meta,
          TableFormat.PAIMON,
          null,
          TableActionClass.EXPIRE_VERSIONS,
          null,
          Outcome.UNRESOLVED);
      assertResolution(
          meta, null, null, TableActionClass.EXPIRE_VERSIONS, null, Outcome.UNRESOLVED);
      meta.setActionClass("REWRITE_DATA");
      assertResolution(
          meta,
          TableFormat.PAIMON,
          null,
          TableActionClass.REWRITE_DATA,
          ExecutionMode.OPTIMIZER_TASKS,
          Outcome.RECOVER_OPTIMIZER_TASKS);
      meta.setActionClass("SYNC_METADATA");
      assertResolution(
          meta,
          TableFormat.ICEBERG,
          null,
          TableActionClass.SYNC_METADATA,
          null,
          Outcome.UNRESOLVED);
      meta.setProcessType("unknown");
      assertResolution(
          meta, TableFormat.PAIMON, null, TableActionClass.SYNC_METADATA, null, Outcome.UNRESOLVED);
    }
  }

  @ParameterizedTest
  @CsvSource({
    "EXPIRE_VERSIONS, expire-snapshots, ICEBERG MIXED_ICEBERG MIXED_HIVE",
    "EXPIRE_VERSIONS, expire-data, ICEBERG MIXED_ICEBERG MIXED_HIVE",
    "EXPIRE_VERSIONS, auto-create-tags, ICEBERG",
    "RECLAIM_STORAGE, clean-orphan-files, ICEBERG MIXED_ICEBERG MIXED_HIVE",
    "RECLAIM_STORAGE, clean-dangling-delete-files, ICEBERG",
    "SYNC_METADATA, sync-hive-metadata, MIXED_HIVE",
    "SYNC_METADATA, sync-hive-tables, MIXED_HIVE",
    "SYNC_METADATA, sync-table-meta, PAIMON"
  })
  void legacyLocalActionsAreFormatSpecific(TableActionClass action, String type, String formats) {
    List<String> local = Arrays.asList(formats.split(" "));
    for (TableFormat format :
        List.of(
            TableFormat.ICEBERG,
            TableFormat.MIXED_ICEBERG,
            TableFormat.MIXED_HIVE,
            TableFormat.PAIMON)) {
      TableProcessMeta meta = TableProcessMeta.of(1, 2, type, null, Map.of());
      if (local.contains(format.name())) {
        assertResolution(
            meta,
            format,
            null,
            action,
            ExecutionMode.LOCAL_AMS_MAINTENANCE,
            Outcome.RECOVER_LOCAL_MAINTENANCE);
      } else {
        assertResolution(meta, format, null, action, null, Outcome.UNRESOLVED);
      }
    }
  }

  private static void assertResolution(
      TableProcessMeta meta,
      TableFormat format,
      ProcessRecoveryEvidence evidence,
      TableActionClass action,
      ExecutionMode mode,
      Outcome outcome) {
    Resolution result = ProcessChannelResolver.resolve(meta, format, evidence);
    String context = meta.getProcessType() + " / " + meta.getExecutionEngine() + " / " + format;
    assertEquals(action, result.getActionClass(), context);
    assertEquals(mode, result.getExecutionMode(), context);
    assertEquals(outcome, result.getOutcome(), context);
    assertEquals(
        outcome == Outcome.UNRESOLVED || outcome == Outcome.UNKNOWN_SUBMIT_HOLD,
        result.requiresHoldAndAlert(),
        context);
  }
}
