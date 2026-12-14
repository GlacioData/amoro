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
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.github.pagehelper.Page;
import com.github.pagehelper.PageHelper;
import org.apache.amoro.TableFormat;
import org.apache.amoro.controlplane.spi.ExecutionMode;
import org.apache.amoro.process.ExternalProcessIds;
import org.apache.amoro.process.ProcessStatus;
import org.apache.amoro.server.controlplane.persistence.ProcessChannelResolver.Outcome;
import org.apache.amoro.server.controlplane.persistence.ProcessChannelResolver.Resolution;
import org.apache.amoro.server.persistence.SqlSessionFactoryProvider;
import org.apache.amoro.server.persistence.mapper.TableProcessMapper;
import org.apache.amoro.server.process.TableProcessMeta;
import org.apache.ibatis.datasource.unpooled.UnpooledDataSource;
import org.apache.ibatis.io.Resources;
import org.apache.ibatis.jdbc.ScriptRunner;
import org.apache.ibatis.session.SqlSession;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestReporter;

import java.io.Reader;
import java.io.StringReader;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;

/**
 * Verifies fresh Derby schema initialization ({@code ams-derby-init.sql}), incremental {@code 009
 * -> 010} schema migration ({@code upgrade-unified-lifecycle-010.sql}) with seeded multi-ratio
 * history data, and Derby runtime execution statistics confirming index usage.
 */
class TestUnifiedLifecycleDatabaseUpgrade {

  private static final Set<String> REQUIRED_010_INDEXES =
      Set.of("IDX_TABLE_PROCESS_ID_DESC", "IDX_TABLE_ACTION_CLASS_PROCESS");

  /**
   * Frozen pre-010 {@code table_process} DDL (009 baseline without nullable external ID or 010
   * indexes).
   */
  private static final String DERBY_009_TABLE_PROCESS_DDL =
      "CREATE TABLE table_process (\n"
          + "    process_id       BIGINT NOT NULL PRIMARY KEY,\n"
          + "    table_id         BIGINT NOT NULL,\n"
          + "    external_process_identifier VARCHAR(256) NOT NULL,\n"
          + "    status           VARCHAR(64) NOT NULL,\n"
          + "    process_type     VARCHAR(64) NOT NULL,\n"
          + "    process_stage    VARCHAR(64) NOT NULL,\n"
          + "    execution_engine VARCHAR(64) NOT NULL,\n"
          + "    retry_number     INT NOT NULL,\n"
          + "    create_time      TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,\n"
          + "    finish_time      TIMESTAMP DEFAULT NULL,\n"
          + "    fail_message     CLOB,\n"
          + "    process_parameters CLOB(64m),\n"
          + "    summary          CLOB(64m),\n"
          + "    state_version    BIGINT NOT NULL DEFAULT 0,\n"
          + "    action_class     VARCHAR(32) DEFAULT NULL\n"
          + ");\n"
          + "CREATE INDEX table_process_table_idx ON table_process (table_id, create_time);\n"
          + "CREATE INDEX idx_table_status ON table_process (table_id, status);\n";

  private static final List<String> OPTIMIZING_TYPES =
      List.of("MINOR", "MAJOR", "FULL", "REWRITE_DATA", "BUILD_INDEX");

  private static final List<String> MAINTENANCE_TYPES =
      List.of("expire-snapshots", "clean-orphan-files");

  private static final List<String> MAINTENANCE_CLASSES =
      List.of("EXPIRE_VERSIONS", "RECLAIM_STORAGE");

  private final List<IsolatedDerbyDb> openDatabases = new ArrayList<>();

  @AfterEach
  void cleanupDatabases() {
    PageHelper.clearPage();
    List<IsolatedDerbyDb> toClose = new ArrayList<>(openDatabases);
    openDatabases.clear();
    Collections.reverse(toClose);
    for (IsolatedDerbyDb db : toClose) {
      db.close();
    }
  }

  @Test
  void freshDerbyInitSupportsNullableExternalIdIndexesAndMapperQueries() throws Exception {
    IsolatedDerbyDb db = openDatabase(Resources.getResourceAsReader("derby/ams-derby-init.sql"));

    try (SqlSession session = db.openSession(true)) {
      Connection conn = session.getConnection();
      assertEquals(REQUIRED_010_INDEXES, queryTableProcessIndexes(conn));

      TableProcessMapper mapper = session.getMapper(TableProcessMapper.class);

      // Verify NULL, empty-string "", and non-empty external_process_identifier are all accepted.
      mapper.insertProcessWithActionClass(
          10L,
          1001L,
          null,
          ProcessStatus.PENDING,
          "FULL",
          "pending",
          "AMORO",
          0,
          1_000L,
          Map.of("k", "v"),
          Map.of(),
          "REWRITE_DATA");
      mapper.insertProcessWithActionClass(
          10L,
          1002L,
          "",
          ProcessStatus.RUNNING,
          "MINOR",
          "executing",
          "sl-spark-http",
          0,
          2_000L,
          Map.of(),
          Map.of(),
          "REWRITE_DATA");
      mapper.insertProcessWithActionClass(
          10L,
          1003L,
          "ext-1003",
          ProcessStatus.SUCCESS,
          "REWRITE_DATA",
          "finished",
          "sl-spark-http",
          0,
          3_000L,
          Map.of(),
          Map.of("files", "12"),
          "REWRITE_DATA");
      mapper.insertProcessWithActionClass(
          10L,
          1004L,
          null,
          ProcessStatus.SUCCESS,
          "MAJOR",
          "finished",
          "local",
          0,
          4_000L,
          Map.of(),
          Map.of(),
          "EXPIRE_VERSIONS");
      mapper.insertProcessWithActionClass(
          10L,
          1005L,
          null,
          ProcessStatus.FAILED,
          "BUILD_INDEX",
          "failed",
          "AMORO",
          1,
          5_000L,
          Map.of(),
          Map.of(),
          "BUILD_INDEX");
      mapper.insertProcess(
          20L,
          2001L,
          "ext-2001",
          ProcessStatus.SUBMITTED,
          "expire-snapshots",
          "submitted",
          "sl-spark-http",
          0,
          6_000L,
          Map.of(),
          Map.of());
      mapper.insertProcessWithActionClass(
          20L,
          2002L,
          null,
          ProcessStatus.SUCCESS,
          "MINOR",
          "finished",
          "AMORO",
          0,
          7_000L,
          Map.of(),
          Map.of(),
          "REWRITE_DATA");

      TableProcessMeta nullExt = mapper.getProcessMeta(1001L);
      assertNotNull(nullExt);
      assertNull(nullExt.getExternalProcessIdentifier());
      assertNull(nullExt.normalizedExternalProcessIdentifier());
      assertEquals(0L, nullExt.getStateVersion());

      TableProcessMeta emptyExt = mapper.getProcessMeta(1002L);
      assertNotNull(emptyExt);
      assertEquals("", emptyExt.getExternalProcessIdentifier());
      assertNull(emptyExt.normalizedExternalProcessIdentifier());

      TableProcessMeta presentExt = mapper.getProcessMeta(1003L);
      assertNotNull(presentExt);
      assertEquals("ext-1003", presentExt.getExternalProcessIdentifier());
      assertEquals("ext-1003", presentExt.normalizedExternalProcessIdentifier());

      // CRUD update + optimistic state_version check
      assertEquals(
          1,
          mapper.updateProcessIfVersion(
              10L,
              1001L,
              "ext-1001",
              ProcessStatus.RUNNING,
              "executing",
              0,
              0L,
              null,
              Map.of("k", "v2"),
              Map.of(),
              0L));
      assertEquals(
          0,
          mapper.updateProcessIfVersion(
              10L,
              1001L,
              "ext-1001-stale",
              ProcessStatus.RUNNING,
              "executing",
              0,
              0L,
              null,
              Map.of(),
              Map.of(),
              0L));
      TableProcessMeta updated = mapper.getProcessMeta(1001L);
      assertEquals(1L, updated.getStateVersion());
      assertEquals("ext-1001", updated.getExternalProcessIdentifier());
      assertEquals(ProcessStatus.RUNNING, updated.getStatus());

      mapper.updateProcess(
          10L,
          1005L,
          null,
          ProcessStatus.FAILED,
          TableProcessMeta.FAILED_TERMINAL_STAGE,
          2,
          5_500L,
          "boom",
          Map.of(),
          Map.of());
      TableProcessMeta failed = mapper.getProcessMeta(1005L);
      assertNull(failed.getExternalProcessIdentifier());
      assertEquals("boom", failed.getFailMessage());

      // Optimizing history list + count (excludes 1004 EXPIRE_VERSIONS even though
      // process_type=MAJOR)
      List<TableProcessMeta> history = mapper.listOptimizingProcessMeta(10L, null, null);
      assertEquals(List.of(1005L, 1003L, 1002L, 1001L), extractIds(history));
      List<TableProcessMeta> historyNoMsg =
          mapper.listOptimizingProcessMetaWithoutFailMessage(10L, null, null);
      assertEquals(List.of(1005L, 1003L, 1002L, 1001L), extractIds(historyNoMsg));
      assertNull(historyNoMsg.get(0).getFailMessage());
      assertEquals("boom", history.get(0).getFailMessage());

      assertEquals(4L, PageHelper.count(() -> mapper.listOptimizingProcessMeta(10L, null, null)));
      assertEquals(
          4L,
          PageHelper.count(
              () -> mapper.listOptimizingProcessMetaWithoutFailMessage(10L, null, null)));
      assertEquals(
          1L,
          PageHelper.count(
              () -> mapper.listOptimizingProcessMeta(10L, null, ProcessStatus.SUCCESS)));

      // latestSuccessfulOptimizingProcess ignores newer maintenance (1004) and failed rewrite
      // (1005)
      TableProcessMeta latestSuccess = mapper.latestSuccessfulOptimizingProcess(10L);
      assertNotNull(latestSuccess);
      assertEquals(1003L, latestSuccess.getProcessId());

      assertEquals(
          Set.of(1005L, 2002L),
          new HashSet<>(mapper.selectTableMaxOptimizingProcessIds(List.of(10L, 20L))));

      // selectNonTerminalProcesses keyset pagination across tables (1001, 1002 on table 10; 2001 on
      // table 20)
      List<TableProcessMeta> page1 =
          mapper.selectNonTerminalProcesses(List.of(10L, 20L), 0L, 0L, 2);
      assertEquals(List.of(1001L, 1002L), extractIds(page1));
      List<TableProcessMeta> page2 =
          mapper.selectNonTerminalProcesses(List.of(10L, 20L), 10L, 1002L, 2);
      assertEquals(List.of(2001L), extractIds(page2));

      // deleteBefore cleanup verification
      mapper.deleteBefore(10L, 1001L);
      assertNull(mapper.getProcessMeta(1001L));
      assertEquals(3L, PageHelper.count(() -> mapper.listOptimizingProcessMeta(10L, null, null)));
    }
  }

  @Test
  void incremental009To010UpgradeWithSeededMultiRatioDataAndRuntimeStats(TestReporter reporter)
      throws Exception {
    IsolatedDerbyDb db = openDatabase(new StringReader(DERBY_009_TABLE_PROCESS_DDL));

    List<Long> table1ExpectedOptIds;
    List<Long> table2ExpectedOptIds;

    try (SqlSession session = db.openSession(false)) {
      Connection conn = session.getConnection();

      // Pre-010 checks: 010 indexes absent and NULL external_process_identifier rejected (SQLState
      // 23502).
      assertTrue(queryTableProcessIndexes(conn).isEmpty());
      try (Statement stmt = conn.createStatement()) {
        SQLException ex =
            assertThrows(
                SQLException.class,
                () ->
                    stmt.executeUpdate(
                        "INSERT INTO table_process (table_id, process_id, external_process_identifier, "
                            + "status, process_type, process_stage, execution_engine, retry_number) "
                            + "VALUES (99, 99999, NULL, 'RUNNING', 'FULL', 'running', 'AMORO', 0)"));
        assertEquals("23502", ex.getSQLState());
      }

      // Seed Table 1: 1,200 rows (600 optimizing + 600 maintenance, including 200 action_class IS
      // NULL).
      table1ExpectedOptIds = seedTable1Balanced(conn);
      // Seed Table 2: 6,400 rows (~91.7% maintenance: 533 optimizing + 5,867 maintenance).
      table2ExpectedOptIds = seedTable2MaintenanceHeavy(conn);
      session.commit(true);

      assertEquals(600, table1ExpectedOptIds.size());
      assertEquals(533, table2ExpectedOptIds.size());

      // Apply real 009 -> 010 upgrade script verbatim against the seeded database.
      runScript(conn, Resources.getResourceAsReader("derby/upgrade-unified-lifecycle-010.sql"));
      session.commit(true);

      assertEquals(REQUIRED_010_INDEXES, queryTableProcessIndexes(conn));

      TableProcessMapper mapper = session.getMapper(TableProcessMapper.class);

      // Post-upgrade: NULL external_process_identifier inserts cleanly.
      mapper.insertProcessWithActionClass(
          3L,
          90001L,
          null,
          ProcessStatus.PENDING,
          "FULL",
          "pending",
          "AMORO",
          0,
          10_000L,
          Map.of(),
          Map.of(),
          "REWRITE_DATA");
      session.commit(true);
      TableProcessMeta insertedNull = mapper.getProcessMeta(90001L);
      assertNotNull(insertedNull);
      assertNull(insertedNull.getExternalProcessIdentifier());
      assertNull(ExternalProcessIds.normalize(insertedNull.getExternalProcessIdentifier()));

      // Existing empty-string "" external_process_identifier rows are preserved and normalized
      // cleanly.
      TableProcessMeta preservedEmpty = mapper.getProcessMeta(4L);
      assertNotNull(preservedEmpty);
      assertEquals("", preservedEmpty.getExternalProcessIdentifier());
      assertNull(ExternalProcessIds.normalize(preservedEmpty.getExternalProcessIdentifier()));
      assertNull(preservedEmpty.normalizedExternalProcessIdentifier());
      Resolution emptyExternalResolution =
          ProcessChannelResolver.resolve(preservedEmpty, TableFormat.ICEBERG, null);
      assertEquals(ExecutionMode.EXTERNAL_ASYNC_ENGINE, emptyExternalResolution.getExecutionMode());
      assertEquals(Outcome.UNKNOWN_SUBMIT_HOLD, emptyExternalResolution.getOutcome());

      // Existing non-empty external_process_identifier resolves to TRACK_EXTERNAL.
      TableProcessMeta preservedPresent = mapper.getProcessMeta(8L);
      assertNotNull(preservedPresent);
      assertEquals("ext-8", preservedPresent.getExternalProcessIdentifier());
      assertEquals(
          "ext-8", ExternalProcessIds.normalize(preservedPresent.getExternalProcessIdentifier()));
      Resolution presentExternalResolution =
          ProcessChannelResolver.resolve(preservedPresent, TableFormat.ICEBERG, null);
      assertEquals(Outcome.TRACK_EXTERNAL, presentExternalResolution.getOutcome());

      // Verify exact counts, latestSuccessfulOptimizingProcess, and
      // selectTableMaxOptimizingProcessIds.
      assertEquals(600L, PageHelper.count(() -> mapper.listOptimizingProcessMeta(1L, null, null)));
      assertEquals(533L, PageHelper.count(() -> mapper.listOptimizingProcessMeta(2L, null, null)));

      // Both table 1 (pid 1200) and table 2 (pid 16400) have newer SUCCESS rows with
      // process_type='MAJOR' and action_class='EXPIRE_VERSIONS' that must be strictly excluded.
      long expectedLatestSuccess1 =
          table1ExpectedOptIds.stream().filter(pid -> pid % 5 == 0).findFirst().orElseThrow();
      long expectedLatestSuccess2 =
          table2ExpectedOptIds.stream().filter(pid -> pid % 4 == 0).findFirst().orElseThrow();
      assertEquals(
          expectedLatestSuccess1, mapper.latestSuccessfulOptimizingProcess(1L).getProcessId());
      assertEquals(
          expectedLatestSuccess2, mapper.latestSuccessfulOptimizingProcess(2L).getProcessId());

      assertEquals(
          Set.of(table1ExpectedOptIds.get(0), table2ExpectedOptIds.get(0)),
          new HashSet<>(mapper.selectTableMaxOptimizingProcessIds(List.of(1L, 2L))));

      // Update Derby table statistics and verify execution plans with SYSCS_RUNTIMESTATISTICS.
      Map<String, String> executionPlans = new LinkedHashMap<>();
      try (Statement stmt = conn.createStatement()) {
        stmt.execute("CALL SYSCS_UTIL.SYSCS_UPDATE_STATISTICS('APP', 'TABLE_PROCESS', NULL)");
        stmt.execute("CALL SYSCS_UTIL.SYSCS_SET_RUNTIMESTATISTICS(1)");
        stmt.execute("CALL SYSCS_UTIL.SYSCS_SET_STATISTICS_TIMING(1)");
        try {
          verifyHistoryPaginationAndPlans(
              session, mapper, stmt, 1L, table1ExpectedOptIds, executionPlans);
          verifyHistoryPaginationAndPlans(
              session, mapper, stmt, 2L, table2ExpectedOptIds, executionPlans);
        } finally {
          stmt.execute("CALL SYSCS_UTIL.SYSCS_SET_RUNTIMESTATISTICS(0)");
          stmt.execute("CALL SYSCS_UTIL.SYSCS_SET_STATISTICS_TIMING(0)");
        }
      } finally {
        session.rollback(true);
      }

      reporter.publishEntry(executionPlans);
      assertFalse(executionPlans.isEmpty());
    }
  }

  private static void verifyHistoryPaginationAndPlans(
      SqlSession session,
      TableProcessMapper mapper,
      Statement stmt,
      long tableId,
      List<Long> expectedOptIds,
      Map<String, String> plans)
      throws SQLException {
    // Clear MyBatis L1 session cache before each measured query so Derby always executes SQL.
    // 1. COUNT(*) query via PageHelper.count
    session.clearCache();
    long total = PageHelper.count(() -> mapper.listOptimizingProcessMeta(tableId, null, null));
    assertEquals(expectedOptIds.size(), total);
    String countPlan = captureRuntimePlan(stmt, "COUNT(");
    assertUsesTableProcessIndex(countPlan, "table=" + tableId + " COUNT(*)");
    plans.put("table-" + tableId + "-count", extractTableProcessScanLine(countPlan));

    // 2. Page-1 (OFFSET 0, LIMIT 20) and deep page (OFFSET 500, LIMIT 20)
    for (int offset : List.of(0, 500)) {
      for (boolean includeFailMessage : List.of(true, false)) {
        session.clearCache();
        try (Page<TableProcessMeta> page = PageHelper.offsetPage(offset, 20, true)) {
          List<TableProcessMeta> rows =
              includeFailMessage
                  ? mapper.listOptimizingProcessMeta(tableId, null, null)
                  : mapper.listOptimizingProcessMetaWithoutFailMessage(tableId, null, null);
          String pagePlan = captureRuntimePlan(stmt, "FETCH NEXT");
          assertUsesTableProcessIndex(
              pagePlan,
              "table="
                  + tableId
                  + " offset="
                  + offset
                  + " includeFailMessage="
                  + includeFailMessage);
          plans.put(
              "table-" + tableId + "-offset-" + offset + "-msg-" + includeFailMessage,
              extractTableProcessScanLine(pagePlan));

          assertEquals(expectedOptIds.size(), page.getTotal());
          assertEquals(20, rows.size());
          assertEquals(expectedOptIds.subList(offset, offset + 20), extractIds(rows));
          for (TableProcessMeta row : rows) {
            boolean success =
                tableId == 1L ? row.getProcessId() % 5 == 0 : row.getProcessId() % 4 == 0;
            String expectedFailMessage =
                includeFailMessage && !success ? "failure-" + row.getProcessId() : null;
            assertEquals(expectedFailMessage, row.getFailMessage());
          }
        }
      }
    }
  }

  private static String captureRuntimePlan(Statement stmt, String expectedSqlFragment)
      throws SQLException {
    try (ResultSet rs = stmt.executeQuery("VALUES SYSCS_UTIL.SYSCS_GET_RUNTIMESTATISTICS()")) {
      assertTrue(rs.next(), "Expected Derby runtime statistics output");
      String plan = rs.getString(1);
      assertNotNull(plan, "Runtime statistics plan should not be null");
      String upper = plan.toUpperCase(Locale.ROOT);
      assertTrue(upper.contains(expectedSqlFragment), () -> "Missing SQL fragment: " + plan);
      return upper;
    }
  }

  private static void assertUsesTableProcessIndex(String upperPlan, String label) {
    assertFalse(
        upperPlan.contains("TABLE SCAN RESULTSET FOR TABLE_PROCESS"),
        () -> label + " unexpectedly used a full table scan:\n" + upperPlan);
    assertTrue(
        upperPlan.contains("INDEX SCAN RESULTSET FOR TABLE_PROCESS")
            && (upperPlan.contains("IDX_TABLE_PROCESS_ID_DESC")
                || upperPlan.contains("IDX_TABLE_ACTION_CLASS_PROCESS")),
        () -> label + " did not use expected table_process index:\n" + upperPlan);
  }

  private static String extractTableProcessScanLine(String upperPlan) {
    return upperPlan
        .lines()
        .map(String::trim)
        .filter(line -> line.contains("SCAN RESULTSET FOR TABLE_PROCESS"))
        .findFirst()
        .orElseThrow(() -> new AssertionError("No TABLE_PROCESS scan line found:\n" + upperPlan));
  }

  /**
   * Seeds 1,200 rows for {@code table_id = 1}: 600 optimizing (odd IDs 1..1199) + 600 maintenance
   * (even IDs 2..1200), including exactly 200 legacy {@code action_class IS NULL} rows,
   * empty-string {@code ""} external identifiers, and row 1200 with {@code status='SUCCESS',
   * process_type='MAJOR', action_class='EXPIRE_VERSIONS'}.
   */
  private static List<Long> seedTable1Balanced(Connection conn) throws SQLException {
    List<Long> expectedOptIds = new ArrayList<>(600);
    String sql =
        "INSERT INTO table_process (table_id, process_id, external_process_identifier, status, "
            + "process_type, action_class, process_stage, execution_engine, retry_number, fail_message) "
            + "VALUES (?, ?, ?, ?, ?, ?, 'finished', ?, 0, ?)";
    try (PreparedStatement ps = conn.prepareStatement(sql)) {
      int optCount = 0;
      int maintCount = 0;
      for (int i = 1; i <= 1200; i++) {
        long pid = i;
        boolean isOptimizing = (i % 2) == 1;
        String processType;
        String actionClass;
        String engine;
        String status;
        if (isOptimizing) {
          if (optCount < 100) {
            actionClass = null;
            processType = OPTIMIZING_TYPES.get(optCount % OPTIMIZING_TYPES.size());
          } else {
            processType = OPTIMIZING_TYPES.get(optCount % OPTIMIZING_TYPES.size());
            actionClass = "BUILD_INDEX".equals(processType) ? "BUILD_INDEX" : "REWRITE_DATA";
          }
          engine = "AMORO";
          status = (pid % 5 == 0) ? "SUCCESS" : "FAILED";
          expectedOptIds.add(pid);
          optCount++;
        } else {
          if (maintCount < 100) {
            actionClass = null;
            processType = MAINTENANCE_TYPES.get(maintCount % MAINTENANCE_TYPES.size());
          } else if (i == 1200) {
            processType = "MAJOR";
            actionClass = "EXPIRE_VERSIONS";
          } else {
            processType =
                (maintCount % 5 == 0)
                    ? "MAJOR"
                    : MAINTENANCE_TYPES.get(maintCount % MAINTENANCE_TYPES.size());
            actionClass = MAINTENANCE_CLASSES.get(maintCount % MAINTENANCE_CLASSES.size());
          }
          engine = (i % 4 == 0) ? "sl-spark-http" : "local";
          status = (i == 1200 || pid % 4 == 0) ? "SUCCESS" : "FAILED";
          maintCount++;
        }

        String extId = (i % 8 == 4) ? "" : "ext-" + pid;
        String failMsg = "SUCCESS".equals(status) ? null : "failure-" + pid;

        ps.setLong(1, 1L);
        ps.setLong(2, pid);
        ps.setString(3, extId);
        ps.setString(4, status);
        ps.setString(5, processType);
        ps.setString(6, actionClass);
        ps.setString(7, engine);
        ps.setString(8, failMsg);
        ps.addBatch();
        if (i % 400 == 0) {
          ps.executeBatch();
        }
      }
      ps.executeBatch();
    }
    Collections.reverse(expectedOptIds);
    return expectedOptIds;
  }

  /**
   * Seeds 6,400 rows for {@code table_id = 2} (~91.7% maintenance: 533 optimizing + 5,867
   * maintenance), including legacy {@code action_class IS NULL} rows, empty-string {@code ""}
   * external identifiers, and highest row 16400 with {@code status='SUCCESS', process_type='MAJOR',
   * action_class='EXPIRE_VERSIONS'}.
   */
  private static List<Long> seedTable2MaintenanceHeavy(Connection conn) throws SQLException {
    List<Long> expectedOptIds = new ArrayList<>(533);
    String sql =
        "INSERT INTO table_process (table_id, process_id, external_process_identifier, status, "
            + "process_type, action_class, process_stage, execution_engine, retry_number, fail_message) "
            + "VALUES (?, ?, ?, ?, ?, ?, 'finished', 'AMORO', 0, ?)";
    try (PreparedStatement ps = conn.prepareStatement(sql)) {
      int optCount = 0;
      int maintCount = 0;
      for (int i = 1; i <= 6400; i++) {
        long pid = 10_000L + i;
        boolean isOptimizing = (i - 12) % 12 == 0;
        String processType;
        String actionClass;
        String status;
        if (isOptimizing) {
          if (optCount < 100) {
            actionClass = null;
            processType = OPTIMIZING_TYPES.get(optCount % OPTIMIZING_TYPES.size());
          } else {
            processType = OPTIMIZING_TYPES.get(optCount % OPTIMIZING_TYPES.size());
            actionClass = "BUILD_INDEX".equals(processType) ? "BUILD_INDEX" : "REWRITE_DATA";
          }
          status = (pid % 4 == 0) ? "SUCCESS" : "FAILED";
          expectedOptIds.add(pid);
          optCount++;
        } else {
          if (maintCount < 200) {
            actionClass = null;
            processType = MAINTENANCE_TYPES.get(maintCount % MAINTENANCE_TYPES.size());
          } else if (i == 6400) {
            processType = "MAJOR";
            actionClass = "EXPIRE_VERSIONS";
          } else {
            processType =
                (maintCount % 6 == 0)
                    ? "MAJOR"
                    : MAINTENANCE_TYPES.get(maintCount % MAINTENANCE_TYPES.size());
            actionClass = MAINTENANCE_CLASSES.get(maintCount % MAINTENANCE_CLASSES.size());
          }
          status = (i == 6400 || pid % 5 == 0) ? "SUCCESS" : "FAILED";
          maintCount++;
        }

        String extId = (i % 5 == 0) ? "" : "ext-" + pid;
        String failMsg = "SUCCESS".equals(status) ? null : "failure-" + pid;

        ps.setLong(1, 2L);
        ps.setLong(2, pid);
        ps.setString(3, extId);
        ps.setString(4, status);
        ps.setString(5, processType);
        ps.setString(6, actionClass);
        ps.setString(7, failMsg);
        ps.addBatch();
        if (i % 500 == 0 || i == 6400) {
          ps.executeBatch();
        }
      }
    }
    Collections.reverse(expectedOptIds);
    return expectedOptIds;
  }

  private static Set<String> queryTableProcessIndexes(Connection conn) throws SQLException {
    Set<String> indexes = new HashSet<>();
    try (Statement stmt = conn.createStatement();
        ResultSet rs =
            stmt.executeQuery(
                "SELECT c.conglomeratename "
                    + "FROM sys.sysconglomerates c "
                    + "JOIN sys.systables t ON c.tableid = t.tableid "
                    + "WHERE t.tablename = 'TABLE_PROCESS' AND c.isindex = true")) {
      while (rs.next()) {
        indexes.add(rs.getString(1));
      }
    }
    indexes.retainAll(REQUIRED_010_INDEXES);
    return indexes;
  }

  private static List<Long> extractIds(List<TableProcessMeta> rows) {
    return rows.stream().map(TableProcessMeta::getProcessId).collect(Collectors.toList());
  }

  private IsolatedDerbyDb openDatabase(Reader ddlScript) throws Exception {
    IsolatedDerbyDb db = new IsolatedDerbyDb();
    openDatabases.add(db);
    db.initialize(ddlScript);
    return db;
  }

  private static void runScript(Connection connection, Reader scriptReader) throws Exception {
    try (Reader reader = scriptReader) {
      ScriptRunner runner = new ScriptRunner(connection);
      runner.setStopOnError(true);
      runner.setLogWriter(null);
      runner.setErrorLogWriter(null);
      runner.runScript(reader);
    }
  }

  private static final class IsolatedDerbyDb implements AutoCloseable {
    private final String url = "jdbc:derby:memory:lifecycle_upgrade_" + UUID.randomUUID();
    private final SqlSessionFactoryProvider provider = new SqlSessionFactoryProvider();
    private boolean created;

    void initialize(Reader ddlScript) throws Exception {
      UnpooledDataSource dataSource =
          new UnpooledDataSource(
              "org.apache.derby.jdbc.EmbeddedDriver", url + ";create=true", null, null);
      try (Connection connection = dataSource.getConnection()) {
        created = true;
        runScript(connection, ddlScript);
      }
      provider.init(dataSource);
    }

    SqlSession openSession(boolean autoCommit) {
      return provider.get().openSession(autoCommit);
    }

    @Override
    public void close() {
      if (!created) {
        return;
      }
      // Derby signals a successful in-memory database drop with SQLState 08006.
      SQLException dropped =
          assertThrows(SQLException.class, () -> DriverManager.getConnection(url + ";drop=true"));
      assertEquals("08006", dropped.getSQLState(), dropped::getMessage);
    }
  }
}
