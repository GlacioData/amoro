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

package org.apache.amoro.server.scheduler.inline;

import org.apache.amoro.ServerTableIdentifier;
import org.apache.amoro.TableFormat;
import org.apache.amoro.process.ProcessStatus;
import org.apache.amoro.server.persistence.NestedSqlSession;
import org.apache.amoro.server.persistence.PersistentBase;
import org.apache.amoro.server.persistence.SqlSessionFactoryProvider;
import org.apache.amoro.server.persistence.mapper.OptimizingProcessMapper;
import org.apache.amoro.server.persistence.mapper.TableProcessMapper;
import org.apache.amoro.server.process.ActionCoordinatorScheduler;
import org.apache.amoro.server.process.TableProcessMeta;
import org.apache.amoro.server.table.DefaultTableRuntime;
import org.apache.amoro.server.table.DerbyPersistence;
import org.apache.amoro.server.table.TableService;
import org.apache.amoro.utils.SnowflakeIdGenerator;
import org.apache.ibatis.session.SqlSession;
import org.apache.ibatis.session.TransactionIsolationLevel;
import org.junit.Assert;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Duration;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Collectors;

public class TestProcessDataExpiringExecutor {

  private static final long TABLE_ID = 40_001L;
  private static final ServerTableIdentifier TABLE_IDENTIFIER =
      ServerTableIdentifier.of(
          TABLE_ID, "test_catalog", "test_db", "test_table_expiring", TableFormat.MIXED_ICEBERG);

  private final Persistency persistency = new Persistency();
  private DefaultTableRuntime tableRuntime;
  private TableService tableService;

  @BeforeAll
  static void initializeDerby() {
    new DerbyPersistence();
  }

  @AfterEach
  void clean() {
    persistency.cleanAll(TABLE_ID);
  }

  @Test
  void optimizingExpiryDeletesTerminalParentsAndPreservesEveryActiveChild() throws SQLException {
    long old = System.currentTimeMillis() - Duration.ofDays(45).toMillis();
    long first = SnowflakeIdGenerator.getMinSnowflakeId(old) + 1;
    List<ProcessStatus> terminal =
        Arrays.asList(
            ProcessStatus.SUCCESS,
            ProcessStatus.FAILED,
            ProcessStatus.CLOSED,
            ProcessStatus.CANCELED,
            ProcessStatus.KILLED);
    for (int i = 0; i < terminal.size(); i++) {
      persistency.insertProcess(
          TABLE_ID,
          first + i,
          terminal.get(i),
          old,
          ActionCoordinatorScheduler.PROCESS_MAX_RETRY_NUMBER);
    }
    long oldestActive = first + terminal.size();
    List<ProcessStatus> active =
        Arrays.asList(
            ProcessStatus.RUNNING,
            ProcessStatus.SUBMITTED,
            ProcessStatus.PENDING,
            ProcessStatus.CANCELING);
    for (int i = 0; i < active.size(); i++) {
      persistency.insertProcess(TABLE_ID, oldestActive + i, active.get(i), old);
    }

    long laterTerminal = oldestActive + active.size();
    long retryableFailure = laterTerminal + 1;
    persistency.insertProcess(TABLE_ID, retryableFailure, ProcessStatus.FAILED, old, 2);
    persistency.insertProcess(TABLE_ID, laterTerminal, ProcessStatus.SUCCESS, old);
    for (long id = first; id <= retryableFailure; id++) {
      persistency.insertChildren(TABLE_ID, id);
    }

    ProcessDataExpiringExecutor executor =
        new ProcessDataExpiringExecutor(
            tableService, Duration.ofDays(30), Duration.ofHours(1), Duration.ofDays(7));
    executor.execute(tableRuntime);

    List<ProcessStatus> remaining =
        persistency.listProcesses(TABLE_ID).stream()
            .map(TableProcessMeta::getStatus)
            .collect(Collectors.toList());
    Assert.assertEquals(active.size() + 1, remaining.size());
    Assert.assertTrue(remaining.contains(ProcessStatus.FAILED));
    Assert.assertTrue(remaining.containsAll(active));
    for (String children :
        Arrays.asList("optimizing_process_state", "task_runtime", "optimizing_task_quota")) {
      Assert.assertEquals(0, persistency.childCount(children, first));
      for (long id = oldestActive; id < laterTerminal; id++) {
        Assert.assertEquals(children + " process " + id, 1, persistency.childCount(children, id));
      }
      Assert.assertEquals(0, persistency.childCount(children, laterTerminal));
      Assert.assertEquals(1, persistency.childCount(children, retryableFailure));
    }
  }

  @Test
  void concurrentLateCommitWithAnOlderIdRetainsEveryRunningChild() throws Exception {
    long old = System.currentTimeMillis() - Duration.ofDays(45).toMillis();
    long running = SnowflakeIdGenerator.getMinSnowflakeId(old) + 1;
    long terminal = running + 1;
    persistency.insertProcess(TABLE_ID, terminal, ProcessStatus.SUCCESS, old);
    persistency.insertChildren(TABLE_ID, terminal);
    ExecutorService writer = Executors.newSingleThreadExecutor();
    AtomicBoolean observedChildDeletion = new AtomicBoolean();
    try {
      SqlSession jdbc =
          SqlSessionFactoryProvider.getInstance()
              .get()
              .openSession(TransactionIsolationLevel.READ_COMMITTED);
      SqlSession instrumented = Mockito.spy(jdbc);
      OptimizingProcessMapper delegate = jdbc.getMapper(OptimizingProcessMapper.class);
      OptimizingProcessMapper mapper =
          Mockito.mock(
              OptimizingProcessMapper.class,
              invocation -> {
                if (invocation.getMethod().getName().startsWith("delete")
                    && observedChildDeletion.compareAndSet(false, true)) {
                  writer
                      .submit(
                          () -> {
                            persistency.commitRunningProcessWithChildren(TABLE_ID, running, old);
                            return null;
                          })
                      .get(5, TimeUnit.SECONDS);
                }
                return invocation.getMethod().invoke(delegate, invocation.getArguments());
              });
      Mockito.doReturn(mapper).when(instrumented).getMapper(OptimizingProcessMapper.class);
      try (NestedSqlSession outer = NestedSqlSession.openSession(() -> instrumented)) {
        new ProcessDataExpiringExecutor(
                tableService, Duration.ofDays(30), Duration.ofHours(1), Duration.ofDays(7))
            .execute(tableRuntime);
        outer.commit();
      }
      Assert.assertTrue(observedChildDeletion.get());
      Assert.assertEquals(
          Collections.singletonList(ProcessStatus.RUNNING),
          persistency.listProcesses(TABLE_ID).stream()
              .map(TableProcessMeta::getStatus)
              .collect(Collectors.toList()));
      for (String child :
          Arrays.asList("optimizing_process_state", "task_runtime", "optimizing_task_quota")) {
        Assert.assertEquals(child, 1, persistency.childCount(child, running));
        Assert.assertEquals(child, 0, persistency.childCount(child, terminal));
      }
    } finally {
      writer.shutdownNow();
      Assert.assertTrue(writer.awaitTermination(5, TimeUnit.SECONDS));
    }
  }

  @BeforeEach
  public void mock() {
    tableRuntime = Mockito.mock(DefaultTableRuntime.class);
    tableService = Mockito.mock(TableService.class);
    Mockito.when(tableRuntime.getTableIdentifier()).thenReturn(TABLE_IDENTIFIER);
    // Clean up any leftover data
    persistency.cleanAll(TABLE_ID);
  }

  @Test
  public void testProcessHistoryExpiringWhenShorterThanKeepTime() {
    // optimizingKeepTime=30d, processKeepTime=7d
    Duration optimizingKeepTime = Duration.ofDays(30);
    Duration expireInterval = Duration.ofHours(1);
    Duration processKeepTime = Duration.ofDays(7);

    long now = System.currentTimeMillis();

    // Insert a terminal (SUCCESS) process at 10 days ago - should be deleted by processKeepTime
    long tenDaysAgo = now - Duration.ofDays(10).toMillis();
    long processId10d = SnowflakeIdGenerator.getMinSnowflakeId(tenDaysAgo) + 1;
    persistency.insertProcess(TABLE_ID, processId10d, ProcessStatus.SUCCESS, tenDaysAgo);

    // Insert a terminal (SUCCESS) process at 3 days ago - should be kept (within processKeepTime)
    long threeDaysAgo = now - Duration.ofDays(3).toMillis();
    long processId3d = SnowflakeIdGenerator.getMinSnowflakeId(threeDaysAgo) + 1;
    persistency.insertProcess(TABLE_ID, processId3d, ProcessStatus.SUCCESS, threeDaysAgo);

    Assert.assertEquals(2, persistency.listProcesses(TABLE_ID).size());

    ProcessDataExpiringExecutor executor =
        new ProcessDataExpiringExecutor(
            tableService, optimizingKeepTime, expireInterval, processKeepTime);
    executor.execute(tableRuntime);

    List<TableProcessMeta> remaining = persistency.listProcesses(TABLE_ID);
    Assert.assertEquals(1, remaining.size());
    Assert.assertEquals(processId3d, remaining.get(0).getProcessId());
  }

  @Test
  void shorterHistoryRetentionPreservesTheIdsNeededToExpireOptimizingData() throws Exception {
    long old = System.currentTimeMillis() - Duration.ofDays(10).toMillis();
    long id = SnowflakeIdGenerator.getMinSnowflakeId(old) + 1;
    persistency.insertProcess(TABLE_ID, id, ProcessStatus.SUCCESS, old);
    persistency.insertChildren(TABLE_ID, id);

    new ProcessDataExpiringExecutor(
            tableService, Duration.ofDays(30), Duration.ofHours(1), Duration.ofDays(7))
        .execute(tableRuntime);
    List<TableProcessMeta> retained = persistency.listProcesses(TABLE_ID);
    Assert.assertEquals(1, retained.size());
    Assert.assertEquals(id, retained.get(0).getProcessId());
    Assert.assertEquals(1, persistency.childCount("task_runtime", id));

    new ProcessDataExpiringExecutor(
            tableService, Duration.ofDays(7), Duration.ofHours(1), Duration.ofDays(7))
        .execute(tableRuntime);
    Assert.assertTrue(persistency.listProcesses(TABLE_ID).isEmpty());
    Assert.assertEquals(0, persistency.childCount("task_runtime", id));
  }

  @Test
  public void testProcessHistoryNotExpiringWhenEqualToKeepTime() {
    // When processKeepTime >= optimizingKeepTime, the extra process cleanup should not trigger
    Duration optimizingKeepTime = Duration.ofDays(7);
    Duration expireInterval = Duration.ofHours(1);
    Duration processKeepTime = Duration.ofDays(7);

    long now = System.currentTimeMillis();

    // Insert a terminal process at 5 days ago - within both optimizingKeepTime and processKeepTime
    long fiveDaysAgo = now - Duration.ofDays(5).toMillis();
    long processId5d = SnowflakeIdGenerator.getMinSnowflakeId(fiveDaysAgo) + 1;
    persistency.insertProcess(TABLE_ID, processId5d, ProcessStatus.SUCCESS, fiveDaysAgo);

    Assert.assertEquals(1, persistency.listProcesses(TABLE_ID).size());

    ProcessDataExpiringExecutor executor =
        new ProcessDataExpiringExecutor(
            tableService, optimizingKeepTime, expireInterval, processKeepTime);
    executor.execute(tableRuntime);

    // The process should still exist - not expired by either mechanism
    Assert.assertEquals(1, persistency.listProcesses(TABLE_ID).size());
  }

  @Test
  public void testDeleteExpiredProcessesSkipsActiveStatuses() {
    // optimizingKeepTime=30d, processKeepTime=7d
    Duration optimizingKeepTime = Duration.ofDays(30);
    Duration expireInterval = Duration.ofHours(1);
    Duration processKeepTime = Duration.ofDays(7);

    long now = System.currentTimeMillis();
    long tenDaysAgo = now - Duration.ofDays(10).toMillis();

    // Insert active-status processes at 10 days ago - should NOT be deleted
    long pidRunning = SnowflakeIdGenerator.getMinSnowflakeId(tenDaysAgo) + 1;
    persistency.insertProcess(TABLE_ID, pidRunning, ProcessStatus.RUNNING, tenDaysAgo);

    long pidSubmitted = SnowflakeIdGenerator.getMinSnowflakeId(tenDaysAgo) + 2;
    persistency.insertProcess(TABLE_ID, pidSubmitted, ProcessStatus.SUBMITTED, tenDaysAgo);

    long pidPending = SnowflakeIdGenerator.getMinSnowflakeId(tenDaysAgo) + 3;
    persistency.insertProcess(TABLE_ID, pidPending, ProcessStatus.PENDING, tenDaysAgo);

    long pidCanceling = SnowflakeIdGenerator.getMinSnowflakeId(tenDaysAgo) + 4;
    persistency.insertProcess(TABLE_ID, pidCanceling, ProcessStatus.CANCELING, tenDaysAgo);

    // Insert a terminal process at 10 days ago - SHOULD be deleted
    long pidSuccess = SnowflakeIdGenerator.getMinSnowflakeId(tenDaysAgo) + 5;
    persistency.insertProcess(TABLE_ID, pidSuccess, ProcessStatus.SUCCESS, tenDaysAgo);

    long pidFailed = SnowflakeIdGenerator.getMinSnowflakeId(tenDaysAgo) + 6;
    persistency.insertProcess(
        TABLE_ID,
        pidFailed,
        ProcessStatus.FAILED,
        tenDaysAgo,
        ActionCoordinatorScheduler.PROCESS_MAX_RETRY_NUMBER);

    Assert.assertEquals(6, persistency.listProcesses(TABLE_ID).size());

    ProcessDataExpiringExecutor executor =
        new ProcessDataExpiringExecutor(
            tableService, optimizingKeepTime, expireInterval, processKeepTime);
    executor.execute(tableRuntime);

    List<TableProcessMeta> remaining = persistency.listProcesses(TABLE_ID);
    // Active statuses (RUNNING, SUBMITTED, PENDING, CANCELING) should survive
    Assert.assertEquals(4, remaining.size());
    for (TableProcessMeta meta : remaining) {
      Assert.assertTrue(
          "Expected active status but got: " + meta.getStatus(),
          meta.getStatus() == ProcessStatus.RUNNING
              || meta.getStatus() == ProcessStatus.SUBMITTED
              || meta.getStatus() == ProcessStatus.PENDING
              || meta.getStatus() == ProcessStatus.CANCELING);
    }
  }

  private static class Persistency extends PersistentBase {

    public void insertProcess(long tableId, long processId, ProcessStatus status, long createTime) {
      insertProcess(tableId, processId, status, createTime, 0);
    }

    void insertProcess(
        long tableId, long processId, ProcessStatus status, long createTime, int retries) {
      doAs(
          TableProcessMapper.class,
          mapper -> insertProcess(mapper, tableId, processId, status, createTime, retries));
    }

    private void insertProcess(
        TableProcessMapper mapper,
        long tableId,
        long processId,
        ProcessStatus status,
        long createTime,
        int retries) {
      mapper.insertProcess(
          tableId,
          processId,
          "",
          status,
          "TEST",
          status.name(),
          "LOCAL",
          retries,
          createTime,
          Collections.emptyMap(),
          Collections.emptyMap());
    }

    public List<TableProcessMeta> listProcesses(long tableId) {
      return getAs(TableProcessMapper.class, mapper -> mapper.listProcessMeta(tableId, null, null));
    }

    void commitRunningProcessWithChildren(long tableId, long processId, long createTime)
        throws SQLException {
      try (SqlSession session =
          SqlSessionFactoryProvider.getInstance()
              .get()
              .openSession(TransactionIsolationLevel.READ_COMMITTED)) {
        insertProcess(
            session.getMapper(TableProcessMapper.class),
            tableId,
            processId,
            ProcessStatus.RUNNING,
            createTime,
            0);
        insertChildren(session, tableId, processId);
        session.commit(true);
      }
    }

    void insertChildren(long tableId, long processId) throws SQLException {
      try (SqlSession session = SqlSessionFactoryProvider.getInstance().get().openSession(true)) {
        insertChildren(session, tableId, processId);
      }
    }

    private void insertChildren(SqlSession session, long tableId, long processId)
        throws SQLException {
      session
          .getMapper(OptimizingProcessMapper.class)
          .insertInternalProcessState(
              tableId, processId, 0, 0, Collections.emptyMap(), Collections.emptyMap());
      for (String children : Arrays.asList("task_runtime", "optimizing_task_quota")) {
        try (PreparedStatement insert =
            session
                .getConnection()
                .prepareStatement(
                    "INSERT INTO "
                        + children
                        + " (table_id, process_id, task_id) VALUES (?, ?, 0)")) {
          insert.setLong(1, tableId);
          insert.setLong(2, processId);
          insert.executeUpdate();
        }
      }
    }

    int childCount(String children, long processId) throws SQLException {
      try (SqlSession session = SqlSessionFactoryProvider.getInstance().get().openSession(true);
          PreparedStatement query =
              session
                  .getConnection()
                  .prepareStatement("SELECT COUNT(*) FROM " + children + " WHERE process_id = ?")) {
        query.setLong(1, processId);
        try (ResultSet rows = query.executeQuery()) {
          Assert.assertTrue(rows.next());
          return rows.getInt(1);
        }
      }
    }

    public void cleanAll(long tableId) {
      doAs(TableProcessMapper.class, mapper -> mapper.deleteBefore(tableId, Long.MAX_VALUE));
      doAs(
          OptimizingProcessMapper.class,
          mapper -> {
            mapper.deleteProcessStateBefore(tableId, Long.MAX_VALUE);
            mapper.deleteTaskRuntimesBefore(tableId, Long.MAX_VALUE);
            mapper.deleteOptimizingQuotaBefore(tableId, Long.MAX_VALUE);
          });
    }
  }
}
