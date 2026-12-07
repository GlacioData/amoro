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

package org.apache.amoro.server.optimizing;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import org.apache.amoro.AmoroTable;
import org.apache.amoro.ServerTableIdentifier;
import org.apache.amoro.TableFormat;
import org.apache.amoro.api.OptimizingTaskId;
import org.apache.amoro.api.OptimizingTaskResult;
import org.apache.amoro.config.Configurations;
import org.apache.amoro.controlplane.spi.TableActionClass;
import org.apache.amoro.controlplane.spi.TableVersionStamp;
import org.apache.amoro.controlplane.spi.VersionPin;
import org.apache.amoro.formats.iceberg.maintainer.IcebergTableMaintainer;
import org.apache.amoro.maintainer.OptimizingInfo;
import org.apache.amoro.optimizing.MetricsSummary;
import org.apache.amoro.optimizing.RewriteStageTask;
import org.apache.amoro.process.ProcessStatus;
import org.apache.amoro.server.controlplane.persistence.VersionPinStore;
import org.apache.amoro.server.dashboard.model.TableOptimizingInfo;
import org.apache.amoro.server.optimizing.maintainer.DefaultTableMaintainerContext;
import org.apache.amoro.server.persistence.NestedSqlSession;
import org.apache.amoro.server.persistence.SqlSessionFactoryProvider;
import org.apache.amoro.server.persistence.TableRuntimeMeta;
import org.apache.amoro.server.persistence.mapper.OptimizingProcessMapper;
import org.apache.amoro.server.persistence.mapper.TableMetaMapper;
import org.apache.amoro.server.persistence.mapper.TableProcessMapper;
import org.apache.amoro.server.persistence.mapper.TableRuntimeMapper;
import org.apache.amoro.server.resource.OptimizerThread;
import org.apache.amoro.server.table.DefaultTableManager;
import org.apache.amoro.server.table.DefaultTableRuntime;
import org.apache.amoro.server.table.DerbyPersistence;
import org.apache.amoro.server.table.TableOptimizingQuery;
import org.apache.amoro.table.TableIdentifier;
import org.apache.amoro.table.TableRuntimeStore;
import org.apache.amoro.table.TableSummary;
import org.apache.ibatis.session.SqlSession;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.Table;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Modifier;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.ReentrantLock;

class TestLegacySafetyFixes {
  private static final DerbyFixture DERBY = new DerbyFixture();

  @AfterEach
  void clean() {
    DERBY.clean();
  }

  @Test
  void disposeClosesTheOptimizingProcessOutsideTheTableLock() {
    TableRuntimeStore store = mock(TableRuntimeStore.class);
    when(store.getTableIdentifier())
        .thenReturn(ServerTableIdentifier.of(1L, "test", "db", "dispose", TableFormat.ICEBERG));
    ReentrantLock tableLock = new ReentrantLock();
    doAnswer(
            invocation -> {
              tableLock.lock();
              try {
                invocation.<Runnable>getArgument(0).run();
              } finally {
                tableLock.unlock();
              }
              return null;
            })
        .when(store)
        .synchronizedInvoke(any(Runnable.class));
    OptimizingProcess process = mock(OptimizingProcess.class);
    doAnswer(
            invocation -> {
              assertFalse(tableLock.isHeldByCurrentThread());
              return null;
            })
        .when(process)
        .close(false);

    DefaultTableRuntime runtime = new RuntimeWithProcess(store, process);
    runtime.dispose();

    verify(process).close(false);
    verify(store).dispose();
  }

  @Test
  void snapshotExpirationProtectsPlanningAndCommittedPins() {
    DefaultTableRuntime runtime = mock(DefaultTableRuntime.class);
    long tableId = 31L;
    when(runtime.getTableIdentifier())
        .thenReturn(ServerTableIdentifier.of(tableId, "test", "db", "pins", TableFormat.ICEBERG));

    OptimizingInfo legacy = new DefaultTableMaintainerContext(runtime).getOptimizingInfo();
    when(runtime.getOptimizingStatus()).thenReturn(OptimizingStatus.COMMITTING);
    assertEquals(Long.MAX_VALUE, legacy.getTargetSnapshotId());

    when(runtime.getOptimizingStatus()).thenReturn(OptimizingStatus.PLANNING);
    when(runtime.getCurrentSnapshotId()).thenReturn(45L);
    assertTrue(legacy.isProcessing());
    assertEquals(45L, legacy.getTargetSnapshotId());

    VersionPinStore pins = new VersionPinStore();
    pins.addPin(
        tableId,
        VersionPin.of(
            11L, TableActionClass.REWRITE_DATA, TableVersionStamp.DEFAULT_DOMAIN, 900L, 100L, 1L));
    pins.addPin(
        tableId,
        VersionPin.of(
            12L, TableActionClass.BUILD_INDEX, TableVersionStamp.DEFAULT_DOMAIN, 100L, 200L, 2L));
    AmoroTable<?> amoroTable = mock(AmoroTable.class);
    Table iceberg = mock(Table.class);
    doReturn(amoroTable).when(runtime).loadTable();
    doReturn(iceberg).when(amoroTable).originalTable();
    stubSnapshot(iceberg, 900L, 100L);
    stubSnapshot(iceberg, 100L, 200L);
    stubSnapshot(iceberg, 45L, 300L);
    DefaultTableMaintainerContext pinnedContext = new DefaultTableMaintainerContext(runtime, pins);
    OptimizingInfo pinned = pinnedContext.getOptimizingInfo();
    IcebergTableMaintainer maintainer =
        new IcebergTableMaintainer(
            iceberg, TableIdentifier.of("test", "db", "pins"), pinnedContext);

    assertEquals(new HashSet<>(Arrays.asList(900L, 100L)), pinnedContext.getPinnedVersionIds());
    when(runtime.getOptimizingStatus()).thenReturn(OptimizingStatus.PLANNING);
    assertTrue(pinned.isProcessing());
    assertEquals(45L, pinned.getTargetSnapshotId());
    assertEquals(100L, maintainer.fetchOptimizingPlanSnapshotTime(iceberg));

    // Snapshot IDs are opaque. The oldest pin is the one with the earliest retention order.
    for (OptimizingStatus status :
        new OptimizingStatus[] {OptimizingStatus.MINOR_OPTIMIZING, OptimizingStatus.COMMITTING}) {
      when(runtime.getOptimizingStatus()).thenReturn(status);
      assertTrue(pinned.isProcessing());
      assertEquals(900L, pinned.getTargetSnapshotId());
      assertEquals(100L, maintainer.fetchOptimizingPlanSnapshotTime(iceberg));
    }
  }

  private static void stubSnapshot(Table table, long id, long timestamp) {
    Snapshot snapshot = mock(Snapshot.class);
    when(snapshot.snapshotId()).thenReturn(id);
    when(snapshot.timestampMillis()).thenReturn(timestamp);
    when(table.snapshot(id)).thenReturn(snapshot);
  }

  @Test
  void completionPublishesClearedOwnershipOnlyAfterTheOuterCommit() {
    TaskRuntime<RewriteStageTask> task = createAckedTask(21L, 9L);
    OptimizerThread optimizer = optimizer();
    AtomicBoolean callbackObserved = new AtomicBoolean();
    task.getCompletedFuture()
        .whenCompleted(
            () -> {
              assertFalse(NestedSqlSession.hasActiveSession());
              assertNull(task.getToken());
              assertEquals(-1, task.getThreadId());
              try (SqlSession session = openSession()) {
                assertEquals(
                    TaskRuntime.Status.FAILED,
                    session
                        .getMapper(OptimizingProcessMapper.class)
                        .selectOptimizeTaskMeta(21L, 9L, 1)
                        .getStatus());
              }
              callbackObserved.set(true);
            });
    try (NestedSqlSession session = NestedSqlSession.openSession(this::openSession)) {
      task.complete(optimizer, failedResult(task));
      assertFalse(task.getCompletedFuture().isDone());
      assertFalse(callbackObserved.get());
      session.commit();
    }
    assertTrue(task.getCompletedFuture().isDone());
    assertTrue(callbackObserved.get());
  }

  @Test
  void rollbackDoesNotSignalTaskCompletion() {
    TaskRuntime<RewriteStageTask> task = createAckedTask(22L, 10L);
    try (NestedSqlSession session = NestedSqlSession.openSession(this::openSession)) {
      task.complete(optimizer(), failedResult(task));
      session.rollback();
    }
    assertFalse(task.getCompletedFuture().isDone());
    assertEquals(TaskRuntime.Status.ACKED, task.getStatus());
    assertEquals("test-optimizer", task.getToken());
    assertEquals(3, task.getThreadId());
    try (SqlSession session = openSession()) {
      assertEquals(
          TaskRuntime.Status.ACKED,
          session
              .getMapper(OptimizingProcessMapper.class)
              .selectOptimizeTaskMeta(22L, 10L, 1)
              .getStatus());
    }
    task.complete(optimizer(), failedResult(task));
    assertTrue(task.getCompletedFuture().isDone());
  }

  @Test
  void mutableTaskFieldsAreVolatile() throws ReflectiveOperationException {
    for (String name :
        new String[] {
          "status",
          "runTimes",
          "startTime",
          "endTime",
          "costTime",
          "token",
          "threadId",
          "failReason"
        }) {
      assertTrue(
          Modifier.isVolatile(TaskRuntime.class.getDeclaredField(name).getModifiers()), name);
    }
  }

  @Test
  void overviewReadsOnlyOptimizingProcessHistory() {
    long legacy = insertOverviewTable("legacy");
    long index = insertOverviewTable("index");
    try (SqlSession session = openSession()) {
      insertProcessWithTask(session, legacy, 101L, "MINOR", null, 3);
      insertProcessWithTask(session, legacy, 102L, "MAJOR", "EXPIRE_VERSIONS", 99);
      insertProcessWithTask(session, legacy, 103L, "SYNC_METADATA", null, 98);
      insertProcessWithTask(session, index, 104L, "BUILD_VECTOR_INDEX", "BUILD_INDEX", 7);
      insertProcessWithTask(session, index, 105L, "SYNC_METADATA", "SYNC_METADATA", 97);
      session.commit();
    }
    DefaultTableManager manager = new DefaultTableManager(new Configurations(), null);
    List<TableOptimizingInfo> overview =
        manager
            .queryTableOptimizingInfo(
                TableOptimizingQuery.builder(10, 0).optimizerGroup("legacy-safety-tests").build())
            .getLeft();
    assertEquals(2, overview.size());
    for (TableOptimizingInfo info : overview) {
      assertEquals(info.getTableIdentifier().getId() == legacy ? 3L : 7L, info.getFileCount());
    }
  }

  private TaskRuntime<RewriteStageTask> createAckedTask(long tableId, long processId) {
    TaskRuntime<RewriteStageTask> task =
        new TaskRuntime<>(new OptimizingTaskId(processId, 1), descriptor(tableId, 1));
    try (SqlSession session = openSession()) {
      session
          .getMapper(OptimizingProcessMapper.class)
          .insertTaskRuntimes(Collections.singletonList(task));
      session.commit();
    }
    task.schedule(optimizer());
    task.ack(optimizer());
    return task;
  }

  private static OptimizerThread optimizer() {
    return new OptimizerThread(3, null) {
      @Override
      public String getToken() {
        return "test-optimizer";
      }
    };
  }

  private static OptimizingTaskResult failedResult(TaskRuntime<?> task) {
    OptimizingTaskResult result = new OptimizingTaskResult(task.getTaskId(), 3);
    result.setErrorMessage("injected failure");
    return result;
  }

  private long insertOverviewTable(String name) {
    try (SqlSession session = openSession()) {
      ServerTableIdentifier id = ServerTableIdentifier.of("test", "db", name, TableFormat.ICEBERG);
      session.getMapper(TableMetaMapper.class).insertTable(id);
      TableRuntimeMeta runtime = new TableRuntimeMeta();
      runtime.setTableId(id.getId());
      runtime.setGroupName("legacy-safety-tests");
      runtime.setStatusCode(OptimizingStatus.MINOR_OPTIMIZING.getCode());
      runtime.setTableConfig(Collections.emptyMap());
      runtime.setTableSummary(new TableSummary());
      session.getMapper(TableRuntimeMapper.class).insertRuntime(runtime);
      session.commit();
      return id.getId();
    }
  }

  private static void insertProcessWithTask(
      SqlSession session, long tableId, long id, String type, String actionClass, int fileCount) {
    session
        .getMapper(TableProcessMapper.class)
        .insertProcessWithActionClass(
            tableId,
            id,
            "",
            ProcessStatus.RUNNING,
            type,
            "",
            "AMS",
            0,
            System.currentTimeMillis(),
            Collections.emptyMap(),
            Collections.emptyMap(),
            actionClass);
    session
        .getMapper(OptimizingProcessMapper.class)
        .insertTaskRuntimes(
            Collections.singletonList(
                new TaskRuntime<>(new OptimizingTaskId(id, 1), descriptor(tableId, fileCount))));
  }

  private static RewriteStageTask descriptor(long tableId, int fileCount) {
    return new RewriteStageTask(tableId, "", null, Collections.emptyMap()) {
      @Override
      public MetricsSummary getSummary() {
        return MetricsSummary.fromPaimonStats(fileCount, 100L, 0, 0L);
      }
    };
  }

  private SqlSession openSession() {
    return SqlSessionFactoryProvider.getInstance().get().openSession();
  }

  private static final class DerbyFixture extends DerbyPersistence {
    void clean() {
      after();
    }
  }

  private static final class RuntimeWithProcess extends DefaultTableRuntime {
    private RuntimeWithProcess(TableRuntimeStore store, OptimizingProcess process) {
      super(store, () -> null);
      optimizingProcess = process;
    }
  }
}
