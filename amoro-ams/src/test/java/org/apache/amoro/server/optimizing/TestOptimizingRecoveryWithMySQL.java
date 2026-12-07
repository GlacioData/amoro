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

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.gson.Gson;
import org.apache.amoro.AmoroTable;
import org.apache.amoro.ServerTableIdentifier;
import org.apache.amoro.TableFormat;
import org.apache.amoro.api.OptimizingTaskId;
import org.apache.amoro.api.OptimizingTaskResult;
import org.apache.amoro.config.Configurations;
import org.apache.amoro.controlplane.spi.CapabilityTag;
import org.apache.amoro.controlplane.spi.FormatLifecyclePlugin;
import org.apache.amoro.controlplane.spi.LegacyProcessFactoryBridge;
import org.apache.amoro.exception.PersistenceException;
import org.apache.amoro.exception.RuntimeStateConflictException;
import org.apache.amoro.formats.iceberg.process.IcebergProcessFactory;
import org.apache.amoro.formats.paimon.PaimonTable;
import org.apache.amoro.formats.paimon.optimizing.PaimonCompactionExecutorFactory;
import org.apache.amoro.formats.paimon.optimizing.PaimonCompactionInput;
import org.apache.amoro.formats.paimon.optimizing.PaimonCompactionOutput;
import org.apache.amoro.formats.paimon.optimizing.PaimonCompactionTask;
import org.apache.amoro.formats.paimon.optimizing.primary.PaimonPrimaryKeyCommitTestSupport;
import org.apache.amoro.formats.paimon.optimizing.primary.PaimonPrimaryKeyCompactionTask;
import org.apache.amoro.formats.paimon.process.PaimonProcessFactory;
import org.apache.amoro.optimizing.BaseOptimizingInput;
import org.apache.amoro.optimizing.OptimizingType;
import org.apache.amoro.optimizing.RewriteFilesInput;
import org.apache.amoro.optimizing.RewriteFilesOutput;
import org.apache.amoro.optimizing.TableOptimizingCommitter;
import org.apache.amoro.optimizing.TableOptimizingCommitter.CommitMode;
import org.apache.amoro.optimizing.TaskProperties;
import org.apache.amoro.process.ProcessFactory;
import org.apache.amoro.process.ProcessStatus;
import org.apache.amoro.process.StagedTaskDescriptor;
import org.apache.amoro.server.AmoroManagementConf;
import org.apache.amoro.server.controlplane.commit.FencedCommitCoordinator;
import org.apache.amoro.server.controlplane.dispatch.TaskTimeoutReaper;
import org.apache.amoro.server.controlplane.envelope.TableControlEnvelope;
import org.apache.amoro.server.controlplane.optimizing.ManagedProcessFinalizer;
import org.apache.amoro.server.controlplane.optimizing.ManagedReadyProcessRing;
import org.apache.amoro.server.controlplane.optimizing.OptimizingControlPlaneRuntime;
import org.apache.amoro.server.controlplane.optimizing.OptimizingGroupCoordinator;
import org.apache.amoro.server.controlplane.optimizing.OptimizingRecoveryCoordinator;
import org.apache.amoro.server.controlplane.optimizing.OptimizingRecoveryCoordinator.Route;
import org.apache.amoro.server.controlplane.optimizing.PlanningMemoryBudget;
import org.apache.amoro.server.controlplane.optimizing.QuotaLedger;
import org.apache.amoro.server.controlplane.persistence.ActionLaneStore;
import org.apache.amoro.server.controlplane.persistence.CommitReceiptStore;
import org.apache.amoro.server.controlplane.persistence.VersionPinStore;
import org.apache.amoro.server.controlplane.reconcile.TableTransitions;
import org.apache.amoro.server.controlplane.scheduler.SingleFlightMailBoxScheduler;
import org.apache.amoro.server.persistence.DataSourceFactory;
import org.apache.amoro.server.persistence.OptimizingPayloadCodec;
import org.apache.amoro.server.persistence.PersistentBase;
import org.apache.amoro.server.persistence.SqlSessionFactoryProvider;
import org.apache.amoro.server.persistence.TableRuntimeMeta;
import org.apache.amoro.server.persistence.TaskFilesPersistence;
import org.apache.amoro.server.persistence.mapper.OptimizingProcessMapper;
import org.apache.amoro.server.persistence.mapper.TableProcessMapper;
import org.apache.amoro.server.persistence.mapper.TableRuntimeMapper;
import org.apache.amoro.server.process.ProcessFactoryRouter;
import org.apache.amoro.server.process.TableProcessMeta;
import org.apache.amoro.server.resource.OptimizerThread;
import org.apache.amoro.server.table.DefaultTableRuntime;
import org.apache.amoro.server.table.DefaultTableRuntimeStore;
import org.apache.amoro.table.StateKey;
import org.apache.amoro.table.TableIdentifier;
import org.apache.amoro.utils.SerializationUtil;
import org.apache.iceberg.ContentFile;
import org.apache.iceberg.DataFile;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.Logger;
import org.apache.logging.log4j.core.appender.AbstractAppender;
import org.apache.logging.log4j.core.config.Property;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.mockito.Mockito;
import org.testcontainers.containers.MySQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import javax.sql.DataSource;

import java.lang.reflect.Constructor;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLTransientException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BooleanSupplier;
import java.util.function.Supplier;

@Testcontainers
class TestOptimizingRecoveryWithMySQL {

  @Container
  private static final MySQLContainer<?> MYSQL =
      new MySQLContainer<>(System.getProperty("amoro.test.mysql.image", "mysql:8.0"))
          .withDatabaseName("amoro")
          .withUrlParam("useSSL", "false")
          .withUrlParam("connectTimeout", "5000")
          .withUrlParam("socketTimeout", "10000")
          .withUsername("amoro")
          .withPassword("amoro");

  private static final Gson GSON = new Gson();
  private static final Persistence PERSISTENCE = new Persistence();
  private static DataSource dataSource;

  @BeforeAll
  static void initializeMySQLPersistence() throws Exception {
    Configurations configurations = new Configurations();
    configurations.set(AmoroManagementConf.DB_TYPE, AmoroManagementConf.DB_TYPE_MYSQL);
    configurations.set(AmoroManagementConf.DB_CONNECTION_URL, MYSQL.getJdbcUrl());
    configurations.set(AmoroManagementConf.DB_DRIVER_CLASS_NAME, MYSQL.getDriverClassName());
    configurations.set(AmoroManagementConf.DB_USER_NAME, MYSQL.getUsername());
    configurations.set(AmoroManagementConf.DB_PASSWORD, MYSQL.getPassword());
    configurations.set(AmoroManagementConf.DB_AUTO_CREATE_TABLES, true);
    dataSource = DataSourceFactory.createDataSource(configurations);
    SqlSessionFactoryProvider.getInstance().init(dataSource);
    assertEquals(
        "mysql",
        SqlSessionFactoryProvider.getInstance().get().getConfiguration().getDatabaseId(),
        "Run this MySQL fixture in a separate Maven invocation or with reuseForks=false; "
            + "the production SQL factory is a process-wide singleton");
  }

  @AfterAll
  static void closeDataSource() throws Exception {
    if (dataSource instanceof AutoCloseable) {
      ((AutoCloseable) dataSource).close();
    }
  }

  @BeforeEach
  void clearFixtureRows() throws Exception {
    try (Connection connection = dataSource.getConnection();
        Statement statement = connection.createStatement()) {
      statement.executeUpdate("DELETE FROM optimizing_task_quota");
      statement.executeUpdate("DELETE FROM task_runtime");
      statement.executeUpdate("DELETE FROM optimizing_process_state");
      statement.executeUpdate("DELETE FROM table_process");
      statement.executeUpdate("DELETE FROM table_runtime_state");
      statement.executeUpdate("DELETE FROM table_runtime");
      connection.commit();
    }
  }

  @Test
  void readsRawAndGzipInputsAndOutputsFromMySqlLongBlob() throws Exception {
    long tableId = 101L;
    RewriteFilesInput input = icebergInput();
    Map<Integer, BaseOptimizingInput> inputs = Collections.singletonMap(1, input);

    PERSISTENCE.insertProcessState(tableId, 1001L);
    PERSISTENCE.writeInput(1001L, inputs);
    assertGzipMagic("optimizing_process_state", "rewrite_input", "process_id", 1001L);
    RewriteFilesInput gzipInput =
        (RewriteFilesInput) TaskFilesPersistence.loadTaskInputs(1001L).get(1);
    assertEquals(0, gzipInput.rewrittenDataFiles().length);

    PERSISTENCE.insertProcessState(tableId, 1002L);
    updateBlob(
        "optimizing_process_state",
        "rewrite_input",
        "process_id",
        1002L,
        SerializationUtil.simpleSerialize(inputs).array());
    RewriteFilesInput rawInput =
        (RewriteFilesInput) TaskFilesPersistence.loadTaskInputs(1002L).get(1);
    assertEquals(0, rawInput.rewrittenDeleteFiles().length);

    RewriteFilesOutput output =
        new RewriteFilesOutput(
            new DataFile[0], new org.apache.iceberg.DeleteFile[0], new HashMap<>());
    insertTask(
        tableId, 1003L, 1, TaskRuntime.Status.SUCCESS, OptimizingPayloadCodec.encode(output), null);
    insertTask(
        tableId,
        1003L,
        2,
        TaskRuntime.Status.SUCCESS,
        SerializationUtil.simpleSerialize(output).array(),
        null);

    List<TaskRuntime<? extends StagedTaskDescriptor<? extends BaseOptimizingInput, ?, ?>>> tasks =
        PERSISTENCE.taskRuntimes(tableId, 1003L);
    assertEquals(2, tasks.size());
    RewriteFilesOutput gzipOutput =
        (RewriteFilesOutput) tasks.get(0).getTaskDescriptor().getOutput();
    RewriteFilesOutput rawOutput =
        (RewriteFilesOutput) tasks.get(1).getTaskDescriptor().getOutput();
    assertArrayEquals(new DataFile[0], gzipOutput.getDataFiles());
    assertArrayEquals(new DataFile[0], rawOutput.getDataFiles());
  }

  @Test
  void storesCompleteUnicodeFailureMessagesInMySqlLongText() throws Exception {
    long tableId = 151L;
    long processId = 1501L;
    String error =
        "java.lang.IllegalStateException: 顶层异常-🚀\n"
            + repeat("at 测试.完整错误上下文(PaimonCompaction.java:319)\n", 10_000)
            + "Caused by: snapshot-319 不可达，完整尾部-😃";

    PERSISTENCE.insertProcess(tableId, processId);
    PERSISTENCE.failProcess(tableId, processId, error);
    insertTask(tableId, processId, 1, TaskRuntime.Status.PLANNED, null, null);
    Map<String, String> taskProperties = new HashMap<>();
    taskProperties.put(
        TaskProperties.TASK_EXECUTOR_FACTORY_IMPL, PaimonCompactionExecutorFactory.class.getName());
    TaskRuntime<PaimonCompactionTask> taskRuntime =
        new TaskRuntime<>(
            new OptimizingTaskId(processId, 1),
            new PaimonCompactionTask(tableId, "dt=2026-09-03", null, taskProperties));
    OptimizerThread optimizerThread =
        new OptimizerThread(29, null) {
          @Override
          public String getToken() {
            return "optimizer-token";
          }
        };
    taskRuntime.schedule(optimizerThread);
    taskRuntime.ack(optimizerThread);
    taskRuntime.complete(
        optimizerThread,
        new OptimizingTaskResult(new OptimizingTaskId(processId, 1), 29).setErrorMessage(error));

    assertTrue(error.length() > 4_096);
    assertEquals(error, PERSISTENCE.process(processId).getFailMessage());
    assertEquals(error, PERSISTENCE.taskMetas(processId).get(0).getFailReason());
  }

  @Test
  void corruptPaimonInputAtomicallyClosesProcessAndNeverBuildsCommitter() throws Exception {
    long tableId = 201L;
    long processId = 2001L;
    AtomicInteger tableLoads = new AtomicInteger();
    DefaultTableRuntime runtime =
        runtime(
            tableId,
            processId,
            TableFormat.PAIMON,
            () -> {
              tableLoads.incrementAndGet();
              return null;
            });
    insertProcess(runtime, processId, new byte[] {0x1f, (byte) 0x8b, 0x00});
    insertTask(tableId, processId, 1, TaskRuntime.Status.ACKED, null, paimonTaskProperties());
    insertTask(tableId, processId, 2, TaskRuntime.Status.SUCCESS, null, paimonTaskProperties());

    OptimizingControlPlaneRuntime controlPlane = controlPlane(router(TableFormat.PAIMON));
    try {
      OptimizingGroupCoordinator group = group(controlPlane, runtime.getGroupName());
      controlPlane.attachAndRecover(runtime, group);
      await(
          () ->
              runtime.getProcessId() == 0L
                  && runtime.getOptimizingStatus() == OptimizingStatus.IDLE);

      TableProcessMeta process = PERSISTENCE.process(processId);
      List<OptimizingTaskMeta> tasks = PERSISTENCE.taskMetas(processId);
      assertEquals(ProcessStatus.CLOSED, process.getStatus());
      assertNotNull(process.getFailMessage());
      assertTrue(process.getFailMessage().contains("Persisted task input is unreadable"));
      assertTrue(process.getFinishTime() > 0L);
      assertEquals(TaskRuntime.Status.CANCELED, tasks.get(0).getStatus());
      assertEquals(TaskRuntime.Status.SUCCESS, tasks.get(1).getStatus());
      assertEquals(0L, runtime.getProcessId());
      assertEquals(OptimizingStatus.IDLE, runtime.getOptimizingStatus());
      assertNull(runtime.getOptimizingProcess());
      assertEquals(0, tableLoads.get());
    } finally {
      controlPlane.close();
    }
  }

  @Test
  void corruptOutputUsesPayloadFreeRowsToCloseProcess() throws Exception {
    long tableId = 301L;
    long processId = 3001L;
    DefaultTableRuntime runtime = runtime(tableId, processId, TableFormat.ICEBERG, () -> null);
    insertProcess(
        runtime,
        processId,
        OptimizingPayloadCodec.encode(Collections.singletonMap(1, icebergInput())));
    insertTask(
        tableId,
        processId,
        1,
        TaskRuntime.Status.SUCCESS,
        new byte[] {0x1f, (byte) 0x8b, 0x00},
        null);

    OptimizingControlPlaneRuntime controlPlane = controlPlane(router(TableFormat.ICEBERG));
    try {
      OptimizingGroupCoordinator group = group(controlPlane, runtime.getGroupName());
      controlPlane.attachAndRecover(runtime, group);
      await(
          () ->
              runtime.getProcessId() == 0L
                  && runtime.getOptimizingStatus() == OptimizingStatus.IDLE);
      assertEquals(ProcessStatus.CLOSED, PERSISTENCE.process(processId).getStatus());
      assertEquals(TaskRuntime.Status.SUCCESS, PERSISTENCE.taskMetas(processId).get(0).getStatus());
      assertEquals(0L, runtime.getProcessId());
      assertEquals(OptimizingStatus.IDLE, runtime.getOptimizingStatus());
    } finally {
      controlPlane.close();
    }
  }

  @Test
  void strictOwnerCasFailureRollsBackProcessAndTaskChanges() throws Exception {
    long tableId = 401L;
    long processId = 4001L;
    long competingProcessId = 4999L;
    DefaultTableRuntime runtime = runtime(tableId, processId, TableFormat.ICEBERG, () -> null);
    insertProcess(runtime, processId, new byte[] {0x1f, (byte) 0x8b, 0x00});
    insertTask(tableId, processId, 1, TaskRuntime.Status.ACKED, null, null);

    // Concurrent process takes over OwnerReconciler in MySQL before finalizer clears owner.
    replaceOwner(tableId, competingProcessId);

    CommitReceiptStore receipts = new CommitReceiptStore();
    VersionPinStore pins = new VersionPinStore();
    ActionLaneStore lanes = new ActionLaneStore();
    ManagedProcessFinalizer finalizer =
        new ManagedProcessFinalizer(
            new FencedCommitCoordinator(receipts, pins, lanes), receipts, pins, lanes);
    TableControlEnvelope envelope = new TableControlEnvelope(tableId, (byte) 0);
    envelope.setShardEpoch(runtime.shardEpoch());
    envelope.setGroupName(runtime.getGroupName());

    assertThrows(
        RuntimeStateConflictException.class,
        () ->
            finalizer.settle(
                envelope,
                processId,
                runtime.shardEpoch(),
                ProcessStatus.CLOSED,
                "cas lost",
                () -> {}));

    assertEquals(ProcessStatus.RUNNING, PERSISTENCE.process(processId).getStatus());
    assertEquals(TaskRuntime.Status.ACKED, PERSISTENCE.taskMetas(processId).get(0).getStatus());
    assertEquals(Long.toString(competingProcessId), PERSISTENCE.stateValue(tableId, "process_id"));
    assertEquals(OptimizingStatus.MAJOR_OPTIMIZING, runtime.getOptimizingStatus());
  }

  @Test
  void transientFailureLeavesProcessUntouchedAndPeriodicRetryRecoversIt() throws Exception {
    long tableId = 501L;
    long processId = 5001L;
    DefaultTableRuntime runtime = runtime(tableId, processId, TableFormat.ICEBERG, () -> null);
    insertProcess(
        runtime,
        processId,
        OptimizingPayloadCodec.encode(Collections.singletonMap(1, icebergInput())));
    insertTask(tableId, processId, 1, TaskRuntime.Status.PLANNED, null, null);

    CommitReceiptStore receipts = new CommitReceiptStore();
    VersionPinStore pins = new VersionPinStore();
    ActionLaneStore lanes = new ActionLaneStore();
    ManagedProcessFinalizer finalizer =
        new ManagedProcessFinalizer(
            new FencedCommitCoordinator(receipts, pins, lanes), receipts, pins, lanes);
    ManagedReadyProcessRing ring = new ManagedReadyProcessRing();
    ring.configure(runtime.getGroupName(), 1, null);
    AtomicLong clock = new AtomicLong(1000L);
    AtomicInteger attempts = new AtomicInteger();
    OptimizingRecoveryCoordinator recovery =
        newRecoveryCoordinator(
            ring,
            new PlanningMemoryBudget(1024 * 1024),
            receipts,
            finalizer,
            clock,
            (tid, pid) -> {
              if (attempts.getAndIncrement() == 0) {
                throw new PersistenceException(
                    "temporary SQL failure", new SQLTransientException("lock wait timeout"));
              }
              return new ArrayList<>(PERSISTENCE.taskRuntimes(tid, pid));
            });

    TableControlEnvelope envelope = new TableControlEnvelope(tableId, (byte) 0);
    envelope.setShardEpoch(runtime.shardEpoch());
    envelope.setGroupName(runtime.getGroupName());
    SingleFlightMailBoxScheduler scheduler = Mockito.mock(SingleFlightMailBoxScheduler.class);
    FormatLifecyclePlugin plugin = new LegacyProcessFactoryBridge(new IcebergProcessFactory());

    OptimizingRecoveryCoordinator.Result first =
        recovery.recover(
            envelope,
            plugin,
            new QuotaLedger(),
            false,
            CapabilityTag.CPU_GENERAL,
            runtime,
            null,
            task -> 0L,
            scheduler);
    assertEquals(Route.RETRY, first.route);
    assertTrue(first.retryAfterMs > 0);
    assertEquals(ProcessStatus.RUNNING, PERSISTENCE.process(processId).getStatus());
    assertEquals(TaskRuntime.Status.PLANNED, PERSISTENCE.taskMetas(processId).get(0).getStatus());
    assertNull(ring.get(processId));

    clock.addAndGet(first.retryAfterMs + 1);
    OptimizingRecoveryCoordinator.Result retried =
        recovery.recover(
            envelope,
            plugin,
            new QuotaLedger(),
            false,
            CapabilityTag.CPU_GENERAL,
            runtime,
            null,
            task -> 0L,
            scheduler);
    assertEquals(Route.RUNNING, retried.route);
    assertNotNull(ring.get(processId));
    assertEquals(processId, ring.get(processId).getProcessId());
    assertEquals(ProcessStatus.RUNNING, PERSISTENCE.process(processId).getStatus());
  }

  @Test
  void processOwnerChangeDiscardsPendingRecovery() throws Exception {
    long tableId = 601L;
    long processId = 6001L;
    long newProcessId = 6002L;
    DefaultTableRuntime runtime = runtime(tableId, processId, TableFormat.ICEBERG, () -> null);
    insertProcess(
        runtime,
        processId,
        OptimizingPayloadCodec.encode(Collections.singletonMap(1, icebergInput())));
    insertTask(tableId, processId, 1, TaskRuntime.Status.PLANNED, null, null);

    CommitReceiptStore receipts = new CommitReceiptStore();
    VersionPinStore pins = new VersionPinStore();
    ActionLaneStore lanes = new ActionLaneStore();
    ManagedProcessFinalizer finalizer =
        new ManagedProcessFinalizer(
            new FencedCommitCoordinator(receipts, pins, lanes), receipts, pins, lanes);
    ManagedReadyProcessRing ring = new ManagedReadyProcessRing();
    ring.configure(runtime.getGroupName(), 1, null);
    AtomicLong clock = new AtomicLong(1000L);
    OptimizingRecoveryCoordinator recovery =
        newRecoveryCoordinator(
            ring,
            new PlanningMemoryBudget(1024 * 1024),
            receipts,
            finalizer,
            clock,
            (tid, pid) -> {
              if (pid == processId) {
                throw new PersistenceException(
                    "temporary SQL failure", new SQLTransientException("connection reset"));
              }
              return Collections.emptyList();
            });

    TableControlEnvelope envelope = new TableControlEnvelope(tableId, (byte) 0);
    envelope.setShardEpoch(runtime.shardEpoch());
    envelope.setGroupName(runtime.getGroupName());
    SingleFlightMailBoxScheduler scheduler = Mockito.mock(SingleFlightMailBoxScheduler.class);
    FormatLifecyclePlugin plugin = new LegacyProcessFactoryBridge(new IcebergProcessFactory());

    OptimizingRecoveryCoordinator.Result first =
        recovery.recover(
            envelope,
            plugin,
            new QuotaLedger(),
            false,
            CapabilityTag.CPU_GENERAL,
            runtime,
            null,
            task -> 0L,
            scheduler);
    assertEquals(Route.RETRY, first.route);

    replaceOwner(tableId, newProcessId);
    clock.addAndGet(first.retryAfterMs + 1);
    OptimizingRecoveryCoordinator.Result next =
        recovery.recover(
            envelope,
            plugin,
            new QuotaLedger(),
            false,
            CapabilityTag.CPU_GENERAL,
            runtime,
            null,
            task -> 0L,
            scheduler);
    // Owner changed to newProcessId without tasks -> settles missing newProcessId cleanly, leaves
    // old processId untouched.
    assertEquals(Route.CLOSED, next.route);
    assertEquals(ProcessStatus.RUNNING, PERSISTENCE.process(processId).getStatus());
    assertNull(ring.get(processId));
  }

  @Test
  void committingPaimonProcessReplaysWithPersistedIdentityAfterRestart() throws Exception {
    long tableId = 701L;
    long processId = 7001L;
    String commitUser = "persisted-recovery-user";
    AmoroTable<?> mockTable = Mockito.mock(AmoroTable.class);
    Mockito.when(mockTable.id()).thenReturn(TableIdentifier.of("mysql", "db", "table_701"));
    Mockito.when(mockTable.format()).thenReturn(TableFormat.PAIMON);

    DefaultTableRuntime runtime = runtime(tableId, processId, TableFormat.PAIMON, () -> mockTable);
    runtime
        .store()
        .begin()
        .updateStatusCode(code -> OptimizingStatus.COMMITTING.getCode())
        .commit();
    PaimonCompactionInput input =
        new PaimonCompactionInput(
            null, new byte[] {1, 2, 3}, 1, commitUser, "dt=2026-08-27", 10L, processId);
    insertProcess(
        runtime, processId, OptimizingPayloadCodec.encode(Collections.singletonMap(1, input)));
    insertTask(
        tableId,
        processId,
        1,
        TaskRuntime.Status.SUCCESS,
        OptimizingPayloadCodec.encode(
            new PaimonCompactionOutput(new byte[] {4, 5}, 1, 1L, 10L, 1L, 10L)),
        paimonTaskProperties());

    RecordingCommitter committer = new RecordingCommitter();
    ProcessFactory factory = Mockito.mock(ProcessFactory.class);
    Mockito.when(factory.name()).thenReturn(PaimonProcessFactory.PLUGIN_NAME);
    Mockito.when(factory.supportedFormats()).thenReturn(Collections.singleton(TableFormat.PAIMON));
    Mockito.when(factory.isOptimizingEligible(Mockito.any())).thenReturn(true);
    Mockito.when(
            factory.createCommitter(
                Mockito.any(),
                Mockito.anyLong(),
                Mockito.anyLong(),
                Mockito.anyCollection(),
                Mockito.anyMap(),
                Mockito.anyMap()))
        .thenAnswer(
            invocation -> {
              Collection<?> tasks = invocation.getArgument(3);
              PaimonCompactionTask task = (PaimonCompactionTask) tasks.iterator().next();
              committer.commitUser = task.getInput().getCommitUser();
              committer.commitIdentifier = task.getInput().getCommitIdentifier();
              return committer;
            });

    OptimizingControlPlaneRuntime controlPlane =
        controlPlane(new ProcessFactoryRouter(Collections.singletonList(factory)));
    try {
      OptimizingGroupCoordinator group = group(controlPlane, runtime.getGroupName());
      controlPlane.attachAndRecover(runtime, group);
      await(
          () ->
              committer.commitCount == 1
                  && runtime.getProcessId() == 0L
                  && runtime.getOptimizingStatus() == OptimizingStatus.IDLE);

      assertEquals(CommitMode.RECOVERY_REPLAY, committer.commitMode);
      assertEquals(0, committer.normalCommitCount);
      assertEquals(commitUser, committer.commitUser);
      assertEquals(processId, committer.commitIdentifier);
      assertEquals(ProcessStatus.SUCCESS, PERSISTENCE.process(processId).getStatus());
      assertEquals(0L, runtime.getProcessId());
      assertEquals(OptimizingStatus.IDLE, runtime.getOptimizingStatus());
    } finally {
      controlPlane.close();
    }
  }

  @ParameterizedTest
  @CsvSource({"false,false", "false,true", "true,false", "true,true"})
  void primaryKeyPublicationSurvivesSqlCompletionFailure(
      boolean dynamic, boolean restart, @TempDir Path warehouse) throws Exception {
    long tableId = 801L;
    long processId = 8001L;
    try (PaimonPrimaryKeyCommitTestSupport fixture =
        new PaimonPrimaryKeyCommitTestSupport(warehouse, dynamic, Collections.emptyMap())) {
      fixture.writeGeneration(0);
      fixture.writeGeneration(1);
      List<String> expected = PaimonPrimaryKeyCommitTestSupport.rows(fixture.table());
      List<PaimonPrimaryKeyCompactionTask> tasks = fixture.prepareTasks(tableId, processId);
      PaimonTable table =
          new PaimonTable(TableIdentifier.of("mysql", "db", "table_801"), fixture.table());

      DefaultTableRuntime runtime =
          Mockito.spy(runtime(tableId, processId, TableFormat.PAIMON, () -> table));
      ((DefaultTableRuntimeStore) runtime.store()).setTableRuntime(runtime);
      Map<String, String> options = fixture.table().options();
      runtime
          .store()
          .begin()
          .updateStatusCode(code -> OptimizingStatus.COMMITTING.getCode())
          .updateTableConfig(config -> config.putAll(options))
          .commit();
      Map<Integer, BaseOptimizingInput> inputs = new HashMap<>();
      for (int i = 0; i < tasks.size(); i++) {
        inputs.put(i + 1, tasks.get(i).getInput());
      }
      insertProcess(runtime, processId, OptimizingPayloadCodec.encode(inputs));
      for (int i = 0; i < tasks.size(); i++) {
        PaimonPrimaryKeyCompactionTask task = tasks.get(i);
        insertTask(
            tableId,
            processId,
            i + 1,
            TaskRuntime.Status.SUCCESS,
            OptimizingPayloadCodec.encode(task.getOutput()),
            GSON.toJson(task.getProperties()));
      }

      AtomicInteger completions = new AtomicInteger();
      Mockito.doAnswer(
              call -> {
                if (completions.getAndIncrement() == 0) {
                  throw new PersistenceException("injected SQL completion failure");
                }
                return call.callRealMethod();
              })
          .when(runtime)
          .persistManagedCompletion(
              Mockito.any(),
              Mockito.anyLong(),
              Mockito.any(),
              Mockito.anyLong(),
              Mockito.anyLong(),
              Mockito.anyLong(),
              Mockito.anyBoolean(),
              Mockito.anyLong());

      PaimonProcessFactory factory = new PaimonProcessFactory();
      factory.open(Collections.singletonMap(PaimonProcessFactory.OPTIMIZER_ENABLED.key(), "true"));
      ProcessFactoryRouter router = new ProcessFactoryRouter(Collections.singletonList(factory));

      Logger backend = (Logger) LogManager.getLogger(TableTransitions.class);
      Level previousLevel = backend.getLevel();
      List<String> events = new CopyOnWriteArrayList<>();
      AbstractAppender capture =
          new AbstractAppender("commit-timing-capture", null, null, false, Property.EMPTY_ARRAY) {
            @Override
            public void append(LogEvent event) {
              events.add(event.getMessage().getFormattedMessage());
            }
          };
      capture.start();
      backend.addAppender(capture);
      backend.setLevel(Level.INFO);

      OptimizingControlPlaneRuntime first = controlPlane(router);
      OptimizingControlPlaneRuntime second = null;
      try {
        OptimizingGroupCoordinator group1 = group(first, runtime.getGroupName());
        first.attachAndRecover(runtime, group1);

        await(
            () ->
                events.stream()
                    .anyMatch(
                        event ->
                            event.contains("stage=persist_completion outcome=persistence_failed")
                                && event.contains("committing_end_to_end_ms=unavailable")));
        long published = fixture.table().snapshotManager().latestSnapshotId();
        assertEquals(
            processId, fixture.table().snapshotManager().latestSnapshot().commitIdentifier());
        assertEquals(
            tasks.get(0).getInput().getCommitUser(),
            fixture.table().snapshotManager().latestSnapshot().commitUser());
        assertEquals(OptimizingStatus.COMMITTING, runtime.getOptimizingStatus());
        assertTrue(
            events.stream()
                .noneMatch(event -> event.contains("stage=persist_completion outcome=SUCCESS")));

        if (restart) {
          first.close();
          List<StateKey<?>> keys = new ArrayList<>(DefaultTableRuntime.REQUIRED_STATES);
          keys.add(DefaultTableRuntime.DEFAULT_PENDING_INPUT_KEY);
          DefaultTableRuntimeStore restored =
              new DefaultTableRuntimeStore(
                  runtime.getTableIdentifier(),
                  PERSISTENCE.runtimeMeta(tableId),
                  keys,
                  PERSISTENCE.runtimeStates());
          DefaultTableRuntime fresh = new DefaultTableRuntime(restored, () -> table);
          restored.setTableRuntime(fresh);
          second = controlPlane(router);
          OptimizingGroupCoordinator group2 = group(second, fresh.getGroupName());
          second.attachAndRecover(fresh, group2);
          await(
              () ->
                  fresh.getProcessId() == 0L
                      && fresh.getOptimizingStatus() == OptimizingStatus.IDLE);
          assertEquals(0L, fresh.getProcessId());
        } else {
          first.refresh(runtime);
          await(
              () ->
                  runtime.getProcessId() == 0L
                      && runtime.getOptimizingStatus() == OptimizingStatus.IDLE);
          assertEquals(0L, runtime.getProcessId());
        }

        assertEquals(ProcessStatus.SUCCESS, PERSISTENCE.process(processId).getStatus());
        assertEquals(published, fixture.table().snapshotManager().latestSnapshotId());
        assertEquals(expected, PaimonPrimaryKeyCommitTestSupport.rows(fixture.table()));
        assertTrue(
            events.stream()
                .anyMatch(
                    event ->
                        event.contains("stage=process_lock_wait outcome=acquired")
                            && !event.contains("committing_status_age_ms=unavailable")));
        assertTrue(
            events.stream()
                .anyMatch(event -> event.contains("stage=committer_build outcome=returned")));
        assertTrue(
            events.stream()
                .anyMatch(
                    event ->
                        event.contains("stage=persist_completion outcome=SUCCESS")
                            && !event.contains("committing_end_to_end_ms=unavailable")));
      } finally {
        backend.removeAppender(capture);
        backend.setLevel(previousLevel);
        capture.stop();
        first.close();
        if (second != null) {
          second.close();
        }
      }
    }
  }

  private static OptimizingControlPlaneRuntime controlPlane(ProcessFactoryRouter router) {
    return new OptimizingControlPlaneRuntime(
        new Configurations(), router, ignored -> true, new TaskTimeoutReaper(60_000L, 60_000L));
  }

  private static OptimizingGroupCoordinator group(
      OptimizingControlPlaneRuntime controlPlane, String groupName) {
    return controlPlane.createGroup(
        groupName, new OptimizingGroupCoordinator.Config(1, 1, 1, 1, false, null));
  }

  private static ProcessFactoryRouter router(TableFormat format) {
    if (format == TableFormat.ICEBERG) {
      return new ProcessFactoryRouter(Collections.singletonList(new IcebergProcessFactory()));
    }
    ProcessFactory factory = Mockito.mock(ProcessFactory.class);
    Mockito.when(factory.name()).thenReturn(PaimonProcessFactory.PLUGIN_NAME);
    Mockito.when(factory.supportedFormats()).thenReturn(Collections.singleton(format));
    Mockito.when(factory.isOptimizingEligible(Mockito.any())).thenReturn(true);
    return new ProcessFactoryRouter(Collections.singletonList(factory));
  }

  private static DefaultTableRuntime runtime(
      long tableId, long processId, TableFormat format, Supplier<AmoroTable<?>> tableLoader) {
    ServerTableIdentifier identifier =
        ServerTableIdentifier.of("mysql", "db", "table_" + tableId, format);
    identifier.setId(tableId);
    TableRuntimeMeta meta = new TableRuntimeMeta();
    meta.setTableId(tableId);
    meta.setGroupName("mysql-recovery-" + tableId);
    meta.setStatusCode(OptimizingStatus.MAJOR_OPTIMIZING.getCode());
    PERSISTENCE.insertRuntime(meta);

    List<StateKey<?>> requiredStates = new ArrayList<>(DefaultTableRuntime.REQUIRED_STATES);
    requiredStates.add(DefaultTableRuntime.DEFAULT_PENDING_INPUT_KEY);
    DefaultTableRuntimeStore store =
        new DefaultTableRuntimeStore(identifier, meta, requiredStates, Collections.emptyList());
    DefaultTableRuntime runtime = new DefaultTableRuntime(store, tableLoader);
    store.setTableRuntime(runtime);
    assertTrue(runtime.tryAcquireProcessOwner(processId));
    return runtime;
  }

  private static void insertProcess(
      DefaultTableRuntime runtime, long processId, byte[] rewriteInput) throws Exception {
    long tableId = runtime.getTableIdentifier().getId();
    PERSISTENCE.insertProcess(tableId, processId);
    PERSISTENCE.insertProcessState(tableId, processId);
    updateBlob("optimizing_process_state", "rewrite_input", "process_id", processId, rewriteInput);
  }

  private static RewriteFilesInput icebergInput() {
    return new RewriteFilesInput(
        new DataFile[0], new DataFile[0], new ContentFile<?>[0], new ContentFile<?>[0], null);
  }

  private static String paimonTaskProperties() {
    Map<String, String> properties = new HashMap<>();
    properties.put(
        TaskProperties.TASK_EXECUTOR_FACTORY_IMPL, PaimonCompactionExecutorFactory.class.getName());
    return GSON.toJson(properties);
  }

  private static void insertTask(
      long tableId,
      long processId,
      int taskId,
      TaskRuntime.Status status,
      byte[] output,
      String properties)
      throws Exception {
    String sql =
        "INSERT INTO task_runtime "
            + "(process_id, task_id, retry_num, table_id, partition_data, start_time, end_time, "
            + "status, optimizer_token, thread_id, rewrite_output, metrics_summary, properties) "
            + "VALUES (?, ?, 0, ?, 'dt=2026-08-27', CURRENT_TIMESTAMP, "
            + "CASE WHEN ? IN ('SUCCESS', 'FAILED', 'CANCELED') THEN CURRENT_TIMESTAMP ELSE NULL END, "
            + "?, 'optimizer-token', 29, ?, '{}', ?)";
    try (Connection connection = dataSource.getConnection();
        PreparedStatement statement = connection.prepareStatement(sql)) {
      statement.setLong(1, processId);
      statement.setInt(2, taskId);
      statement.setLong(3, tableId);
      statement.setString(4, status.name());
      statement.setString(5, status.name());
      statement.setBytes(6, output);
      statement.setString(7, properties == null ? "{}" : properties);
      statement.executeUpdate();
      connection.commit();
    }
  }

  private static void updateBlob(
      String table, String column, String idColumn, long id, byte[] content) throws Exception {
    String sql = "UPDATE " + table + " SET " + column + " = ? WHERE " + idColumn + " = ?";
    try (Connection connection = dataSource.getConnection();
        PreparedStatement statement = connection.prepareStatement(sql)) {
      statement.setBytes(1, content);
      statement.setLong(2, id);
      statement.executeUpdate();
      connection.commit();
    }
  }

  private static String repeat(String value, int count) {
    StringBuilder builder = new StringBuilder(value.length() * count);
    for (int i = 0; i < count; i++) {
      builder.append(value);
    }
    return builder.toString();
  }

  private static void assertGzipMagic(String table, String column, String idColumn, long id)
      throws Exception {
    String sql = "SELECT " + column + " FROM " + table + " WHERE " + idColumn + " = ?";
    try (Connection connection = dataSource.getConnection();
        PreparedStatement statement = connection.prepareStatement(sql)) {
      statement.setLong(1, id);
      try (ResultSet resultSet = statement.executeQuery()) {
        assertTrue(resultSet.next());
        byte[] bytes = resultSet.getBytes(1);
        assertEquals(0x1f, bytes[0] & 0xff);
        assertEquals(0x8b, bytes[1] & 0xff);
      }
    }
  }

  private static void replaceOwner(long tableId, long processId) throws Exception {
    try (Connection connection = dataSource.getConnection();
        PreparedStatement statement =
            connection.prepareStatement(
                "UPDATE table_runtime_state SET state_value = ?, state_version = state_version + 1 "
                    + "WHERE table_id = ? AND state_key = 'process_id'")) {
      statement.setString(1, Long.toString(processId));
      statement.setLong(2, tableId);
      assertEquals(1, statement.executeUpdate());
      connection.commit();
    }
  }

  private static void await(BooleanSupplier condition) throws InterruptedException {
    long deadline = System.currentTimeMillis() + TimeUnit.SECONDS.toMillis(30);
    while (System.currentTimeMillis() < deadline) {
      if (condition.getAsBoolean()) {
        return;
      }
      Thread.sleep(20);
    }
    assertTrue(condition.getAsBoolean(), "Condition did not converge within 30s");
  }

  private static OptimizingRecoveryCoordinator newRecoveryCoordinator(
      ManagedReadyProcessRing ring,
      PlanningMemoryBudget budget,
      CommitReceiptStore receipts,
      ManagedProcessFinalizer finalizer,
      AtomicLong clock,
      RecoveryTaskLoader loader)
      throws Exception {
    Class<?> loaderClass =
        Class.forName(
            "org.apache.amoro.server.controlplane.optimizing.OptimizingRecoveryCoordinator$TaskLoader");
    Object proxy =
        java.lang.reflect.Proxy.newProxyInstance(
            OptimizingRecoveryCoordinator.class.getClassLoader(),
            new Class<?>[] {loaderClass},
            (ignored, method, args) -> loader.load((Long) args[0], (Long) args[1]));
    Constructor<OptimizingRecoveryCoordinator> ctor =
        OptimizingRecoveryCoordinator.class.getDeclaredConstructor(
            ManagedReadyProcessRing.class,
            PlanningMemoryBudget.class,
            CommitReceiptStore.class,
            ManagedProcessFinalizer.class,
            java.util.function.LongSupplier.class,
            loaderClass);
    ctor.setAccessible(true);
    return ctor.newInstance(
        ring, budget, receipts, finalizer, (java.util.function.LongSupplier) clock::get, proxy);
  }

  @FunctionalInterface
  private interface RecoveryTaskLoader {
    List<TaskRuntime<?>> load(long tableId, long pid);
  }

  private static final class RecordingCommitter implements TableOptimizingCommitter {
    private volatile CommitMode commitMode;
    private volatile int normalCommitCount;
    private volatile int commitCount;
    private volatile String commitUser;
    private volatile long commitIdentifier;

    @Override
    public void commit() {
      normalCommitCount++;
    }

    @Override
    public void commit(CommitMode mode) {
      commitMode = mode;
      commitCount++;
    }
  }

  private static final class Persistence extends PersistentBase {
    private TableRuntimeMeta runtimeMeta(long tableId) {
      return getAs(TableRuntimeMapper.class, mapper -> mapper.selectRuntime(tableId));
    }

    private List<org.apache.amoro.server.persistence.TableRuntimeState> runtimeStates() {
      return getAs(TableRuntimeMapper.class, TableRuntimeMapper::selectAllStates);
    }

    private String stateValue(long tableId, String stateKey) {
      return getAs(TableRuntimeMapper.class, mapper -> mapper.getCurrentState(tableId, stateKey))
          .getStateValue();
    }

    private void insertRuntime(TableRuntimeMeta meta) {
      doAs(TableRuntimeMapper.class, mapper -> mapper.insertRuntime(meta));
    }

    private void insertProcess(long tableId, long processId) {
      doAs(
          TableProcessMapper.class,
          mapper ->
              mapper.insertProcess(
                  tableId,
                  processId,
                  "",
                  ProcessStatus.RUNNING,
                  OptimizingType.MAJOR.name(),
                  "planning",
                  "AMORO",
                  0,
                  System.currentTimeMillis(),
                  new HashMap<>(),
                  new HashMap<>()));
    }

    private void failProcess(long tableId, long processId, String error) {
      doAs(
          TableProcessMapper.class,
          mapper ->
              mapper.updateProcess(
                  tableId,
                  processId,
                  "",
                  ProcessStatus.FAILED,
                  "failed",
                  0,
                  System.currentTimeMillis(),
                  error,
                  new HashMap<>(),
                  new HashMap<>()));
    }

    private void insertProcessState(long tableId, long processId) {
      doAs(
          OptimizingProcessMapper.class,
          mapper ->
              mapper.insertInternalProcessState(
                  tableId, processId, 10L, 0L, Collections.emptyMap(), Collections.emptyMap()));
    }

    private void writeInput(long processId, Map<Integer, BaseOptimizingInput> input) {
      doAs(
          OptimizingProcessMapper.class,
          mapper -> mapper.updateProcessInputFiles(processId, input));
    }

    private List<TaskRuntime<? extends StagedTaskDescriptor<? extends BaseOptimizingInput, ?, ?>>>
        taskRuntimes(long tableId, long processId) {
      return getAs(
          OptimizingProcessMapper.class, mapper -> mapper.selectTaskRuntimes(tableId, processId));
    }

    private TableProcessMeta process(long processId) {
      return getAs(TableProcessMapper.class, mapper -> mapper.getProcessMeta(processId));
    }

    private List<OptimizingTaskMeta> taskMetas(long processId) {
      return getAs(
          OptimizingProcessMapper.class,
          mapper -> mapper.selectOptimizeTaskMetas(Collections.singletonList(processId)));
    }
  }
}
