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

package org.apache.amoro.server;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import io.javalin.Javalin;
import io.javalin.http.Context;
import io.javalin.validation.Validator;
import jakarta.servlet.DispatcherType;
import org.apache.amoro.ServerTableIdentifier;
import org.apache.amoro.TableFormat;
import org.apache.amoro.TableRuntime;
import org.apache.amoro.config.Configurations;
import org.apache.amoro.controlplane.spi.ActionDescriptor;
import org.apache.amoro.controlplane.spi.ActionUrgency;
import org.apache.amoro.controlplane.spi.CapabilityTag;
import org.apache.amoro.controlplane.spi.ExecutionMode;
import org.apache.amoro.controlplane.spi.TableActionClass;
import org.apache.amoro.controlplane.spi.TableVersionStamp;
import org.apache.amoro.controlplane.spi.VersionPin;
import org.apache.amoro.exception.ObjectNotExistsException;
import org.apache.amoro.process.ProcessStatus;
import org.apache.amoro.server.catalog.CatalogManager;
import org.apache.amoro.server.controlplane.envelope.ControlPhase;
import org.apache.amoro.server.controlplane.optimizing.ManagedProcessFinalizer;
import org.apache.amoro.server.controlplane.persistence.ActionLaneEntry;
import org.apache.amoro.server.controlplane.persistence.ActionLaneStore;
import org.apache.amoro.server.controlplane.persistence.ProcessChannelResolver;
import org.apache.amoro.server.controlplane.persistence.ProcessChannelResolver.Outcome;
import org.apache.amoro.server.controlplane.persistence.ProcessRecoveryEvidence;
import org.apache.amoro.server.controlplane.persistence.VersionPinStore;
import org.apache.amoro.server.controlplane.reconcile.LifecycleCheckpoint;
import org.apache.amoro.server.controlplane.reconcile.TableTransitions;
import org.apache.amoro.server.controlplane.reconcile.UnifiedProcessCancelService;
import org.apache.amoro.server.controlplane.reconcile.UnifiedProcessCancelService.LocalMaintenanceCanceller;
import org.apache.amoro.server.controlplane.reconcile.UnifiedProcessCancelService.NonLocalShardException;
import org.apache.amoro.server.controlplane.reconcile.UnifiedProcessCancelService.OptimizingCanceller;
import org.apache.amoro.server.controlplane.reconcile.UnifiedProcessCancelService.RemoteProcessCanceller;
import org.apache.amoro.server.controlplane.reconcile.UnifiedProcessCancelService.ShardOwnershipVerifier;
import org.apache.amoro.server.controlplane.reconcile.UnifiedProcessCancelService.TableMailboxWaker;
import org.apache.amoro.server.dashboard.DashboardServer;
import org.apache.amoro.server.dashboard.JavalinJsonMapper;
import org.apache.amoro.server.dashboard.controller.ProcessController;
import org.apache.amoro.server.dashboard.response.OkResponse;
import org.apache.amoro.server.dashboard.response.PageResult;
import org.apache.amoro.server.optimizing.OptimizingStatus;
import org.apache.amoro.server.persistence.NestedSqlSession;
import org.apache.amoro.server.persistence.SqlSessionFactoryProvider;
import org.apache.amoro.server.persistence.TableRuntimeMeta;
import org.apache.amoro.server.persistence.TableRuntimeState;
import org.apache.amoro.server.persistence.mapper.TableMetaMapper;
import org.apache.amoro.server.persistence.mapper.TableProcessMapper;
import org.apache.amoro.server.persistence.mapper.TableRuntimeMapper;
import org.apache.amoro.server.process.TableProcessMeta;
import org.apache.amoro.server.resource.OptimizerManager;
import org.apache.amoro.server.table.DefaultTableService;
import org.apache.amoro.server.table.TableManager;
import org.apache.amoro.shade.jackson2.com.fasterxml.jackson.databind.JsonNode;
import org.apache.amoro.shade.jackson2.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.amoro.shade.jackson2.com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.amoro.table.TableIdentifier;
import org.apache.amoro.table.TableSummary;
import org.apache.ibatis.datasource.unpooled.UnpooledDataSource;
import org.apache.ibatis.io.Resources;
import org.apache.ibatis.jdbc.ScriptRunner;
import org.apache.ibatis.session.SqlSession;
import org.eclipse.jetty.http.HttpTester;
import org.eclipse.jetty.server.LocalConnector;
import org.eclipse.jetty.server.Server;
import org.eclipse.jetty.servlet.FilterHolder;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.mockito.ArgumentCaptor;
import org.mockito.MockedStatic;

import java.io.Reader;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Collections;
import java.util.EnumSet;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

public class TestProcessController {

  private static final ObjectMapper JSON = new ObjectMapper();
  private static final String DERBY_URL = "jdbc:derby:memory:processctrl" + UUID.randomUUID();
  private static final SqlSessionFactoryProvider DB_PROVIDER = new SqlSessionFactoryProvider();

  private static final AtomicLong TABLE_SEQ = new AtomicLong(100L);
  private static final AtomicLong PROCESS_SEQ = new AtomicLong(1000L);

  private LocalConnector connector;
  private TableManager tableManager;
  private ProcessController controller;
  private Context ctx;
  private Validator<Integer> pageValidator;
  private Validator<Integer> pageSizeValidator;

  private MockedStatic<SqlSessionFactoryProvider> binding;
  private SqlSession session;
  private TableRuntimeMapper runtimeMapper;
  private TableProcessMapper processMapper;
  private TableMetaMapper metaMapper;

  @BeforeAll
  static void initializeDerby() throws Exception {
    UnpooledDataSource dataSource =
        new UnpooledDataSource(
            "org.apache.derby.jdbc.EmbeddedDriver", DERBY_URL + ";create=true", null, null);
    try (Connection connection = dataSource.getConnection();
        Reader ddl = Resources.getResourceAsReader("derby/ams-derby-init.sql")) {
      ScriptRunner runner = new ScriptRunner(connection);
      runner.setStopOnError(true);
      runner.setLogWriter(null);
      runner.setErrorLogWriter(null);
      runner.runScript(ddl);
    }
    DB_PROVIDER.init(dataSource);
    try (SqlSession db = DB_PROVIDER.get().openSession(true);
        Statement sql = db.getConnection().createStatement()) {
      sql.execute("CALL SYSCS_UTIL.SYSCS_SET_DATABASE_PROPERTY('derby.locks.waitTimeout', '10')");
    }
  }

  @AfterAll
  static void dropDerby() {
    SQLException dropped =
        assertThrows(
            SQLException.class, () -> DriverManager.getConnection(DERBY_URL + ";drop=true"));
    assertEquals("08006", dropped.getSQLState(), dropped::getMessage);
  }

  @BeforeEach
  void setUp() {
    binding = mockStatic(SqlSessionFactoryProvider.class);
    binding.when(SqlSessionFactoryProvider::getInstance).thenReturn(DB_PROVIDER);
    session = DB_PROVIDER.get().openSession(true);
    runtimeMapper = session.getMapper(TableRuntimeMapper.class);
    processMapper = session.getMapper(TableProcessMapper.class);
    metaMapper = session.getMapper(TableMetaMapper.class);

    tableManager = mock(TableManager.class);
    controller = new ProcessController(tableManager);
    ctx = mock(Context.class);
    pageValidator = mock(Validator.class);
    pageSizeValidator = mock(Validator.class);
  }

  @AfterEach
  void tearDown() {
    connector = null;
    try {
      session.close();
    } finally {
      binding.close();
    }
  }

  @Test
  void getTableProcessesReturnsEmptyPageForUnmanagedTable() {
    when(ctx.pathParam("catalog")).thenReturn("test_catalog");
    when(ctx.pathParam("db")).thenReturn("db");
    when(ctx.pathParam("table")).thenReturn("user");
    when(ctx.queryParam("type")).thenReturn(null);
    when(ctx.queryParam("status")).thenReturn(null);
    when(ctx.queryParamAsClass("page", Integer.class)).thenReturn(pageValidator);
    when(ctx.queryParamAsClass("pageSize", Integer.class)).thenReturn(pageSizeValidator);
    when(pageValidator.getOrDefault(1)).thenReturn(1);
    when(pageSizeValidator.getOrDefault(20)).thenReturn(20);
    when(ctx.json(any())).thenReturn(ctx);

    controller.getTableProcesses(ctx);

    ArgumentCaptor<OkResponse<PageResult<?>>> captor = ArgumentCaptor.forClass(OkResponse.class);
    verify(ctx).json(captor.capture());

    PageResult<?> result = captor.getValue().getResult();
    assertEquals(0, result.getTotal());
    assertEquals(0, result.getList().size());
  }

  @ParameterizedTest
  @CsvSource({
    "RUNNING,running",
    "SUCCESS,finished",
    "CANCELED,finished",
    "CLOSED,finished",
    "KILLED,finished",
    "FAILED,failed_terminal"
  })
  void crossTableProcessRejectedBeforeIdempotentReturnAndNonLocalCheck(
      ProcessStatus status, String stage) {
    long tableA = insertTableRuntime("cat", "db", "tbl_a_" + TABLE_SEQ.incrementAndGet());
    long tableB = insertTableRuntime("cat", "db", "tbl_b_" + TABLE_SEQ.incrementAndGet());
    long foreignPid = nextPid();
    insertProcess(tableB, foreignPid, "ext-" + foreignPid, status, "FULL", stage, "AMORO");
    saveCheckpoint(
        tableB,
        checkpointJson(
            ControlPhase.EXECUTING,
            foreignPid,
            TableActionClass.REWRITE_DATA,
            "FULL",
            ExecutionMode.OPTIMIZER_TASKS,
            false,
            null,
            null,
            false));

    OptimizingCanceller optimizingCanceller = mock(OptimizingCanceller.class);
    LocalMaintenanceCanceller localCanceller = mock(LocalMaintenanceCanceller.class);
    RemoteProcessCanceller remoteCanceller = mock(RemoteProcessCanceller.class);
    TableMailboxWaker waker = mock(TableMailboxWaker.class);
    // Even if tableA is non-local or already terminal, cross-table ownership must fail first.
    UnifiedProcessCancelService cancelService =
        UnifiedProcessCancelService.builder()
            .shardOwnershipVerifier(id -> false)
            .optimizingCanceller(optimizingCanceller)
            .localMaintenanceCanceller(localCanceller)
            .remoteProcessCanceller(remoteCanceller)
            .tableMailboxWaker(waker)
            .build();

    assertThrows(IllegalArgumentException.class, () -> cancelService.cancel(tableA, foreignPid));

    verifyNoInteractions(optimizingCanceller, localCanceller, remoteCanceller, waker);
    session.clearCache();
    TableProcessMeta untouched = processMapper.getProcessMeta(foreignPid);
    assertEquals(status, untouched.getStatus());
    assertEquals(0L, untouched.getStateVersion());
    assertFalse(loadCheckpoint(tableB).isCancelRequested());
  }

  @Test
  void crossTablePreRowPlanningRejectedWithoutMutatingTargetOrForeignTable() {
    long tableA = insertTableRuntime("cat", "db", "plan_a_" + TABLE_SEQ.incrementAndGet());
    long tableB = insertTableRuntime("cat", "db", "plan_b_" + TABLE_SEQ.incrementAndGet());
    long foreignPlanningPid = nextPid();

    ActionLaneStore lanes = new ActionLaneStore();
    lanes.registerLane(
        tableB,
        new ActionLaneEntry(
            foreignPlanningPid,
            TableActionClass.REWRITE_DATA,
            "MAJOR",
            ActionUrgency.REWRITE,
            "AMORO",
            null,
            10L));
    saveCheckpoint(
        tableB,
        checkpointJson(
            ControlPhase.PLANNING,
            foreignPlanningPid,
            TableActionClass.REWRITE_DATA,
            "MAJOR",
            null,
            false,
            null,
            null,
            false));

    OptimizingCanceller optimizingCanceller = mock(OptimizingCanceller.class);
    TableMailboxWaker waker = mock(TableMailboxWaker.class);
    UnifiedProcessCancelService cancelService =
        UnifiedProcessCancelService.builder()
            .actionLaneStore(lanes)
            .optimizingCanceller(optimizingCanceller)
            .tableMailboxWaker(waker)
            .build();

    assertThrows(
        ObjectNotExistsException.class, () -> cancelService.cancel(tableA, foreignPlanningPid));

    verifyNoInteractions(optimizingCanceller, waker);
    assertFalse(loadCheckpoint(tableB).isCancelRequested());
    lanes.evictCache(tableB);
    assertEquals(1, lanes.loadOrGetActiveLanes(tableB).size());
  }

  @ParameterizedTest
  @CsvSource({
    "SUCCESS,finished",
    "CANCELED,finished",
    "CLOSED,finished",
    "KILLED,finished",
    "FAILED,failed_terminal"
  })
  void alreadyTerminalOwnedProcessReturnsIdempotently(ProcessStatus status, String stage) {
    long tableId = insertTableRuntime("cat", "db", "term_" + TABLE_SEQ.incrementAndGet());
    long pid = nextPid();
    insertProcess(tableId, pid, "ext-" + pid, status, "expire-snapshots", stage, "sl-spark-http");

    RemoteProcessCanceller remoteCanceller = mock(RemoteProcessCanceller.class);
    TableMailboxWaker waker = mock(TableMailboxWaker.class);
    UnifiedProcessCancelService cancelService =
        UnifiedProcessCancelService.builder()
            .remoteProcessCanceller(remoteCanceller)
            .tableMailboxWaker(waker)
            .build();

    cancelService.cancel(tableId, pid);

    verifyNoInteractions(remoteCanceller, waker);
    session.clearCache();
    TableProcessMeta meta = processMapper.getProcessMeta(pid);
    assertEquals(status, meta.getStatus());
    assertEquals(0L, meta.getStateVersion());
  }

  @Test
  void nonLocalShardRejectedBeforeMutationForActiveAndTerminalAndPlanning() {
    long tableId = insertTableRuntime("cat", "db", "remote_shard_" + TABLE_SEQ.incrementAndGet());
    long activePid = nextPid();
    insertProcess(
        tableId, activePid, "job-active", ProcessStatus.RUNNING, "MAJOR", "executing", "AMORO");
    saveCheckpoint(
        tableId,
        checkpointJson(
            ControlPhase.EXECUTING,
            activePid,
            TableActionClass.REWRITE_DATA,
            "MAJOR",
            ExecutionMode.OPTIMIZER_TASKS,
            false,
            null,
            null,
            false));

    OptimizingCanceller optimizingCanceller = mock(OptimizingCanceller.class);
    TableMailboxWaker waker = mock(TableMailboxWaker.class);
    AtomicBoolean localOwner = new AtomicBoolean(false);
    UnifiedProcessCancelService cancelService =
        UnifiedProcessCancelService.builder()
            .shardOwnershipVerifier(id -> localOwner.get())
            .optimizingCanceller(optimizingCanceller)
            .tableMailboxWaker(waker)
            .build();

    NonLocalShardException activeEx =
        assertThrows(NonLocalShardException.class, () -> cancelService.cancel(tableId, activePid));
    assertEquals(tableId, activeEx.getTableId());
    verifyNoInteractions(optimizingCanceller, waker);
    assertFalse(loadCheckpoint(tableId).isCancelRequested());

    // Even terminal process checks shard ownership before short-circuiting.
    long terminalPid = nextPid();
    insertProcess(
        tableId,
        terminalPid,
        "job-done",
        ProcessStatus.SUCCESS,
        "expire-snapshots",
        "finished",
        "sl-spark-http");
    assertThrows(NonLocalShardException.class, () -> cancelService.cancel(tableId, terminalPid));

    // Also reject non-local shard when canceling pre-row PLANNING.
    long planningPid = nextPid();
    saveCheckpoint(
        tableId,
        checkpointJson(
            ControlPhase.PLANNING,
            planningPid,
            TableActionClass.REWRITE_DATA,
            "MAJOR",
            null,
            false,
            null,
            null,
            false));
    assertThrows(NonLocalShardException.class, () -> cancelService.cancel(tableId, planningPid));
    assertFalse(loadCheckpoint(tableId).isCancelRequested());
  }

  @Test
  void shardMigrationBetweenReadAndFencedLockSurfacesNonLocalShardException() {
    long tableId = insertTableRuntime("cat", "db", "migrated_" + TABLE_SEQ.incrementAndGet());
    long pid = nextPid();
    insertProcess(
        tableId,
        pid,
        "job-mig",
        ProcessStatus.RUNNING,
        "expire-snapshots",
        "running",
        "sl-spark-http");
    saveCheckpoint(
        tableId,
        checkpointJson(
            ControlPhase.EXECUTING,
            pid,
            TableActionClass.EXPIRE_VERSIONS,
            "expire-snapshots",
            ExecutionMode.EXTERNAL_ASYNC_ENGINE,
            false,
            null,
            ProcessRecoveryEvidence.TRACKING,
            false));

    AtomicBoolean local = new AtomicBoolean(true);
    ShardOwnershipVerifier verifier =
        id -> {
          boolean current = local.get();
          if (current) {
            // Simulate concurrent shard epoch migration right after the pre-tx ownership probe.
            local.set(false);
            assertEquals(1, runtimeMapper.updateShardEpochIfMatch(tableId, 0L, 1L));
          }
          return current;
        };
    RemoteProcessCanceller remoteCanceller = mock(RemoteProcessCanceller.class);
    UnifiedProcessCancelService cancelService =
        UnifiedProcessCancelService.builder()
            .shardOwnershipVerifier(verifier)
            .remoteProcessCanceller(remoteCanceller)
            .build();

    assertThrows(NonLocalShardException.class, () -> cancelService.cancel(tableId, pid));
    verifyNoInteractions(remoteCanceller);
    session.clearCache();
    assertEquals(ProcessStatus.RUNNING, processMapper.getProcessMeta(pid).getStatus());
  }

  @Test
  void preRowPlanningAndIdlePendingGrantCancelReleasesLanePinAndWakesMailbox() {
    long tableId = insertTableRuntime("cat", "db", "planning_" + TABLE_SEQ.incrementAndGet());
    long planningPid = nextPid();

    ActionLaneStore lanes = new ActionLaneStore();
    VersionPinStore pins = new VersionPinStore();
    lanes.registerLane(
        tableId,
        new ActionLaneEntry(
            planningPid,
            TableActionClass.REWRITE_DATA,
            "MAJOR",
            ActionUrgency.REWRITE,
            "AMORO",
            null,
            100L));
    pins.addPin(
        tableId,
        VersionPin.of(
            planningPid,
            TableActionClass.REWRITE_DATA,
            TableVersionStamp.BASE_DOMAIN,
            9L,
            100L,
            100L));
    saveCheckpoint(
        tableId,
        checkpointJson(
            ControlPhase.PLANNING,
            planningPid,
            TableActionClass.REWRITE_DATA,
            "MAJOR",
            null,
            false,
            null,
            null,
            false));

    OptimizingCanceller optimizingCanceller = mock(OptimizingCanceller.class);
    when(optimizingCanceller.cancel(tableId, planningPid)).thenReturn(true);
    TableMailboxWaker waker = mock(TableMailboxWaker.class);
    UnifiedProcessCancelService cancelService =
        UnifiedProcessCancelService.builder()
            .actionLaneStore(lanes)
            .versionPinStore(pins)
            .optimizingCanceller(optimizingCanceller)
            .tableMailboxWaker(waker)
            .build();

    cancelService.cancel(tableId, planningPid);

    verify(optimizingCanceller).cancel(tableId, planningPid);
    verify(waker).wakeUp(tableId);
    LifecycleCheckpoint after = loadCheckpoint(tableId);
    assertEquals(ControlPhase.IDLE, after.getPhase());
    assertEquals(0L, after.getProcessId());
    assertFalse(after.isCancelRequested());
    lanes.evictCache(tableId);
    pins.evictCache(tableId);
    assertTrue(lanes.loadOrGetActiveLanes(tableId).isEmpty());
    assertTrue(pins.loadOrGetActivePins(tableId).isEmpty());
    // Clean IDLE reset after PLANNING cancel must not block subsequent table drops.
    try (NestedSqlSession dropSession =
        NestedSqlSession.openSession(() -> DB_PROVIDER.get().openSession(true))) {
      ManagedProcessFinalizer.verifySafeToDropInTransaction(dropSession, tableId);
    }

    // Pre-row maintenance PLANNING cancels via cancelByProcessId without invoking
    // OptimizingCanceller.
    long maintPlanningPid = nextPid();
    lanes.registerLane(
        tableId,
        new ActionLaneEntry(
            maintPlanningPid,
            TableActionClass.EXPIRE_VERSIONS,
            "expire-snapshots",
            ActionUrgency.NORMAL_MAINTENANCE,
            "LOCAL_AMS",
            null,
            200L));
    saveCheckpoint(
        tableId,
        checkpointJson(
            ControlPhase.PLANNING,
            maintPlanningPid,
            TableActionClass.EXPIRE_VERSIONS,
            "expire-snapshots",
            null,
            false,
            null,
            null,
            false));

    assertTrue(cancelService.cancelByProcessId(maintPlanningPid));
    verify(optimizingCanceller, never()).cancel(tableId, maintPlanningPid);
    verify(waker, org.mockito.Mockito.times(2)).wakeUp(tableId);
    LifecycleCheckpoint maintAfter = loadCheckpoint(tableId);
    assertEquals(ControlPhase.IDLE, maintAfter.getPhase());
    assertEquals(0L, maintAfter.getProcessId());
    assertFalse(maintAfter.isCancelRequested());
    lanes.evictCache(tableId);
    assertTrue(lanes.loadOrGetActiveLanes(tableId).isEmpty());

    // Pre-row IDLE pending grant (group queued before PLANNING transition) also cancels cleanly.
    long idlePendingPid = nextPid();
    saveCheckpoint(
        tableId,
        checkpointJson(
            ControlPhase.IDLE,
            idlePendingPid,
            TableActionClass.REWRITE_DATA,
            "MAJOR",
            null,
            false,
            null,
            null,
            false));
    when(optimizingCanceller.cancel(tableId, idlePendingPid)).thenReturn(true);
    cancelService.cancel(tableId, idlePendingPid);
    verify(optimizingCanceller).cancel(tableId, idlePendingPid);
    LifecycleCheckpoint idleAfter = loadCheckpoint(tableId);
    assertEquals(ControlPhase.IDLE, idleAfter.getPhase());
    assertEquals(0L, idleAfter.getProcessId());
    assertFalse(idleAfter.isCancelRequested());
  }

  @Test
  void preRowPlanningRejectsNonPlanningCheckpointOrBareLaneWithoutRow() {
    ActionLaneStore lanes = new ActionLaneStore();
    VersionPinStore pins = new VersionPinStore();
    OptimizingCanceller optimizingCanceller = mock(OptimizingCanceller.class);
    TableMailboxWaker waker = mock(TableMailboxWaker.class);
    UnifiedProcessCancelService cancelService =
        UnifiedProcessCancelService.builder()
            .actionLaneStore(lanes)
            .versionPinStore(pins)
            .optimizingCanceller(optimizingCanceller)
            .tableMailboxWaker(waker)
            .build();

    for (ControlPhase nonPlanningPhase :
        new ControlPhase[] {
          ControlPhase.EXECUTING,
          ControlPhase.DRAINING,
          ControlPhase.COMMITTING,
          ControlPhase.RECONCILING_COMMIT
        }) {
      long tableId = insertTableRuntime("cat", "db", "nonplan_" + TABLE_SEQ.incrementAndGet());
      long pid = nextPid();
      lanes.registerLane(
          tableId,
          new ActionLaneEntry(
              pid,
              TableActionClass.REWRITE_DATA,
              "MAJOR",
              ActionUrgency.REWRITE,
              "AMORO",
              null,
              10L));
      pins.addPin(
          tableId,
          VersionPin.of(
              pid, TableActionClass.REWRITE_DATA, TableVersionStamp.BASE_DOMAIN, 9L, 10L, 10L));
      saveCheckpoint(
          tableId,
          checkpointJson(
              nonPlanningPhase,
              pid,
              TableActionClass.REWRITE_DATA,
              "MAJOR",
              ExecutionMode.OPTIMIZER_TASKS,
              false,
              null,
              null,
              false));

      assertThrows(ObjectNotExistsException.class, () -> cancelService.cancel(tableId, pid));
      assertFalse(cancelService.cancelByProcessId(pid));
      assertEquals(nonPlanningPhase, loadCheckpoint(tableId).getPhase());
      assertFalse(loadCheckpoint(tableId).isCancelRequested());
      lanes.evictCache(tableId);
      pins.evictCache(tableId);
      assertEquals(1, lanes.loadOrGetActiveLanes(tableId).size());
      assertEquals(1, pins.loadOrGetActivePins(tableId).size());
    }

    // Unknown checkpoint (no lifecycle row) with only a bare lane must also reject.
    long bareTableId = insertTableRuntime("cat", "db", "bare_" + TABLE_SEQ.incrementAndGet());
    long barePid = nextPid();
    lanes.registerLane(
        bareTableId,
        new ActionLaneEntry(
            barePid,
            TableActionClass.EXPIRE_VERSIONS,
            "expire-snapshots",
            ActionUrgency.NORMAL_MAINTENANCE,
            "LOCAL_AMS",
            null,
            10L));
    pins.addPin(
        bareTableId,
        VersionPin.of(
            barePid,
            TableActionClass.EXPIRE_VERSIONS,
            TableVersionStamp.BASE_DOMAIN,
            9L,
            10L,
            10L));

    assertThrows(ObjectNotExistsException.class, () -> cancelService.cancel(bareTableId, barePid));
    assertFalse(cancelService.cancelByProcessId(barePid));
    lanes.evictCache(bareTableId);
    pins.evictCache(bareTableId);
    assertEquals(1, lanes.loadOrGetActiveLanes(bareTableId).size());
    assertEquals(1, pins.loadOrGetActivePins(bareTableId).size());
    verifyNoInteractions(optimizingCanceller, waker);
  }

  @Test
  void externalPreparedWithoutMatchingSubmitIntentMovesToUnknownSubmitHold() {
    ActionLaneStore lanes = new ActionLaneStore();
    VersionPinStore pins = new VersionPinStore();
    RemoteProcessCanceller remoteCanceller = mock(RemoteProcessCanceller.class);
    TableMailboxWaker waker = mock(TableMailboxWaker.class);
    UnifiedProcessCancelService cancelService =
        UnifiedProcessCancelService.builder()
            .actionLaneStore(lanes)
            .versionPinStore(pins)
            .remoteProcessCanceller(remoteCanceller)
            .tableMailboxWaker(waker)
            .build();

    // Missing submitIntentKey on PREPARED must NOT immediately cancel.
    long missingKeyTable =
        insertTableRuntime("cat", "db", "prep_nokey_" + TABLE_SEQ.incrementAndGet());
    long missingKeyPid = nextPid();
    insertProcess(
        missingKeyTable,
        missingKeyPid,
        null,
        ProcessStatus.PENDING,
        "expire-snapshots",
        "prepared",
        "sl-spark-http");
    lanes.registerLane(
        missingKeyTable,
        new ActionLaneEntry(
            missingKeyPid,
            TableActionClass.EXPIRE_VERSIONS,
            "expire-snapshots",
            ActionUrgency.NORMAL_MAINTENANCE,
            "sl-spark-http",
            null,
            1L));
    pins.addPin(
        missingKeyTable,
        VersionPin.of(
            missingKeyPid,
            TableActionClass.EXPIRE_VERSIONS,
            TableVersionStamp.BASE_DOMAIN,
            5L,
            1L,
            1L));
    saveCheckpoint(
        missingKeyTable,
        checkpointJson(
            ControlPhase.EXECUTING,
            missingKeyPid,
            TableActionClass.EXPIRE_VERSIONS,
            "expire-snapshots",
            ExecutionMode.EXTERNAL_ASYNC_ENGINE,
            false,
            null,
            ProcessRecoveryEvidence.PREPARED,
            false));

    cancelService.cancel(missingKeyTable, missingKeyPid);
    verify(remoteCanceller)
        .cancel(missingKeyTable, missingKeyPid, UnifiedProcessCancelService.DEFAULT_CANCEL_REASON);
    verify(waker).wakeUp(missingKeyTable);
    LifecycleCheckpoint missingKeyAfter = loadCheckpoint(missingKeyTable);
    assertTrue(missingKeyAfter.isCancelRequested());
    assertEquals(
        ProcessRecoveryEvidence.UNKNOWN_SUBMIT_HOLD, missingKeyAfter.getRemoteSubmitState());
    assertNull(missingKeyAfter.getSubmitIntentKey());
    session.clearCache();
    assertEquals(ProcessStatus.PENDING, processMapper.getProcessMeta(missingKeyPid).getStatus());
    lanes.evictCache(missingKeyTable);
    pins.evictCache(missingKeyTable);
    assertEquals(1, lanes.loadOrGetActiveLanes(missingKeyTable).size());
    assertEquals(1, pins.loadOrGetActivePins(missingKeyTable).size());

    // Mismatched retryNumber in submitIntentKey must also hold as UNKNOWN_SUBMIT_HOLD.
    long mismatchTable =
        insertTableRuntime("cat", "db", "prep_mismatch_" + TABLE_SEQ.incrementAndGet());
    long mismatchPid = nextPid();
    String staleIntentKey = ProcessRecoveryEvidence.intentKey(mismatchTable, mismatchPid, 1);
    insertProcess(
        mismatchTable,
        mismatchPid,
        null,
        ProcessStatus.PENDING,
        "expire-snapshots",
        "prepared",
        "sl-spark-http");
    lanes.registerLane(
        mismatchTable,
        new ActionLaneEntry(
            mismatchPid,
            TableActionClass.EXPIRE_VERSIONS,
            "expire-snapshots",
            ActionUrgency.NORMAL_MAINTENANCE,
            "sl-spark-http",
            null,
            1L));
    saveCheckpoint(
        mismatchTable,
        checkpointJson(
            ControlPhase.EXECUTING,
            mismatchPid,
            TableActionClass.EXPIRE_VERSIONS,
            "expire-snapshots",
            ExecutionMode.EXTERNAL_ASYNC_ENGINE,
            false,
            staleIntentKey,
            ProcessRecoveryEvidence.PREPARED,
            false));

    cancelService.cancel(mismatchTable, mismatchPid);
    verify(remoteCanceller)
        .cancel(mismatchTable, mismatchPid, UnifiedProcessCancelService.DEFAULT_CANCEL_REASON);
    verify(waker).wakeUp(mismatchTable);
    LifecycleCheckpoint mismatchAfter = loadCheckpoint(mismatchTable);
    assertTrue(mismatchAfter.isCancelRequested());
    assertEquals(ProcessRecoveryEvidence.UNKNOWN_SUBMIT_HOLD, mismatchAfter.getRemoteSubmitState());
    assertEquals(staleIntentKey, mismatchAfter.getSubmitIntentKey());
    session.clearCache();
    assertEquals(ProcessStatus.PENDING, processMapper.getProcessMeta(mismatchPid).getStatus());
  }

  @Test
  void retryExhaustedFailedExternalProcessIsTerminalForCancelAndRespectsConfig() throws Exception {
    long tableId = insertTableRuntime("cat", "db", "retry_term_" + TABLE_SEQ.incrementAndGet());
    long exhaustedPid = nextPid();
    insertProcess(
        tableId,
        exhaustedPid,
        "spark-failed-3",
        ProcessStatus.FAILED,
        "expire-snapshots",
        "running",
        "sl-spark-http",
        AmoroManagementConf.LIFECYCLE_REMOTE_MAINTENANCE_MAX_RETRY_COUNT.defaultValue());

    RemoteProcessCanceller remoteCanceller = mock(RemoteProcessCanceller.class);
    TableMailboxWaker waker = mock(TableMailboxWaker.class);
    UnifiedProcessCancelService cancelService =
        UnifiedProcessCancelService.builder()
            .remoteProcessCanceller(remoteCanceller)
            .tableMailboxWaker(waker)
            .build();

    cancelService.cancel(tableId, exhaustedPid);
    verifyNoInteractions(remoteCanceller, waker);
    session.clearCache();
    TableProcessMeta untouched = processMapper.getProcessMeta(exhaustedPid);
    assertEquals(ProcessStatus.FAILED, untouched.getStatus());
    assertEquals("running", untouched.getProcessStage());
    assertEquals(0L, untouched.getStateVersion());

    // DashboardServer wires LIFECYCLE_REMOTE_MAINTENANCE_MAX_RETRY_COUNT from Configurations.
    String tbl = "cfg_retry_" + TABLE_SEQ.incrementAndGet();
    long cfgTableId = insertTableRuntime("cat", "db", tbl);
    long terminalAt2Pid = nextPid();
    long retryableAt1Pid = nextPid();
    insertProcess(
        cfgTableId,
        terminalAt2Pid,
        "spark-failed-2",
        ProcessStatus.FAILED,
        "expire-snapshots",
        "failed",
        "sl-spark-http",
        2);
    insertProcess(
        cfgTableId,
        retryableAt1Pid,
        "spark-failed-1",
        ProcessStatus.FAILED,
        "expire-snapshots",
        "failed",
        "sl-spark-http",
        1);
    when(tableManager.getServerTableIdentifier(
            TableIdentifier.of("cat", "db", tbl).buildTableIdentifier()))
        .thenReturn(ServerTableIdentifier.of(cfgTableId, "cat", "db", tbl, TableFormat.PAIMON));

    Configurations conf = new Configurations();
    conf.set(AmoroManagementConf.LIFECYCLE_REMOTE_MAINTENANCE_MAX_RETRY_COUNT, 2);
    DefaultTableService tableService = mock(DefaultTableService.class);
    when(tableService.isInitialized()).thenReturn(true);
    AmoroServiceContainer ams = mock(AmoroServiceContainer.class);
    when(ams.getTableService()).thenReturn(tableService);
    DashboardServer server =
        new DashboardServer(
            conf, mock(CatalogManager.class), tableManager, mock(OptimizerManager.class), ams);
    Javalin app = startDashboardApp(server);
    try {
      String base = "/api/ams/v1/tables/catalogs/cat/dbs/db/tables/" + tbl;
      JsonNode respTerminal = postJson(base + "/processes/" + terminalAt2Pid + "/cancel");
      assertEquals(200, respTerminal.path("code").asInt(), respTerminal.toString());
      JsonNode respRetryable = postJson(base + "/processes/" + retryableAt1Pid + "/cancel");
      assertEquals(200, respRetryable.path("code").asInt(), respRetryable.toString());

      session.clearCache();
      TableProcessMeta terminalMeta = processMapper.getProcessMeta(terminalAt2Pid);
      assertEquals(ProcessStatus.FAILED, terminalMeta.getStatus());
      assertEquals(0L, terminalMeta.getStateVersion());

      TableProcessMeta canceledMeta = processMapper.getProcessMeta(retryableAt1Pid);
      assertEquals(ProcessStatus.CANCELING, canceledMeta.getStatus());
      assertEquals("canceling", canceledMeta.getProcessStage());
      assertEquals(1L, canceledMeta.getStateVersion());
    } finally {
      app.stop();
    }
  }

  @Test
  void cancelAllThreeChannelsUpdatesExpectedFencedStates() {
    ActionLaneStore lanes = new ActionLaneStore();
    VersionPinStore pins = new VersionPinStore();
    OptimizingCanceller optimizingCanceller = mock(OptimizingCanceller.class);
    LocalMaintenanceCanceller localCanceller = mock(LocalMaintenanceCanceller.class);
    RemoteProcessCanceller remoteCanceller = mock(RemoteProcessCanceller.class);
    TableMailboxWaker waker = mock(TableMailboxWaker.class);
    when(optimizingCanceller.cancel(anyLong(), anyLong())).thenReturn(true);

    UnifiedProcessCancelService cancelService =
        UnifiedProcessCancelService.builder()
            .actionLaneStore(lanes)
            .versionPinStore(pins)
            .optimizingCanceller(optimizingCanceller)
            .localMaintenanceCanceller(localCanceller)
            .remoteProcessCanceller(remoteCanceller)
            .tableMailboxWaker(waker)
            .build();

    // 1. OPTIMIZER_TASKS
    long optTable = insertTableRuntime("cat", "db", "opt_" + TABLE_SEQ.incrementAndGet());
    long optPid = nextPid();
    insertProcess(optTable, optPid, "", ProcessStatus.RUNNING, "MAJOR", "executing", "AMORO");
    saveCheckpoint(
        optTable,
        checkpointJson(
            ControlPhase.EXECUTING,
            optPid,
            TableActionClass.REWRITE_DATA,
            "MAJOR",
            ExecutionMode.OPTIMIZER_TASKS,
            false,
            null,
            null,
            false));
    cancelService.cancel(optTable, optPid);
    verify(optimizingCanceller).cancel(optTable, optPid);
    verify(waker).wakeUp(optTable);
    assertTrue(loadCheckpoint(optTable).isCancelRequested());
    session.clearCache();
    assertEquals(ProcessStatus.RUNNING, processMapper.getProcessMeta(optPid).getStatus());

    // 2. LOCAL_AMS_MAINTENANCE (persists cancelRequested + CANCELING + invokes local hook, keeps
    // lane)
    long localTable = insertTableRuntime("cat", "db", "local_" + TABLE_SEQ.incrementAndGet());
    long localPid = nextPid();
    insertProcess(
        localTable,
        localPid,
        null,
        ProcessStatus.RUNNING,
        "expire-snapshots",
        "executing",
        "LOCAL_AMS");
    lanes.registerLane(
        localTable,
        new ActionLaneEntry(
            localPid,
            TableActionClass.EXPIRE_VERSIONS,
            "expire-snapshots",
            ActionUrgency.NORMAL_MAINTENANCE,
            "LOCAL_AMS",
            null,
            1L));
    saveCheckpoint(
        localTable,
        checkpointJson(
            ControlPhase.EXECUTING,
            localPid,
            TableActionClass.EXPIRE_VERSIONS,
            "expire-snapshots",
            ExecutionMode.LOCAL_AMS_MAINTENANCE,
            false,
            null,
            null,
            false));
    cancelService.cancel(localTable, localPid);
    verify(localCanceller)
        .cancel(localTable, localPid, UnifiedProcessCancelService.DEFAULT_CANCEL_REASON);
    verify(waker).wakeUp(localTable);
    assertTrue(loadCheckpoint(localTable).isCancelRequested());
    session.clearCache();
    TableProcessMeta localMeta = processMapper.getProcessMeta(localPid);
    assertEquals(ProcessStatus.CANCELING, localMeta.getStatus());
    assertEquals("canceling", localMeta.getProcessStage());
    assertEquals(1L, localMeta.getStateVersion());
    lanes.evictCache(localTable);
    assertEquals(1, lanes.loadOrGetActiveLanes(localTable).size());

    // 3a. EXTERNAL_ASYNC_ENGINE - PREPARED (immediate CANCELED, clear Lane/Pin, reset checkpoint to
    // IDLE)
    long prepTable = insertTableRuntime("cat", "db", "prep_" + TABLE_SEQ.incrementAndGet());
    long prepPid = nextPid();
    insertProcess(
        prepTable,
        prepPid,
        null,
        ProcessStatus.PENDING,
        "expire-snapshots",
        "prepared",
        "sl-spark-http");
    lanes.registerLane(
        prepTable,
        new ActionLaneEntry(
            prepPid,
            TableActionClass.EXPIRE_VERSIONS,
            "expire-snapshots",
            ActionUrgency.NORMAL_MAINTENANCE,
            "sl-spark-http",
            null,
            1L));
    pins.addPin(
        prepTable,
        VersionPin.of(
            prepPid, TableActionClass.EXPIRE_VERSIONS, TableVersionStamp.BASE_DOMAIN, 5L, 1L, 1L));
    saveCheckpoint(
        prepTable,
        checkpointJson(
            ControlPhase.EXECUTING,
            prepPid,
            TableActionClass.EXPIRE_VERSIONS,
            "expire-snapshots",
            ExecutionMode.EXTERNAL_ASYNC_ENGINE,
            false,
            ProcessRecoveryEvidence.intentKey(prepTable, prepPid, 0),
            ProcessRecoveryEvidence.PREPARED,
            false));
    cancelService.cancel(prepTable, prepPid);
    verify(remoteCanceller, never()).cancel(eq(prepTable), eq(prepPid), anyString());
    verify(waker).wakeUp(prepTable);
    session.clearCache();
    TableProcessMeta prepMeta = processMapper.getProcessMeta(prepPid);
    assertEquals(ProcessStatus.CANCELED, prepMeta.getStatus());
    assertEquals("finished", prepMeta.getProcessStage());
    LifecycleCheckpoint prepAfter = loadCheckpoint(prepTable);
    assertEquals(ControlPhase.IDLE, prepAfter.getPhase());
    assertEquals(0L, prepAfter.getProcessId());
    assertFalse(prepAfter.isCancelRequested());
    assertNull(prepAfter.getRemoteSubmitState());
    lanes.evictCache(prepTable);
    pins.evictCache(prepTable);
    assertTrue(lanes.loadOrGetActiveLanes(prepTable).isEmpty());
    assertTrue(pins.loadOrGetActivePins(prepTable).isEmpty());
    // Repeated cancel on already-canceled PREPARED row succeeds idempotently.
    cancelService.cancel(prepTable, prepPid);

    // 3b. EXTERNAL_ASYNC_ENGINE - DISPATCHING (cancelRequested = true, hold UNKNOWN_SUBMIT_HOLD)
    long dispTable = insertTableRuntime("cat", "db", "disp_" + TABLE_SEQ.incrementAndGet());
    long dispPid = nextPid();
    String dispIntent = ProcessRecoveryEvidence.intentKey(dispTable, dispPid, 0);
    insertProcess(
        dispTable,
        dispPid,
        null,
        ProcessStatus.PENDING,
        "clean-orphans",
        "dispatching",
        "sl-spark-http");
    lanes.registerLane(
        dispTable,
        new ActionLaneEntry(
            dispPid,
            TableActionClass.RECLAIM_STORAGE,
            "clean-orphans",
            ActionUrgency.NORMAL_MAINTENANCE,
            "sl-spark-http",
            null,
            1L));
    saveCheckpoint(
        dispTable,
        checkpointJson(
            ControlPhase.EXECUTING,
            dispPid,
            TableActionClass.RECLAIM_STORAGE,
            "clean-orphans",
            ExecutionMode.EXTERNAL_ASYNC_ENGINE,
            false,
            dispIntent,
            ProcessRecoveryEvidence.DISPATCHING,
            false));
    cancelService.cancel(dispTable, dispPid);
    verify(remoteCanceller)
        .cancel(dispTable, dispPid, UnifiedProcessCancelService.DEFAULT_CANCEL_REASON);
    verify(waker).wakeUp(dispTable);
    LifecycleCheckpoint dispAfter = loadCheckpoint(dispTable);
    assertTrue(dispAfter.isCancelRequested());
    assertEquals(ProcessRecoveryEvidence.UNKNOWN_SUBMIT_HOLD, dispAfter.getRemoteSubmitState());
    assertEquals(dispIntent, dispAfter.getSubmitIntentKey());
    assertTrue(dispAfter.getUnknownHoldSinceMs() > 0L);
    session.clearCache();
    assertEquals(ProcessStatus.PENDING, processMapper.getProcessMeta(dispPid).getStatus());
    lanes.evictCache(dispTable);
    assertEquals(1, lanes.loadOrGetActiveLanes(dispTable).size());

    // 3c. EXTERNAL_ASYNC_ENGINE - TRACKING (externalId present -> CANCELING + hook + sustained
    // slot)
    long trackTable = insertTableRuntime("cat", "db", "track_" + TABLE_SEQ.incrementAndGet());
    long trackPid = nextPid();
    insertProcess(
        trackTable,
        trackPid,
        "spark-app-99",
        ProcessStatus.RUNNING,
        "clean-orphans",
        "running",
        "sl-spark-http");
    lanes.registerLane(
        trackTable,
        new ActionLaneEntry(
            trackPid,
            TableActionClass.RECLAIM_STORAGE,
            "clean-orphans",
            ActionUrgency.NORMAL_MAINTENANCE,
            "sl-spark-http",
            null,
            1L));
    saveCheckpoint(
        trackTable,
        checkpointJson(
            ControlPhase.EXECUTING,
            trackPid,
            TableActionClass.RECLAIM_STORAGE,
            "clean-orphans",
            ExecutionMode.EXTERNAL_ASYNC_ENGINE,
            false,
            ProcessRecoveryEvidence.intentKey(trackTable, trackPid, 0),
            ProcessRecoveryEvidence.TRACKING,
            false));
    assertTrue(cancelService.cancelByProcessId(trackPid));
    assertFalse(cancelService.cancelByProcessId(nextPid()));
    verify(remoteCanceller)
        .cancel(trackTable, trackPid, UnifiedProcessCancelService.DEFAULT_CANCEL_REASON);
    verify(waker).wakeUp(trackTable);
    assertTrue(loadCheckpoint(trackTable).isCancelRequested());
    session.clearCache();
    TableProcessMeta trackMeta = processMapper.getProcessMeta(trackPid);
    assertEquals(ProcessStatus.CANCELING, trackMeta.getStatus());
    assertEquals("canceling", trackMeta.getProcessStage());
    assertEquals("spark-app-99", trackMeta.getExternalProcessIdentifier());
    lanes.evictCache(trackTable);
    assertEquals(1, lanes.loadOrGetActiveLanes(trackTable).size());
  }

  @ParameterizedTest
  @CsvSource({"false,false", "true,false", "true,true"})
  void cancelUnboundHoldSettlesOnlyTargetAndWakesMailbox(boolean legacy, boolean sibling) {
    long tableId = insertTableRuntime("cat", "db", "hold_" + TABLE_SEQ.incrementAndGet());
    long pid = nextPid();
    long other = nextPid();
    insertProcess(
        tableId,
        pid,
        null,
        ProcessStatus.PENDING,
        "clean-orphans",
        "unknown_submit_hold",
        "sl-spark-http");
    if (sibling) {
      insertProcess(
          tableId,
          other,
          "other",
          ProcessStatus.RUNNING,
          "expire-snapshots",
          "running",
          "sl-spark-http");
    }
    if (legacy) {
      saveCheckpoint(
          tableId,
          checkpointJson(ControlPhase.IDLE, 0L, null, null, null, false, null, null, true));
    } else {
      saveCheckpoint(
          tableId,
          checkpointJson(
              ControlPhase.EXECUTING,
              pid,
              TableActionClass.RECLAIM_STORAGE,
              "clean-orphans",
              ExecutionMode.EXTERNAL_ASYNC_ENGINE,
              true,
              ProcessRecoveryEvidence.intentKey(tableId, pid, 0),
              ProcessRecoveryEvidence.UNKNOWN_SUBMIT_HOLD,
              false));
      assertEquals(
          1,
          processMapper.updateProcessIfVersion(
              tableId,
              pid,
              null,
              ProcessStatus.PENDING,
              "unknown_submit_hold",
              0,
              0L,
              "original timeout",
              Collections.emptyMap(),
              Collections.emptyMap(),
              0L));
    }
    ActionLaneStore lanes = new ActionLaneStore();
    VersionPinStore pins = new VersionPinStore();
    lanes.registerLane(
        tableId,
        new ActionLaneEntry(
            pid,
            TableActionClass.RECLAIM_STORAGE,
            "clean-orphans",
            ActionUrgency.NORMAL_MAINTENANCE,
            "sl-spark-http",
            null,
            1L));
    pins.addPin(
        tableId,
        VersionPin.of(
            pid, TableActionClass.RECLAIM_STORAGE, TableVersionStamp.BASE_DOMAIN, 5L, 1L, 1L));
    RemoteProcessCanceller remote = mock(RemoteProcessCanceller.class);
    TableMailboxWaker waker = mock(TableMailboxWaker.class);
    UnifiedProcessCancelService service =
        UnifiedProcessCancelService.builder()
            .actionLaneStore(lanes)
            .versionPinStore(pins)
            .remoteProcessCanceller(remote)
            .tableMailboxWaker(waker)
            .build();

    service.cancel(tableId, pid);
    service.cancel(tableId, pid);
    LifecycleCheckpoint after = loadCheckpoint(tableId);
    assertEquals(ControlPhase.IDLE, after.getPhase());
    assertEquals(0L, after.getProcessId());
    assertFalse(after.isCancelRequested());
    assertNull(after.getRemoteSubmitState());
    assertNull(after.getSubmitIntentKey());
    assertEquals(0L, after.getUnknownHoldSinceMs());
    assertEquals(sibling, after.isLegacyRecoveryBarrierActive());
    if (sibling) {
      assertEquals(ProcessStatus.RUNNING, processMapper.getProcessMeta(other).getStatus());
    }
    TableProcessMeta row = processMapper.getProcessMeta(pid);
    assertEquals(ProcessStatus.CANCELED, row.getStatus());
    assertEquals("finished", row.getProcessStage());
    assertTrue(row.getFinishTime() > 0L);
    assertEquals(
        legacy ? "Canceled while in unknown submit hold" : "original timeout",
        row.getFailMessage());
    assertTrue(new ActionLaneStore().loadOrGetActiveLanes(tableId).isEmpty());
    assertTrue(new VersionPinStore().loadOrGetActivePins(tableId).isEmpty());
    verify(remote).cancel(tableId, pid, UnifiedProcessCancelService.DEFAULT_CANCEL_REASON);
    verify(waker).wakeUp(tableId);
  }

  @Test
  void legacyMultiPidBarrierPersistsPerPidCancelingKeepingSiblingAliveAcrossRestart() {
    long tableId = insertTableRuntime("cat", "db", "barrier_" + TABLE_SEQ.incrementAndGet());
    long pidA = nextPid();
    long pidB = nextPid();
    insertProcess(
        tableId,
        pidA,
        "spark-legacy-a",
        ProcessStatus.RUNNING,
        "expire-snapshots",
        "running",
        "sl-spark-http");
    insertProcess(
        tableId,
        pidB,
        "spark-legacy-b",
        ProcessStatus.RUNNING,
        "clean-orphans",
        "running",
        "sl-spark-http");
    saveCheckpoint(
        tableId, checkpointJson(ControlPhase.IDLE, 0L, null, null, null, false, null, null, true));

    RemoteProcessCanceller remoteCanceller = mock(RemoteProcessCanceller.class);
    TableMailboxWaker waker = mock(TableMailboxWaker.class);
    UnifiedProcessCancelService cancelService =
        UnifiedProcessCancelService.builder()
            .remoteProcessCanceller(remoteCanceller)
            .tableMailboxWaker(waker)
            .build();

    cancelService.cancel(tableId, pidA);

    // CRITICAL INVARIANT: global LifecycleCheckpoint.cancelRequested MUST remain false!
    LifecycleCheckpoint checkpointAfter = loadCheckpoint(tableId);
    assertTrue(checkpointAfter.isLegacyRecoveryBarrierActive());
    assertFalse(checkpointAfter.isCancelRequested());

    // Only PID A receives CANCELING + CAS increment; PID B stays RUNNING untouched!
    session.clearCache();
    TableProcessMeta metaA = processMapper.getProcessMeta(pidA);
    TableProcessMeta metaB = processMapper.getProcessMeta(pidB);
    assertEquals(ProcessStatus.CANCELING, metaA.getStatus());
    assertEquals("canceling", metaA.getProcessStage());
    assertEquals(1L, metaA.getStateVersion());
    assertEquals(ProcessStatus.RUNNING, metaB.getStatus());
    assertEquals("running", metaB.getProcessStage());
    assertEquals(0L, metaB.getStateVersion());

    verify(remoteCanceller)
        .cancel(tableId, pidA, UnifiedProcessCancelService.DEFAULT_CANCEL_REASON);
    verify(remoteCanceller, never()).cancel(eq(tableId), eq(pidB), anyString());
    verify(waker).wakeUp(tableId);

    // Simulated restart recovery scan resolves PID A -> TRACK_CANCELING and PID B ->
    // TRACK_EXTERNAL.
    List<TableProcessMeta> nonTerminal =
        processMapper.selectNonTerminalProcesses(Collections.singletonList(tableId), 0L, 0L, 10);
    assertEquals(2, nonTerminal.size());
    assertEquals(
        Outcome.TRACK_CANCELING,
        ProcessChannelResolver.resolve(
                nonTerminal.get(0), TableFormat.PAIMON, ProcessRecoveryEvidence.none())
            .getOutcome());
    assertEquals(
        Outcome.TRACK_EXTERNAL,
        ProcessChannelResolver.resolve(
                nonTerminal.get(1), TableFormat.PAIMON, ProcessRecoveryEvidence.none())
            .getOutcome());
  }

  @Test
  void bothDashboardCancelRoutesDelegateToProcessControllerAndMapErrors() throws Exception {
    String tbl = "http_tbl_" + TABLE_SEQ.incrementAndGet();
    long tableId = insertTableRuntime("local_cat", "analytics", tbl);
    long foreignTableId = insertTableRuntime("local_cat", "analytics", tbl + "_other");
    long pidLegacyRoute = nextPid();
    long pidNewRoute = nextPid();
    long foreignPid = nextPid();

    insertProcess(
        tableId,
        pidLegacyRoute,
        "spark-old-route",
        ProcessStatus.RUNNING,
        "expire-snapshots",
        "running",
        "sl-spark-http");
    insertProcess(
        tableId,
        pidNewRoute,
        "spark-new-route",
        ProcessStatus.RUNNING,
        "clean-orphans",
        "running",
        "sl-spark-http");
    insertProcess(
        foreignTableId,
        foreignPid,
        "foreign-job",
        ProcessStatus.SUCCESS,
        "FULL",
        "finished",
        "AMORO");
    saveCheckpoint(
        tableId, checkpointJson(ControlPhase.IDLE, 0L, null, null, null, false, null, null, true));

    when(tableManager.getServerTableIdentifier(
            TableIdentifier.of("local_cat", "analytics", tbl).buildTableIdentifier()))
        .thenReturn(
            ServerTableIdentifier.of(tableId, "local_cat", "analytics", tbl, TableFormat.PAIMON));

    AtomicBoolean localOwner = new AtomicBoolean(true);
    RemoteProcessCanceller remoteCanceller = mock(RemoteProcessCanceller.class);
    UnifiedProcessCancelService cancelService =
        UnifiedProcessCancelService.builder()
            .shardOwnershipVerifier(id -> localOwner.get())
            .remoteProcessCanceller(remoteCanceller)
            .build();

    DashboardServer server =
        new DashboardServer(
            new Configurations(),
            mock(CatalogManager.class),
            tableManager,
            mock(OptimizerManager.class),
            mock(AmoroServiceContainer.class),
            cancelService);
    Javalin app = startDashboardApp(server);
    try {
      String base = "/api/ams/v1/tables/catalogs/local_cat/dbs/analytics/tables/" + tbl;

      JsonNode legacyOk = postJson(base + "/optimizing-processes/" + pidLegacyRoute + "/cancel");
      assertEquals(200, legacyOk.path("code").asInt(), legacyOk.toString());

      JsonNode newOk = postJson(base + "/processes/" + pidNewRoute + "/cancel");
      assertEquals(200, newOk.path("code").asInt(), newOk.toString());

      session.clearCache();
      assertEquals(
          ProcessStatus.CANCELING, processMapper.getProcessMeta(pidLegacyRoute).getStatus());
      assertEquals(ProcessStatus.CANCELING, processMapper.getProcessMeta(pidNewRoute).getStatus());
      verify(remoteCanceller)
          .cancel(tableId, pidLegacyRoute, UnifiedProcessCancelService.DEFAULT_CANCEL_REASON);
      verify(remoteCanceller)
          .cancel(tableId, pidNewRoute, UnifiedProcessCancelService.DEFAULT_CANCEL_REASON);

      // Validation & error mappings via real Javalin endpoint:
      JsonNode invalidId = postJson(base + "/processes/not-a-number/cancel");
      assertEquals(400, invalidId.path("code").asInt(), invalidId.toString());

      JsonNode crossTable = postJson(base + "/processes/" + foreignPid + "/cancel");
      assertEquals(400, crossTable.path("code").asInt(), crossTable.toString());

      JsonNode missingTable =
          postJson(
              "/api/ams/v1/tables/catalogs/local_cat/dbs/analytics/tables/missing_tbl/processes/"
                  + pidNewRoute
                  + "/cancel");
      assertEquals(404, missingTable.path("code").asInt(), missingTable.toString());

      localOwner.set(false);
      JsonNode nonLocal = postJson(base + "/processes/" + pidNewRoute + "/cancel");
      assertEquals(409, nonLocal.path("code").asInt(), nonLocal.toString());
    } finally {
      app.stop();
    }
  }

  @Test
  void processControllerDirectValidationRejectsBlankAndMissingTable() {
    ProcessController directController =
        new ProcessController(tableManager, new UnifiedProcessCancelService());

    Context blankCtx = mock(Context.class);
    when(blankCtx.pathParam("catalog")).thenReturn(" ");
    when(blankCtx.pathParam("db")).thenReturn("db");
    when(blankCtx.pathParam("table")).thenReturn("tbl");
    when(blankCtx.pathParam("processId")).thenReturn("1");
    assertThrows(IllegalArgumentException.class, () -> directController.cancelProcess(blankCtx));

    Context badPidCtx = mock(Context.class);
    when(badPidCtx.pathParam("catalog")).thenReturn("cat");
    when(badPidCtx.pathParam("db")).thenReturn("db");
    when(badPidCtx.pathParam("table")).thenReturn("tbl");
    when(badPidCtx.pathParam("processId")).thenReturn("-1");
    assertThrows(IllegalArgumentException.class, () -> directController.cancelProcess(badPidCtx));

    Context missingTableCtx = mock(Context.class);
    when(missingTableCtx.pathParam("catalog")).thenReturn("cat");
    when(missingTableCtx.pathParam("db")).thenReturn("db");
    when(missingTableCtx.pathParam("table")).thenReturn("no_such_table");
    when(missingTableCtx.pathParam("processId")).thenReturn("42");
    assertThrows(
        ObjectNotExistsException.class, () -> directController.cancelProcess(missingTableCtx));
  }

  @Test
  void defaultDashboardServerCancelWiringRejectsNonLocalMasterSlaveShard() throws Exception {
    String tbl = "default_ds_tbl_" + TABLE_SEQ.incrementAndGet();
    long tableId = insertTableRuntime("cat", "db", tbl);
    long pid = nextPid();
    insertProcess(
        tableId,
        pid,
        "job-nonlocal",
        ProcessStatus.RUNNING,
        "expire-snapshots",
        "running",
        "sl-spark-http");

    when(tableManager.getServerTableIdentifier(
            TableIdentifier.of("cat", "db", tbl).buildTableIdentifier()))
        .thenReturn(ServerTableIdentifier.of(tableId, "cat", "db", tbl, TableFormat.PAIMON));

    Configurations conf = new Configurations();
    conf.set(AmoroManagementConf.HA_USE_MASTER_SLAVE_MODE, true);
    DefaultTableService tableService = mock(DefaultTableService.class);
    TableRuntime runtime = mock(TableRuntime.class);
    when(tableService.isInitialized()).thenReturn(true);
    when(tableService.getRuntime(tableId)).thenReturn(runtime);
    when(tableService.ownsCurrentShard(runtime)).thenReturn(false);
    when(tableService.getCurrentRuntimeBucketId(runtime)).thenReturn(Optional.of("1"));

    AmoroServiceContainer ams = mock(AmoroServiceContainer.class);
    when(ams.getTableService()).thenReturn(tableService);

    DashboardServer server =
        new DashboardServer(
            conf, mock(CatalogManager.class), tableManager, mock(OptimizerManager.class), ams);
    Javalin app = startDashboardApp(server);
    try {
      String url =
          "/api/ams/v1/tables/catalogs/cat/dbs/db/tables/" + tbl + "/processes/" + pid + "/cancel";
      JsonNode resp = postJson(url);
      assertEquals(409, resp.path("code").asInt(), resp.toString());
    } finally {
      app.stop();
    }
  }

  @Test
  void defaultDashboardServerMasterSlaveCancelFailsClosedOnUnloadUnknownAndFollowerUnbucketed()
      throws Exception {
    String tbl = "ms_guard_tbl_" + TABLE_SEQ.incrementAndGet();
    long tableId = insertTableRuntime("cat", "db", tbl, null);
    long pid = nextPid();
    insertProcess(
        tableId,
        pid,
        "job-ms-guard",
        ProcessStatus.RUNNING,
        "expire-snapshots",
        "running",
        "sl-spark-http");
    saveCheckpoint(
        tableId, checkpointJson(ControlPhase.IDLE, 0L, null, null, null, false, null, null, true));

    when(tableManager.getServerTableIdentifier(
            TableIdentifier.of("cat", "db", tbl).buildTableIdentifier()))
        .thenReturn(ServerTableIdentifier.of(tableId, "cat", "db", tbl, TableFormat.PAIMON));

    Configurations conf = new Configurations();
    conf.set(AmoroManagementConf.HA_USE_MASTER_SLAVE_MODE, true);
    conf.set(AmoroManagementConf.HA_ENABLE, true);
    DefaultTableService tableService = mock(DefaultTableService.class);
    TableRuntime runtime = mock(TableRuntime.class);
    when(tableService.isInitialized()).thenReturn(true);

    AmoroServiceContainer ams = mock(AmoroServiceContainer.class);
    when(ams.getTableService()).thenReturn(tableService);

    DashboardServer server =
        new DashboardServer(
            conf, mock(CatalogManager.class), tableManager, mock(OptimizerManager.class), ams);
    Javalin app = startDashboardApp(server);
    try {
      String url =
          "/api/ams/v1/tables/catalogs/cat/dbs/db/tables/" + tbl + "/processes/" + pid + "/cancel";

      // 1. Unloaded runtime -> 409
      when(tableService.getRuntime(tableId)).thenReturn(null);
      assertEquals(409, postJson(url).path("code").asInt());

      // 2. Old node during migration when runtime unloads between getRuntime and bucket check ->
      // 409 even if getCurrentRuntimeBucketId returns empty and node is LEADER.
      when(tableService.getRuntime(tableId)).thenReturn(runtime);
      when(tableService.isCurrentRuntime(runtime)).thenReturn(false);
      when(tableService.ownsCurrentShard(runtime)).thenReturn(false);
      when(tableService.getCurrentRuntimeBucketId(runtime)).thenReturn(Optional.empty());
      when(ams.getHaState()).thenReturn(AmoroServiceContainer.HAState.LEADER);
      assertEquals(409, postJson(url).path("code").asInt());

      // 3. Ownership check exception -> fail closed 409
      when(tableService.isCurrentRuntime(runtime)).thenReturn(true);
      when(tableService.ownsCurrentShard(runtime)).thenThrow(new IllegalStateException("zk down"));
      assertEquals(409, postJson(url).path("code").asInt());

      // 4. Verified unbucketed runtime on FOLLOWER -> 409
      org.mockito.Mockito.reset(tableService);
      when(tableService.isInitialized()).thenReturn(true);
      when(tableService.getRuntime(tableId)).thenReturn(runtime);
      when(tableService.isCurrentRuntime(runtime)).thenReturn(true);
      when(tableService.ownsCurrentShard(runtime)).thenReturn(false);
      when(tableService.getCurrentRuntimeBucketId(runtime)).thenReturn(Optional.empty());
      when(ams.getHaState()).thenReturn(AmoroServiceContainer.HAState.FOLLOWER);
      assertEquals(409, postJson(url).path("code").asInt());

      // 5. Verified unbucketed current runtime on LEADER (DB row has bucketId == null) -> 200
      when(ams.getHaState()).thenReturn(AmoroServiceContainer.HAState.LEADER);
      assertEquals(200, postJson(url).path("code").asInt());
    } finally {
      app.stop();
    }
  }

  private Javalin startDashboardApp(DashboardServer server) {
    return Javalin.create(
            c -> {
              c.jsonMapper(JavalinJsonMapper.createDefaultJsonMapper());
              // Exercise the real HTTP parser, filters and routes without opening a TCP port.
              c.jetty.server(
                  () -> {
                    Server jetty = new Server();
                    connector = new LocalConnector(jetty);
                    jetty.addConnector(connector);
                    return jetty;
                  });
              c.jetty.contextHandlerConfig(
                  handler ->
                      handler.addFilter(
                          new FilterHolder(
                              (request, response, chain) -> {
                                try (MockedStatic<SqlSessionFactoryProvider> workerBinding =
                                    mockStatic(SqlSessionFactoryProvider.class)) {
                                  workerBinding
                                      .when(SqlSessionFactoryProvider::getInstance)
                                      .thenReturn(DB_PROVIDER);
                                  chain.doFilter(request, response);
                                }
                              }),
                          "/*",
                          EnumSet.of(DispatcherType.REQUEST)));
            })
        .routes(server.endpoints())
        .exception(Exception.class, server::handleException)
        .start();
  }

  private JsonNode postJson(String path) throws Exception {
    HttpTester.Request request = HttpTester.newRequest();
    request.setMethod("POST");
    request.setURI(path);
    request.put("Host", "localhost");
    HttpTester.Response response =
        HttpTester.parseResponse(connector.getResponse(request.generate(), 5, TimeUnit.SECONDS));
    return JSON.readTree(response.getContentBytes());
  }

  private long insertTableRuntime(String catalog, String db, String table) {
    return insertTableRuntime(catalog, db, table, "1");
  }

  private long insertTableRuntime(String catalog, String db, String table, String bucketId) {
    ServerTableIdentifier identifier =
        ServerTableIdentifier.of(null, catalog, db, table, TableFormat.PAIMON);
    metaMapper.insertTable(identifier);
    long tableId = identifier.getId();
    TableRuntimeMeta meta = new TableRuntimeMeta();
    meta.setTableId(tableId);
    meta.setGroupName("default");
    meta.setStatusCode(OptimizingStatus.IDLE.getCode());
    meta.setTableConfig(Collections.emptyMap());
    meta.setTableSummary(new TableSummary());
    meta.setBucketId(bucketId);
    meta.setStateVersion(0L);
    meta.setShardEpoch(0L);
    runtimeMapper.insertRuntime(meta);
    return tableId;
  }

  private void insertProcess(
      long tableId,
      long processId,
      String externalId,
      ProcessStatus status,
      String processType,
      String processStage,
      String engine) {
    insertProcess(tableId, processId, externalId, status, processType, processStage, engine, 0);
  }

  private void insertProcess(
      long tableId,
      long processId,
      String externalId,
      ProcessStatus status,
      String processType,
      String processStage,
      String engine,
      int retryNumber) {
    processMapper.insertProcess(
        tableId,
        processId,
        externalId,
        status,
        processType,
        processStage,
        engine,
        retryNumber,
        System.currentTimeMillis(),
        Collections.emptyMap(),
        Collections.emptyMap());
  }

  private void saveCheckpoint(long tableId, String json) {
    TableRuntimeState existing = runtimeMapper.getCurrentState(tableId, TableTransitions.STATE_KEY);
    if (existing == null) {
      runtimeMapper.saveState(tableId, TableTransitions.STATE_KEY, json);
    } else {
      runtimeMapper.setStateValue(tableId, TableTransitions.STATE_KEY, json);
    }
  }

  private LifecycleCheckpoint loadCheckpoint(long tableId) {
    session.clearCache();
    TableRuntimeState state = runtimeMapper.getCurrentState(tableId, TableTransitions.STATE_KEY);
    assertNotNull(state, "Missing lifecycle state for table " + tableId);
    return LifecycleCheckpoint.decode(state);
  }

  private static long nextPid() {
    return PROCESS_SEQ.incrementAndGet();
  }

  private static String checkpointJson(
      ControlPhase phase,
      long processId,
      TableActionClass actionClass,
      String actionName,
      ExecutionMode mode,
      boolean cancelRequested,
      String submitIntentKey,
      String remoteSubmitState,
      boolean legacyRecoveryBarrierActive) {
    try {
      ObjectNode root = JSON.createObjectNode();
      root.put("phase", phase.name());
      root.put("processId", processId);
      root.put("observedBase", 10L);
      root.put("observedChange", 0L);
      root.put("reconciledBase", 9L);
      root.put("reconciledChange", 0L);
      root.set("pin", JSON.valueToTree(TableVersionStamp.empty()));
      if (cancelRequested) {
        root.put("cancelRequested", true);
      }
      if (actionClass != null && actionName != null) {
        ActionUrgency urgency =
            actionClass.isOptimizingLane()
                ? ActionUrgency.REWRITE
                : ActionUrgency.NORMAL_MAINTENANCE;
        ActionDescriptor descriptor =
            ActionDescriptor.builder(actionClass, actionName, urgency)
                .requiredCapability(CapabilityTag.CPU_GENERAL)
                .build();
        root.put("actionClass", descriptor.getActionClass().name());
        root.put("actionName", descriptor.getActionName());
        root.put("urgency", descriptor.getUrgency().name());
        root.put("capability", descriptor.getRequiredCapability().value());
        root.put("priority", descriptor.getPriorityOrder());
      }
      if (mode != null) {
        root.put("mode", mode.name());
      }
      if (submitIntentKey != null) {
        root.put("submitIntentKey", submitIntentKey);
      }
      if (remoteSubmitState != null) {
        root.put("remoteSubmitState", remoteSubmitState);
      }
      if (legacyRecoveryBarrierActive) {
        root.put("legacyRecoveryBarrierActive", true);
      }
      // Validate round-trip decode compatibility with LifecycleCheckpoint.
      TableRuntimeState state = new TableRuntimeState();
      state.setTableId(1L);
      state.setStateKey(TableTransitions.STATE_KEY);
      state.setStateValue(root.toString());
      state.setStateVersion(0L);
      LifecycleCheckpoint.decode(state);
      return root.toString();
    } catch (Exception e) {
      throw new IllegalStateException("Failed to encode test checkpoint", e);
    }
  }
}
