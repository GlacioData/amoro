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

package org.apache.amoro.server.controlplane;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import io.javalin.Javalin;
import io.javalin.http.Context;
import org.apache.amoro.AmoroTable;
import org.apache.amoro.Constants;
import org.apache.amoro.OptimizerProperties;
import org.apache.amoro.ServerTableIdentifier;
import org.apache.amoro.TableFormat;
import org.apache.amoro.api.CatalogMeta;
import org.apache.amoro.api.OptimizerRegisterInfo;
import org.apache.amoro.api.OptimizingService;
import org.apache.amoro.api.OptimizingTask;
import org.apache.amoro.api.OptimizingTaskId;
import org.apache.amoro.api.OptimizingTaskResult;
import org.apache.amoro.config.Configurations;
import org.apache.amoro.controlplane.spi.ActionCommitContext;
import org.apache.amoro.controlplane.spi.ActionDescriptor;
import org.apache.amoro.controlplane.spi.ActionEvalContext;
import org.apache.amoro.controlplane.spi.ActionPlanContext;
import org.apache.amoro.controlplane.spi.ActionUrgency;
import org.apache.amoro.controlplane.spi.CapabilityTag;
import org.apache.amoro.controlplane.spi.ExecutionMode;
import org.apache.amoro.controlplane.spi.ExecutionRequirement;
import org.apache.amoro.controlplane.spi.FormatLifecyclePlugin;
import org.apache.amoro.controlplane.spi.TableActionClass;
import org.apache.amoro.controlplane.spi.TableActionEvaluation;
import org.apache.amoro.controlplane.spi.TableActionPlan;
import org.apache.amoro.controlplane.spi.TableVersionStamp;
import org.apache.amoro.controlplane.spi.VersionPin;
import org.apache.amoro.exception.AmoroRuntimeException;
import org.apache.amoro.exception.ObjectNotExistsException;
import org.apache.amoro.optimizing.OptimizingType;
import org.apache.amoro.optimizing.RewriteFilesInput;
import org.apache.amoro.optimizing.RewriteFilesOutput;
import org.apache.amoro.optimizing.RewriteStageTask;
import org.apache.amoro.optimizing.TableOptimizingCommitter;
import org.apache.amoro.process.ProcessStatus;
import org.apache.amoro.resource.ResourceGroup;
import org.apache.amoro.server.AmoroManagementConf;
import org.apache.amoro.server.DefaultOptimizingService;
import org.apache.amoro.server.catalog.CatalogManager;
import org.apache.amoro.server.controlplane.envelope.ControlPhase;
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
import org.apache.amoro.server.manager.EventsManager;
import org.apache.amoro.server.manager.FormatLifecyclePluginManager;
import org.apache.amoro.server.manager.MetricManager;
import org.apache.amoro.server.manager.PluginConfiguration;
import org.apache.amoro.server.optimizing.OptimizingStatus;
import org.apache.amoro.server.persistence.TableRuntimeMeta;
import org.apache.amoro.server.persistence.TableRuntimeState;
import org.apache.amoro.server.persistence.mapper.ResourceMapper;
import org.apache.amoro.server.persistence.mapper.TableProcessMapper;
import org.apache.amoro.server.persistence.mapper.TableRuntimeMapper;
import org.apache.amoro.server.process.ExecuteEngineManager;
import org.apache.amoro.server.process.TableProcessMeta;
import org.apache.amoro.server.resource.OptimizerManager;
import org.apache.amoro.server.table.DefaultTableRuntime;
import org.apache.amoro.server.table.DefaultTableRuntimeFactory;
import org.apache.amoro.server.table.DefaultTableService;
import org.apache.amoro.server.table.TableManager;
import org.apache.amoro.server.utils.ThriftServiceProxy;
import org.apache.amoro.shade.jackson2.com.fasterxml.jackson.databind.JsonNode;
import org.apache.amoro.shade.jackson2.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.amoro.shade.thrift.org.apache.thrift.TApplicationException;
import org.apache.amoro.shade.thrift.org.apache.thrift.TMultiplexedProcessor;
import org.apache.amoro.shade.thrift.org.apache.thrift.protocol.TBinaryProtocol;
import org.apache.amoro.shade.thrift.org.apache.thrift.protocol.TMultiplexedProtocol;
import org.apache.amoro.shade.thrift.org.apache.thrift.protocol.TProtocolFactory;
import org.apache.amoro.shade.thrift.org.apache.thrift.server.TServer;
import org.apache.amoro.shade.thrift.org.apache.thrift.server.TThreadedSelectorServer;
import org.apache.amoro.shade.thrift.org.apache.thrift.transport.TNonblockingServerSocket;
import org.apache.amoro.shade.thrift.org.apache.thrift.transport.TSocket;
import org.apache.amoro.shade.thrift.org.apache.thrift.transport.layered.TFramedTransport;
import org.apache.amoro.table.TableIdentifier;
import org.apache.amoro.table.TableProperties;
import org.apache.amoro.utils.SerializationUtil;
import org.apache.commons.io.IOUtils;
import org.apache.iceberg.ContentFile;
import org.apache.iceberg.DataFile;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.io.InputStream;
import java.lang.reflect.Method;
import java.net.HttpURLConnection;
import java.net.InetSocketAddress;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Arrays;
import java.util.Collections;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BooleanSupplier;
import java.util.stream.Collectors;

/**
 * Verifies unified 3-channel cancel routing: cross-table rejection prior to idempotency, all
 * pre-row/active/legacy-barrier/non-local cancel paths, both Dashboard REST routes via {@link
 * ProcessController}, and real Thrift wire-compatibility round-trips.
 */
class TestUnifiedThreeChannelCancelRouting {

  private static final ObjectMapper JSON = new ObjectMapper();
  private static final String GROUP = "cancel-thrift-group";
  private static final long WAIT_TIMEOUT_NANOS = TimeUnit.SECONDS.toNanos(15);
  private static final AtomicLong TABLE_SEQ = new AtomicLong(1L);
  private static final AtomicLong PID_SEQ = new AtomicLong(800_000L);

  private static final ActionDescriptor REWRITE_ACTION =
      ActionDescriptor.builder(TableActionClass.REWRITE_DATA, "MAJOR", ActionUrgency.REWRITE)
          .requiredCapability(CapabilityTag.CPU_GENERAL)
          .build();

  private final ControlPlaneDerbyFixture derby = new ControlPlaneDerbyFixture();

  @BeforeEach
  void setUp() {
    ControlPlaneDerbyFixture.clearAll();
  }

  @AfterEach
  void tearDown() {
    MetricManager.dispose();
    EventsManager.dispose();
    ControlPlaneDerbyFixture.clearAll();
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
  void crossTablePidRejectedPriorToIdempotentReturnAndNonLocalCheck(
      ProcessStatus status, String stage) {
    ServerTableIdentifier tableA =
        derby.createTable("cross_a_" + TABLE_SEQ.incrementAndGet(), TableFormat.PAIMON, 0L);
    ServerTableIdentifier tableB =
        derby.createTable("cross_b_" + TABLE_SEQ.incrementAndGet(), TableFormat.PAIMON, 0L);
    long foreignPid = PID_SEQ.incrementAndGet();
    insertProcess(tableA.getId(), foreignPid, "job-" + foreignPid, status, "FULL", stage, "AMORO");

    OptimizingCanceller optimizingCanceller = mock(OptimizingCanceller.class);
    LocalMaintenanceCanceller localCanceller = mock(LocalMaintenanceCanceller.class);
    RemoteProcessCanceller remoteCanceller = mock(RemoteProcessCanceller.class);
    TableMailboxWaker waker = mock(TableMailboxWaker.class);

    // Even when tableB is non-local and foreignPid on tableA is already terminal, calling cancel
    // for (tableB, foreignPid) must reject with cross-table ownership error first.
    UnifiedProcessCancelService cancelService =
        UnifiedProcessCancelService.builder()
            .shardOwnershipVerifier(id -> false)
            .optimizingCanceller(optimizingCanceller)
            .localMaintenanceCanceller(localCanceller)
            .remoteProcessCanceller(remoteCanceller)
            .tableMailboxWaker(waker)
            .build();

    assertThrows(
        IllegalArgumentException.class, () -> cancelService.cancel(tableB.getId(), foreignPid));
    verifyNoInteractions(optimizingCanceller, localCanceller, remoteCanceller, waker);
    TableProcessMeta untouched = derby.process(foreignPid);
    assertEquals(status, untouched.getStatus());
    assertEquals(0L, untouched.getStateVersion());

    // Pre-row PLANNING owned by tableA must also reject against tableB without mutating tableA.
    long foreignPlanningPid = PID_SEQ.incrementAndGet();
    ActionLaneStore lanes = new ActionLaneStore();
    lanes.registerLane(
        tableA.getId(),
        new ActionLaneEntry(
            foreignPlanningPid,
            TableActionClass.REWRITE_DATA,
            "MAJOR",
            ActionUrgency.REWRITE,
            "AMORO",
            null,
            1L));
    saveCheckpoint(
        tableA.getId(),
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

    UnifiedProcessCancelService preRowCancel =
        UnifiedProcessCancelService.builder()
            .actionLaneStore(lanes)
            .optimizingCanceller(optimizingCanceller)
            .tableMailboxWaker(waker)
            .build();
    assertThrows(
        ObjectNotExistsException.class,
        () -> preRowCancel.cancel(tableB.getId(), foreignPlanningPid));
    assertFalse(loadCheckpoint(tableA.getId()).isCancelRequested());
    lanes.evictCache(tableA.getId());
    assertEquals(1, lanes.loadOrGetActiveLanes(tableA.getId()).size());
  }

  @Test
  void planningLookupSkipsCorruptCheckpointsOnOtherTables() {
    long corrupt = derby.createTable("corrupt", 0L).getId();
    long healthy = derby.createTable("healthy", 0L).getId();
    long pid = PID_SEQ.incrementAndGet();
    saveCheckpoint(corrupt, "{bad json");
    saveCheckpoint(
        healthy,
        checkpointJson(
            ControlPhase.PLANNING,
            pid,
            TableActionClass.RECLAIM_STORAGE,
            "clean-orphans",
            null,
            false,
            null,
            null,
            false));

    UnifiedProcessCancelService service = UnifiedProcessCancelService.builder().build();
    // A miss forces a full scan regardless of Derby's row order.
    assertFalse(service.cancelByProcessId(pid + 1));
    assertTrue(service.cancelByProcessId(pid));
    assertEquals(ControlPhase.IDLE, loadCheckpoint(healthy).getPhase());
    assertThrows(IllegalStateException.class, () -> loadCheckpoint(corrupt));
  }

  @Test
  void allCancelPathsRouteAcrossChannelsPreRowPlanningLegacyBarrierAndNonLocalShard() {
    ActionLaneStore lanes = new ActionLaneStore();
    VersionPinStore pins = new VersionPinStore();
    OptimizingCanceller optimizingCanceller = mock(OptimizingCanceller.class);
    LocalMaintenanceCanceller localCanceller = mock(LocalMaintenanceCanceller.class);
    RemoteProcessCanceller remoteCanceller = mock(RemoteProcessCanceller.class);
    TableMailboxWaker waker = mock(TableMailboxWaker.class);
    when(optimizingCanceller.cancel(anyLong(), anyLong())).thenReturn(true);

    AtomicBoolean localShard = new AtomicBoolean(true);
    UnifiedProcessCancelService cancelService =
        UnifiedProcessCancelService.builder()
            .shardOwnershipVerifier(id -> localShard.get())
            .actionLaneStore(lanes)
            .versionPinStore(pins)
            .optimizingCanceller(optimizingCanceller)
            .localMaintenanceCanceller(localCanceller)
            .remoteProcessCanceller(remoteCanceller)
            .tableMailboxWaker(waker)
            .build();

    // 1. Pre-row PLANNING cancel (before table_process row exists): optimizing + maintenance.
    long planTableId =
        derby
            .createTable("plan_cancel_" + TABLE_SEQ.incrementAndGet(), TableFormat.PAIMON, 0L)
            .getId();
    long planOptPid = PID_SEQ.incrementAndGet();
    lanes.registerLane(
        planTableId,
        new ActionLaneEntry(
            planOptPid,
            TableActionClass.REWRITE_DATA,
            "MAJOR",
            ActionUrgency.REWRITE,
            "AMORO",
            null,
            10L));
    pins.addPin(
        planTableId,
        VersionPin.of(
            planOptPid, TableActionClass.REWRITE_DATA, TableVersionStamp.BASE_DOMAIN, 9L, 1L, 1L));
    saveCheckpoint(
        planTableId,
        checkpointJson(
            ControlPhase.PLANNING,
            planOptPid,
            TableActionClass.REWRITE_DATA,
            "MAJOR",
            null,
            false,
            null,
            null,
            false));

    cancelService.cancel(planTableId, planOptPid);
    verify(optimizingCanceller).cancel(planTableId, planOptPid);
    verify(waker).wakeUp(planTableId);
    LifecycleCheckpoint afterPlanOpt = loadCheckpoint(planTableId);
    assertEquals(ControlPhase.IDLE, afterPlanOpt.getPhase());
    assertEquals(0L, afterPlanOpt.getProcessId());
    lanes.evictCache(planTableId);
    pins.evictCache(planTableId);
    assertTrue(lanes.loadOrGetActiveLanes(planTableId).isEmpty());
    assertTrue(pins.loadOrGetActivePins(planTableId).isEmpty());

    long planMaintPid = PID_SEQ.incrementAndGet();
    lanes.registerLane(
        planTableId,
        new ActionLaneEntry(
            planMaintPid,
            TableActionClass.EXPIRE_VERSIONS,
            "expire-snapshots",
            ActionUrgency.NORMAL_MAINTENANCE,
            "LOCAL_AMS",
            null,
            20L));
    saveCheckpoint(
        planTableId,
        checkpointJson(
            ControlPhase.PLANNING,
            planMaintPid,
            TableActionClass.EXPIRE_VERSIONS,
            "expire-snapshots",
            null,
            false,
            null,
            null,
            false));
    assertTrue(cancelService.cancelByProcessId(planMaintPid));
    verify(optimizingCanceller, never()).cancel(planTableId, planMaintPid);
    assertEquals(ControlPhase.IDLE, loadCheckpoint(planTableId).getPhase());

    // 2. Active LOCAL_AMS_MAINTENANCE cancel.
    long localTableId =
        derby
            .createTable("local_cancel_" + TABLE_SEQ.incrementAndGet(), TableFormat.PAIMON, 0L)
            .getId();
    long localPid = PID_SEQ.incrementAndGet();
    insertProcess(
        localTableId,
        localPid,
        null,
        ProcessStatus.RUNNING,
        "expire-snapshots",
        "executing",
        "LOCAL_AMS");
    lanes.registerLane(
        localTableId,
        new ActionLaneEntry(
            localPid,
            TableActionClass.EXPIRE_VERSIONS,
            "expire-snapshots",
            ActionUrgency.NORMAL_MAINTENANCE,
            "LOCAL_AMS",
            null,
            1L));
    saveCheckpoint(
        localTableId,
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
    cancelService.cancel(localTableId, localPid);
    verify(localCanceller)
        .cancel(localTableId, localPid, UnifiedProcessCancelService.DEFAULT_CANCEL_REASON);
    assertTrue(loadCheckpoint(localTableId).isCancelRequested());
    assertEquals(ProcessStatus.CANCELING, derby.process(localPid).getStatus());

    // 3. Active EXTERNAL_ASYNC_ENGINE cancel: PREPARED (immediate CANCELED) and TRACKING
    // (CANCELING).
    long prepTableId =
        derby
            .createTable("ext_prep_" + TABLE_SEQ.incrementAndGet(), TableFormat.PAIMON, 0L)
            .getId();
    long prepPid = PID_SEQ.incrementAndGet();
    insertProcess(
        prepTableId,
        prepPid,
        null,
        ProcessStatus.PENDING,
        "clean-orphans",
        "prepared",
        "sl-spark-http");
    lanes.registerLane(
        prepTableId,
        new ActionLaneEntry(
            prepPid,
            TableActionClass.RECLAIM_STORAGE,
            "clean-orphans",
            ActionUrgency.NORMAL_MAINTENANCE,
            "sl-spark-http",
            null,
            1L));
    pins.addPin(
        prepTableId,
        VersionPin.of(
            prepPid, TableActionClass.RECLAIM_STORAGE, TableVersionStamp.BASE_DOMAIN, 5L, 1L, 1L));
    saveCheckpoint(
        prepTableId,
        checkpointJson(
            ControlPhase.EXECUTING,
            prepPid,
            TableActionClass.RECLAIM_STORAGE,
            "clean-orphans",
            ExecutionMode.EXTERNAL_ASYNC_ENGINE,
            false,
            ProcessRecoveryEvidence.intentKey(prepTableId, prepPid, 0),
            ProcessRecoveryEvidence.PREPARED,
            false));
    cancelService.cancel(prepTableId, prepPid);
    verify(remoteCanceller, never()).cancel(eq(prepTableId), eq(prepPid), anyString());
    assertEquals(ProcessStatus.CANCELED, derby.process(prepPid).getStatus());
    assertEquals(ControlPhase.IDLE, loadCheckpoint(prepTableId).getPhase());
    lanes.evictCache(prepTableId);
    pins.evictCache(prepTableId);
    assertTrue(lanes.loadOrGetActiveLanes(prepTableId).isEmpty());
    assertTrue(pins.loadOrGetActivePins(prepTableId).isEmpty());

    long trackTableId =
        derby
            .createTable("ext_track_" + TABLE_SEQ.incrementAndGet(), TableFormat.PAIMON, 0L)
            .getId();
    long trackPid = PID_SEQ.incrementAndGet();
    insertProcess(
        trackTableId,
        trackPid,
        "spark-app-77",
        ProcessStatus.RUNNING,
        "clean-orphans",
        "running",
        "sl-spark-http");
    saveCheckpoint(
        trackTableId,
        checkpointJson(
            ControlPhase.EXECUTING,
            trackPid,
            TableActionClass.RECLAIM_STORAGE,
            "clean-orphans",
            ExecutionMode.EXTERNAL_ASYNC_ENGINE,
            false,
            ProcessRecoveryEvidence.intentKey(trackTableId, trackPid, 0),
            ProcessRecoveryEvidence.TRACKING,
            false));
    assertTrue(cancelService.cancelByProcessId(trackPid));
    verify(remoteCanceller)
        .cancel(trackTableId, trackPid, UnifiedProcessCancelService.DEFAULT_CANCEL_REASON);
    assertEquals(ProcessStatus.CANCELING, derby.process(trackPid).getStatus());

    // 4. Active OPTIMIZER_TASKS cancel.
    long optTableId =
        derby
            .createTable("opt_cancel_" + TABLE_SEQ.incrementAndGet(), TableFormat.PAIMON, 0L)
            .getId();
    long optPid = PID_SEQ.incrementAndGet();
    insertProcess(optTableId, optPid, "", ProcessStatus.RUNNING, "MAJOR", "executing", "AMORO");
    saveCheckpoint(
        optTableId,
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
    cancelService.cancel(optTableId, optPid);
    verify(optimizingCanceller).cancel(optTableId, optPid);
    assertTrue(loadCheckpoint(optTableId).isCancelRequested());

    // 5. Multi-legacy PID cancel under legacyRecoveryBarrierActive == true: cancels PID A without
    // touching sibling PID B or mutating global cancelRequested.
    long barrierTableId =
        derby.createTable("barrier_" + TABLE_SEQ.incrementAndGet(), TableFormat.PAIMON, 0L).getId();
    long pidA = PID_SEQ.incrementAndGet();
    long pidB = PID_SEQ.incrementAndGet();
    insertProcess(
        barrierTableId,
        pidA,
        "spark-legacy-a",
        ProcessStatus.RUNNING,
        "expire-snapshots",
        "running",
        "sl-spark-http");
    insertProcess(
        barrierTableId,
        pidB,
        "spark-legacy-b",
        ProcessStatus.RUNNING,
        "clean-orphans",
        "running",
        "sl-spark-http");
    saveCheckpoint(
        barrierTableId,
        checkpointJson(ControlPhase.IDLE, 0L, null, null, null, false, null, null, true));

    cancelService.cancel(barrierTableId, pidA);
    LifecycleCheckpoint barrierAfter = loadCheckpoint(barrierTableId);
    assertTrue(barrierAfter.isLegacyRecoveryBarrierActive());
    assertFalse(barrierAfter.isCancelRequested());
    assertEquals(ProcessStatus.CANCELING, derby.process(pidA).getStatus());
    assertEquals(ProcessStatus.RUNNING, derby.process(pidB).getStatus());
    assertEquals(0L, derby.process(pidB).getStateVersion());
    verify(remoteCanceller)
        .cancel(barrierTableId, pidA, UnifiedProcessCancelService.DEFAULT_CANCEL_REASON);
    verify(remoteCanceller, never()).cancel(eq(barrierTableId), eq(pidB), anyString());
    assertEquals(
        Outcome.TRACK_CANCELING,
        ProcessChannelResolver.resolve(
                derby.process(pidA), TableFormat.PAIMON, ProcessRecoveryEvidence.none())
            .getOutcome());
    assertEquals(
        Outcome.TRACK_EXTERNAL,
        ProcessChannelResolver.resolve(
                derby.process(pidB), TableFormat.PAIMON, ProcessRecoveryEvidence.none())
            .getOutcome());

    // 6. Non-local shard ownership rejection (plus shard migration between probe and fenced tx).
    localShard.set(false);
    NonLocalShardException nonLocal =
        assertThrows(NonLocalShardException.class, () -> cancelService.cancel(optTableId, optPid));
    assertEquals(optTableId, nonLocal.getTableId());

    AtomicBoolean flipsOnSecondProbe = new AtomicBoolean(true);
    ShardOwnershipVerifier migratingVerifier =
        id -> {
          boolean current = flipsOnSecondProbe.get();
          if (current) {
            flipsOnSecondProbe.set(false);
            derby.write(
                TableRuntimeMapper.class,
                mapper -> assertEquals(1, mapper.updateShardEpochIfMatch(id, 0L, 1L)));
          }
          return current;
        };
    UnifiedProcessCancelService migratingCancel =
        UnifiedProcessCancelService.builder()
            .shardOwnershipVerifier(migratingVerifier)
            .remoteProcessCanceller(remoteCanceller)
            .build();
    assertThrows(
        NonLocalShardException.class, () -> migratingCancel.cancel(trackTableId, trackPid));
  }

  @Test
  void bothDashboardCancelRoutesThroughProcessControllerWithZeroTableControllerCancel()
      throws Exception {
    String tbl = "rest_cancel_" + TABLE_SEQ.incrementAndGet();
    ServerTableIdentifier tableId = derby.createTable(tbl, TableFormat.PAIMON, 0L);
    long foreignTableId = derby.createTable(tbl + "_foreign", TableFormat.PAIMON, 0L).getId();
    long legacyRoutePid = PID_SEQ.incrementAndGet();
    long newRoutePid = PID_SEQ.incrementAndGet();
    long foreignPid = PID_SEQ.incrementAndGet();

    insertProcess(
        tableId.getId(),
        legacyRoutePid,
        "spark-legacy-route",
        ProcessStatus.RUNNING,
        "expire-snapshots",
        "running",
        "sl-spark-http");
    insertProcess(
        tableId.getId(),
        newRoutePid,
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
        tableId.getId(),
        checkpointJson(ControlPhase.IDLE, 0L, null, null, null, false, null, null, true));

    TableManager tableManager = mock(TableManager.class);
    when(tableManager.getServerTableIdentifier(
            TableIdentifier.of("catalog", "database", tbl).buildTableIdentifier()))
        .thenReturn(tableId);

    AtomicBoolean localOwner = new AtomicBoolean(true);
    RemoteProcessCanceller remoteCanceller = mock(RemoteProcessCanceller.class);
    UnifiedProcessCancelService cancelService =
        UnifiedProcessCancelService.builder()
            .shardOwnershipVerifier(id -> localOwner.get())
            .remoteProcessCanceller(remoteCanceller)
            .build();

    // Direct ProcessController invocation verifies controller boundary directly.
    ProcessController directController = new ProcessController(tableManager, cancelService);
    Context directCtx = mock(Context.class);
    when(directCtx.pathParam("catalog")).thenReturn("catalog");
    when(directCtx.pathParam("db")).thenReturn("database");
    when(directCtx.pathParam("table")).thenReturn(tbl);
    when(directCtx.pathParam("processId")).thenReturn(String.valueOf(foreignPid));
    assertThrows(IllegalArgumentException.class, () -> directController.cancelProcess(directCtx));

    DashboardServer server =
        new DashboardServer(
            new Configurations(),
            mock(CatalogManager.class),
            tableManager,
            mock(OptimizerManager.class),
            mock(org.apache.amoro.server.AmoroServiceContainer.class),
            cancelService);
    Javalin app =
        Javalin.create(c -> c.jsonMapper(JavalinJsonMapper.createDefaultJsonMapper()))
            .routes(server.endpoints())
            .exception(Exception.class, server::handleException)
            .start(0);
    try {
      String base =
          "http://127.0.0.1:"
              + app.port()
              + "/api/ams/v1/tables/catalogs/catalog/dbs/database/tables/"
              + tbl;

      JsonNode legacyOk = postJson(base + "/optimizing-processes/" + legacyRoutePid + "/cancel");
      assertEquals(200, legacyOk.path("code").asInt(), legacyOk.toString());

      JsonNode newOk = postJson(base + "/processes/" + newRoutePid + "/cancel");
      assertEquals(200, newOk.path("code").asInt(), newOk.toString());

      assertEquals(ProcessStatus.CANCELING, derby.process(legacyRoutePid).getStatus());
      assertEquals(ProcessStatus.CANCELING, derby.process(newRoutePid).getStatus());
      verify(remoteCanceller)
          .cancel(
              tableId.getId(), legacyRoutePid, UnifiedProcessCancelService.DEFAULT_CANCEL_REASON);
      verify(remoteCanceller)
          .cancel(tableId.getId(), newRoutePid, UnifiedProcessCancelService.DEFAULT_CANCEL_REASON);

      assertEquals(
          400, postJson(base + "/processes/" + foreignPid + "/cancel").path("code").asInt());
      assertEquals(
          404,
          postJson(
                  "http://127.0.0.1:"
                      + app.port()
                      + "/api/ams/v1/tables/catalogs/catalog/dbs/database/tables/missing/processes/"
                      + newRoutePid
                      + "/cancel")
              .path("code")
              .asInt());

      localOwner.set(false);
      assertEquals(
          409, postJson(base + "/processes/" + newRoutePid + "/cancel").path("code").asInt());
    } finally {
      app.stop();
    }
  }

  @Test
  void realThriftWireCompatibilityRoundTripAndIdlSignatureVerification() throws Exception {
    // Verify OptimizingService.Iface preserves exact Thrift IDL methods with zero additions/drift.
    Set<String> expectedRpcMethods =
        EnumSet.allOf(ThriftRpcMethod.class).stream()
            .map(ThriftRpcMethod::methodName)
            .collect(Collectors.toSet());
    Set<String> actualRpcMethods =
        Arrays.stream(OptimizingService.Iface.class.getMethods())
            .map(Method::getName)
            .collect(Collectors.toSet());
    assertEquals(expectedRpcMethods, actualRpcMethods);

    ServerTableIdentifier tableId =
        derby.createTable("thrift_wire_" + TABLE_SEQ.incrementAndGet(), TableFormat.PAIMON, 0L);
    long tid = tableId.getId();
    Map<String, String> tableCfg = new HashMap<>();
    tableCfg.put(TableProperties.SELF_OPTIMIZING_GROUP, GROUP);
    tableCfg.put(TableProperties.ENABLE_SELF_OPTIMIZING, "true");
    tableCfg.put(TableProperties.SELF_OPTIMIZING_MIN_PLAN_INTERVAL, "0");
    derby.write(
        TableRuntimeMapper.class,
        mapper -> {
          TableRuntimeMeta meta = mapper.selectRuntime(tid);
          meta.setGroupName(GROUP);
          meta.setTableConfig(tableCfg);
          mapper.updateRuntime(meta);
        });

    AtomicInteger planCount = new AtomicInteger();
    AtomicBoolean committed = new AtomicBoolean(false);
    FormatLifecyclePlugin plugin = mock(FormatLifecyclePlugin.class);
    when(plugin.name()).thenReturn("test-thrift-plugin");
    when(plugin.supportedFormats()).thenReturn(Collections.singleton(TableFormat.PAIMON));
    when(plugin.supportedActionClasses(TableFormat.PAIMON))
        .thenReturn(Collections.singleton(TableActionClass.REWRITE_DATA));
    when(plugin.conflictPolicy(TableFormat.PAIMON)).thenCallRealMethod();
    when(plugin.publicationProbe(TableFormat.PAIMON)).thenCallRealMethod();
    when(plugin.isOptimizingEnabled(TableFormat.PAIMON)).thenReturn(true);
    when(plugin.isOptimizingEligible(any())).thenReturn(true);
    when(plugin.isActionEnabled(any(), any())).thenReturn(true);
    when(plugin.evaluateAll(any()))
        .thenAnswer(
            inv -> {
              ActionEvalContext ctx = inv.getArgument(0);
              if (ctx.getActionClass() == TableActionClass.REWRITE_DATA && planCount.get() < 2) {
                return Collections.singletonList(
                    TableActionEvaluation.necessaryWithRequirement(
                        REWRITE_ACTION,
                        ctx.getObservedVersion(),
                        TableVersionStamp.singleDomain(1L, planCount.get() + 1L),
                        ExecutionRequirement.optimizerTasks(CapabilityTag.CPU_GENERAL)));
              }
              return Collections.emptyList();
            });
    when(plugin.plan(any()))
        .thenAnswer(
            inv -> {
              ActionPlanContext ctx = inv.getArgument(0);
              int run = planCount.incrementAndGet();
              RewriteStageTask task =
                  new RewriteStageTask(
                      tid,
                      "p=" + run,
                      new RewriteFilesInput(
                          new DataFile[0],
                          new DataFile[0],
                          new ContentFile<?>[0],
                          new ContentFile<?>[0],
                          null),
                      Collections.emptyMap());
              return TableActionPlan.optimizerTasks(
                  REWRITE_ACTION,
                  TableVersionStamp.singleDomain(1L, run),
                  ctx.getProcessId(),
                  true,
                  Collections.singletonList(task),
                  Collections.emptyMap(),
                  Collections.emptyMap(),
                  0,
                  OptimizingType.MAJOR);
            });
    when(plugin.createCommitter(any()))
        .thenAnswer(
            inv -> {
              ActionCommitContext ctx = inv.getArgument(0);
              return Optional.of((TableOptimizingCommitter) () -> committed.set(true));
            });

    Configurations config = new Configurations();
    config.set(AmoroManagementConf.OPTIMIZER_POLLING_TIMEOUT, Duration.ofMillis(100));
    ExecuteEngineManager engineManager = new ExecuteEngineManager();
    engineManager.initialize();
    FormatLifecyclePluginManager pluginManager =
        new FormatLifecyclePluginManager(
            Collections.singletonList(plugin),
            Collections.singletonList(
                new PluginConfiguration(plugin.name(), true, 0, Collections.emptyMap())));
    pluginManager.initialize(config, engineManager);

    DefaultTableRuntimeFactory runtimeFactory = new DefaultTableRuntimeFactory();
    runtimeFactory.initializeLifecyclePlugins(pluginManager.listEnabledPlugins());

    AmoroTable<?> amoroTable = derby.table(tableId);
    when(amoroTable.format()).thenReturn(TableFormat.PAIMON);
    CatalogManager catalogs = mock(CatalogManager.class);
    CatalogMeta catalogMeta = new CatalogMeta();
    catalogMeta.setCatalogName(tableId.getCatalog());
    when(catalogs.listCatalogMetas()).thenReturn(Collections.singletonList(catalogMeta));
    doReturn(amoroTable).when(catalogs).loadTable(any());

    ResourceGroup group = new ResourceGroup.Builder(GROUP, "local").build();
    derby.write(ResourceMapper.class, mapper -> mapper.insertResourceGroup(group));
    OptimizerManager optimizerManager = mock(OptimizerManager.class);
    when(optimizerManager.listResourceGroups()).thenReturn(Collections.singletonList(group));

    DefaultTableService tableService =
        new DefaultTableService(config, catalogs, runtimeFactory, null, null, pluginManager);
    DefaultOptimizingService optimizingService =
        new DefaultOptimizingService(
            config,
            catalogs,
            optimizerManager,
            tableService,
            null,
            null,
            pluginManager,
            engineManager,
            null);

    TNonblockingServerSocket serverSocket =
        new TNonblockingServerSocket(new InetSocketAddress("127.0.0.1", 0));
    int port = serverSocket.getPort();
    ExecutorService thriftWorkers = Executors.newCachedThreadPool();
    TServer thriftServer = null;
    Thread serveThread = null;
    try {
      tableService.addHandlerChain(optimizingService.getTableRuntimeHandler());
      tableService.initialize();

      OptimizingService.Iface proxied =
          ThriftServiceProxy.createProxy(
              OptimizingService.Iface.class, optimizingService, AmoroRuntimeException::normalize);
      TMultiplexedProcessor multiplexedProcessor = new TMultiplexedProcessor();
      multiplexedProcessor.registerProcessor(
          Constants.THRIFT_OPTIMIZING_SERVICE_NAME, new OptimizingService.Processor<>(proxied));
      TProtocolFactory protocolFactory = new TBinaryProtocol.Factory();
      thriftServer =
          new TThreadedSelectorServer(
              new TThreadedSelectorServer.Args(serverSocket)
                  .processor(multiplexedProcessor)
                  .transportFactory(new TFramedTransport.Factory(16 * 1024 * 1024))
                  .protocolFactory(protocolFactory)
                  .inputProtocolFactory(protocolFactory)
                  .executorService(thriftWorkers)
                  .selectorThreads(1)
                  .acceptQueueSizePerThread(4));
      serveThread = new Thread(thriftServer::serve, "test-thrift-cancel-wire");
      serveThread.setDaemon(true);
      serveThread.start();

      try (TFramedTransport transport =
          new TFramedTransport(new TSocket("127.0.0.1", port, 5000))) {
        transport.open();
        OptimizingService.Client client =
            new OptimizingService.Client(
                new TMultiplexedProtocol(
                    new TBinaryProtocol(transport), Constants.THRIFT_OPTIMIZING_SERVICE_NAME));

        // 1. ping & getOptimizingNodeUrls
        client.ping();
        assertNotNull(client.getOptimizingNodeUrls());

        // 2. authenticate & touch
        OptimizerRegisterInfo registerInfo = new OptimizerRegisterInfo();
        registerInfo.setGroupName(GROUP);
        registerInfo.setResourceId("thrift-res-1");
        registerInfo.setThreadCount(1);
        registerInfo.setMemoryMb(1024);
        registerInfo.setStartTime(System.currentTimeMillis());
        registerInfo.setProperties(
            Collections.singletonMap(OptimizerProperties.OPTIMIZER_HEART_BEAT_INTERVAL, "1000"));
        String token = client.authenticate(registerInfo);
        assertNotNull(token);
        client.touch(token);

        DefaultTableRuntime runtime = (DefaultTableRuntime) tableService.getRuntime(tid);
        runtime.requestManagedEvaluation();

        // 3. First round-trip: pollTask -> ackTask -> completeTask over real Thrift wire.
        OptimizingTask firstTask = pollOverWire(client, token, 0);
        long firstPid = firstTask.getTaskId().getProcessId();
        OptimizingTaskId firstTaskId = firstTask.getTaskId();
        client.ackTask(token, 0, firstTaskId);
        client.completeTask(
            token,
            new OptimizingTaskResult(firstTaskId, 0)
                .setSummary(firstTask.getProperties())
                .setTaskOutput(
                    SerializationUtil.simpleSerialize(new RewriteFilesOutput(null, null, null))));
        await(
            () ->
                committed.get()
                    && derby.process(firstPid).getStatus() == ProcessStatus.SUCCESS
                    && runtime.getOptimizingStatus() == OptimizingStatus.IDLE);

        // 4. Second round-trip: pollTask -> ackTask -> cancelProcess over real Thrift wire!
        runtime.requestManagedEvaluation();
        OptimizingTask secondTask = pollOverWire(client, token, 0);
        long secondPid = secondTask.getTaskId().getProcessId();
        client.ackTask(token, 0, secondTask.getTaskId());
        assertTrue(client.cancelProcess(secondPid));
        assertFalse(client.cancelProcess(PID_SEQ.incrementAndGet()));

        await(
            () ->
                derby.process(secondPid).getStatus() == ProcessStatus.CLOSED
                    && runtime.getProcessId() == 0L
                    && runtime.getOptimizingStatus() == OptimizingStatus.IDLE);
      }
    } finally {
      if (thriftServer != null) {
        thriftServer.stop();
      }
      if (serveThread != null) {
        serveThread.join(5000L);
      }
      thriftWorkers.shutdownNow();
      serverSocket.close();
      tableService.dispose();
      optimizingService.dispose();
      pluginManager.close();
      engineManager.close();
    }
  }

  private enum ThriftRpcMethod {
    PING("ping"),
    TOUCH("touch"),
    POLL_TASK("pollTask"),
    ACK_TASK("ackTask"),
    COMPLETE_TASK("completeTask"),
    AUTHENTICATE("authenticate"),
    CANCEL_PROCESS("cancelProcess"),
    GET_OPTIMIZING_NODE_URLS("getOptimizingNodeUrls");

    private final String methodName;

    ThriftRpcMethod(String methodName) {
      this.methodName = methodName;
    }

    private String methodName() {
      return methodName;
    }
  }

  private static OptimizingTask pollOverWire(
      OptimizingService.Client client, String token, int threadId) throws Exception {
    long deadline = System.nanoTime() + WAIT_TIMEOUT_NANOS;
    while (System.nanoTime() < deadline) {
      try {
        OptimizingTask task = client.pollTask(token, threadId);
        if (task != null) {
          return task;
        }
      } catch (TApplicationException missingResult) {
        if (missingResult.getType() != TApplicationException.MISSING_RESULT) {
          throw missingResult;
        }
      }
      Thread.sleep(10L);
    }
    throw new AssertionError("Timed out polling OptimizingTask over Thrift wire");
  }

  private static JsonNode postJson(String url) throws Exception {
    HttpURLConnection conn = (HttpURLConnection) new URL(url).openConnection();
    conn.setRequestMethod("POST");
    conn.setConnectTimeout(5000);
    conn.setReadTimeout(5000);
    try {
      int code = conn.getResponseCode();
      InputStream stream = code >= 400 ? conn.getErrorStream() : conn.getInputStream();
      String body = IOUtils.toString(stream, StandardCharsets.UTF_8);
      return JSON.readTree(body);
    } finally {
      conn.disconnect();
    }
  }

  private void insertProcess(
      long tableId,
      long processId,
      String externalId,
      ProcessStatus status,
      String processType,
      String processStage,
      String engine) {
    derby.write(
        TableProcessMapper.class,
        mapper ->
            mapper.insertProcess(
                tableId,
                processId,
                externalId,
                status,
                processType,
                processStage,
                engine,
                0,
                System.currentTimeMillis(),
                Collections.emptyMap(),
                Collections.emptyMap()));
  }

  private void saveCheckpoint(long tableId, String json) {
    TableRuntimeState existing =
        derby.read(
            TableRuntimeMapper.class,
            mapper -> mapper.getCurrentState(tableId, TableTransitions.STATE_KEY));
    if (existing == null) {
      derby.write(
          TableRuntimeMapper.class,
          mapper -> mapper.saveState(tableId, TableTransitions.STATE_KEY, json));
    } else {
      derby.write(
          TableRuntimeMapper.class,
          mapper -> mapper.setStateValue(tableId, TableTransitions.STATE_KEY, json));
    }
  }

  private LifecycleCheckpoint loadCheckpoint(long tableId) {
    TableRuntimeState state =
        derby.read(
            TableRuntimeMapper.class,
            mapper -> mapper.getCurrentState(tableId, TableTransitions.STATE_KEY));
    assertNotNull(state, "Missing lifecycle state for table " + tableId);
    return LifecycleCheckpoint.decode(state);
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
      org.apache.amoro.shade.jackson2.com.fasterxml.jackson.databind.node.ObjectNode node =
          JSON.createObjectNode();
      node.put("phase", phase.name());
      node.put("processId", processId);
      node.put("observedBase", 10L);
      node.put("observedChange", 0L);
      node.put("reconciledBase", 9L);
      node.put("reconciledChange", 0L);
      node.set("pin", JSON.valueToTree(TableVersionStamp.empty()));
      if (cancelRequested) {
        node.put("cancelRequested", true);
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
        node.put("actionClass", descriptor.getActionClass().name());
        node.put("actionName", descriptor.getActionName());
        node.put("urgency", descriptor.getUrgency().name());
        node.put("capability", descriptor.getRequiredCapability().value());
        node.put("priority", descriptor.getPriorityOrder());
      }
      if (mode != null) {
        node.put("mode", mode.name());
      }
      if (submitIntentKey != null) {
        node.put("submitIntentKey", submitIntentKey);
      }
      if (remoteSubmitState != null) {
        node.put("remoteSubmitState", remoteSubmitState);
      }
      if (legacyRecoveryBarrierActive) {
        node.put("legacyRecoveryBarrierActive", true);
      }
      return JSON.writeValueAsString(node);
    } catch (Exception e) {
      throw new IllegalStateException(e);
    }
  }

  private static void await(BooleanSupplier condition) throws InterruptedException {
    long deadline = System.nanoTime() + WAIT_TIMEOUT_NANOS;
    while (!condition.getAsBoolean() && System.nanoTime() < deadline) {
      Thread.sleep(10L);
    }
    assertTrue(condition.getAsBoolean(), "Condition did not converge within timeout");
  }
}
