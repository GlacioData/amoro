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

package org.apache.amoro.server.controlplane.reconcile;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import org.apache.amoro.Action;
import org.apache.amoro.AmoroTable;
import org.apache.amoro.IcebergActions;
import org.apache.amoro.ServerTableIdentifier;
import org.apache.amoro.TableFormat;
import org.apache.amoro.api.OptimizingTask;
import org.apache.amoro.api.OptimizingTaskResult;
import org.apache.amoro.config.Configurations;
import org.apache.amoro.controlplane.ControlFailure;
import org.apache.amoro.controlplane.Either;
import org.apache.amoro.controlplane.spi.ActionCommitContext;
import org.apache.amoro.controlplane.spi.ActionDescriptor;
import org.apache.amoro.controlplane.spi.ActionPlanContext;
import org.apache.amoro.controlplane.spi.ActionUrgency;
import org.apache.amoro.controlplane.spi.CapabilityTag;
import org.apache.amoro.controlplane.spi.CleanupTimestampField;
import org.apache.amoro.controlplane.spi.ExecutionMode;
import org.apache.amoro.controlplane.spi.ExecutionRequirement;
import org.apache.amoro.controlplane.spi.ExternalAsyncJobSpec;
import org.apache.amoro.controlplane.spi.FormatLifecyclePlugin;
import org.apache.amoro.controlplane.spi.LocalActionTask;
import org.apache.amoro.controlplane.spi.LocalMaintenanceSpec;
import org.apache.amoro.controlplane.spi.PinExclusionCapability;
import org.apache.amoro.controlplane.spi.StandardMaintenanceOp;
import org.apache.amoro.controlplane.spi.TableActionClass;
import org.apache.amoro.controlplane.spi.TableActionEvaluation;
import org.apache.amoro.controlplane.spi.TableActionPlan;
import org.apache.amoro.controlplane.spi.TableVersionStamp;
import org.apache.amoro.controlplane.spi.VersionPin;
import org.apache.amoro.exception.PersistenceException;
import org.apache.amoro.formats.iceberg.IcebergTable;
import org.apache.amoro.maintainer.ExternalTableMetadataSnapshot;
import org.apache.amoro.optimizing.OptimizingType;
import org.apache.amoro.optimizing.RewriteFilesInput;
import org.apache.amoro.optimizing.RewriteFilesOutput;
import org.apache.amoro.optimizing.RewriteStageTask;
import org.apache.amoro.optimizing.TableOptimizingCommitter;
import org.apache.amoro.optimizing.TaskProperties;
import org.apache.amoro.process.ExecuteEngine;
import org.apache.amoro.process.ProcessStatus;
import org.apache.amoro.process.ProcessStatusInfo;
import org.apache.amoro.process.TableProcess;
import org.apache.amoro.server.AmoroManagementConf;
import org.apache.amoro.server.controlplane.ControlPlaneDerbyFixture;
import org.apache.amoro.server.controlplane.commit.FencedCommitCoordinator;
import org.apache.amoro.server.controlplane.dispatch.ReadyProcessRing;
import org.apache.amoro.server.controlplane.dispatch.TaskTimeoutReaper;
import org.apache.amoro.server.controlplane.envelope.ControlPhase;
import org.apache.amoro.server.controlplane.envelope.TableControlEnvelope;
import org.apache.amoro.server.controlplane.optimizing.ManagedOptimizingProcess;
import org.apache.amoro.server.controlplane.optimizing.ManagedOptimizingProcessView;
import org.apache.amoro.server.controlplane.optimizing.ManagedProcessFinalizer;
import org.apache.amoro.server.controlplane.optimizing.ManagedReadyProcessRing;
import org.apache.amoro.server.controlplane.optimizing.OptimizingGroupCoordinator;
import org.apache.amoro.server.controlplane.optimizing.OptimizingRecoveryCoordinator;
import org.apache.amoro.server.controlplane.optimizing.OwnerReconciler;
import org.apache.amoro.server.controlplane.optimizing.PlanningAdmissionCoordinator;
import org.apache.amoro.server.controlplane.optimizing.PlanningMemoryBudget;
import org.apache.amoro.server.controlplane.persistence.ActionLaneEntry;
import org.apache.amoro.server.controlplane.persistence.ActionLaneStore;
import org.apache.amoro.server.controlplane.persistence.CommitReceiptStore;
import org.apache.amoro.server.controlplane.persistence.VersionPinStore;
import org.apache.amoro.server.controlplane.scheduler.AsyncExternalActionTracker;
import org.apache.amoro.server.controlplane.scheduler.BoundedAsyncStagePools;
import org.apache.amoro.server.controlplane.scheduler.LocalMaintenanceExecutor;
import org.apache.amoro.server.controlplane.scheduler.SingleFlightMailBoxScheduler;
import org.apache.amoro.server.controlplane.scheduler.SingleFlightMailBoxScheduler.ReconcileResult;
import org.apache.amoro.server.controlplane.sharding.OwnerLivenessProbe;
import org.apache.amoro.server.controlplane.sharding.OwnerLivenessProbe.Observation;
import org.apache.amoro.server.controlplane.sharding.OwnerLivenessProbe.OwnerLiveness;
import org.apache.amoro.server.optimizing.OptimizingOwnership;
import org.apache.amoro.server.optimizing.OptimizingProcess;
import org.apache.amoro.server.optimizing.OptimizingStatus;
import org.apache.amoro.server.optimizing.OptimizingTaskMeta;
import org.apache.amoro.server.optimizing.TaskRuntime;
import org.apache.amoro.server.persistence.NestedSqlSession;
import org.apache.amoro.server.persistence.PersistentBase;
import org.apache.amoro.server.persistence.SqlSessionFactoryProvider;
import org.apache.amoro.server.persistence.TableRuntimeMeta;
import org.apache.amoro.server.persistence.TableRuntimeState;
import org.apache.amoro.server.persistence.mapper.OptimizingProcessMapper;
import org.apache.amoro.server.persistence.mapper.TableMetaMapper;
import org.apache.amoro.server.persistence.mapper.TableProcessMapper;
import org.apache.amoro.server.persistence.mapper.TableRuntimeMapper;
import org.apache.amoro.server.process.TableProcessMeta;
import org.apache.amoro.server.table.DefaultTableRuntime;
import org.apache.amoro.server.table.DefaultTableRuntimeStore;
import org.apache.amoro.server.table.DefaultTableService;
import org.apache.amoro.server.table.TableMetadata;
import org.apache.amoro.table.StateKey;
import org.apache.amoro.table.TableCleanupState;
import org.apache.amoro.table.TableMetaStore;
import org.apache.amoro.table.TableProperties;
import org.apache.amoro.utils.SerializationUtil;
import org.apache.hadoop.conf.Configuration;
import org.apache.ibatis.executor.Executor;
import org.apache.ibatis.executor.statement.StatementHandler;
import org.apache.ibatis.mapping.MappedStatement;
import org.apache.ibatis.plugin.Interceptor;
import org.apache.ibatis.plugin.Intercepts;
import org.apache.ibatis.plugin.Invocation;
import org.apache.ibatis.plugin.Signature;
import org.apache.ibatis.session.ResultHandler;
import org.apache.ibatis.session.RowBounds;
import org.apache.iceberg.ContentFile;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.hadoop.HadoopTables;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.file.Path;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import java.util.stream.Collectors;

/** Isolated Derby unit tests verifying 3-channel unified lifecycle transitions and recovery. */
class TestUnifiedThreeChannelTransitions extends PersistentBase {
  private static final long EPOCH = 11L;
  private static final long RECONCILE_TIMEOUT_MILLIS = TimeUnit.SECONDS.toMillis(30);
  private static final AtomicLong IDS = new AtomicLong(610_000L);
  private static final AtomicLong TABLE_SEQ = new AtomicLong(1L);
  private static final TableVersionStamp VERSION = TableVersionStamp.singleDomain(41L, 100L);

  private static final ActionDescriptor REWRITE_ACTION =
      ActionDescriptor.builder(TableActionClass.REWRITE_DATA, "MAJOR", ActionUrgency.REWRITE)
          .build();
  private static final ActionDescriptor EXPIRE_ACTION =
      ActionDescriptor.builder(
              TableActionClass.EXPIRE_VERSIONS,
              IcebergActions.EXPIRE_SNAPSHOTS.getName(),
              ActionUrgency.LOW_GC)
          .build();
  private static final ActionDescriptor CLEAN_ACTION =
      ActionDescriptor.builder(
              TableActionClass.RECLAIM_STORAGE,
              IcebergActions.CLEAN_ORPHAN.getName(),
              ActionUrgency.NORMAL_MAINTENANCE)
          .build();
  private static final ActionDescriptor SYNC_ACTION =
      ActionDescriptor.builder(
              TableActionClass.SYNC_METADATA, "sync-table-meta", ActionUrgency.NORMAL_MAINTENANCE)
          .build();

  private static final StateKey<String> FORMAT_STATE_KEY =
      StateKey.stateKey("test_format_state").stringType().defaultValue("init");

  static {
    Action.register(SYNC_ACTION.getActionName());
    Action.register("clean-orphans");
    Action.register("expire-snapshots");
    Action.register(TableActionClass.EXPIRE_VERSIONS.defaultActionName());
    Action.register(TableActionClass.RECLAIM_STORAGE.defaultActionName());
    Action.register(TableActionClass.SYNC_METADATA.defaultActionName());
  }

  @BeforeAll
  static void setUpDatabase() {
    ControlPlaneDerbyFixture.clearAll();
  }

  @AfterAll
  static void tearDownDatabase() {
    ControlPlaneDerbyFixture.clearAll();
  }

  @Test
  void productionDefaultGateOffBlocksExecutionAndAdoptionUntilEnabled() throws Exception {
    try (Harness h = new Harness("gate-off", null, false, Collections.emptyMap(), null)) {
      TableTransitions byRing =
          new TableTransitions(
              h.pins,
              h.lanes,
              h.receipts,
              h.ready,
              h.external,
              h.pools,
              name -> h.engine,
              TimeUnit.SECONDS.toNanos(45));
      TableTransitions byRingWithIds =
          new TableTransitions(
              h.pins,
              h.lanes,
              h.receipts,
              h.ready,
              h.external,
              h.pools,
              name -> h.engine,
              h.nextProcessId::getAndIncrement,
              TimeUnit.SECONDS.toNanos(45));
      assertFalse(byRing.isUnifiedMaintenanceEnabled());
      assertFalse(byRingWithIds.isUnifiedMaintenanceEnabled());
      assertFalse(h.transitions.isUnifiedMaintenanceEnabled());

      long legacyPid = h.nextProcessId.getAndIncrement();
      h.seedRemoteProcess(
          legacyPid,
          "legacy-external-job",
          ProcessStatus.RUNNING,
          "clean-orphans",
          "engine",
          0,
          Collections.emptyMap(),
          Collections.emptyMap(),
          null);

      when(h.plugin.supportedActionClasses(TableFormat.ICEBERG))
          .thenReturn(
              EnumSet.of(
                  TableActionClass.EXPIRE_VERSIONS,
                  TableActionClass.RECLAIM_STORAGE,
                  TableActionClass.SYNC_METADATA));
      when(h.plugin.evaluateAll(any()))
          .thenReturn(
              Collections.singletonList(
                  TableActionEvaluation.necessaryWithRequirement(
                      CLEAN_ACTION,
                      VERSION,
                      VERSION,
                      ExecutionRequirement.externalAsyncEngine("engine"))));

      assertEquals(0L, h.controller.recoverAtStartup());
      assertEquals(0, h.external.trackedCount());
      assertNull(h.savedState());
      assertEquals(0L, h.derby.process(legacyPid).getStateVersion());

      h.maintenanceDue.set(true);
      h.envelope.observeVersions(41L, -1L);
      h.transitions.restore(h.controller);
      h.transitions.step(h.controller);
      h.transitions.step(h.controller);
      verify(h.plugin, never()).evaluateAll(any());
      verify(h.plugin, never()).plan(any());
      verify(h.engine, never()).submitTableProcess(any(), any());
      assertEquals(0, h.external.trackedCount());

      when(h.engine.getStatusInfo("legacy-external-job"))
          .thenReturn(ProcessStatusInfo.of(ProcessStatus.SUCCESS));
      when(h.engine.submitTableProcess(any(TableProcess.class), any()))
          .thenReturn("new-external-job");
      when(h.engine.getStatusInfo("new-external-job"))
          .thenReturn(ProcessStatusInfo.of(ProcessStatus.SUCCESS));
      doAnswer(
              invocation -> {
                ActionPlanContext ctx = invocation.getArgument(0);
                return TableActionPlan.externalAsyncEngine(
                    ctx.getDescriptor(),
                    VERSION,
                    ctx.getProcessId(),
                    ExternalAsyncJobSpec.of(
                        ctx.getDescriptor().getActionName(), "engine", Collections.emptyMap(), 0));
              })
          .when(h.plugin)
          .plan(any());

      h.transitions.enableUnifiedMaintenance(
          h.localExecutor, h.metrics, new Configurations(), id -> false);
      assertTrue(h.transitions.isUnifiedMaintenanceEnabled());

      h.resetControllerForRestart();
      assertEquals(0L, h.controller.recoverAtStartup());
      assertEquals(1, h.external.trackedCount());
      h.await(() -> h.derby.process(legacyPid).getStatus() == ProcessStatus.SUCCESS);
      h.await(() -> !LifecycleCheckpoint.decode(h.savedState()).isLegacyRecoveryBarrierActive());

      AtomicBoolean postGatePlanned = new AtomicBoolean();
      when(h.plugin.evaluateAll(any()))
          .thenAnswer(
              invocation ->
                  postGatePlanned.get()
                      ? Collections.singletonList(
                          TableActionEvaluation.notNecessary(VERSION, 60_000L))
                      : Collections.singletonList(
                          TableActionEvaluation.necessaryWithRequirement(
                              CLEAN_ACTION,
                              VERSION,
                              VERSION,
                              ExecutionRequirement.externalAsyncEngine("engine"))));
      doAnswer(
              invocation -> {
                ActionPlanContext ctx = invocation.getArgument(0);
                postGatePlanned.set(true);
                return TableActionPlan.externalAsyncEngine(
                    ctx.getDescriptor(),
                    VERSION,
                    ctx.getProcessId(),
                    ExternalAsyncJobSpec.of(
                        ctx.getDescriptor().getActionName(), "engine", Collections.emptyMap(), 0));
              })
          .when(h.plugin)
          .plan(any());

      h.maintenanceDue.set(true);
      h.startMailbox();
      h.await(
          () ->
              h.derby.process(legacyPid + 1) != null
                  && h.derby.process(legacyPid + 1).getStatus() == ProcessStatus.SUCCESS
                  && h.envelope.getPhase() == ControlPhase.IDLE);
      verify(h.engine).submitTableProcess(any(TableProcess.class), any());
      h.assertReleased();
    }
  }

  @Test
  void localAmsStandardMaintainerExecutesAndAdvancesWatermarkWithoutOptimizingPollution(
      @TempDir Path warehouse) throws Exception {
    HadoopTables hadoopTables = new HadoopTables(new Configuration());
    Schema schema = new Schema(Types.NestedField.required(1, "id", Types.IntegerType.get()));
    Table nativeTable =
        hadoopTables.create(
            schema, PartitionSpec.unpartitioned(), warehouse.resolve("iceberg_tbl").toString());
    nativeTable.newFastAppend().commit();
    long firstSnapshotId = nativeTable.currentSnapshot().snapshotId();
    Thread.sleep(5);
    nativeTable.newFastAppend().commit();
    long latestSnapshotId = nativeTable.currentSnapshot().snapshotId();
    Thread.sleep(5);

    Map<String, String> tableConfig = new HashMap<>();
    tableConfig.put(TableProperties.ENABLE_TABLE_EXPIRE, "true");
    tableConfig.put(TableProperties.SNAPSHOT_KEEP_DURATION, "0");
    tableConfig.put(TableProperties.SNAPSHOT_MIN_COUNT, "1");

    try (Harness h =
        new Harness("local-standard", null, true, tableConfig, null) {
          @Override
          AmoroTable<?> createTarget(ServerTableIdentifier identifier) {
            return IcebergTable.newIcebergTable(
                identifier.getIdentifier(),
                nativeTable,
                TableMetaStore.EMPTY,
                Collections.emptyMap());
          }
        }) {
      h.seedOptimizingEnvelopeState(OptimizingStatus.PENDING, 5, 5120L, 8888L);
      h.enableLocalMaintenance(new Configurations());

      long expectedPid = h.nextProcessId.get();
      AtomicBoolean scheduled = new AtomicBoolean();
      when(h.plugin.supportedActionClasses(TableFormat.ICEBERG))
          .thenReturn(Collections.singleton(TableActionClass.EXPIRE_VERSIONS));
      when(h.plugin.evaluateAll(any()))
          .thenAnswer(
              invocation ->
                  scheduled.get()
                      ? Collections.singletonList(
                          TableActionEvaluation.notNecessary(VERSION, 60_000L))
                      : Collections.singletonList(
                          TableActionEvaluation.necessaryWithRequirement(
                              EXPIRE_ACTION,
                              VERSION,
                              TableVersionStamp.empty(),
                              ExecutionRequirement.localMaintenance(1))));
      doAnswer(
              invocation -> {
                ActionPlanContext ctx = invocation.getArgument(0);
                scheduled.set(true);
                return TableActionPlan.localMaintenance(
                    EXPIRE_ACTION,
                    TableVersionStamp.empty(),
                    ctx.getProcessId(),
                    LocalMaintenanceSpec.standard(
                        StandardMaintenanceOp.EXPIRE_SNAPSHOTS,
                        CleanupTimestampField.LAST_SNAPSHOTS_EXPIRING_TIME,
                        555_111L,
                        Collections.singletonMap("mode", "standard")));
              })
          .when(h.plugin)
          .plan(any());

      h.startMailbox();
      h.await(
          () ->
              h.derby.process(expectedPid) != null
                  && h.derby.process(expectedPid).getStatus() == ProcessStatus.SUCCESS
                  && h.envelope.getPhase() == ControlPhase.IDLE);

      nativeTable.refresh();
      assertNull(nativeTable.snapshot(firstSnapshotId));
      assertNotNull(nativeTable.snapshot(latestSnapshotId));
      TableProcessMeta meta = h.derby.process(expectedPid);
      assertNull(h.envelope.getGroupName());
      assertEquals("LOCAL_AMS", meta.getExecutionEngine());
      assertEquals(TableActionClass.EXPIRE_VERSIONS.name(), meta.getActionClass());
      assertEquals("standard", meta.getProcessParameters().get("mode"));
      assertEquals("finished", meta.getProcessStage());
      assertEquals(
          555_111L, h.runtime.getState(TableCleanupState.KEY).getLastSnapshotsExpiringTime());
      assertEquals(555_111L, h.persistedCleanupState().getLastSnapshotsExpiringTime());
      h.assertNoOptimizingPollution(OptimizingStatus.PENDING, 5, 5120L, 8888L);
      h.assertReleased();
    }
  }

  @Test
  void localAmsCustomTaskExecutesSyncFencedAndFormatStateWithoutOptimizingPollution()
      throws Exception {
    try (Harness h =
        new Harness(
            "local-custom",
            null,
            true,
            Collections.emptyMap(),
            Collections.singletonList(FORMAT_STATE_KEY))) {
      h.seedOptimizingEnvelopeState(OptimizingStatus.PENDING, 7, 7168L, 9999L);
      h.enableLocalMaintenance(new Configurations());

      long expectedPid = h.nextProcessId.get();
      when(h.plugin.supportedActionClasses(TableFormat.ICEBERG))
          .thenReturn(Collections.singleton(TableActionClass.SYNC_METADATA));
      when(h.plugin.evaluateAll(any()))
          .thenReturn(
              Collections.singletonList(
                  TableActionEvaluation.necessaryWithRequirement(
                      SYNC_ACTION,
                      VERSION,
                      TableVersionStamp.empty(),
                      ExecutionRequirement.localMaintenance(1))));
      LocalActionTask customTask =
          context -> {
            assertEquals(expectedPid, context.getProcessId());
            assertEquals(EPOCH, context.getExpectedShardEpoch());
            assertFalse(NestedSqlSession.hasActiveSession());
            context.syncExternalTableMetadata(
                ExternalTableMetadataSnapshot.builder(context.getTableIdentifier())
                    .tableLocation("/warehouse/local-custom")
                    .snapshotId("41")
                    .tableComment("synced-fenced")
                    .properties(Collections.singletonMap("synced.key", "synced.val"))
                    .build());
            context.updateFormatStateFenced(FORMAT_STATE_KEY, previous -> previous + "->synced");
            return Collections.singletonMap("custom-outcome", "ok");
          };
      doAnswer(
              invocation -> {
                ActionPlanContext ctx = invocation.getArgument(0);
                return TableActionPlan.localMaintenance(
                    SYNC_ACTION,
                    TableVersionStamp.empty(),
                    ctx.getProcessId(),
                    LocalMaintenanceSpec.custom(
                        customTask, CleanupTimestampField.LAST_ORPHAN_FILES_CLEAN_TIME));
              })
          .when(h.plugin)
          .plan(any());

      h.startMailbox();
      h.await(
          () ->
              h.derby.process(expectedPid) != null
                  && h.derby.process(expectedPid).getStatus() == ProcessStatus.SUCCESS
                  && h.envelope.getPhase() == ControlPhase.IDLE);

      TableProcessMeta meta = h.derby.process(expectedPid);
      assertEquals("LOCAL_AMS", meta.getExecutionEngine());
      assertEquals("ok", meta.getSummary().get("custom-outcome"));
      assertEquals("init->synced", h.runtime.getState(FORMAT_STATE_KEY));
      TableMetadata persistedMeta =
          h.derby.read(TableMetaMapper.class, mapper -> mapper.selectTableMetaById(h.id.getId()));
      assertNotNull(persistedMeta);
      assertEquals("/warehouse/local-custom", persistedMeta.getTableLocation());
      assertEquals("synced-fenced", persistedMeta.getTableComment());
      assertEquals("synced.val", persistedMeta.getProperties().get("synced.key"));
      assertTrue(h.persistedCleanupState().getLastOrphanFilesCleanTime() > 0L);
      h.assertNoOptimizingPollution(OptimizingStatus.PENDING, 7, 7168L, 9999L);
      h.assertReleased();
    }
  }

  @Test
  void externalAsyncEngineExecutesPreparedDispatchingTrackingSuccessWithZeroPollution()
      throws Exception {
    try (Harness h = new Harness("external-channel", null, true, Collections.emptyMap(), null)) {
      h.seedOptimizingEnvelopeState(OptimizingStatus.PENDING, 4, 4096L, 12345L);
      h.transitions.enableUnifiedMaintenance(null, h.metrics, new Configurations());

      long expectedPid = h.nextProcessId.get();
      String intentKey = "amoro-" + h.id.getId() + "-" + expectedPid + "-r0";
      List<String> observedStages = new CopyOnWriteArrayList<>();
      AtomicInteger statusPolls = new AtomicInteger();
      AtomicBoolean submitted = new AtomicBoolean();

      when(h.plugin.supportedActionClasses(TableFormat.ICEBERG))
          .thenReturn(Collections.singleton(TableActionClass.EXPIRE_VERSIONS));
      when(h.plugin.evaluateAll(any()))
          .thenAnswer(
              invocation ->
                  submitted.get()
                      ? Collections.singletonList(
                          TableActionEvaluation.notNecessary(VERSION, 60_000L))
                      : Collections.singletonList(
                          TableActionEvaluation.necessaryWithRequirement(
                              EXPIRE_ACTION,
                              VERSION,
                              VERSION,
                              ExecutionRequirement.externalAsyncEngine("spark-engine"))));
      doAnswer(
              invocation -> {
                ActionPlanContext ctx = invocation.getArgument(0);
                submitted.set(true);
                return TableActionPlan.externalAsyncEngine(
                    EXPIRE_ACTION,
                    VERSION,
                    ctx.getProcessId(),
                    ExternalAsyncJobSpec.of(
                        EXPIRE_ACTION.getActionName(),
                        "spark-engine",
                        Collections.singletonMap("sql", "CALL expire_snapshots"),
                        0,
                        CleanupTimestampField.LAST_DATA_EXPIRING_TIME,
                        777_222L));
              })
          .when(h.plugin)
          .plan(any());

      when(h.engine.submitTableProcess(any(TableProcess.class), eq(intentKey)))
          .thenAnswer(
              invocation -> {
                TableProcess process = invocation.getArgument(0);
                TableProcessMeta dispatching = h.derby.process(expectedPid);
                LifecycleCheckpoint cp = LifecycleCheckpoint.decode(h.savedState());
                assertEquals(ProcessStatus.PENDING, dispatching.getStatus());
                assertEquals("dispatching", dispatching.getProcessStage());
                assertNull(dispatching.getExternalProcessIdentifier());
                assertEquals("CALL expire_snapshots", process.getProcessParameters().get("sql"));
                assertEquals(
                    "LAST_DATA_EXPIRING_TIME",
                    dispatching
                        .getProcessParameters()
                        .get(AsyncExternalActionTracker.CLEANUP_TIMESTAMP_FIELD_PARAM));
                assertEquals(
                    "777222",
                    dispatching
                        .getProcessParameters()
                        .get(AsyncExternalActionTracker.CLEANUP_TIMESTAMP_OVERRIDE_PARAM));
                assertEquals("DISPATCHING", cp.getRemoteSubmitState());
                assertEquals(intentKey, cp.getSubmitIntentKey());
                assertFalse(NestedSqlSession.hasActiveSession());
                observedStages.add("DISPATCHING");
                return "spark-job-1";
              });
      when(h.engine.getStatusInfo("spark-job-1"))
          .thenAnswer(
              invocation -> {
                int count = statusPolls.incrementAndGet();
                if (count == 1) {
                  TableProcessMeta tracked = h.derby.process(expectedPid);
                  LifecycleCheckpoint cp = LifecycleCheckpoint.decode(h.savedState());
                  assertEquals("TRACKING", cp.getRemoteSubmitState());
                  assertEquals("spark-job-1", tracked.getExternalProcessIdentifier());
                  observedStages.add("TRACKING");
                  return ProcessStatusInfo.of(ProcessStatus.RUNNING);
                }
                observedStages.add("SUCCESS");
                return ProcessStatusInfo.of(ProcessStatus.SUCCESS);
              });

      h.startMailbox();
      h.await(
          () ->
              h.derby.process(expectedPid) != null
                  && h.derby.process(expectedPid).getStatus() == ProcessStatus.SUCCESS
                  && h.envelope.getPhase() == ControlPhase.IDLE);

      assertNull(h.envelope.getGroupName());
      verify(h.engine).submitTableProcess(any(TableProcess.class), eq(intentKey));
      assertEquals(Arrays.asList("DISPATCHING", "TRACKING", "SUCCESS"), observedStages);
      assertEquals("finished", h.derby.process(expectedPid).getProcessStage());
      assertEquals(777_222L, h.persistedCleanupState().getLastDataExpiringTime());
      assertEquals(777_222L, h.runtime.getState(TableCleanupState.KEY).getLastDataExpiringTime());
      h.assertNoOptimizingPollution(OptimizingStatus.PENDING, 4, 4096L, 12345L);
      h.assertReleased();
    }
  }

  @Test
  void optimizerTasksNonOptimizingMaintenanceExecutesWithoutStatusOrQuotaPollution()
      throws Exception {
    try (Harness h = new Harness("optimizer-maint", "group", true, Collections.emptyMap(), null)) {
      AtomicLong cores = new AtomicLong(2);
      h.bindPullGroup(cores);
      h.seedOptimizingEnvelopeState(OptimizingStatus.IDLE, 6, 6144L, 54321L);
      h.transitions.enableUnifiedMaintenance(null, h.metrics, new Configurations());

      long expectedPid = h.nextProcessId.get();
      when(h.plugin.supportedActionClasses(TableFormat.ICEBERG))
          .thenReturn(Collections.singleton(TableActionClass.SYNC_METADATA));
      when(h.plugin.evaluateAll(any()))
          .thenReturn(
              Collections.singletonList(
                  TableActionEvaluation.necessaryWithRequirement(
                      SYNC_ACTION,
                      VERSION,
                      VERSION,
                      ExecutionRequirement.optimizerTasks(CapabilityTag.CPU_GENERAL))));
      doAnswer(
              invocation -> {
                ActionPlanContext ctx = invocation.getArgument(0);
                RewriteFilesInput input =
                    new RewriteFilesInput(
                        new DataFile[0],
                        new DataFile[0],
                        new ContentFile<?>[0],
                        new ContentFile<?>[0],
                        null);
                RewriteStageTask task =
                    new RewriteStageTask(h.id.getId(), "", input, new HashMap<>());
                return TableActionPlan.optimizerTasks(
                    SYNC_ACTION,
                    VERSION,
                    ctx.getProcessId(),
                    false,
                    Collections.singletonList(task),
                    Collections.emptyMap(),
                    Collections.emptyMap(),
                    0);
              })
          .when(h.plugin)
          .plan(any());

      h.startMailbox();
      OptimizingTask task = h.pullGroup.pollTask(null, "opt-1", 0, TimeUnit.SECONDS.toNanos(5));
      assertNotNull(task);
      assertEquals(expectedPid, task.getTaskId().getProcessId());
      assertEquals(ExecutionMode.OPTIMIZER_TASKS, h.envelope.getActiveExecutionMode());
      assertEquals(OptimizingStatus.IDLE, h.runtime.getOptimizingStatus());
      assertEquals(OptimizingStatus.IDLE, h.envelope.getProjectedStatus());

      assertTrue(h.pullGroup.ackTask("opt-1", 0, task.getTaskId()));
      assertEquals(0.0, h.runtime.calculateQuotaOccupy(() -> 1), 0.0);
      RewriteFilesOutput output =
          new RewriteFilesOutput(new DataFile[0], new DeleteFile[0], Collections.emptyMap());
      OptimizingTaskResult result =
          new OptimizingTaskResult(task.getTaskId(), 0)
              .setSummary(task.getProperties())
              .setTaskOutput(SerializationUtil.simpleSerialize(output).array());
      assertTrue(h.pullGroup.completeTask("opt-1", result));

      h.await(
          () ->
              h.derby.process(expectedPid) != null
                  && h.derby.process(expectedPid).getStatus() == ProcessStatus.SUCCESS
                  && h.envelope.getPhase() == ControlPhase.IDLE);

      TableProcessMeta meta = h.derby.process(expectedPid);
      assertEquals("AMORO", meta.getExecutionEngine());
      assertEquals(TableActionClass.SYNC_METADATA.name(), meta.getActionClass());
      assertEquals(0.0, h.runtime.calculateQuotaOccupy(() -> 1), 0.0);
      assertEquals(0.25, h.envelope.getQuotaOccupancy(), 0.0);
      assertTrue(
          h.derby
              .read(
                  OptimizingProcessMapper.class,
                  mapper -> mapper.selectTaskQuotasByTime(h.id.getId(), 0L))
              .isEmpty());
      h.assertNoOptimizingPollution(OptimizingStatus.IDLE, 6, 6144L, 54321L);
      h.assertReleased();
    }
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        "local-to-external",
        "external-to-local",
        "wrong-engine",
        "fine-grained-custom",
        "fine-grained-non-pin-aware-op"
      })
  void modeEngineAndPinCapabilityDriftTriggersReplanRequiredWithoutLeakingSlots(
      String driftCase, @TempDir Path warehouse) throws Exception {
    HadoopTables hadoopTables = new HadoopTables(new Configuration());
    Schema schema = new Schema(Types.NestedField.required(1, "id", Types.IntegerType.get()));
    Table nativeTable =
        hadoopTables.create(
            schema,
            PartitionSpec.unpartitioned(),
            warehouse.resolve("drift_tbl_" + driftCase).toString());
    nativeTable.newFastAppend().commit();
    Thread.sleep(5);
    nativeTable.newFastAppend().commit();
    long pinnedSnapshotId = nativeTable.currentSnapshot().snapshotId();
    long pinnedSnapshotTs = nativeTable.currentSnapshot().timestampMillis();
    Thread.sleep(5);

    Map<String, String> driftTableConfig = new HashMap<>();
    if (driftCase.startsWith("fine-grained-")) {
      driftTableConfig.put(TableProperties.ENABLE_TABLE_EXPIRE, "true");
      driftTableConfig.put(TableProperties.SNAPSHOT_KEEP_DURATION, "0");
      driftTableConfig.put(TableProperties.SNAPSHOT_MIN_COUNT, "1");
    }

    try (Harness h =
        new Harness("drift-" + driftCase, null, true, driftTableConfig, null) {
          @Override
          AmoroTable<?> createTarget(ServerTableIdentifier identifier) {
            return IcebergTable.newIcebergTable(
                identifier.getIdentifier(),
                nativeTable,
                TableMetaStore.EMPTY,
                Collections.emptyMap());
          }
        }) {
      h.enableLocalMaintenance(
          Configurations.fromMap(
              Collections.singletonMap(
                  AmoroManagementConf.LIFECYCLE_REMOTE_MAINTENANCE_MAX_RETRY_COUNT.key(), "2")));

      boolean localAdmission =
          "local-to-external".equals(driftCase)
              || "fine-grained-custom".equals(driftCase)
              || "fine-grained-non-pin-aware-op".equals(driftCase);
      boolean fineGrained = driftCase.startsWith("fine-grained-");

      // Hold an active process pin with no terminal row (unverified/unknown process owner avoids
      // triggering legacy barrier while remaining retained across restore so FINE_GRAINED is
      // required).
      long activePinOwner = h.nextProcessId.getAndIncrement();
      if (fineGrained) {
        h.pins.addPin(
            h.id.getId(),
            VersionPin.of(
                activePinOwner,
                TableActionClass.REWRITE_DATA,
                pinnedSnapshotId,
                pinnedSnapshotTs,
                1L),
            EPOCH);
      }

      ActionDescriptor descriptor = fineGrained ? EXPIRE_ACTION : CLEAN_ACTION;
      TableVersionStamp actionPin = fineGrained ? TableVersionStamp.empty() : VERSION;
      when(h.plugin.supportedActionClasses(TableFormat.ICEBERG))
          .thenReturn(Collections.singleton(descriptor.getActionClass()));

      AtomicInteger planAttempt = new AtomicInteger();
      AtomicBoolean reArbitrationCompleted = new AtomicBoolean();
      when(h.plugin.evaluateAll(any()))
          .thenAnswer(
              invocation -> {
                if (reArbitrationCompleted.get()) {
                  return Collections.singletonList(
                      TableActionEvaluation.notNecessary(VERSION, 60_000L));
                }
                ExecutionRequirement req;
                if (fineGrained) {
                  req =
                      ExecutionRequirement.localMaintenance(
                          1, PinExclusionCapability.FINE_GRAINED_LOCAL_MAINTAINER);
                } else if (localAdmission) {
                  req = ExecutionRequirement.localMaintenance(1);
                } else {
                  req = ExecutionRequirement.externalAsyncEngine("spark-engine");
                }
                return Collections.singletonList(
                    TableActionEvaluation.necessaryWithRequirement(
                        descriptor, VERSION, actionPin, req));
              });

      AtomicLong recoveredPid = new AtomicLong();
      when(h.plugin.plan(any()))
          .thenAnswer(
              invocation -> {
                ActionPlanContext ctx = invocation.getArgument(0);
                int attempt = planAttempt.incrementAndGet();
                if (attempt == 1) {
                  // Verify slots were reserved during PLANNING before drift rejection.
                  if (localAdmission) {
                    assertTrue(
                        h.pools.localMaintenanceAvailableSlots()
                            < h.pools.localMaintenanceCapacity());
                  } else {
                    assertTrue(h.tryDrainAllTimerSlots() < Harness.TIMER_CAPACITY);
                  }
                  switch (driftCase) {
                    case "local-to-external":
                      return TableActionPlan.externalAsyncEngine(
                          descriptor,
                          actionPin,
                          ctx.getProcessId(),
                          ExternalAsyncJobSpec.of(
                              descriptor.getActionName(),
                              "spark-engine",
                              Collections.emptyMap(),
                              0));
                    case "external-to-local":
                      return TableActionPlan.localMaintenance(
                          descriptor,
                          actionPin,
                          ctx.getProcessId(),
                          LocalMaintenanceSpec.custom(c -> Collections.emptyMap()));
                    case "wrong-engine":
                      return TableActionPlan.externalAsyncEngine(
                          descriptor,
                          actionPin,
                          ctx.getProcessId(),
                          ExternalAsyncJobSpec.of(
                              descriptor.getActionName(),
                              "wrong-engine",
                              Collections.emptyMap(),
                              0));
                    case "fine-grained-custom":
                      return TableActionPlan.localMaintenance(
                          descriptor,
                          actionPin,
                          ctx.getProcessId(),
                          LocalMaintenanceSpec.custom(c -> Collections.emptyMap()));
                    case "fine-grained-non-pin-aware-op":
                      return TableActionPlan.localMaintenance(
                          descriptor,
                          actionPin,
                          ctx.getProcessId(),
                          LocalMaintenanceSpec.standard(StandardMaintenanceOp.EXPIRE_DATA));
                    default:
                      throw new AssertionError(driftCase);
                  }
                }
                recoveredPid.set(ctx.getProcessId());
                reArbitrationCompleted.set(true);
                if (localAdmission) {
                  if (fineGrained) {
                    return TableActionPlan.localMaintenance(
                        descriptor,
                        actionPin,
                        ctx.getProcessId(),
                        LocalMaintenanceSpec.standard(StandardMaintenanceOp.EXPIRE_SNAPSHOTS));
                  }
                  return TableActionPlan.localMaintenance(
                      descriptor,
                      actionPin,
                      ctx.getProcessId(),
                      LocalMaintenanceSpec.custom(c -> Collections.emptyMap()));
                }
                return TableActionPlan.externalAsyncEngine(
                    descriptor,
                    actionPin,
                    ctx.getProcessId(),
                    ExternalAsyncJobSpec.of(
                        descriptor.getActionName(), "spark-engine", Collections.emptyMap(), 0));
              });

      when(h.engine.submitTableProcess(any(TableProcess.class), any())).thenReturn("ext-replan-ok");
      when(h.engine.getStatusInfo("ext-replan-ok"))
          .thenReturn(ProcessStatusInfo.of(ProcessStatus.SUCCESS));

      // Step 1: IDLE -> EVALUATING -> PLANNING (drifted plan -> REPLAN_REQUIRED -> EVALUATING)
      h.envelope.observeVersions(41L, -1L);
      h.transitions.restore(h.controller);
      h.transitions.step(h.controller);
      assertEquals(ControlPhase.EVALUATING, h.envelope.getPhase());

      h.transitions.step(h.controller);
      assertEquals(1, planAttempt.get());
      assertEquals(ControlPhase.EVALUATING, TableTransitions.persistedPhase(h.savedState()));
      assertNull(h.derby.process(h.nextProcessId.get() - 1));
      assertTrue(h.lanes.loadOrGetActiveLanes(h.id.getId()).isEmpty());
      assertEquals(h.pools.localMaintenanceCapacity(), h.pools.localMaintenanceAvailableSlots());
      assertEquals(Harness.TIMER_CAPACITY, h.tryDrainAllTimerSlots());
      if (fineGrained) {
        List<VersionPin> retained = h.pins.loadOrGetActivePins(h.id.getId());
        assertEquals(1, retained.size());
        assertEquals(activePinOwner, retained.get(0).getProcessId());
      } else {
        assertTrue(h.pins.loadOrGetActivePins(h.id.getId()).isEmpty());
      }

      // Step 2: Re-arbitrate cleanly (including concurrencyLimit=1 check proving localAdmissions
      // was freed!)
      h.startMailbox();
      h.await(
          () -> {
            long targetPid = recoveredPid.get();
            TableProcessMeta recovered = targetPid > 0 ? h.derby.process(targetPid) : null;
            return recovered != null
                && recovered.getStatus() == ProcessStatus.SUCCESS
                && h.envelope.getPhase() == ControlPhase.IDLE;
          });

      assertEquals(h.pools.localMaintenanceCapacity(), h.pools.localMaintenanceAvailableSlots());
      assertEquals(Harness.TIMER_CAPACITY, h.tryDrainAllTimerSlots());
      assertTrue(h.lanes.loadOrGetActiveLanes(h.id.getId()).isEmpty());
      if (fineGrained) {
        List<VersionPin> retained = h.pins.loadOrGetActivePins(h.id.getId());
        assertEquals(1, retained.size());
        assertEquals(activePinOwner, retained.get(0).getProcessId());
      } else {
        h.assertReleased();
      }
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"LOCAL_AMS", "spark-engine"})
  void planningCrashDiscardReleasesLaneAndPinTransitionsIdleAndReArbitrates(String crashedEngine)
      throws Exception {
    try (Harness h =
        new Harness("planning-crash-" + crashedEngine, null, true, Collections.emptyMap(), null)) {
      h.enableLocalMaintenance(new Configurations());

      long crashedPid = h.nextProcessId.getAndIncrement();
      ActionDescriptor crashedAction =
          "LOCAL_AMS".equals(crashedEngine) ? CLEAN_ACTION : EXPIRE_ACTION;
      ExecutionRequirement crashedReq =
          "LOCAL_AMS".equals(crashedEngine)
              ? ExecutionRequirement.localMaintenance(1)
              : ExecutionRequirement.externalAsyncEngine(crashedEngine);

      LifecycleCheckpoint crashedPlanning =
          LifecycleCheckpoint.initial(h.envelope)
              .planning(crashedPid, crashedAction, VERSION, false);
      h.derby.write(
          TableRuntimeMapper.class,
          mapper ->
              mapper.saveState(h.id.getId(), TableTransitions.STATE_KEY, crashedPlanning.encode()));
      h.lanes.registerLane(
          h.id.getId(),
          ActionArbiter.planningLaneEntry(crashedPid, crashedAction, crashedReq),
          EPOCH);
      h.pins.addPin(
          h.id.getId(),
          VersionPin.of(crashedPid, crashedAction.getActionClass(), 41L, 100L, 1L),
          EPOCH);
      assertNull(h.derby.process(crashedPid));

      when(h.plugin.supportedActionClasses(TableFormat.ICEBERG))
          .thenReturn(Collections.singleton(crashedAction.getActionClass()));
      AtomicBoolean reArbitrated = new AtomicBoolean();
      when(h.plugin.evaluateAll(any()))
          .thenAnswer(
              invocation ->
                  reArbitrated.get()
                      ? Collections.singletonList(
                          TableActionEvaluation.notNecessary(VERSION, 60_000L))
                      : Collections.singletonList(
                          TableActionEvaluation.necessaryWithRequirement(
                              crashedAction, VERSION, VERSION, crashedReq)));
      doAnswer(
              invocation -> {
                ActionPlanContext ctx = invocation.getArgument(0);
                reArbitrated.set(true);
                if ("LOCAL_AMS".equals(crashedEngine)) {
                  return TableActionPlan.localMaintenance(
                      crashedAction,
                      VERSION,
                      ctx.getProcessId(),
                      LocalMaintenanceSpec.custom(c -> Collections.emptyMap()));
                }
                return TableActionPlan.externalAsyncEngine(
                    crashedAction,
                    VERSION,
                    ctx.getProcessId(),
                    ExternalAsyncJobSpec.of(
                        crashedAction.getActionName(), crashedEngine, Collections.emptyMap(), 0));
              })
          .when(h.plugin)
          .plan(any());
      when(h.engine.submitTableProcess(any(TableProcess.class), any()))
          .thenReturn("rearbitrated-job");
      when(h.engine.getStatusInfo("rearbitrated-job"))
          .thenReturn(ProcessStatusInfo.of(ProcessStatus.SUCCESS));

      // Simulated restart recovery discards PLANNING without a table_process row.
      h.resetControllerForRestart();
      assertEquals(0L, h.controller.recoverAtStartup());
      assertEquals(ControlPhase.IDLE, TableTransitions.persistedPhase(h.savedState()));
      assertEquals(0L, TableTransitions.persistedProcessId(h.savedState()));
      assertEquals(ControlPhase.IDLE, h.envelope.getPhase());
      assertEquals(0L, h.envelope.getActiveProcessId());
      assertTrue(h.lanes.loadOrGetActiveLanes(h.id.getId()).isEmpty());
      assertTrue(h.pins.loadOrGetActivePins(h.id.getId()).isEmpty());

      // Re-arbitrate cleanly even without an external version bump (reevaluate() cleared deadline).
      long newPid = h.nextProcessId.get();
      h.startMailbox();
      h.await(
          () ->
              h.derby.process(newPid) != null
                  && h.derby.process(newPid).getStatus() == ProcessStatus.SUCCESS
                  && h.envelope.getPhase() == ControlPhase.IDLE);
      assertNull(h.derby.process(crashedPid));
      h.assertReleased();
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"LOCAL_AMS_MAINTENANCE", "EXTERNAL_ASYNC_ENGINE"})
  void mailboxThreadExecutesZeroSynchronousDbOrStorageMaintenance(String channel) throws Exception {
    MailboxSqlGuard sqlGuard = MailboxSqlGuard.register();
    try (Harness h =
        new Harness("mailbox-offload-" + channel, null, true, Collections.emptyMap(), null)) {
      h.enableLocalMaintenance(
          Configurations.fromMap(
              Collections.singletonMap(
                  AmoroManagementConf.LIFECYCLE_LOCAL_MAINTENANCE_TAKEOVER_SAFETY_WINDOW.key(),
                  "1s")));

      Set<String> stageThreads = ConcurrentHashMap.newKeySet();
      List<String> mailboxViolations = new CopyOnWriteArrayList<>();
      h.controller.bindOwnership(
          () -> {
            recordStageThread("ownershipProbe", stageThreads, mailboxViolations);
            return OptimizingOwnership.OWNED;
          });

      boolean localMode = "LOCAL_AMS_MAINTENANCE".equals(channel);
      ActionDescriptor descriptor = localMode ? CLEAN_ACTION : EXPIRE_ACTION;
      AtomicBoolean scheduled = new AtomicBoolean();
      when(h.plugin.supportedActionClasses(TableFormat.ICEBERG))
          .thenReturn(Collections.singleton(descriptor.getActionClass()));
      when(h.plugin.evaluateAll(any()))
          .thenAnswer(
              invocation -> {
                recordStageThread("evaluateAll", stageThreads, mailboxViolations);
                if (scheduled.get()) {
                  return Collections.singletonList(
                      TableActionEvaluation.notNecessary(VERSION, 60_000L));
                }
                return Collections.singletonList(
                    TableActionEvaluation.necessaryWithRequirement(
                        descriptor,
                        VERSION,
                        VERSION,
                        localMode
                            ? ExecutionRequirement.localMaintenance(1)
                            : ExecutionRequirement.externalAsyncEngine("spark-engine")));
              });

      CountDownLatch executingEntered = new CountDownLatch(1);
      doAnswer(
              invocation -> {
                recordStageThread("plan", stageThreads, mailboxViolations);
                ActionPlanContext ctx = invocation.getArgument(0);
                scheduled.set(true);
                if (localMode) {
                  return TableActionPlan.localMaintenance(
                      descriptor,
                      VERSION,
                      ctx.getProcessId(),
                      LocalMaintenanceSpec.custom(
                          taskCtx -> {
                            recordStageThread("localExecute", stageThreads, mailboxViolations);
                            CountDownLatch waitCancel = new CountDownLatch(1);
                            executingEntered.countDown();
                            waitCancel.await(5, TimeUnit.SECONDS);
                            return Collections.emptyMap();
                          }));
                }
                return TableActionPlan.externalAsyncEngine(
                    descriptor,
                    VERSION,
                    ctx.getProcessId(),
                    ExternalAsyncJobSpec.of(
                        descriptor.getActionName(), "spark-engine", Collections.emptyMap(), 0));
              })
          .when(h.plugin)
          .plan(any());

      when(h.engine.submitTableProcess(any(TableProcess.class), any()))
          .thenAnswer(
              invocation -> {
                recordStageThread("externalSubmit", stageThreads, mailboxViolations);
                executingEntered.countDown();
                return "offload-job";
              });
      AtomicBoolean canceledOnEngine = new AtomicBoolean();
      when(h.engine.tryCancelTableProcess(any(), eq("offload-job")))
          .thenAnswer(
              invocation -> {
                recordStageThread("externalCancel", stageThreads, mailboxViolations);
                canceledOnEngine.set(true);
                return ProcessStatus.CANCELING;
              });
      when(h.engine.getStatusInfo("offload-job"))
          .thenAnswer(
              invocation -> {
                recordStageThread("externalPoll", stageThreads, mailboxViolations);
                return ProcessStatusInfo.of(
                    canceledOnEngine.get() ? ProcessStatus.CANCELED : ProcessStatus.RUNNING);
              });

      long expectedPid = h.nextProcessId.get();
      sqlGuard.resetAndEnable();
      try {
        // Trigger initial recovery asynchronously via mailbox (NO synchronous recoverAtStartup).
        h.envelope.observeVersions(41L, -1L);
        assertTrue(h.scheduler.registerAndWake(h.envelope));
        assertTrue(
            executingEntered.await(5, TimeUnit.SECONDS),
            () ->
                "Timed out waiting for execution: "
                    + h.envelope.diagnosticSnapshot()
                    + ", visited="
                    + h.visited
                    + ", stageThreads="
                    + stageThreads
                    + ", failure="
                    + h.lastFailure.get());

        // Drive cancellation -> CANCELED -> IDLE while mailbox guard is active.
        assertTrue(h.controller.requestCancel(h.id.getId(), expectedPid));
        h.await(
            () ->
                h.derby.process(expectedPid) != null
                    && h.derby.process(expectedPid).getStatus() == ProcessStatus.CANCELED
                    && h.envelope.getPhase() == ControlPhase.IDLE);

        // Also drive recovery + DRAINING offload via mailbox (DRAINING -> FAILED -> IDLE).
        if (localMode) {
          long drainPid = h.nextProcessId.getAndIncrement();
          h.lanes.registerLane(
              h.id.getId(),
              new ActionLaneEntry(
                  drainPid,
                  TableActionClass.RECLAIM_STORAGE,
                  "clean-orphans",
                  ActionUrgency.NORMAL_MAINTENANCE,
                  "LOCAL_AMS",
                  null,
                  1L),
              EPOCH);
          h.pins.addPin(
              h.id.getId(),
              VersionPin.of(drainPid, TableActionClass.RECLAIM_STORAGE, 41L, 100L, 1L),
              EPOCH);
          h.seedRemoteProcess(
              drainPid,
              "",
              ProcessStatus.RUNNING,
              "clean-orphans",
              "LOCAL_AMS",
              0,
              Collections.emptyMap(),
              Collections.emptyMap(),
              TableActionClass.RECLAIM_STORAGE.name());
          LifecycleCheckpoint staleDraining =
              LifecycleCheckpoint.initial(h.envelope)
                  .recovered(
                      ControlPhase.DRAINING,
                      drainPid,
                      CLEAN_ACTION,
                      VERSION,
                      ExecutionMode.LOCAL_AMS_MAINTENANCE)
                  .withLocalExecution(
                      "remote-dead-node",
                      "dead-incarnation",
                      0L,
                      System.currentTimeMillis() - 10_000L,
                      false);
          TableRuntimeState currentState = h.savedState();
          h.derby.write(
              TableRuntimeMapper.class,
              mapper ->
                  assertEquals(
                      1,
                      mapper.setStateValueIfVersion(
                          h.id.getId(),
                          TableTransitions.STATE_KEY,
                          currentState.getStateVersion(),
                          staleDraining.encode())));
          when(h.plugin.supportedActionClasses(TableFormat.ICEBERG))
              .thenReturn(Collections.emptySet());
          h.livenessProbeResult.set(
              new Observation(
                  OwnerLiveness.EXPIRED, System.currentTimeMillis() - 10_000L, "lease expired"));
          h.resetControllerForRestart();
          h.controller.bindOwnership(
              () -> {
                recordStageThread("ownershipProbe", stageThreads, mailboxViolations);
                return OptimizingOwnership.OWNED;
              });
          h.envelope.observeVersions(41L, -1L);
          assertTrue(h.scheduler.registerAndWake(h.envelope));
          h.await(
              () ->
                  h.derby.process(drainPid).getStatus() == ProcessStatus.FAILED
                      && h.envelope.getPhase() == ControlPhase.IDLE);
          assertTrue(h.visited.contains(ControlPhase.DRAINING));
        }
      } finally {
        sqlGuard.disable();
      }

      assertTrue(
          sqlGuard.mailboxSqlCalls().isEmpty(),
          () -> "Unexpected synchronous SQL on mailbox thread: " + sqlGuard.mailboxSqlCalls());
      assertTrue(
          mailboxViolations.isEmpty(),
          () -> "Unexpected stage work on mailbox thread: " + mailboxViolations);
      assertTrue(stageThreads.stream().anyMatch(name -> name.startsWith("ams-maint-eval-")));
      assertTrue(stageThreads.stream().anyMatch(name -> name.startsWith("ams-commit-probe-")));
      if (localMode) {
        assertTrue(stageThreads.stream().anyMatch(name -> name.startsWith("ams-local-maint-")));
      } else {
        assertTrue(stageThreads.stream().anyMatch(name -> name.startsWith("ams-external-poller-")));
      }
      assertTrue(h.visited.contains(ControlPhase.EXECUTING));
      h.assertReleased();
    }
  }

  @Test
  void keysetPaginatedFiveStatusRecoveryAdoptsAcrossPageBoundary() throws Exception {
    try (Harness h = new Harness("keyset-5status", null, true, Collections.emptyMap(), null, 256)) {
      h.transitions.enableUnifiedMaintenance(null, h.metrics, new Configurations());

      ProcessStatus[] fiveStatuses = {
        ProcessStatus.PENDING,
        ProcessStatus.SUBMITTED,
        ProcessStatus.RUNNING,
        ProcessStatus.CANCELING,
        ProcessStatus.UNKNOWN
      };
      int total = 135; // Crosses ProcessRecovery.RECOVERY_PAGE_SIZE (128).
      List<Long> seededPids = new ArrayList<>(total);
      for (int i = 0; i < total; i++) {
        long pid = h.nextProcessId.getAndIncrement();
        seededPids.add(pid);
        ProcessStatus status = fiveStatuses[i % fiveStatuses.length];
        String jobId = "keyset-job-" + i;
        h.seedRemoteProcess(
            pid,
            jobId,
            status,
            "clean-orphans",
            "engine",
            0,
            Collections.emptyMap(),
            Collections.emptyMap(),
            TableActionClass.RECLAIM_STORAGE.name());
      }

      when(h.plugin.supportedActionClasses(TableFormat.ICEBERG)).thenReturn(Collections.emptySet());
      CountDownLatch allowFinish = new CountDownLatch(1);
      when(h.engine.getStatusInfo(any()))
          .thenAnswer(
              invocation -> {
                String jobId = invocation.getArgument(0);
                int idx = Integer.parseInt(jobId.substring("keyset-job-".length()));
                if (!allowFinish.await(0, TimeUnit.MILLISECONDS)) {
                  return ProcessStatusInfo.of(ProcessStatus.RUNNING);
                }
                return ProcessStatusInfo.of(
                    fiveStatuses[idx % fiveStatuses.length] == ProcessStatus.CANCELING
                        ? ProcessStatus.CANCELED
                        : ProcessStatus.SUCCESS);
              });

      assertEquals(0L, h.controller.recoverAtStartup());
      assertTrue(LifecycleCheckpoint.decode(h.savedState()).isLegacyRecoveryBarrierActive());
      assertEquals(total, h.external.trackedCount());

      allowFinish.countDown();
      h.await(() -> h.external.trackedCount() == 0);
      assertFalse(LifecycleCheckpoint.decode(h.savedState()).isLegacyRecoveryBarrierActive());
      for (int i = 0; i < total; i++) {
        ProcessStatus expected =
            fiveStatuses[i % fiveStatuses.length] == ProcessStatus.CANCELING
                ? ProcessStatus.CANCELED
                : ProcessStatus.SUCCESS;
        assertEquals(expected, h.derby.process(seededPids.get(i)).getStatus());
      }
      verify(h.engine, never()).submitTableProcess(any(), any());
      verify(h.plugin, never()).recoverExternalAction(any(), any());
    }
  }

  @Test
  void multiLegacyParallelTrackingCancelsOnlyPidAAndSurvivesRestartUntilPidBSucceeds()
      throws Exception {
    try (Harness h =
        new Harness("multi-legacy-barrier", null, true, Collections.emptyMap(), null)) {
      h.transitions.enableUnifiedMaintenance(null, h.metrics, new Configurations());

      long pidA = h.nextProcessId.getAndIncrement();
      long pidB = h.nextProcessId.getAndIncrement();
      long pidNew = h.nextProcessId.get();

      h.seedRemoteProcess(
          pidA,
          "legacy-job-A",
          ProcessStatus.RUNNING,
          "expire-snapshots",
          "engine",
          0,
          Collections.emptyMap(),
          Collections.emptyMap(),
          TableActionClass.EXPIRE_VERSIONS.name());
      Map<String, String> frozenB = new HashMap<>();
      frozenB.put(
          AsyncExternalActionTracker.CLEANUP_TIMESTAMP_FIELD_PARAM,
          CleanupTimestampField.LAST_ORPHAN_FILES_CLEAN_TIME.name());
      frozenB.put(AsyncExternalActionTracker.CLEANUP_TIMESTAMP_OVERRIDE_PARAM, "654321");
      h.seedRemoteProcess(
          pidB,
          "legacy-job-B",
          ProcessStatus.SUBMITTED,
          "clean-orphans",
          "engine",
          0,
          frozenB,
          Collections.emptyMap(),
          TableActionClass.RECLAIM_STORAGE.name());

      AtomicBoolean postBarrierScheduled = new AtomicBoolean();
      when(h.plugin.supportedActionClasses(TableFormat.ICEBERG))
          .thenReturn(Collections.singleton(TableActionClass.SYNC_METADATA));
      when(h.plugin.evaluateAll(any()))
          .thenAnswer(
              invocation ->
                  postBarrierScheduled.get()
                      ? Collections.singletonList(
                          TableActionEvaluation.notNecessary(VERSION, 60_000L))
                      : Collections.singletonList(
                          TableActionEvaluation.necessaryWithRequirement(
                              SYNC_ACTION,
                              VERSION,
                              TableVersionStamp.empty(),
                              ExecutionRequirement.externalAsyncEngine("engine"))));
      doAnswer(
              invocation -> {
                ActionPlanContext ctx = invocation.getArgument(0);
                postBarrierScheduled.set(true);
                return TableActionPlan.externalAsyncEngine(
                    SYNC_ACTION,
                    TableVersionStamp.empty(),
                    ctx.getProcessId(),
                    ExternalAsyncJobSpec.of(
                        SYNC_ACTION.getActionName(), "engine", Collections.emptyMap(), 0));
              })
          .when(h.plugin)
          .plan(any());

      AtomicBoolean finishA = new AtomicBoolean();
      AtomicBoolean finishB = new AtomicBoolean();
      when(h.engine.tryCancelTableProcess(any(), eq("legacy-job-A")))
          .thenReturn(ProcessStatus.CANCELING);
      when(h.engine.getStatusInfo("legacy-job-A"))
          .thenAnswer(
              invocation ->
                  ProcessStatusInfo.of(
                      finishA.get() ? ProcessStatus.CANCELED : ProcessStatus.RUNNING));
      when(h.engine.getStatusInfo("legacy-job-B"))
          .thenAnswer(
              invocation ->
                  ProcessStatusInfo.of(
                      finishB.get() ? ProcessStatus.SUCCESS : ProcessStatus.RUNNING));
      when(h.engine.submitTableProcess(any(TableProcess.class), any()))
          .thenReturn("post-barrier-job");
      when(h.engine.getStatusInfo("post-barrier-job"))
          .thenReturn(ProcessStatusInfo.of(ProcessStatus.SUCCESS));

      // Step 1: Recovery sets barrier, tracks both PIDs in parallel, and blocks new admission.
      assertEquals(0L, h.controller.recoverAtStartup());
      assertTrue(LifecycleCheckpoint.decode(h.savedState()).isLegacyRecoveryBarrierActive());
      assertEquals(2, h.external.trackedCount());

      h.startMailbox();
      h.maintenanceDue.set(true);
      h.scheduler.wakeUp(h.envelope, 0);
      h.await(() -> h.derby.process(pidB).getStatus() == ProcessStatus.RUNNING);
      verify(h.plugin, never()).plan(any());
      assertNull(h.derby.process(pidNew));

      // Step 2: Cancel PID A only -> CANCELING persisted on PID A only, PID B remains RUNNING.
      UnifiedProcessCancelService cancelService =
          UnifiedProcessCancelService.builder()
              .shardOwnershipVerifier(tableId -> true)
              .actionLaneStore(h.lanes)
              .versionPinStore(h.pins)
              .remoteProcessCanceller(
                  (tableId, processId, reason) ->
                      h.external.cancelProcess(tableId, processId, reason))
              .tableMailboxWaker(tableId -> h.scheduler.wakeUp(h.envelope, 0))
              .build();
      cancelService.cancel(h.id.getId(), pidA);

      h.await(() -> h.derby.process(pidA).getStatus() == ProcessStatus.CANCELING);
      assertEquals(ProcessStatus.RUNNING, h.derby.process(pidB).getStatus());
      assertFalse(LifecycleCheckpoint.decode(h.savedState()).isCancelRequested());
      verify(h.engine).tryCancelTableProcess(any(), eq("legacy-job-A"));
      verify(h.engine, never()).tryCancelTableProcess(any(), eq("legacy-job-B"));

      // Step 3: Simulate AMS restart -> both PID A (CANCELING) and PID B (RUNNING) re-adopted.
      h.simulateFullRestart();
      assertEquals(0L, h.controller.recoverAtStartup());
      assertTrue(LifecycleCheckpoint.decode(h.savedState()).isLegacyRecoveryBarrierActive());
      assertEquals(2, h.external.trackedCount());
      assertEquals(ProcessStatus.CANCELING, h.derby.process(pidA).getStatus());
      assertEquals(ProcessStatus.RUNNING, h.derby.process(pidB).getStatus());

      // Step 4: PID A completes CANCELED; barrier stays active while PID B continues to RUNNING.
      finishA.set(true);
      h.await(
          () ->
              h.derby.process(pidA).getStatus() == ProcessStatus.CANCELED
                  && h.external.trackedCount() == 1);
      assertTrue(LifecycleCheckpoint.decode(h.savedState()).isLegacyRecoveryBarrierActive());
      assertEquals(ProcessStatus.RUNNING, h.derby.process(pidB).getStatus());

      // Step 5: PID B completes SUCCESS -> watermark written, barrier lifted, new work admitted.
      finishB.set(true);
      h.await(
          () ->
              h.derby.process(pidB).getStatus() == ProcessStatus.SUCCESS
                  && h.external.trackedCount() == 0
                  && !LifecycleCheckpoint.decode(h.savedState()).isLegacyRecoveryBarrierActive());
      assertEquals(654_321L, h.persistedCleanupState().getLastOrphanFilesCleanTime());

      h.startMailbox();
      h.maintenanceDue.set(true);
      h.scheduler.wakeUp(h.envelope, 0);
      h.await(
          () ->
              h.derby.process(pidNew) != null
                  && h.derby.process(pidNew).getStatus() == ProcessStatus.SUCCESS
                  && h.controller.envelope.getActiveProcessId() == 0L
                  && h.lanes.loadOrGetActiveLanes(h.id.getId()).isEmpty());
      h.assertReleased();
    }
  }

  @Test
  void disabledPluginPureTrackingHandlesFrozenParamsAndPre010SummaryFallback() throws Exception {
    try (Harness h = new Harness("disabled-frozen", null, true, Collections.emptyMap(), null)) {
      h.transitions.enableUnifiedMaintenance(null, h.metrics, new Configurations());
      when(h.plugin.supportedActionClasses(TableFormat.ICEBERG)).thenReturn(Collections.emptySet());

      long pidFrozen = h.nextProcessId.getAndIncrement();
      Map<String, String> frozen = new HashMap<>();
      frozen.put("sql", "frozen-expire");
      frozen.put(
          AsyncExternalActionTracker.CLEANUP_TIMESTAMP_FIELD_PARAM,
          CleanupTimestampField.LAST_DATA_EXPIRING_TIME.name());
      frozen.put(AsyncExternalActionTracker.CLEANUP_TIMESTAMP_OVERRIDE_PARAM, "888999");

      h.seedRemoteProcess(
          pidFrozen,
          "frozen-job",
          ProcessStatus.RUNNING,
          "expire-snapshots",
          "engine",
          0,
          frozen,
          Collections.emptyMap(),
          TableActionClass.EXPIRE_VERSIONS.name());
      h.lanes.registerLane(
          h.id.getId(),
          new ActionLaneEntry(
              pidFrozen,
              TableActionClass.EXPIRE_VERSIONS,
              "expire-snapshots",
              ActionUrgency.NORMAL_MAINTENANCE,
              "engine",
              null,
              1L),
          EPOCH);
      h.pins.addPin(
          h.id.getId(),
          VersionPin.of(pidFrozen, TableActionClass.EXPIRE_VERSIONS, 41L, 100L, 1L),
          EPOCH);

      when(h.engine.getStatusInfo("frozen-job"))
          .thenReturn(ProcessStatusInfo.of(ProcessStatus.SUCCESS));

      assertEquals(0L, h.controller.recoverAtStartup());
      assertEquals(1, h.external.trackedCount());
      h.await(() -> h.derby.process(pidFrozen).getStatus() == ProcessStatus.SUCCESS);
      assertEquals(888_999L, h.persistedCleanupState().getLastDataExpiringTime());
      assertEquals(888_999L, h.runtime.getState(TableCleanupState.KEY).getLastDataExpiringTime());
      assertTrue(h.lanes.loadOrGetActiveLanes(h.id.getId()).isEmpty());
      assertTrue(h.pins.loadOrGetActivePins(h.id.getId()).isEmpty());
      assertEquals(0, h.external.trackedCount());
      verify(h.plugin, never()).recoverExternalAction(any(), any());
    }

    // Sub-case B: pre-010 row with action_class = NULL and summary["clean-orphans-trigger-time"].
    try (Harness h = new Harness("disabled-pre010", null, true, Collections.emptyMap(), null)) {
      h.transitions.enableUnifiedMaintenance(null, h.metrics, new Configurations());
      when(h.plugin.supportedActionClasses(TableFormat.ICEBERG)).thenReturn(Collections.emptySet());

      long pidPre010 = h.nextProcessId.getAndIncrement();
      h.seedRemoteProcess(
          pidPre010,
          "pre010-job",
          ProcessStatus.RUNNING,
          "clean-orphans",
          "engine",
          0,
          Collections.emptyMap(),
          Collections.singletonMap("clean-orphans-trigger-time", "444555"),
          null);
      when(h.engine.getStatusInfo("pre010-job"))
          .thenReturn(ProcessStatusInfo.of(ProcessStatus.SUCCESS));

      assertEquals(0L, h.controller.recoverAtStartup());
      h.await(() -> h.derby.process(pidPre010).getStatus() == ProcessStatus.SUCCESS);

      assertEquals(444_555L, h.persistedCleanupState().getLastOrphanFilesCleanTime());
      assertEquals(
          "444555", h.derby.process(pidPre010).getSummary().get("clean-orphans-trigger-time"));
      assertEquals(0, h.external.trackedCount());
      verify(h.plugin, never()).recoverExternalAction(any(), any());
    }
  }

  @Test
  void checkpointlessLocalLaneSafeReleaseAndOrphanPinRetentionSafety() throws Exception {
    // Sub-case A: Checkpoint-less LOCAL_AMS lane recovery routes safely through
    // LOCAL_AMS_MAINTENANCE DRAINING (never OptimizingType.valueOf) without premature release.
    try (Harness h =
        new Harness("checkpointless-local", null, true, Collections.emptyMap(), null)) {
      AtomicReference<OwnerLivenessProbe.Observation> probeResult =
          new AtomicReference<>(new Observation(OwnerLiveness.ALIVE, 0L, "owner alive"));
      DefaultTableService tables = mock(DefaultTableService.class);
      when(tables.localOwnerNodeKey()).thenReturn("remote-dead-node");
      when(tables.localOwnerIncarnationId()).thenReturn("new-incarnation");
      when(tables.ownerLivenessProbe()).thenReturn((owner, expiry, now) -> probeResult.get());
      LocalMaintenanceExecutor local =
          new LocalMaintenanceExecutor(
              h.pools,
              h.metrics,
              h.lanes,
              h.pins,
              TableTransitions.localCheckpointTransitions(),
              tables);
      Configurations config =
          Configurations.fromMap(
              Collections.singletonMap(
                  AmoroManagementConf.LIFECYCLE_LOCAL_MAINTENANCE_TAKEOVER_SAFETY_WINDOW.key(),
                  "1s"));
      h.transitions.enableUnifiedMaintenance(local, h.metrics, config);

      long localPid = h.nextProcessId.getAndIncrement();
      h.lanes.registerLane(
          h.id.getId(),
          new ActionLaneEntry(
              localPid,
              TableActionClass.RECLAIM_STORAGE,
              "clean-orphans",
              ActionUrgency.NORMAL_MAINTENANCE,
              "LOCAL_AMS",
              null,
              1L),
          EPOCH);
      h.pins.addPin(
          h.id.getId(),
          VersionPin.of(localPid, TableActionClass.RECLAIM_STORAGE, 41L, 100L, 1L),
          EPOCH);
      h.seedRemoteProcess(
          localPid,
          "",
          ProcessStatus.RUNNING,
          "clean-orphans",
          "LOCAL_AMS",
          0,
          Collections.emptyMap(),
          Collections.emptyMap(),
          TableActionClass.RECLAIM_STORAGE.name());

      assertNull(h.savedState());
      assertEquals(0L, h.controller.recoverAtStartup());
      h.transitions.step(h.controller);
      assertEquals(ExecutionMode.LOCAL_AMS_MAINTENANCE, h.envelope.getActiveExecutionMode());
      assertEquals(ControlPhase.DRAINING, TableTransitions.persistedPhase(h.savedState()));
      assertEquals(1, h.lanes.loadOrGetActiveLanes(h.id.getId()).size());
      assertEquals(1, h.pins.loadOrGetActivePins(h.id.getId()).size());
      assertEquals(1L, h.metrics.getLocalHandoffWaitTables());
      assertEquals(0, h.external.trackedCount());
      assertEquals(ProcessStatus.RUNNING, h.derby.process(localPid).getStatus());
      local.detachTable(h.id.getId());
    }

    // Sub-case B: Persisted dead-owner LOCAL_AMS_MAINTENANCE checkpoint waits while ALIVE, then
    // safely fails & releases lane + pin once lease is EXPIRED past safety window with bounded I/O.
    try (Harness h =
        new Harness("local-expired-release", null, true, Collections.emptyMap(), null)) {
      AtomicReference<OwnerLivenessProbe.Observation> probeResult =
          new AtomicReference<>(new Observation(OwnerLiveness.ALIVE, 0L, "owner alive"));
      DefaultTableService tables = mock(DefaultTableService.class);
      when(tables.localOwnerNodeKey()).thenReturn("new-owner-node");
      when(tables.localOwnerIncarnationId()).thenReturn("new-incarnation");
      when(tables.ownerLivenessProbe()).thenReturn((owner, expiry, now) -> probeResult.get());
      LocalMaintenanceExecutor local =
          new LocalMaintenanceExecutor(
              h.pools,
              h.metrics,
              h.lanes,
              h.pins,
              TableTransitions.localCheckpointTransitions(),
              tables);
      Configurations config =
          Configurations.fromMap(
              Collections.singletonMap(
                  AmoroManagementConf.LIFECYCLE_LOCAL_MAINTENANCE_TAKEOVER_SAFETY_WINDOW.key(),
                  "1s"));
      h.transitions.enableUnifiedMaintenance(local, h.metrics, config);

      long localPid = h.nextProcessId.getAndIncrement();
      h.lanes.registerLane(
          h.id.getId(),
          new ActionLaneEntry(
              localPid,
              TableActionClass.RECLAIM_STORAGE,
              "clean-orphans",
              ActionUrgency.NORMAL_MAINTENANCE,
              "LOCAL_AMS",
              null,
              1L),
          EPOCH);
      h.pins.addPin(
          h.id.getId(),
          VersionPin.of(localPid, TableActionClass.RECLAIM_STORAGE, 41L, 100L, 1L),
          EPOCH);
      h.seedRemoteProcess(
          localPid,
          "",
          ProcessStatus.RUNNING,
          "clean-orphans",
          "LOCAL_AMS",
          0,
          Collections.emptyMap(),
          Collections.emptyMap(),
          TableActionClass.RECLAIM_STORAGE.name());
      LifecycleCheckpoint executingOnDeadOwner =
          LifecycleCheckpoint.initial(h.envelope)
              .recovered(
                  ControlPhase.EXECUTING,
                  localPid,
                  CLEAN_ACTION,
                  VERSION,
                  ExecutionMode.LOCAL_AMS_MAINTENANCE)
              .withLocalExecution("remote-dead-node", "old-incarnation", 0L, 1_000L, false);
      h.derby.write(
          TableRuntimeMapper.class,
          mapper ->
              mapper.saveState(
                  h.id.getId(), TableTransitions.STATE_KEY, executingOnDeadOwner.encode()));

      assertEquals(0L, h.controller.recoverAtStartup());
      h.transitions.step(h.controller);
      assertEquals(ControlPhase.DRAINING, TableTransitions.persistedPhase(h.savedState()));
      assertEquals(1, h.lanes.loadOrGetActiveLanes(h.id.getId()).size());
      assertEquals(1, h.pins.loadOrGetActivePins(h.id.getId()).size());
      assertEquals(1L, h.metrics.getLocalHandoffWaitTables());

      probeResult.set(
          new Observation(
              OwnerLiveness.EXPIRED, System.currentTimeMillis() - 10_000L, "lease expired"));
      h.transitions.step(h.controller);
      assertEquals(ProcessStatus.FAILED, h.derby.process(localPid).getStatus());
      assertEquals(ControlPhase.IDLE, TableTransitions.persistedPhase(h.savedState()));
      assertEquals(0L, h.metrics.getLocalHandoffWaitTables());
      h.assertReleased();
    }

    // Pin-only orphan retention safety: active, missing-row, and retryable pins are NEVER deleted.
    try (Harness h = new Harness("orphan-pins", null, true, Collections.emptyMap(), null)) {
      Configurations config =
          Configurations.fromMap(
              Collections.singletonMap(
                  AmoroManagementConf.LIFECYCLE_REMOTE_MAINTENANCE_MAX_RETRY_COUNT.key(), "2"));
      h.transitions.enableUnifiedMaintenance(null, h.metrics, config);

      long pidRunning = h.nextProcessId.getAndIncrement();
      long pidMissingRow = h.nextProcessId.getAndIncrement();
      long pidRetryableFailed = h.nextProcessId.getAndIncrement();
      long pidTerminalSuccess = h.nextProcessId.getAndIncrement();

      h.seedRemoteProcess(
          pidRunning,
          "running-job",
          ProcessStatus.RUNNING,
          "clean-orphans",
          "engine",
          0,
          Collections.emptyMap(),
          Collections.emptyMap(),
          TableActionClass.RECLAIM_STORAGE.name());
      h.seedRemoteProcess(
          pidRetryableFailed,
          "retry-job",
          ProcessStatus.FAILED,
          "clean-orphans",
          "engine",
          0,
          Collections.emptyMap(),
          Collections.emptyMap(),
          TableActionClass.RECLAIM_STORAGE.name());
      h.seedRemoteProcess(
          pidTerminalSuccess,
          "done-job",
          ProcessStatus.SUCCESS,
          "clean-orphans",
          "engine",
          0,
          Collections.emptyMap(),
          Collections.emptyMap(),
          TableActionClass.RECLAIM_STORAGE.name());

      for (long pid :
          Arrays.asList(pidRunning, pidMissingRow, pidRetryableFailed, pidTerminalSuccess)) {
        h.pins.addPin(
            h.id.getId(),
            VersionPin.of(pid, TableActionClass.RECLAIM_STORAGE, 41L, 100L, 1L),
            EPOCH);
      }

      when(h.engine.getStatusInfo("running-job"))
          .thenReturn(ProcessStatusInfo.of(ProcessStatus.RUNNING));

      assertEquals(0L, h.controller.recoverAtStartup());
      List<VersionPin> retained = h.pins.loadOrGetActivePins(h.id.getId());
      assertEquals(2, retained.size());
      assertTrue(retained.stream().anyMatch(p -> p.getProcessId() == pidRunning));
      assertTrue(retained.stream().anyMatch(p -> p.getProcessId() == pidMissingRow));
      assertFalse(retained.stream().anyMatch(p -> p.getProcessId() == pidRetryableFailed));
      assertFalse(retained.stream().anyMatch(p -> p.getProcessId() == pidTerminalSuccess));
    }
  }

  @Test
  void persistedRetryNumberHonoredAndMaxRetryCountZeroBoundary() throws Exception {
    // Sub-test A: persisted retryNumber=2 is honored on recovery (intent -r2, not -r0).
    try (Harness h = new Harness("retry-honored", null, true, Collections.emptyMap(), null)) {
      Configurations config =
          Configurations.fromMap(
              Collections.singletonMap(
                  AmoroManagementConf.LIFECYCLE_REMOTE_MAINTENANCE_MAX_RETRY_COUNT.key(), "2"));
      h.transitions.enableUnifiedMaintenance(null, h.metrics, config);

      long pid = h.nextProcessId.getAndIncrement();
      String intentR2 = "amoro-" + h.id.getId() + "-" + pid + "-r2";
      h.seedRemoteProcess(
          pid,
          null,
          ProcessStatus.PENDING,
          CLEAN_ACTION.getActionName(),
          "engine",
          2,
          Collections.emptyMap(),
          Collections.emptyMap(),
          CLEAN_ACTION.getActionClass().name());
      LifecycleCheckpoint preparedR2 =
          LifecycleCheckpoint.initial(h.envelope)
              .recovered(
                  ControlPhase.EXECUTING,
                  pid,
                  CLEAN_ACTION,
                  TableVersionStamp.empty(),
                  ExecutionMode.EXTERNAL_ASYNC_ENGINE)
              .withRemoteSubmission(intentR2, "PREPARED", 0L);
      h.derby.write(
          TableRuntimeMapper.class,
          mapper ->
              mapper.saveState(h.id.getId(), TableTransitions.STATE_KEY, preparedR2.encode()));

      when(h.plugin.supportedActionClasses(TableFormat.ICEBERG))
          .thenReturn(Collections.singleton(CLEAN_ACTION.getActionClass()));
      when(h.engine.submitTableProcess(any(TableProcess.class), eq(intentR2))).thenReturn("job-r2");
      when(h.engine.getStatusInfo("job-r2")).thenReturn(ProcessStatusInfo.of(ProcessStatus.FAILED));

      assertEquals(0L, h.controller.recoverAtStartup());
      h.await(() -> h.derby.process(pid).getStatus() == ProcessStatus.FAILED);
      verify(h.engine, times(1)).submitTableProcess(any(TableProcess.class), eq(intentR2));
      assertEquals(2, h.derby.process(pid).getRetryNumber());
      assertEquals(TableProcessMeta.FAILED_TERMINAL_STAGE, h.derby.process(pid).getProcessStage());
    }

    // Sub-test B: maxRetryCount == 0 allows first-attempt dispatch (0 <= 0) but no retry (0 < 0).
    try (Harness h = new Harness("max-retry-zero", null, true, Collections.emptyMap(), null)) {
      Configurations config =
          Configurations.fromMap(
              Collections.singletonMap(
                  AmoroManagementConf.LIFECYCLE_REMOTE_MAINTENANCE_MAX_RETRY_COUNT.key(), "0"));
      h.transitions.enableUnifiedMaintenance(null, h.metrics, config);

      long pid = h.nextProcessId.get();
      String intentR0 = "amoro-" + h.id.getId() + "-" + pid + "-r0";
      when(h.plugin.supportedActionClasses(TableFormat.ICEBERG))
          .thenReturn(Collections.singleton(CLEAN_ACTION.getActionClass()));
      when(h.plugin.evaluateAll(any()))
          .thenReturn(
              Collections.singletonList(
                  TableActionEvaluation.necessaryWithRequirement(
                      CLEAN_ACTION,
                      VERSION,
                      VERSION,
                      ExecutionRequirement.externalAsyncEngine("engine"))));
      doAnswer(
              invocation ->
                  TableActionPlan.externalAsyncEngine(
                      CLEAN_ACTION,
                      VERSION,
                      invocation.<ActionPlanContext>getArgument(0).getProcessId(),
                      ExternalAsyncJobSpec.of(
                          CLEAN_ACTION.getActionName(), "engine", Collections.emptyMap(), 0)))
          .when(h.plugin)
          .plan(any());
      when(h.engine.submitTableProcess(any(TableProcess.class), eq(intentR0))).thenReturn("job-r0");
      when(h.engine.getStatusInfo("job-r0")).thenReturn(ProcessStatusInfo.of(ProcessStatus.FAILED));

      h.startMailbox();
      h.await(
          () ->
              h.derby.process(pid) != null
                  && h.derby.process(pid).getStatus() == ProcessStatus.FAILED
                  && h.envelope.getPhase() == ControlPhase.IDLE);
      verify(h.engine, times(1)).submitTableProcess(any(TableProcess.class), any());
      assertEquals(0, h.derby.process(pid).getRetryNumber());
      assertEquals(TableProcessMeta.FAILED_TERMINAL_STAGE, h.derby.process(pid).getProcessStage());
      h.assertReleased();
    }
  }

  @Test
  void processCompletionRetryDoesNotPublishTwice() throws Exception {
    AtomicInteger persistCalls = new AtomicInteger();
    AtomicBoolean failOnce = new AtomicBoolean(true);
    AtomicBoolean planned = new AtomicBoolean();
    AtomicInteger commits = new AtomicInteger();
    List<String> committedPartitions = new CopyOnWriteArrayList<>();

    try (Harness h =
        new Harness(
            "completion-retry",
            "group",
            true,
            optimizingConfig(),
            null,
            Harness.TIMER_CAPACITY,
            true)) {
      doAnswer(
              invocation -> {
                persistCalls.incrementAndGet();
                if (failOnce.compareAndSet(true, false)) {
                  throw new PersistenceException("injected process completion failure");
                }
                return invocation.callRealMethod();
              })
          .when(h.runtime)
          .persistManagedCompletion(
              any(),
              anyLong(),
              any(),
              any(),
              anyLong(),
              anyLong(),
              anyLong(),
              anyBoolean(),
              anyLong());
      h.bindPullGroup(new AtomicLong(2));
      h.transitions.enableUnifiedMaintenance(null, h.metrics, new Configurations());
      h.stubRewriteTasks(1, planned, commits, committedPartitions);

      h.startMailbox();
      OptimizingTask task = h.pollUntilTask("opt-1", 1);
      long processId = task.getTaskId().getProcessId();
      assertTrue(h.pullGroup.ackTask("opt-1", 1, task.getTaskId()));

      h.completeRewriteTask("opt-1", task);
      h.await(() -> !failOnce.get() && persistCalls.get() >= 1 && commits.get() == 1);
      h.scheduler.wakeUp(h.envelope, 0);
      h.await(
          () ->
              persistCalls.get() >= 2
                  && h.runtime.getProcessId() == 0L
                  && h.runtime.getOptimizingStatus() == OptimizingStatus.IDLE
                  && h.envelope.getPhase() == ControlPhase.IDLE);

      assertEquals(ProcessStatus.SUCCESS, h.derby.process(processId).getStatus());
      assertEquals(1, commits.get());
      h.assertReleased();
    }
  }

  @Test
  void rolledBackPlanningMustDetachItsUnpublishedProcessAndAllowARealRetry() throws Exception {
    try (Harness h = new Harness("rollback-plan", "group", true, optimizingConfig(), null)) {
      long tableId = h.id.getId();
      TableControlEnvelope probeEnvelope = new TableControlEnvelope(tableId, (byte) 1);
      probeEnvelope.setShardEpoch(h.runtime.shardEpoch());
      probeEnvelope.setGroupName("group");
      PlanningMemoryBudget budget = new PlanningMemoryBudget(1024 * 1024);
      ManagedReadyProcessRing ring = new ManagedReadyProcessRing();
      ring.configure("group", 1, null);
      PlanningAdmissionCoordinator admission = new PlanningAdmissionCoordinator(budget, ring);
      admission.configure("group", 1);

      AtomicLong failedPid = new AtomicLong();
      RuntimeException injectedFailure =
          new IllegalStateException("outer planning transaction failed");
      RuntimeException thrown =
          assertThrows(
              IllegalStateException.class,
              () ->
                  admission.plan(
                      probeEnvelope,
                      () -> true,
                      () -> true,
                      () -> {
                        long pid = h.nextProcessId.getAndIncrement();
                        failedPid.set(pid);
                        return new PlanningAdmissionCoordinator.PlannedWork(
                            16L,
                            h.id.getIdentifier(),
                            (session, fence) -> {
                              getMapper(session, TableProcessMapper.class)
                                  .insertProcess(
                                      tableId,
                                      pid,
                                      "",
                                      ProcessStatus.RUNNING,
                                      "MINOR",
                                      "executing",
                                      "AMORO",
                                      0,
                                      System.currentTimeMillis(),
                                      Collections.emptyMap(),
                                      Collections.emptyMap());
                              throw injectedFailure;
                            });
                      }));
      assertSame(injectedFailure, thrown);
      assertAll(
          () -> assertEquals(0L, h.runtime.getProcessId()),
          () -> assertNull(h.runtime.getOptimizingProcess()),
          () -> assertNull(ring.get(failedPid.get())),
          () -> assertEquals(1, admission.availableSlots("group")),
          () -> assertNull(h.derby.process(failedPid.get())),
          () ->
              assertTrue(
                  h.derby
                      .read(
                          OptimizingProcessMapper.class,
                          m ->
                              m.selectOptimizeTaskMetas(Collections.singletonList(failedPid.get())))
                      .isEmpty()));

      AtomicBoolean planned = new AtomicBoolean();
      AtomicInteger commits = new AtomicInteger();
      List<String> committedPartitions = new CopyOnWriteArrayList<>();
      h.bindPullGroup(new AtomicLong(2));
      h.transitions.enableUnifiedMaintenance(null, h.metrics, new Configurations());
      h.stubRewriteTasks(1, planned, commits, committedPartitions);

      h.startMailbox();
      OptimizingTask retry = h.pollUntilTask("opt-1", 1);
      assertNotEquals(failedPid.get(), retry.getTaskId().getProcessId());
      assertTrue(h.pullGroup.ackTask("opt-1", 1, retry.getTaskId()));
      h.completeRewriteTask("opt-1", retry);
      h.await(
          () ->
              h.runtime.getProcessId() == 0L
                  && h.runtime.getOptimizingStatus() == OptimizingStatus.IDLE
                  && h.envelope.getPhase() == ControlPhase.IDLE);
      assertEquals(1, commits.get());
      assertEquals(
          ProcessStatus.SUCCESS, h.derby.process(retry.getTaskId().getProcessId()).getStatus());
      h.assertReleased();
    }
  }

  @Test
  void losingConcurrentRecoveryCannotResetTheWinnersCompletedRetry() throws Exception {
    ExecutorService recoveryExecutor = Executors.newFixedThreadPool(2);
    AtomicBoolean planned = new AtomicBoolean();
    AtomicInteger commits = new AtomicInteger();
    List<String> committedPartitions = new CopyOnWriteArrayList<>();

    try (Harness h = new Harness("concurrent-recovery", "group", true, optimizingConfig(), null)) {
      h.bindPullGroup(new AtomicLong(2));
      h.transitions.enableUnifiedMaintenance(null, h.metrics, new Configurations());
      h.stubRewriteTasks(1, planned, commits, committedPartitions);

      h.startMailbox();
      OptimizingTask assigned = h.pollUntilTask("opt-1", 1);
      long processId = assigned.getTaskId().getProcessId();
      assertTrue(h.pullGroup.ackTask("opt-1", 1, assigned.getTaskId()));
      assertTrue(
          h.pullGroup.completeTask(
              "opt-1",
              new OptimizingTaskResult(assigned.getTaskId(), 1)
                  .setSummary(assigned.getProperties())
                  .setErrorMessage("failure persisted before process recovery")));

      h.simulateFullRestart();
      assertNull(h.runtime.getOptimizingProcess());
      assertEquals(TaskRuntime.Status.PLANNED, h.taskMeta(processId).getStatus());
      assertEquals(ProcessStatus.RUNNING, h.derby.process(processId).getStatus());

      h.bindPullGroup(new AtomicLong(2));

      CountDownLatch winnerPublished = new CountDownLatch(1);
      CountDownLatch releaseLoser = new CountDownLatch(1);
      Future<?> winnerFuture =
          recoveryExecutor.submit(
              () -> {
                assertEquals(0L, h.controller.recoverAtStartup());
                winnerPublished.countDown();
              });
      winnerFuture.get(10, TimeUnit.SECONDS);
      assertTrue(winnerPublished.await(10, TimeUnit.SECONDS));
      OptimizingProcess winnerProcess = h.runtime.getOptimizingProcess();
      assertNotNull(winnerProcess);
      assertEquals(processId, winnerProcess.getProcessId());

      h.startMailbox();
      OptimizingTask retried = h.pollUntilTask("opt-1", 1);
      assertEquals(assigned.getTaskId(), retried.getTaskId());
      assertEquals("2", retried.getProperties().get(TaskProperties.TASK_ATTEMPT_ID));
      assertTrue(h.pullGroup.ackTask("opt-1", 1, retried.getTaskId()));

      // Competing recovery while canonical process is live must NOT reset SUCCESS/ACKED task.
      Future<?> loserFuture =
          recoveryExecutor.submit(
              () -> {
                try {
                  releaseLoser.await(10, TimeUnit.SECONDS);
                } catch (InterruptedException interrupted) {
                  Thread.currentThread().interrupt();
                }
                h.pullGroup.recover(
                    h.envelope,
                    h.plugin,
                    h.runtime.isAllowPartialCommit(),
                    CapabilityTag.CPU_GENERAL,
                    h.runtime,
                    null,
                    null,
                    h.scheduler);
                h.controller.recoverAtStartup();
              });
      h.completeRewriteTask("opt-1", retried);
      releaseLoser.countDown();
      loserFuture.get(10, TimeUnit.SECONDS);
      h.await(
          () ->
              h.runtime.getProcessId() == 0L
                  && h.runtime.getOptimizingStatus() == OptimizingStatus.IDLE
                  && h.envelope.getPhase() == ControlPhase.IDLE);

      assertNotNull(winnerProcess);
      assertEquals(1, commits.get());
      assertEquals(Collections.singletonList("p=0"), committedPartitions);
      assertEquals(ProcessStatus.SUCCESS, h.derby.process(processId).getStatus());
      assertEquals(TaskRuntime.Status.SUCCESS, h.taskMeta(processId).getStatus());
      h.assertReleased();
    } finally {
      recoveryExecutor.shutdownNow();
      assertTrue(recoveryExecutor.awaitTermination(10, TimeUnit.SECONDS));
    }
  }

  @Test
  void partialCommitPublishesOnlyTheSuccessfulTaskAndRetainsTheFailedTaskState() throws Exception {
    Map<String, String> tableConfig = optimizingConfig();
    tableConfig.put(TableProperties.SELF_OPTIMIZING_ALLOW_PARTIAL_COMMIT, "true");
    tableConfig.put(TableProperties.SELF_OPTIMIZING_EXECUTE_RETRY_NUMBER, "0");

    AtomicBoolean planned = new AtomicBoolean();
    AtomicInteger commits = new AtomicInteger();
    List<String> committedPartitions = new CopyOnWriteArrayList<>();

    try (Harness h = new Harness("partial-commit", "group", true, tableConfig, null)) {
      h.bindPullGroup(new AtomicLong(2));
      h.transitions.enableUnifiedMaintenance(null, h.metrics, new Configurations());
      h.stubRewriteTasks(2, planned, commits, committedPartitions);

      h.startMailbox();
      OptimizingTask successful = h.pollUntilTask("opt-1", 1);
      long processId = successful.getTaskId().getProcessId();
      assertTrue(h.pullGroup.ackTask("opt-1", 1, successful.getTaskId()));
      h.completeRewriteTask("opt-1", successful);
      assertEquals(
          TaskRuntime.Status.SUCCESS,
          h.taskMeta(processId, successful.getTaskId().getTaskId()).getStatus());

      OptimizingTask failed = h.pollUntilTask("opt-1", 1);
      assertTrue(h.pullGroup.ackTask("opt-1", 1, failed.getTaskId()));
      assertTrue(
          h.pullGroup.completeTask(
              "opt-1",
              new OptimizingTaskResult(failed.getTaskId(), 1)
                  .setSummary(failed.getProperties())
                  .setErrorMessage("only the second task failed")));
      h.await(
          () ->
              h.runtime.getProcessId() == 0L
                  && h.runtime.getOptimizingStatus() == OptimizingStatus.IDLE
                  && h.envelope.getPhase() == ControlPhase.IDLE);

      assertEquals(1, commits.get());
      assertEquals(Collections.singletonList("p=0"), committedPartitions);
      assertEquals(ProcessStatus.FAILED, h.derby.process(processId).getStatus());
      assertEquals(
          TaskRuntime.Status.SUCCESS,
          h.taskMeta(processId, successful.getTaskId().getTaskId()).getStatus());
      assertEquals(
          TaskRuntime.Status.FAILED,
          h.taskMeta(processId, failed.getTaskId().getTaskId()).getStatus());
      h.assertReleased();
    }
  }

  private static Map<String, String> optimizingConfig() {
    Map<String, String> options = new HashMap<>();
    options.put(TableProperties.ENABLE_SELF_OPTIMIZING, "true");
    options.put(TableProperties.SELF_OPTIMIZING_MIN_PLAN_INTERVAL, "0");
    return options;
  }

  private static boolean isMailboxThread() {
    return Thread.currentThread().getName().startsWith("ams-mailbox-");
  }

  private static void recordStageThread(
      String stage, Set<String> stageThreads, List<String> mailboxViolations) {
    String threadName = Thread.currentThread().getName();
    stageThreads.add(threadName);
    if (isMailboxThread()) {
      mailboxViolations.add(stage + ":" + threadName);
    }
  }

  /** MyBatis interceptor flagging any SQL executed directly on an ams-mailbox thread. */
  @Intercepts({
    @Signature(
        type = Executor.class,
        method = "update",
        args = {MappedStatement.class, Object.class}),
    @Signature(
        type = Executor.class,
        method = "query",
        args = {MappedStatement.class, Object.class, RowBounds.class, ResultHandler.class}),
    @Signature(
        type = StatementHandler.class,
        method = "update",
        args = {Statement.class})
  })
  public static final class MailboxSqlGuard implements Interceptor {
    private static final MailboxSqlGuard INSTANCE = new MailboxSqlGuard();
    private final AtomicBoolean active = new AtomicBoolean();
    private final List<String> mailboxCalls = new CopyOnWriteArrayList<>();

    static MailboxSqlGuard register() {
      org.apache.ibatis.session.Configuration configuration =
          SqlSessionFactoryProvider.getInstance().get().getConfiguration();
      synchronized (MailboxSqlGuard.class) {
        if (configuration.getInterceptors().stream().noneMatch(i -> i instanceof MailboxSqlGuard)) {
          configuration.addInterceptor(INSTANCE);
        }
      }
      return INSTANCE;
    }

    void resetAndEnable() {
      mailboxCalls.clear();
      active.set(true);
    }

    void disable() {
      active.set(false);
    }

    List<String> mailboxSqlCalls() {
      return mailboxCalls;
    }

    @Override
    public Object intercept(Invocation invocation) throws Throwable {
      if (active.get() && isMailboxThread()) {
        String detail = Thread.currentThread().getName() + ":" + invocation.getMethod().getName();
        if (invocation.getArgs().length > 0 && invocation.getArgs()[0] instanceof MappedStatement) {
          detail += ":" + ((MappedStatement) invocation.getArgs()[0]).getId();
        }
        mailboxCalls.add(detail);
      }
      return invocation.proceed();
    }
  }

  private class Harness implements AutoCloseable {
    static final int TIMER_CAPACITY = 16;

    final ControlPlaneDerbyFixture derby = new ControlPlaneDerbyFixture();
    final AtomicLong nextProcessId = IDS;
    final ServerTableIdentifier id;
    final AmoroTable<?> target;
    final DefaultTableRuntimeStore runtimeStore;
    final DefaultTableRuntime runtime;
    TableControlEnvelope envelope;
    final FormatLifecyclePlugin plugin = mock(FormatLifecyclePlugin.class);
    final ExecuteEngine engine = mock(ExecuteEngine.class);
    final LifecycleMetrics metrics = new LifecycleMetrics();
    final AtomicBoolean maintenanceDue = new AtomicBoolean();
    final AtomicLong localEpoch = new AtomicLong(EPOCH);
    final AtomicReference<Throwable> lastFailure = new AtomicReference<>();
    final List<ControlPhase> visited = new CopyOnWriteArrayList<>();
    final AtomicReference<TableLifecycleController> binding = new AtomicReference<>();
    final AtomicReference<Observation> livenessProbeResult =
        new AtomicReference<>(new Observation(OwnerLiveness.ALIVE, 0L, "alive"));

    VersionPinStore pins;
    ActionLaneStore lanes;
    CommitReceiptStore receipts;
    FencedCommitCoordinator commits;
    ReadyProcessRing ready;
    BoundedAsyncStagePools pools;
    AsyncExternalActionTracker external;
    TableTransitions transitions;
    LocalMaintenanceExecutor localExecutor;
    OptimizingGroupCoordinator pullGroup;
    SingleFlightMailBoxScheduler scheduler;
    TableLifecycleController controller;
    final int timerCapacity;

    Harness(
        String name,
        String groupName,
        boolean bindRuntimeProjection,
        Map<String, String> tableConfig,
        List<StateKey<?>> extraStates) {
      this(name, groupName, bindRuntimeProjection, tableConfig, extraStates, TIMER_CAPACITY);
    }

    Harness(
        String name,
        String groupName,
        boolean bindRuntimeProjection,
        Map<String, String> tableConfig,
        List<StateKey<?>> extraStates,
        int timerCapacity) {
      this(name, groupName, bindRuntimeProjection, tableConfig, extraStates, timerCapacity, false);
    }

    Harness(
        String name,
        String groupName,
        boolean bindRuntimeProjection,
        Map<String, String> tableConfig,
        List<StateKey<?>> extraStates,
        int timerCapacity,
        boolean spyRuntime) {
      this.timerCapacity = timerCapacity;
      this.id = derby.createTable(name + "-" + TABLE_SEQ.getAndIncrement(), EPOCH);
      if ((groupName != null && !"group".equals(groupName)) || !tableConfig.isEmpty()) {
        derby.transaction(
            () -> {
              TableRuntimeMeta meta =
                  derby.read(TableRuntimeMapper.class, mapper -> mapper.selectRuntime(id.getId()));
              if (groupName != null) {
                meta.setGroupName(groupName);
              }
              if (!tableConfig.isEmpty()) {
                meta.setTableConfig(new HashMap<>(tableConfig));
              }
              derby.write(
                  TableRuntimeMapper.class,
                  mapper ->
                      assertEquals(
                          1, mapper.updateRuntimeIfVersion(meta, EPOCH, meta.getStateVersion())));
            });
      }
      this.target = createTarget(id);
      TableRuntimeMeta seeded =
          derby.read(TableRuntimeMapper.class, mapper -> mapper.selectRuntime(id.getId()));
      List<StateKey<?>> requiredStates = new ArrayList<>(DefaultTableRuntime.REQUIRED_STATES);
      requiredStates.add(DefaultTableRuntime.DEFAULT_PENDING_INPUT_KEY);
      if (extraStates != null) {
        requiredStates.addAll(extraStates);
      }
      this.runtimeStore =
          new DefaultTableRuntimeStore(id, seeded, requiredStates, Collections.emptyList());
      DefaultTableRuntime created = new DefaultTableRuntime(runtimeStore, () -> target);
      this.runtime = spyRuntime ? spy(created) : created;
      this.runtimeStore.setTableRuntime(runtime);
      this.runtime.enableManagedLifecycle();

      this.envelope = new TableControlEnvelope(id.getId(), (byte) 1);
      this.envelope.setShardEpoch(EPOCH);
      this.envelope.setGroupName(groupName);
      if (bindRuntimeProjection) {
        this.envelope.bindRuntimeProjection(runtimeStore::publishControlProjection);
        this.envelope.bindRuntimeProcessProjection(runtime::publishManagedProcessId);
      }

      when(plugin.conflictPolicy(TableFormat.ICEBERG)).thenCallRealMethod();
      when(plugin.publicationProbe(TableFormat.ICEBERG)).thenCallRealMethod();
      when(plugin.isActionEnabled(any(), any())).thenCallRealMethod();
      when(plugin.isOptimizingEnabled(TableFormat.ICEBERG)).thenCallRealMethod();
      when(plugin.isOptimizingEligible(any())).thenCallRealMethod();
      when(plugin.supportedActionNames(any(), any())).thenReturn(Collections.emptyList());
      when(plugin.evaluateAll(any())).thenReturn(Collections.emptyList());

      mountRuntimeComponents();
    }

    AmoroTable<?> createTarget(ServerTableIdentifier identifier) {
      return derby.table(identifier);
    }

    private void mountRuntimeComponents() {
      pins = new VersionPinStore();
      lanes = new ActionLaneStore();
      receipts = new CommitReceiptStore();
      commits = new FencedCommitCoordinator(receipts, pins, lanes, RECONCILE_TIMEOUT_MILLIS);
      ready = new ReadyProcessRing();
      int queueCap = Math.max(32, timerCapacity);
      pools = new BoundedAsyncStagePools(1, 1, 2, queueCap, 1, timerCapacity);
      external =
          new AsyncExternalActionTracker(
              pools, 20, 1_000, System::nanoTime, new long[] {5, 10, 15});
      transitions =
          new TableTransitions(
              pins,
              lanes,
              receipts,
              commits,
              ready,
              external,
              pools,
              name -> engine,
              nextProcessId::getAndIncrement,
              TimeUnit.SECONDS.toNanos(45));
      createSchedulerAndController();
    }

    private void createSchedulerAndController() {
      scheduler =
          new SingleFlightMailBoxScheduler(
              1,
              scheduled -> {
                visited.add(scheduled.getPhase());
                try {
                  Either<ControlFailure, ReconcileResult> outcome =
                      binding.get().reconcile(scheduled);
                  if (outcome.isLeft() && outcome.getLeft().getCause() != null) {
                    lastFailure.set(outcome.getLeft().getCause());
                  }
                  return outcome;
                } catch (RuntimeException | Error failure) {
                  lastFailure.set(failure);
                  throw failure;
                }
              });
      controller =
          new TableLifecycleController(
              envelope,
              runtime,
              plugin,
              () -> target,
              localEpoch::get,
              () -> maintenanceDue.getAndSet(false),
              e -> scheduler.wakeUp(e, 0),
              transitions);
      binding.set(controller);
    }

    void resetControllerForRestart() {
      scheduler.close();
      envelope.compareAndSetMailboxState(envelope.mailboxState(), TableControlEnvelope.IDLE);
      TableControlEnvelope restartedEnvelope = new TableControlEnvelope(id.getId(), (byte) 1);
      restartedEnvelope.setShardEpoch(EPOCH);
      restartedEnvelope.setGroupName(envelope.getGroupName());
      restartedEnvelope.bindRuntimeProjection(runtimeStore::publishControlProjection);
      restartedEnvelope.bindRuntimeProcessProjection(runtime::publishManagedProcessId);
      envelope = restartedEnvelope;
      createSchedulerAndController();
    }

    void simulateFullRestart() {
      closeRuntimeComponents();
      TableControlEnvelope restartedEnvelope = new TableControlEnvelope(id.getId(), (byte) 1);
      restartedEnvelope.setShardEpoch(EPOCH);
      restartedEnvelope.setGroupName(envelope.getGroupName());
      restartedEnvelope.bindRuntimeProjection(runtimeStore::publishControlProjection);
      restartedEnvelope.bindRuntimeProcessProjection(runtime::publishManagedProcessId);
      envelope = restartedEnvelope;
      pins = new VersionPinStore();
      lanes = new ActionLaneStore();
      receipts = new CommitReceiptStore();
      commits = new FencedCommitCoordinator(receipts, pins, lanes, RECONCILE_TIMEOUT_MILLIS);
      ready = new ReadyProcessRing();
      int queueCap = Math.max(32, timerCapacity);
      pools = new BoundedAsyncStagePools(1, 1, 2, queueCap, 1, timerCapacity);
      external =
          new AsyncExternalActionTracker(
              pools, 20, 1_000, System::nanoTime, new long[] {5, 10, 15});
      transitions =
          new TableTransitions(
              pins,
              lanes,
              receipts,
              commits,
              ready,
              external,
              pools,
              name -> engine,
              nextProcessId::getAndIncrement,
              TimeUnit.SECONDS.toNanos(45));
      transitions.enableUnifiedMaintenance(localExecutor, metrics, new Configurations());
      createSchedulerAndController();
    }

    void enableLocalMaintenance(Configurations config) {
      DefaultTableService tables = mock(DefaultTableService.class);
      when(tables.localOwnerNodeKey()).thenReturn("local-node");
      when(tables.localOwnerIncarnationId()).thenReturn("incarnation");
      OwnerLivenessProbe liveness =
          new OwnerLivenessProbe() {
            @Override
            public Observation probeOwner(
                String ownerNodeKey, long observedLeaseExpiryMs, long nowMillis) {
              return livenessProbeResult.get();
            }

            @Override
            public long currentLocalLeaseExpiryMs() {
              return 5_000L;
            }
          };
      when(tables.ownerLivenessProbe()).thenReturn(liveness);
      DefaultTableService.LocalWorker worker = mock(DefaultTableService.LocalWorker.class);
      when(worker.canStart()).thenReturn(true);
      when(tables.registerLocalWorker(any(), eq(id.getId()), anyLong(), eq(EPOCH), any()))
          .thenReturn(worker);
      localExecutor =
          new LocalMaintenanceExecutor(
              pools, metrics, lanes, pins, TableTransitions.localCheckpointTransitions(), tables);
      transitions.enableUnifiedMaintenance(localExecutor, metrics, config);
    }

    void bindPullGroup(AtomicLong cores) {
      ManagedReadyProcessRing managedReady = new ManagedReadyProcessRing();
      PlanningMemoryBudget budget = new PlanningMemoryBudget(16L << 20);
      ManagedProcessFinalizer finalizer =
          new ManagedProcessFinalizer(commits, receipts, pins, lanes);
      OptimizingRecoveryCoordinator recovery =
          new OptimizingRecoveryCoordinator(
              managedReady, budget, receipts, finalizer, System::currentTimeMillis);
      pullGroup =
          new OptimizingGroupCoordinator(
              "group",
              new OptimizingGroupCoordinator.Config(1, 1, 0, 0, false, null, cores::get),
              new PlanningAdmissionCoordinator(budget, managedReady),
              managedReady,
              new OwnerReconciler(receipts, System::currentTimeMillis),
              recovery,
              new TaskTimeoutReaper(0, 0),
              commits,
              finalizer);
      controller.bindOptimizingGroup(
          pullGroup,
          () -> {
            OptimizingRecoveryCoordinator.Result result =
                pullGroup.recover(
                    envelope,
                    plugin,
                    runtime.isAllowPartialCommit(),
                    CapabilityTag.CPU_GENERAL,
                    runtime,
                    null,
                    null,
                    scheduler);
            ManagedOptimizingProcess process = pullGroup.process(result.processId);
            if (process != null && result.hasProcessState()) {
              runtime.publishManagedProcess(
                  new ManagedOptimizingProcessView(
                      process,
                      result.targetSnapshotId,
                      result.targetChangeSnapshotId,
                      result.createTime,
                      () -> scheduler.wakeUp(envelope, 0)));
            }
            return result;
          },
          () -> true);
    }

    void stubRewriteTasks(
        int taskCount,
        AtomicBoolean planned,
        AtomicInteger commits,
        List<String> committedPartitions) {
      when(plugin.supportedActionClasses(TableFormat.ICEBERG))
          .thenReturn(Collections.singleton(TableActionClass.REWRITE_DATA));
      when(plugin.evaluateAll(any()))
          .thenAnswer(
              invocation ->
                  planned.get()
                      ? Collections.singletonList(TableActionEvaluation.notNecessary(VERSION))
                      : Collections.singletonList(
                          TableActionEvaluation.necessary(REWRITE_ACTION, VERSION, VERSION)));
      doAnswer(
              invocation -> {
                ActionPlanContext ctx = invocation.getArgument(0);
                planned.set(true);
                List<RewriteStageTask> tasks = new ArrayList<>(taskCount);
                for (int i = 0; i < taskCount; i++) {
                  tasks.add(
                      new RewriteStageTask(
                          id.getId(),
                          "p=" + i,
                          new RewriteFilesInput(
                              new DataFile[0],
                              new DataFile[0],
                              new ContentFile<?>[0],
                              new ContentFile<?>[0],
                              null),
                          new HashMap<>()));
                }
                return TableActionPlan.optimizerTasks(
                    REWRITE_ACTION,
                    VERSION,
                    ctx.getProcessId(),
                    true,
                    tasks,
                    Collections.emptyMap(),
                    Collections.emptyMap(),
                    0,
                    OptimizingType.MINOR);
              })
          .when(plugin)
          .plan(any());
      when(plugin.createCommitter(any()))
          .thenAnswer(
              invocation -> {
                ActionCommitContext ctx = invocation.getArgument(0);
                List<String> partitions =
                    ctx.getSuccessTasks().stream()
                        .map(task -> ((RewriteStageTask) task).getPartition())
                        .collect(Collectors.toList());
                return Optional.of(
                    (TableOptimizingCommitter)
                        () -> {
                          commits.incrementAndGet();
                          committedPartitions.addAll(partitions);
                        });
              });
    }

    OptimizingTask pollUntilTask(String token, int threadId) throws InterruptedException {
      long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
      while (System.nanoTime() < deadline) {
        OptimizingTask task =
            pullGroup.pollTask(null, token, threadId, TimeUnit.MILLISECONDS.toNanos(50));
        if (task != null) {
          return task;
        }
      }
      throw new AssertionError(
          "Timed out waiting for optimizer task: "
              + envelope.diagnosticSnapshot()
              + ", visited="
              + visited,
          lastFailure.get());
    }

    void completeRewriteTask(String token, OptimizingTask task) {
      RewriteFilesOutput output =
          new RewriteFilesOutput(new DataFile[0], new DeleteFile[0], Collections.emptyMap());
      OptimizingTaskResult result =
          new OptimizingTaskResult(task.getTaskId(), 1)
              .setSummary(task.getProperties())
              .setTaskOutput(SerializationUtil.simpleSerialize(output).array());
      assertTrue(pullGroup.completeTask(token, result));
    }

    OptimizingTaskMeta taskMeta(long processId) {
      return derby
          .read(
              OptimizingProcessMapper.class,
              mapper -> mapper.selectOptimizeTaskMetas(Collections.singletonList(processId)))
          .get(0);
    }

    OptimizingTaskMeta taskMeta(long processId, int taskId) {
      return derby.read(
          OptimizingProcessMapper.class,
          mapper ->
              mapper.selectOptimizeTaskMetas(Collections.singletonList(processId)).stream()
                  .filter(meta -> meta.getTaskId() == taskId)
                  .findFirst()
                  .orElseThrow(() -> new AssertionError("Missing task " + taskId)));
    }

    void seedOptimizingEnvelopeState(
        OptimizingStatus status, int pendingFiles, long pendingBytes, long lastOptimizingTimeMs) {
      int urgency = status == OptimizingStatus.PENDING ? 1 : 0;
      envelope.projectOptimizingState(ControlPhase.IDLE, null, urgency);
      envelope.updatePlanningSummary(pendingFiles, pendingBytes, 10L);
      envelope.updateDispatchPriority(lastOptimizingTimeMs, 0.25);
      derby.transaction(
          () -> {
            TableRuntimeMeta meta =
                derby.read(TableRuntimeMapper.class, mapper -> mapper.selectRuntime(id.getId()));
            meta.setStatusCode(status.getCode());
            meta.getTableSummary().setPendingFileCount(pendingFiles);
            meta.getTableSummary().setPendingFileSize(pendingBytes);
            derby.write(
                TableRuntimeMapper.class,
                mapper ->
                    assertEquals(
                        1, mapper.updateRuntimeIfVersion(meta, EPOCH, meta.getStateVersion())));
            runtimeStore.publishControlProjection(meta);
          });
    }

    void assertNoOptimizingPollution(
        OptimizingStatus expectedStatus,
        int expectedPendingFiles,
        long expectedPendingBytes,
        long expectedLastOptimizingTimeMs) {
      assertEquals(expectedStatus, envelope.getProjectedStatus());
      assertEquals(expectedPendingFiles, envelope.getPendingFileCount());
      assertEquals(expectedPendingBytes, envelope.getPendingBytes());
      assertEquals(expectedLastOptimizingTimeMs, envelope.getLastOptimizingTimeMs());
      assertEquals(expectedStatus, runtime.getOptimizingStatus());
      assertEquals(0L, runtime.getLastMajorOptimizingTime());
      assertEquals(0L, runtime.getLastMinorOptimizingTime());
      assertEquals(0L, runtime.getLastFullOptimizingTime());
      TableRuntimeMeta dbMeta =
          derby.read(TableRuntimeMapper.class, mapper -> mapper.selectRuntime(id.getId()));
      assertEquals(expectedStatus.getCode(), dbMeta.getStatusCode());
    }

    void seedRemoteProcess(
        long pid,
        String externalId,
        ProcessStatus status,
        String processType,
        String executionEngine,
        int retryNumber,
        Map<String, String> parameters,
        Map<String, String> summary,
        String actionClass) {
      derby.write(
          TableProcessMapper.class,
          mapper ->
              mapper.insertProcessWithActionClass(
                  id.getId(),
                  pid,
                  externalId,
                  status,
                  processType,
                  "running",
                  executionEngine,
                  retryNumber,
                  System.currentTimeMillis(),
                  parameters,
                  summary,
                  actionClass));
    }

    void startMailbox() {
      envelope.observeVersions(41L, -1L);
      assertTrue(scheduler.register(controller.envelope));
      assertTrue(scheduler.wakeUp(controller.envelope, 0));
    }

    int tryDrainAllTimerSlots() {
      List<BoundedAsyncStagePools.TimerSlot> held = new ArrayList<>();
      try {
        for (int i = 0; i < timerCapacity; i++) {
          held.add(pools.reserveTimerSlot());
        }
      } catch (RuntimeException ignored) {
        // Pool saturated; count acquired slots.
      } finally {
        held.forEach(BoundedAsyncStagePools.TimerSlot::close);
      }
      return held.size();
    }

    TableRuntimeState savedState() {
      return derby.read(
          TableRuntimeMapper.class,
          mapper -> mapper.getState(id.getId(), TableTransitions.STATE_KEY));
    }

    TableCleanupState persistedCleanupState() {
      TableRuntimeState state =
          derby.read(
              TableRuntimeMapper.class,
              mapper -> mapper.getState(id.getId(), TableCleanupState.KEY.getKey()));
      assertNotNull(state);
      return TableCleanupState.KEY.deserialize(state.getStateValue());
    }

    void assertReleased() {
      assertEquals(0L, controller.envelope.getActiveProcessId());
      assertEquals(Long.MAX_VALUE, controller.envelope.getMinPinnedVersionId());
      assertTrue(pins.loadOrGetActivePins(id.getId()).isEmpty());
      assertTrue(lanes.loadOrGetActiveLanes(id.getId()).isEmpty());
      assertFalse(receipts.loadOrGetReceipt(id.getId()).isBound());
      assertEquals(0, ready.readyProcessCount());
    }

    void await(BooleanSupplier condition) throws InterruptedException {
      long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
      boolean satisfied = condition.getAsBoolean();
      while (!satisfied && System.nanoTime() < deadline) {
        Thread.sleep(5);
        satisfied = condition.getAsBoolean();
      }
      if (!satisfied) {
        throw new AssertionError(
            "Lifecycle transition timed out: "
                + controller.envelope.diagnosticSnapshot()
                + ", visited="
                + visited,
            lastFailure.get());
      }
    }

    private void closeRuntimeComponents() {
      if (scheduler != null) {
        scheduler.close();
      }
      if (pullGroup != null) {
        pullGroup.detach(envelope);
        pullGroup.close();
        pullGroup = null;
        runtime.publishManagedProcess(null);
      }
      if (external != null) {
        external.close();
      }
      if (pools != null) {
        pools.close();
      }
    }

    @Override
    public void close() {
      closeRuntimeComponents();
    }
  }
}
