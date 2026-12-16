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
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.github.pagehelper.PageHelper;
import org.apache.amoro.AmoroTable;
import org.apache.amoro.OptimizerProperties;
import org.apache.amoro.ServerTableIdentifier;
import org.apache.amoro.TableFormat;
import org.apache.amoro.TableRuntime;
import org.apache.amoro.api.CatalogMeta;
import org.apache.amoro.api.OptimizerRegisterInfo;
import org.apache.amoro.api.OptimizingTask;
import org.apache.amoro.api.OptimizingTaskResult;
import org.apache.amoro.config.Configurations;
import org.apache.amoro.controlplane.spi.ActionCommitContext;
import org.apache.amoro.controlplane.spi.ActionConflictPolicy;
import org.apache.amoro.controlplane.spi.ActionDescriptor;
import org.apache.amoro.controlplane.spi.ActionEvalContext;
import org.apache.amoro.controlplane.spi.ActionPlanContext;
import org.apache.amoro.controlplane.spi.ActionUrgency;
import org.apache.amoro.controlplane.spi.CapabilityTag;
import org.apache.amoro.controlplane.spi.ExecutionRequirement;
import org.apache.amoro.controlplane.spi.ExternalAsyncJobSpec;
import org.apache.amoro.controlplane.spi.FormatLifecyclePlugin;
import org.apache.amoro.controlplane.spi.LocalMaintenanceSpec;
import org.apache.amoro.controlplane.spi.PinExclusionCapability;
import org.apache.amoro.controlplane.spi.TableActionClass;
import org.apache.amoro.controlplane.spi.TableActionEvaluation;
import org.apache.amoro.controlplane.spi.TableActionPlan;
import org.apache.amoro.controlplane.spi.TableVersionStamp;
import org.apache.amoro.metrics.Counter;
import org.apache.amoro.metrics.Gauge;
import org.apache.amoro.metrics.Metric;
import org.apache.amoro.metrics.MetricDefine;
import org.apache.amoro.metrics.MetricKey;
import org.apache.amoro.metrics.MetricRegistry;
import org.apache.amoro.optimizing.RewriteFilesInput;
import org.apache.amoro.optimizing.RewriteFilesOutput;
import org.apache.amoro.optimizing.RewriteStageTask;
import org.apache.amoro.optimizing.TableOptimizingCommitter;
import org.apache.amoro.process.ExecuteEngine;
import org.apache.amoro.process.ProcessStatus;
import org.apache.amoro.process.ProcessStatusInfo;
import org.apache.amoro.process.SubmitRecoveryCapability;
import org.apache.amoro.process.TableProcess;
import org.apache.amoro.process.TableProcessStore;
import org.apache.amoro.resource.ResourceGroup;
import org.apache.amoro.server.AmoroManagementConf;
import org.apache.amoro.server.DefaultOptimizingService;
import org.apache.amoro.server.catalog.CatalogManager;
import org.apache.amoro.server.catalog.ServerCatalog;
import org.apache.amoro.server.controlplane.optimizing.ManagedOptimizingProcess;
import org.apache.amoro.server.controlplane.optimizing.OptimizingGroupCoordinator;
import org.apache.amoro.server.controlplane.optimizing.OptimizingProjectionPolicy;
import org.apache.amoro.server.controlplane.persistence.ActionLaneStore;
import org.apache.amoro.server.controlplane.persistence.VersionPinStore;
import org.apache.amoro.server.controlplane.reconcile.ActionArbiter;
import org.apache.amoro.server.controlplane.reconcile.ActionArbiter.ActionCandidate;
import org.apache.amoro.server.controlplane.reconcile.ActionArbiter.AdmissionDecision;
import org.apache.amoro.server.controlplane.reconcile.LifecycleCheckpoint;
import org.apache.amoro.server.controlplane.reconcile.LifecycleMetrics;
import org.apache.amoro.server.controlplane.reconcile.TableTransitions;
import org.apache.amoro.server.controlplane.scheduler.AsyncExternalActionTracker;
import org.apache.amoro.server.controlplane.scheduler.BoundedAsyncStagePools;
import org.apache.amoro.server.controlplane.scheduler.LocalMaintenanceExecutor;
import org.apache.amoro.server.controlplane.sharding.OwnerLivenessProbe;
import org.apache.amoro.server.dashboard.ServerTableDescriptor;
import org.apache.amoro.server.manager.EventsManager;
import org.apache.amoro.server.manager.FormatLifecyclePluginManager;
import org.apache.amoro.server.manager.MetricManager;
import org.apache.amoro.server.manager.PluginConfiguration;
import org.apache.amoro.server.optimizing.OptimizingStatus;
import org.apache.amoro.server.persistence.TableRuntimeMeta;
import org.apache.amoro.server.persistence.mapper.OptimizingProcessMapper;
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
import org.apache.amoro.table.FormatPendingInput;
import org.apache.amoro.table.TableProperties;
import org.apache.amoro.table.TableSummary;
import org.apache.amoro.table.descriptor.OptimizingProcessInfo;
import org.apache.amoro.utils.JacksonUtil;
import org.apache.amoro.utils.SerializationUtil;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.iceberg.ContentFile;
import org.apache.iceberg.DataFile;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Field;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BooleanSupplier;
import java.util.stream.Collectors;

/**
 * Verifies 8-dimension zero-pollution isolation across all 3 maintenance execution channels,
 * dynamic action-disable cancellation, and Prometheus {@link LifecycleMetrics} coverage.
 */
class TestMaintenanceZeroPollutionIsolation {

  private static final String GROUP = "isolation-group";
  private static final String REMOTE_ENGINE = "test-remote-engine";
  private static final long WAIT_TIMEOUT_NANOS = TimeUnit.SECONDS.toNanos(15);
  private static final AtomicLong TABLE_SEQ = new AtomicLong(1L);
  private static final AtomicLong PID_SEQ = new AtomicLong(700_000L);

  private static final ActionDescriptor LOCAL_EXPIRE_ACTION =
      ActionDescriptor.builder(
              TableActionClass.EXPIRE_VERSIONS,
              "expire-snapshots",
              ActionUrgency.NORMAL_MAINTENANCE)
          .build();
  private static final ActionDescriptor REMOTE_CLEAN_ACTION =
      ActionDescriptor.builder(
              TableActionClass.RECLAIM_STORAGE, "clean-orphans", ActionUrgency.NORMAL_MAINTENANCE)
          .build();
  private static final ActionDescriptor DIST_SYNC_ACTION =
      ActionDescriptor.builder(
              TableActionClass.SYNC_METADATA, "sync-table-meta", ActionUrgency.NORMAL_MAINTENANCE)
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

  @Test
  void zeroPollutionAcrossAllEightDimensionsIncludingDistributedChannelMaintenance()
      throws Exception {
    // Verify static projection policy contract for all TableActionClass variants.
    assertTrue(OptimizingProjectionPolicy.allowStatusProjection(TableActionClass.REWRITE_DATA));
    assertTrue(OptimizingProjectionPolicy.allowStatusProjection(TableActionClass.BUILD_INDEX));
    for (TableActionClass maintClass :
        EnumSet.of(
            TableActionClass.EXPIRE_VERSIONS,
            TableActionClass.RECLAIM_STORAGE,
            TableActionClass.SYNC_METADATA)) {
      assertFalse(OptimizingProjectionPolicy.allowStatusProjection(maintClass));
      assertFalse(OptimizingProjectionPolicy.allowPendingAndMetricsUpdate(maintClass));
      assertFalse(OptimizingProjectionPolicy.allowOptimizingWatermarkUpdate(maintClass));
      assertFalse(OptimizingProjectionPolicy.allowUserVisibleQuotaPublication(maintClass));
      assertFalse(OptimizingProjectionPolicy.quotaPolicy().test(maintClass));
    }

    ServerTableIdentifier tableId =
        derby.createTable("iso_8dim_" + TABLE_SEQ.incrementAndGet(), TableFormat.PAIMON, 0L);
    long tid = tableId.getId();

    // Seed baseline optimizing state & historical processes prior to running maintenance.
    long optSuccessPid = PID_SEQ.incrementAndGet();
    long optFailedPid = PID_SEQ.incrementAndGet();
    derby.write(
        TableProcessMapper.class,
        mapper -> {
          mapper.insertProcessWithActionClass(
              tid,
              optSuccessPid,
              "",
              ProcessStatus.RUNNING,
              "MINOR",
              "committing",
              "AMORO",
              0,
              100_000L,
              Collections.emptyMap(),
              Collections.emptyMap(),
              TableActionClass.REWRITE_DATA.name());
          mapper.updateProcess(
              tid,
              optSuccessPid,
              "",
              ProcessStatus.SUCCESS,
              "finished",
              0,
              105_000L,
              null,
              Collections.emptyMap(),
              Collections.emptyMap());
          mapper.insertProcessWithActionClass(
              tid,
              optFailedPid,
              "",
              ProcessStatus.RUNNING,
              "MAJOR",
              "executing",
              "AMORO",
              0,
              106_000L,
              Collections.emptyMap(),
              Collections.emptyMap(),
              TableActionClass.REWRITE_DATA.name());
          mapper.updateProcess(
              tid,
              optFailedPid,
              "",
              ProcessStatus.FAILED,
              "failed_terminal",
              0,
              107_000L,
              "baseline failure",
              Collections.emptyMap(),
              Collections.emptyMap());
        });

    long minorTs = 111_000L;
    long majorTs = 222_000L;
    long fullTs = 333_000L;
    int baselinePendingCount = 12;
    long baselinePendingBytes = 4096L;
    TableSummary baselineSummary = new TableSummary();
    baselineSummary.setPendingFileCount(baselinePendingCount);
    baselineSummary.setPendingFileSize(baselinePendingBytes);

    Map<String, String> tableCfg = new HashMap<>();
    tableCfg.put(TableProperties.SELF_OPTIMIZING_GROUP, GROUP);
    tableCfg.put(TableProperties.ENABLE_SELF_OPTIMIZING, "true");
    derby.write(
        TableRuntimeMapper.class,
        mapper -> {
          TableRuntimeMeta meta = mapper.selectRuntime(tid);
          meta.setGroupName(GROUP);
          meta.setTableConfig(tableCfg);
          meta.setTableSummary(baselineSummary);
          meta.setStatusCode(OptimizingStatus.PENDING.getCode());
          mapper.updateRuntime(meta);
        });

    AmoroTable<?> amoroTable = derby.table(tableId);
    when(amoroTable.format()).thenReturn(TableFormat.PAIMON);

    AtomicBoolean runLocal = new AtomicBoolean(false);
    AtomicBoolean runRemote = new AtomicBoolean(false);
    AtomicBoolean runDistributed = new AtomicBoolean(false);
    AtomicBoolean localFinished = new AtomicBoolean(false);
    AtomicBoolean remoteFinished = new AtomicBoolean(false);
    AtomicBoolean distFinished = new AtomicBoolean(false);
    AtomicLong localPid = new AtomicLong();
    AtomicLong remotePid = new AtomicLong();
    AtomicLong distPid = new AtomicLong();

    ExecuteEngine remoteEngine = mock(ExecuteEngine.class);
    when(remoteEngine.name()).thenReturn(REMOTE_ENGINE);
    when(remoteEngine.submitTableProcess(any(TableProcess.class), anyString()))
        .thenReturn("remote-maint-job-1");
    when(remoteEngine.getStatusInfo("remote-maint-job-1"))
        .thenAnswer(
            inv -> {
              // Completion can trigger another evaluation before the test observes the Derby row.
              remoteFinished.set(true);
              return ProcessStatusInfo.of(ProcessStatus.SUCCESS);
            });

    FormatLifecyclePlugin plugin = mock(FormatLifecyclePlugin.class);
    when(plugin.name()).thenReturn("test-paimon-isolation");
    when(plugin.supportedFormats()).thenReturn(Collections.singleton(TableFormat.PAIMON));
    when(plugin.supportedActionClasses(TableFormat.PAIMON))
        .thenReturn(
            EnumSet.of(
                TableActionClass.EXPIRE_VERSIONS,
                TableActionClass.RECLAIM_STORAGE,
                TableActionClass.SYNC_METADATA));
    when(plugin.conflictPolicy(TableFormat.PAIMON)).thenCallRealMethod();
    when(plugin.publicationProbe(TableFormat.PAIMON)).thenCallRealMethod();
    when(plugin.isOptimizingEnabled(TableFormat.PAIMON)).thenReturn(true);
    when(plugin.isOptimizingEligible(any())).thenReturn(true);
    when(plugin.isActionEnabled(any(), any())).thenReturn(true);
    when(plugin.evaluateAll(any()))
        .thenAnswer(
            inv -> {
              ActionEvalContext ctx = inv.getArgument(0);
              if (ctx.getActionClass() == TableActionClass.EXPIRE_VERSIONS
                  && runLocal.get()
                  && !localFinished.get()) {
                return Collections.singletonList(
                    TableActionEvaluation.necessaryWithRequirement(
                        LOCAL_EXPIRE_ACTION,
                        ctx.getObservedVersion(),
                        TableVersionStamp.empty(),
                        ExecutionRequirement.localMaintenance(0)));
              }
              if (ctx.getActionClass() == TableActionClass.RECLAIM_STORAGE
                  && runRemote.get()
                  && !remoteFinished.get()) {
                return Collections.singletonList(
                    TableActionEvaluation.necessaryWithRequirement(
                        REMOTE_CLEAN_ACTION,
                        ctx.getObservedVersion(),
                        TableVersionStamp.empty(),
                        ExecutionRequirement.externalAsyncEngine(REMOTE_ENGINE)));
              }
              if (ctx.getActionClass() == TableActionClass.SYNC_METADATA
                  && runDistributed.get()
                  && !distFinished.get()) {
                return Collections.singletonList(
                    TableActionEvaluation.necessaryWithRequirement(
                        DIST_SYNC_ACTION,
                        ctx.getObservedVersion(),
                        TableVersionStamp.empty(),
                        ExecutionRequirement.optimizerTasks(CapabilityTag.CPU_GENERAL)));
              }
              return Collections.emptyList();
            });
    when(plugin.plan(any()))
        .thenAnswer(
            inv -> {
              ActionPlanContext ctx = inv.getArgument(0);
              long pid = ctx.getProcessId();
              if (ctx.getDescriptor().equals(LOCAL_EXPIRE_ACTION)) {
                localPid.set(pid);
                return TableActionPlan.localMaintenance(
                    LOCAL_EXPIRE_ACTION,
                    TableVersionStamp.empty(),
                    pid,
                    LocalMaintenanceSpec.custom(
                        exec -> {
                          localFinished.set(true);
                          return Collections.singletonMap("expired-snapshots", "2");
                        }));
              }
              if (ctx.getDescriptor().equals(REMOTE_CLEAN_ACTION)) {
                remotePid.set(pid);
                TableProcess job = mock(TableProcess.class);
                return TableActionPlan.externalAsyncEngine(
                    REMOTE_CLEAN_ACTION,
                    TableVersionStamp.empty(),
                    pid,
                    ExternalAsyncJobSpec.of(
                        REMOTE_CLEAN_ACTION.getActionName(),
                        REMOTE_ENGINE,
                        Collections.emptyMap(),
                        0,
                        job));
              }
              if (ctx.getDescriptor().equals(DIST_SYNC_ACTION)) {
                distPid.set(pid);
                // 2 tasks with group taskQuota = 1 proves internal QuotaLedger still bounds
                // concurrency even while user-visible quota publication is suppressed.
                List<RewriteStageTask> tasks =
                    Arrays.asList(
                        new RewriteStageTask(
                            tid,
                            "part=a",
                            new RewriteFilesInput(
                                new DataFile[0],
                                new DataFile[0],
                                new ContentFile<?>[0],
                                new ContentFile<?>[0],
                                null),
                            Collections.emptyMap()),
                        new RewriteStageTask(
                            tid,
                            "part=b",
                            new RewriteFilesInput(
                                new DataFile[0],
                                new DataFile[0],
                                new ContentFile<?>[0],
                                new ContentFile<?>[0],
                                null),
                            Collections.emptyMap()));
                return TableActionPlan.optimizerTasks(
                    DIST_SYNC_ACTION,
                    TableVersionStamp.singleDomain(1L, 1L),
                    pid,
                    true,
                    tasks,
                    Collections.emptyMap(),
                    Collections.emptyMap(),
                    0,
                    null);
              }
              throw new IllegalStateException("Unexpected descriptor: " + ctx.getDescriptor());
            });
    when(plugin.createCommitter(any()))
        .thenAnswer(
            inv -> {
              ActionCommitContext ctx = inv.getArgument(0);
              if (ctx.getDescriptor().equals(DIST_SYNC_ACTION)) {
                return Optional.of((TableOptimizingCommitter) () -> distFinished.set(true));
              }
              return Optional.empty();
            });

    try (ServiceHarness harness =
        new ServiceHarness(tableId, amoroTable, plugin, remoteEngine, Collections.emptyMap())) {
      DefaultTableRuntime runtime = harness.runtime(tid);
      // Seed optimizing watermarks via runtime store so all 3 watermarks start at known values.
      runtime
          .store()
          .begin()
          .updateState(
              stateKey("optimizing_state"),
              state -> {
                org.apache.amoro.optimizing.TableRuntimeOptimizingState opt =
                    (org.apache.amoro.optimizing.TableRuntimeOptimizingState) state;
                opt.setLastMinorOptimizingTime(minorTs);
                opt.setLastMajorOptimizingTime(majorTs);
                opt.setLastFullOptimizingTime(fullTs);
                opt.setLastOptimizedSnapshotId(77L);
                opt.setLastOptimizedChangeSnapshotId(88L);
                return opt;
              })
          .commit();

      FormatPendingInput baselinePendingInput = runtime.getPendingInput();
      assertEquals(OptimizingStatus.PENDING, runtime.getOptimizingStatus());
      assertEquals(0L, runtime.getProcessId());

      // 1) LOCAL_AMS_MAINTENANCE
      runLocal.set(true);
      runtime.requestManagedEvaluation();
      await(
          () ->
              localPid.get() > 0L
                  && derby.process(localPid.get()) != null
                  && derby.process(localPid.get()).getStatus() == ProcessStatus.SUCCESS);
      assertEquals(OptimizingStatus.PENDING, runtime.getOptimizingStatus());
      assertEquals(0L, runtime.getProcessId());

      // 2) EXTERNAL_ASYNC_ENGINE
      runRemote.set(true);
      runtime.requestManagedEvaluation();
      await(
          () ->
              remotePid.get() > 0L
                  && derby.process(remotePid.get()) != null
                  && derby.process(remotePid.get()).getStatus() == ProcessStatus.SUCCESS);
      verify(remoteEngine).submitTableProcess(any(TableProcess.class), anyString());
      assertEquals(OptimizingStatus.PENDING, runtime.getOptimizingStatus());
      assertEquals(0L, runtime.getProcessId());

      // 3) OPTIMIZER_TASKS (distributed channel maintenance!)
      String token = authenticate(harness.optimizingService, GROUP, 2);
      runDistributed.set(true);
      runtime.requestManagedEvaluation();
      OptimizingTask task1 = pollTask(harness.optimizingService, token, 0);
      long activeDistPid = task1.getTaskId().getProcessId();
      assertEquals(distPid.get(), activeDistPid);

      // While distributed maintenance is IN-FLIGHT:
      // Dimension (1): 7-state status never switches to PLANNING/MINOR/MAJOR/FULL/COMMITTING.
      assertEquals(OptimizingStatus.PENDING, runtime.getOptimizingStatus());
      // Dimension (2): projected optimizing PID stays 0.
      assertEquals(0L, runtime.getProcessId());
      assertNull(runtime.getOptimizingProcess());

      // Dimension (5): user-visible quota publication is suppressed, while internal QuotaLedger
      // bounds concurrency (quotaLimit = 1 blocks thread 1 while task1 is in-flight).
      OptimizingGroupCoordinator group = groupCoordinator(harness.optimizingService, GROUP);
      assertEquals(1, group.quota().getInFlightCount(tid));
      assertNull(harness.optimizingService.pollTask(token, 1));
      assertFalse(ManagedOptimizingProcess.allowsUserVisibleQuota(tid, activeDistPid));
      ManagedOptimizingProcess distProcess = group.process(activeDistPid);
      assertNotNull(distProcess);
      assertEquals(
          0L,
          distProcess.getRunningQuotaTime(
              System.currentTimeMillis() - 60_000L, System.currentTimeMillis()));

      // Complete task1 -> QuotaLedger releases slot -> poll task2 -> complete task2.
      harness.optimizingService.ackTask(token, 0, task1.getTaskId());
      harness.optimizingService.completeTask(token, successResult(task1, 0));
      await(() -> group.quota().getInFlightCount(tid) == 0);

      OptimizingTask task2 = pollTask(harness.optimizingService, token, 1);
      assertEquals(activeDistPid, task2.getTaskId().getProcessId());
      assertEquals(1, group.quota().getInFlightCount(tid));
      assertEquals(OptimizingStatus.PENDING, runtime.getOptimizingStatus());
      assertEquals(0L, runtime.getProcessId());

      harness.optimizingService.ackTask(token, 1, task2.getTaskId());
      harness.optimizingService.completeTask(token, successResult(task2, 1));

      await(
          () ->
              derby.process(activeDistPid) != null
                  && derby.process(activeDistPid).getStatus() == ProcessStatus.SUCCESS
                  && new ActionLaneStore().loadOrGetActiveLanes(tid).isEmpty());
      assertEquals(0, group.quota().getInFlightCount(tid));

      // Verify ZERO optimizing_task_quota rows persisted for distributed maintenance.
      assertTrue(
          derby
              .read(
                  OptimizingProcessMapper.class,
                  mapper -> mapper.selectTaskQuotasByTime(tid, activeDistPid))
              .isEmpty());

      // Dimension (1) & (2) post-completion:
      assertEquals(OptimizingStatus.PENDING, runtime.getOptimizingStatus());
      assertEquals(0L, runtime.getProcessId());

      // Dimension (3): pending input summary untouched.
      assertEquals(baselinePendingCount, runtime.getCurrentTableSummary().getPendingFileCount());
      assertEquals(baselinePendingBytes, runtime.getCurrentTableSummary().getPendingFileSize());
      FormatPendingInput afterPendingInput = runtime.getPendingInput();
      assertNotNull(afterPendingInput);
      assertEquals(baselinePendingInput.getTotalFileCount(), afterPendingInput.getTotalFileCount());
      assertEquals(baselinePendingInput.getTotalFileSize(), afterPendingInput.getTotalFileSize());
      assertEquals(
          baselinePendingInput.getTotalFileRecords(), afterPendingInput.getTotalFileRecords());
      assertEquals(
          JacksonUtil.toJSONString(baselinePendingInput),
          JacksonUtil.toJSONString(afterPendingInput));

      // Dimension (4): optimizing completion watermarks untouched.
      assertEquals(minorTs, runtime.getLastMinorOptimizingTime());
      assertEquals(majorTs, runtime.getLastMajorOptimizingTime());
      assertEquals(fullTs, runtime.getLastFullOptimizingTime());
      assertEquals(77L, runtime.getLastOptimizedSnapshotId());
      assertEquals(88L, runtime.getLastOptimizedChangeSnapshotId());

      // Dimension (6) & (7): AmsOptimizingHistory & TableProcessMapper exclude all 3 maintenance
      // rows, including pagination COUNT(*).
      ServerCatalog catalog = mock(ServerCatalog.class);
      doReturn(amoroTable).when(catalog).loadTable(tableId.getDatabase(), tableId.getTableName());
      CatalogManager historyCatalogs = mock(CatalogManager.class);
      when(historyCatalogs.getServerCatalog(tableId.getCatalog())).thenReturn(catalog);
      ServerTableDescriptor descriptor =
          new ServerTableDescriptor(
              historyCatalogs, mock(TableManager.class), new Configurations());

      Pair<List<OptimizingProcessInfo>, Integer> page1 =
          descriptor.getOptimizingProcessesInfo(
              tableId.getIdentifier().buildTableIdentifier(), null, null, 1, 0, null, true);
      assertEquals(Integer.valueOf(2), page1.getRight());
      assertEquals(1, page1.getLeft().size());
      assertEquals(String.valueOf(optFailedPid), page1.getLeft().get(0).getProcessId());

      Pair<List<OptimizingProcessInfo>, Integer> allPages =
          descriptor.getOptimizingProcessesInfo(
              tableId.getIdentifier().buildTableIdentifier(), null, null, 10, 0, null, true);
      assertEquals(Integer.valueOf(2), allPages.getRight());
      assertEquals(
          Arrays.asList(String.valueOf(optFailedPid), String.valueOf(optSuccessPid)),
          allPages.getLeft().stream()
              .map(OptimizingProcessInfo::getProcessId)
              .collect(Collectors.toList()));

      assertEquals(
          2L,
          PageHelper.count(
              () ->
                  derby.read(
                      TableProcessMapper.class,
                      mapper -> mapper.listOptimizingProcessMeta(tid, null, null))));
      assertEquals(
          2,
          derby
              .read(
                  TableProcessMapper.class,
                  mapper -> mapper.listOptimizingProcessMetaWithoutFailMessage(tid, null, null))
              .size());
      assertEquals(
          5,
          derby
              .read(TableProcessMapper.class, mapper -> mapper.listProcessMeta(tid, null, null))
              .size());

      // Dimension (8): latestSuccessfulOptimizingProcess ignores even a newer SUCCESS maintenance
      // row with legacy process_type = 'MAJOR' and action_class = 'EXPIRE_VERSIONS'.
      long disguisedMaintPid = Math.max(activeDistPid, PID_SEQ.incrementAndGet()) + 100L;
      derby.write(
          TableProcessMapper.class,
          mapper -> {
            mapper.insertProcessWithActionClass(
                tid,
                disguisedMaintPid,
                "",
                ProcessStatus.RUNNING,
                "MAJOR",
                "finished",
                "LOCAL_AMS",
                0,
                999_000L,
                Collections.emptyMap(),
                Collections.emptyMap(),
                TableActionClass.EXPIRE_VERSIONS.name());
            mapper.updateProcess(
                tid,
                disguisedMaintPid,
                "",
                ProcessStatus.SUCCESS,
                "finished",
                0,
                999_500L,
                null,
                Collections.emptyMap(),
                Collections.emptyMap());
          });

      TableProcessMeta latestOpt =
          derby.read(
              TableProcessMapper.class, mapper -> mapper.latestSuccessfulOptimizingProcess(tid));
      assertNotNull(latestOpt);
      assertEquals(optSuccessPid, latestOpt.getProcessId());
      assertEquals(TableActionClass.REWRITE_DATA.name(), latestOpt.getActionClass());
    }
  }

  @Test
  void dynamicActionDisableCancelsInFlightWorkAcrossAllThreeChannels() throws Exception {
    ServerTableIdentifier localTableId =
        derby.createTable("dyn_local_" + TABLE_SEQ.incrementAndGet(), TableFormat.PAIMON, 0L);
    ServerTableIdentifier remoteTableId =
        derby.createTable("dyn_remote_" + TABLE_SEQ.incrementAndGet(), TableFormat.PAIMON, 0L);
    ServerTableIdentifier distTableId =
        derby.createTable("dyn_dist_" + TABLE_SEQ.incrementAndGet(), TableFormat.PAIMON, 0L);

    Map<String, String> dynCfg = new HashMap<>();
    dynCfg.put(TableProperties.SELF_OPTIMIZING_GROUP, GROUP);
    dynCfg.put(TableProperties.ENABLE_SELF_OPTIMIZING, "true");
    dynCfg.put(TableProperties.SELF_OPTIMIZING_MIN_PLAN_INTERVAL, "0");
    for (ServerTableIdentifier id : Arrays.asList(localTableId, remoteTableId, distTableId)) {
      derby.write(
          TableRuntimeMapper.class,
          mapper -> {
            TableRuntimeMeta meta = mapper.selectRuntime(id.getId());
            meta.setGroupName(GROUP);
            meta.setTableConfig(dynCfg);
            mapper.updateRuntime(meta);
          });
    }

    AtomicBoolean localEnabled = new AtomicBoolean(true);
    AtomicBoolean remoteEnabled = new AtomicBoolean(true);
    AtomicBoolean distEnabled = new AtomicBoolean(true);
    AtomicBoolean localPlanned = new AtomicBoolean(false);
    AtomicBoolean remotePlanned = new AtomicBoolean(false);
    AtomicBoolean distPlanned = new AtomicBoolean(false);
    CountDownLatch localStarted = new CountDownLatch(1);
    CountDownLatch localCancelled = new CountDownLatch(1);
    AtomicLong localPid = new AtomicLong();
    AtomicLong remotePid = new AtomicLong();
    AtomicLong distPid = new AtomicLong();
    AtomicBoolean remoteCanceled = new AtomicBoolean(false);

    ExecuteEngine remoteEngine = mock(ExecuteEngine.class);
    when(remoteEngine.name()).thenReturn(REMOTE_ENGINE);
    when(remoteEngine.submitTableProcess(any(TableProcess.class), anyString()))
        .thenReturn("dyn-remote-job");
    when(remoteEngine.getStatusInfo("dyn-remote-job"))
        .thenAnswer(
            inv ->
                remoteCanceled.get()
                    ? ProcessStatusInfo.of(ProcessStatus.CANCELED)
                    : ProcessStatusInfo.of(ProcessStatus.RUNNING));
    when(remoteEngine.tryCancelTableProcess(any(), eq("dyn-remote-job")))
        .thenAnswer(
            inv -> {
              remoteCanceled.set(true);
              return ProcessStatus.CANCELING;
            });

    FormatLifecyclePlugin plugin = mock(FormatLifecyclePlugin.class);
    when(plugin.name()).thenReturn("test-paimon-dynamic-disable");
    when(plugin.supportedFormats()).thenReturn(Collections.singleton(TableFormat.PAIMON));
    when(plugin.supportedActionClasses(TableFormat.PAIMON))
        .thenReturn(
            EnumSet.of(
                TableActionClass.EXPIRE_VERSIONS,
                TableActionClass.RECLAIM_STORAGE,
                TableActionClass.SYNC_METADATA));
    when(plugin.conflictPolicy(TableFormat.PAIMON)).thenCallRealMethod();
    when(plugin.publicationProbe(TableFormat.PAIMON)).thenCallRealMethod();
    when(plugin.isOptimizingEnabled(TableFormat.PAIMON)).thenReturn(true);
    when(plugin.isOptimizingEligible(any())).thenReturn(true);
    when(plugin.isActionEnabled(any(), any()))
        .thenAnswer(
            inv -> {
              TableRuntime rt = inv.getArgument(0);
              ActionDescriptor action = inv.getArgument(1);
              long id = rt.getTableIdentifier().getId();
              if (id == localTableId.getId() && action.equals(LOCAL_EXPIRE_ACTION)) {
                return localEnabled.get();
              }
              if (id == remoteTableId.getId() && action.equals(REMOTE_CLEAN_ACTION)) {
                return remoteEnabled.get();
              }
              if (id == distTableId.getId() && action.equals(DIST_SYNC_ACTION)) {
                return distEnabled.get();
              }
              return false;
            });
    when(plugin.evaluateAll(any()))
        .thenAnswer(
            inv -> {
              ActionEvalContext ctx = inv.getArgument(0);
              long id = ctx.getTableRuntime().getTableIdentifier().getId();
              if (id == localTableId.getId()
                  && ctx.getActionClass() == TableActionClass.EXPIRE_VERSIONS
                  && localEnabled.get()
                  && !localPlanned.get()) {
                return Collections.singletonList(
                    TableActionEvaluation.necessaryWithRequirement(
                        LOCAL_EXPIRE_ACTION,
                        ctx.getObservedVersion(),
                        TableVersionStamp.empty(),
                        ExecutionRequirement.localMaintenance(0)));
              }
              if (id == remoteTableId.getId()
                  && ctx.getActionClass() == TableActionClass.RECLAIM_STORAGE
                  && remoteEnabled.get()
                  && !remotePlanned.get()) {
                return Collections.singletonList(
                    TableActionEvaluation.necessaryWithRequirement(
                        REMOTE_CLEAN_ACTION,
                        ctx.getObservedVersion(),
                        TableVersionStamp.empty(),
                        ExecutionRequirement.externalAsyncEngine(REMOTE_ENGINE)));
              }
              if (id == distTableId.getId()
                  && ctx.getActionClass() == TableActionClass.SYNC_METADATA
                  && distEnabled.get()
                  && !distPlanned.get()) {
                return Collections.singletonList(
                    TableActionEvaluation.necessaryWithRequirement(
                        DIST_SYNC_ACTION,
                        ctx.getObservedVersion(),
                        TableVersionStamp.empty(),
                        ExecutionRequirement.optimizerTasks(CapabilityTag.CPU_GENERAL)));
              }
              return Collections.emptyList();
            });
    when(plugin.plan(any()))
        .thenAnswer(
            inv -> {
              ActionPlanContext ctx = inv.getArgument(0);
              long id = ctx.getTableRuntime().getTableIdentifier().getId();
              long pid = ctx.getProcessId();
              if (id == localTableId.getId()) {
                localPlanned.set(true);
                localPid.set(pid);
                return TableActionPlan.localMaintenance(
                    LOCAL_EXPIRE_ACTION,
                    TableVersionStamp.singleDomain(1L, 1L),
                    pid,
                    LocalMaintenanceSpec.custom(
                        exec -> {
                          localStarted.countDown();
                          long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
                          while (!exec.isCancelled() && System.nanoTime() < deadline) {
                            try {
                              Thread.sleep(10L);
                            } catch (InterruptedException interrupted) {
                              Thread.currentThread().interrupt();
                              break;
                            }
                          }
                          if (exec.isCancelled() || Thread.currentThread().isInterrupted()) {
                            localCancelled.countDown();
                            throw new CancellationException("action dynamically disabled");
                          }
                          return Collections.emptyMap();
                        }));
              }
              if (id == remoteTableId.getId()) {
                remotePlanned.set(true);
                remotePid.set(pid);
                TableProcess job = mock(TableProcess.class);
                return TableActionPlan.externalAsyncEngine(
                    REMOTE_CLEAN_ACTION,
                    TableVersionStamp.singleDomain(1L, 1L),
                    pid,
                    ExternalAsyncJobSpec.of(
                        REMOTE_CLEAN_ACTION.getActionName(),
                        REMOTE_ENGINE,
                        Collections.emptyMap(),
                        0,
                        job));
              }
              distPlanned.set(true);
              distPid.set(pid);
              RewriteStageTask task =
                  new RewriteStageTask(
                      id,
                      "part=0",
                      new RewriteFilesInput(
                          new DataFile[0],
                          new DataFile[0],
                          new ContentFile<?>[0],
                          new ContentFile<?>[0],
                          null),
                      Collections.emptyMap());
              return TableActionPlan.optimizerTasks(
                  DIST_SYNC_ACTION,
                  TableVersionStamp.singleDomain(1L, 1L),
                  pid,
                  true,
                  Collections.singletonList(task),
                  Collections.emptyMap(),
                  Collections.emptyMap(),
                  0,
                  null);
            });

    try (ServiceHarness harness =
        new ServiceHarness(
            Arrays.asList(localTableId, remoteTableId, distTableId),
            plugin,
            remoteEngine,
            Collections.emptyMap())) {
      DefaultTableRuntime localRuntime = harness.runtime(localTableId.getId());
      DefaultTableRuntime remoteRuntime = harness.runtime(remoteTableId.getId());
      DefaultTableRuntime distRuntime = harness.runtime(distTableId.getId());
      ActionLaneStore lanes = new ActionLaneStore();
      VersionPinStore pins = new VersionPinStore();

      // Start all 3 channels concurrently (1 per table).
      String token = authenticate(harness.optimizingService, GROUP, 1);
      localRuntime.requestManagedEvaluation();
      remoteRuntime.requestManagedEvaluation();
      distRuntime.requestManagedEvaluation();

      assertTrue(localStarted.await(10, TimeUnit.SECONDS));
      await(
          () ->
              remotePid.get() > 0L
                  && derby.process(remotePid.get()) != null
                  && "dyn-remote-job"
                      .equals(derby.process(remotePid.get()).getExternalProcessIdentifier()));
      OptimizingTask distTask = pollTask(harness.optimizingService, token, 0);
      assertEquals(distPid.get(), distTask.getTaskId().getProcessId());
      harness.optimizingService.ackTask(token, 0, distTask.getTaskId());

      // Dynamically flip isActionEnabled(...) -> false across all 3 channels.
      localEnabled.set(false);
      remoteEnabled.set(false);
      distEnabled.set(false);
      harness.optimizingService.controlPlane().refreshConfiguration(localRuntime);
      harness.optimizingService.controlPlane().refreshConfiguration(remoteRuntime);
      harness.optimizingService.controlPlane().refreshConfiguration(distRuntime);

      assertTrue(localCancelled.await(10, TimeUnit.SECONDS));
      await(
          () ->
              derby.process(localPid.get()).getStatus() == ProcessStatus.CANCELED
                  && derby.process(remotePid.get()).getStatus() == ProcessStatus.CANCELED
                  && derby.process(distPid.get()).getStatus() == ProcessStatus.CANCELED);
      verify(remoteEngine, atLeastOnce()).tryCancelTableProcess(any(), eq("dyn-remote-job"));

      // Slots & pins must be cleanly released on all 3 tables.
      for (ServerTableIdentifier id : Arrays.asList(localTableId, remoteTableId, distTableId)) {
        await(
            () ->
                lanes.loadOrGetActiveLanes(id.getId()).isEmpty()
                    && pins.loadOrGetActivePins(id.getId()).isEmpty());
      }
    }
  }

  @Test
  void allFivePrometheusLifecycleMetricsUpdateAndUnregisterCleanlyOnClose() throws Exception {
    MetricRegistry registry = new MetricRegistry();
    LifecycleMetrics metrics = new LifecycleMetrics(registry);
    metrics.register();

    BoundedAsyncStagePools pools = new BoundedAsyncStagePools(1, 1, 1, 8, 1, 8, 1, 2, 1);
    metrics.bind(pools);

    // Trigger 1: ams_lifecycle_local_maintenance_queue_depth &
    // Trigger 2: ams_lifecycle_local_maintenance_rejected_total via real pool saturation.
    CountDownLatch workerEntered = new CountDownLatch(1);
    CountDownLatch releaseWorker = new CountDownLatch(1);
    Future<?> running = null;
    Future<?> queued1 = null;
    Future<?> queued2 = null;
    try {
      running =
          pools
              .localMaintenanceExecutor()
              .submit(
                  () -> {
                    workerEntered.countDown();
                    try {
                      releaseWorker.await(10, TimeUnit.SECONDS);
                    } catch (InterruptedException e) {
                      Thread.currentThread().interrupt();
                    }
                  });
      assertTrue(workerEntered.await(5, TimeUnit.SECONDS));
      queued1 = pools.localMaintenanceExecutor().submit(() -> {});
      queued2 = pools.localMaintenanceExecutor().submit(() -> {});

      assertEquals(
          2L, gaugeValue(registry, LifecycleMetrics.AMS_LIFECYCLE_LOCAL_MAINTENANCE_QUEUE_DEPTH));
      assertEquals(
          0L,
          counterValue(registry, LifecycleMetrics.AMS_LIFECYCLE_LOCAL_MAINTENANCE_REJECTED_TOTAL));

      // localMaintenanceCapacity = threads(1) + queueCapacity(2) = 3; 4th submission must reject.
      try {
        pools.localMaintenanceExecutor().submit(() -> {});
      } catch (java.util.concurrent.RejectedExecutionException expected) {
        // Expected saturation rejection increments hook.
      }
      assertEquals(
          1L,
          counterValue(registry, LifecycleMetrics.AMS_LIFECYCLE_LOCAL_MAINTENANCE_REJECTED_TOTAL));
    } finally {
      releaseWorker.countDown();
      if (running != null) {
        running.get(5, TimeUnit.SECONDS);
      }
      if (queued1 != null) {
        queued1.get(5, TimeUnit.SECONDS);
      }
      if (queued2 != null) {
        queued2.get(5, TimeUnit.SECONDS);
      }
    }
    await(
        () ->
            gaugeValue(registry, LifecycleMetrics.AMS_LIFECYCLE_LOCAL_MAINTENANCE_QUEUE_DEPTH)
                == 0L);

    // Trigger 3: ams_lifecycle_remote_unknown_processes via AsyncExternalActionTracker
    // UNKNOWN_SUBMIT_HOLD tracking.
    AsyncExternalActionTracker tracker = new AsyncExternalActionTracker(pools, metrics);
    try {
      ServerTableIdentifier remoteTbl =
          derby.createTable("metric_remote_" + TABLE_SEQ.incrementAndGet(), TableFormat.PAIMON, 1L);
      long unknownPid = PID_SEQ.incrementAndGet();
      ExecuteEngine failingEngine = mock(ExecuteEngine.class);
      when(failingEngine.name()).thenReturn(REMOTE_ENGINE);
      when(failingEngine.submitTableProcess(any(TableProcess.class), anyString()))
          .thenThrow(new RuntimeException("simulated submit timeout"));
      when(failingEngine.submitRecoveryCapability()).thenReturn(SubmitRecoveryCapability.NONE);

      TableProcessStore store = mock(TableProcessStore.class);
      when(store.getProcessId()).thenReturn(unknownPid);
      when(store.getProcessType()).thenReturn("clean-orphans");
      when(store.getStatus()).thenReturn(ProcessStatus.PENDING);
      when(store.getExternalProcessIdentifier()).thenReturn(null);

      AsyncExternalActionTracker.FencedAttemptDelegate delegate =
          new AsyncExternalActionTracker.FencedAttemptDelegate() {
            @Override
            public LifecycleCheckpoint checkpoint() {
              return LifecycleCheckpoint.initial(
                  new org.apache.amoro.server.controlplane.envelope.TableControlEnvelope(
                      remoteTbl.getId(), (byte) 1));
            }

            @Override
            public AsyncExternalActionTracker.AttemptUpdate commit(
                int expectedRetryNumber,
                java.util.function.Function<
                        AsyncExternalActionTracker.AttemptGuard,
                        AsyncExternalActionTracker.AttemptUpdate>
                    decide) {
              return decide.apply(
                  new AsyncExternalActionTracker.AttemptGuard(false, true, false, 3, 1_000L));
            }
          };

      assertTrue(
          tracker.trackAndSubmit(
              remoteTbl.getId(),
              unknownPid,
              mock(TableProcess.class),
              store,
              failingEngine,
              delegate,
              (tableIdVal, processIdVal, status) -> {}));
      await(
          () ->
              gaugeValue(registry, LifecycleMetrics.AMS_LIFECYCLE_REMOTE_UNKNOWN_PROCESSES) == 1L);
      tracker.detachTableWithoutCancel(remoteTbl.getId());
      assertEquals(
          0L, gaugeValue(registry, LifecycleMetrics.AMS_LIFECYCLE_REMOTE_UNKNOWN_PROCESSES));
    } finally {
      tracker.close();
    }

    // Trigger 4: ams_lifecycle_local_handoff_wait_tables via LocalMaintenanceExecutor waiting on
    // ALIVE prior local owner.
    DefaultTableService mockTables = mock(DefaultTableService.class);
    when(mockTables.localOwnerNodeKey()).thenReturn("new-owner");
    when(mockTables.localOwnerIncarnationId()).thenReturn("inc-2");
    when(mockTables.ownerLivenessProbe())
        .thenReturn(
            (owner, expiry, now) ->
                new OwnerLivenessProbe.Observation(
                    OwnerLivenessProbe.OwnerLiveness.ALIVE, now + 30_000L, "alive"));
    LocalMaintenanceExecutor localExecutor =
        new LocalMaintenanceExecutor(
            pools,
            metrics,
            new ActionLaneStore(),
            new VersionPinStore(),
            TableTransitions.localCheckpointTransitions(),
            mockTables);
    ServerTableIdentifier handoffTbl =
        derby.createTable("metric_handoff_" + TABLE_SEQ.incrementAndGet(), TableFormat.PAIMON, 1L);
    long handoffPid = PID_SEQ.incrementAndGet();
    DefaultTableRuntime handoffRuntime = createRuntime(handoffTbl, Collections.emptyMap());
    String handoffCheckpointJson =
        String.format(
            "{\"phase\":\"EXECUTING\",\"processId\":%d,\"observedBase\":10,\"observedChange\":0,"
                + "\"reconciledBase\":9,\"reconciledChange\":0,\"pin\":{\"domainVersions\":{}},"
                + "\"actionClass\":\"RECLAIM_STORAGE\",\"actionName\":\"clean-orphans\","
                + "\"urgency\":\"NORMAL_MAINTENANCE\",\"capability\":\"CPU_GENERAL\","
                + "\"priority\":20,\"mode\":\"LOCAL_AMS_MAINTENANCE\","
                + "\"localOwnerNodeKey\":\"old-alive-node\","
                + "\"localOwnerIncarnationId\":\"old-inc\",\"localStartedAtMs\":%d}",
            handoffPid, System.currentTimeMillis());
    derby.write(
        TableRuntimeMapper.class,
        mapper ->
            mapper.saveState(
                handoffTbl.getId(), TableTransitions.STATE_KEY, handoffCheckpointJson));
    assertFalse(
        localExecutor.reconcileRecoveredLocalMaintenance(
            handoffRuntime, handoffPid, 1L, System.currentTimeMillis(), 1_000L, false, false));
    assertEquals(
        1L, gaugeValue(registry, LifecycleMetrics.AMS_LIFECYCLE_LOCAL_HANDOFF_WAIT_TABLES));
    localExecutor.detachTable(handoffTbl.getId());
    assertEquals(
        0L, gaugeValue(registry, LifecycleMetrics.AMS_LIFECYCLE_LOCAL_HANDOFF_WAIT_TABLES));

    // Trigger 5: ams_lifecycle_maintenance_starvation_promotions_total via ActionArbiter.
    long thresholdMs = TimeUnit.MINUTES.toMillis(30);
    ActionArbiter arbiter =
        new ActionArbiter(ActionConflictPolicy.defaultBaseline(), thresholdMs, metrics);
    ActionDescriptor rewrite =
        ActionDescriptor.builder(
                TableActionClass.REWRITE_DATA, "rewrite-data", ActionUrgency.REWRITE)
            .build();
    ActionCandidate starvedMaint =
        ActionCandidate.of(
            "EXPIRE_VERSIONS:expire-snapshots",
            LOCAL_EXPIRE_ACTION,
            ExecutionRequirement.localMaintenance(0, PinExclusionCapability.NONE),
            TimeUnit.MINUTES.toMillis(5));
    ActionCandidate rewriteCandidate =
        ActionCandidate.of(
            "REWRITE_DATA:rewrite-data",
            rewrite,
            ExecutionRequirement.optimizerTasks(CapabilityTag.CPU_GENERAL),
            0L);
    AdmissionDecision decision =
        arbiter.admitNewAction(
            Arrays.asList(rewriteCandidate, starvedMaint),
            false,
            Collections.emptyList(),
            Collections.emptyList(),
            Collections.emptyList(),
            TimeUnit.MINUTES.toMillis(50));
    assertTrue(decision.isAdmitted());
    assertTrue(decision.isStarvedPromotion());
    assertEquals(
        1L,
        counterValue(
            registry, LifecycleMetrics.AMS_LIFECYCLE_MAINTENANCE_STARVATION_PROMOTIONS_TOTAL));

    // Verify all 5 metrics are present before close() and cleanly unregistered on close(), then
    // rebuildable for HA re-election.
    assertEquals(5, registry.getMetrics().size());
    metrics.close();
    assertFalse(metrics.isRegistered());
    assertTrue(registry.getMetrics().isEmpty());

    metrics.rebuild(registry);
    assertTrue(metrics.isRegistered());
    assertEquals(5, registry.getMetrics().size());
    metrics.close();
    assertTrue(registry.getMetrics().isEmpty());
    pools.close();
  }

  private DefaultTableRuntime createRuntime(
      ServerTableIdentifier id, Map<String, String> tableConfig) {
    TableRuntimeMeta meta =
        derby.read(TableRuntimeMapper.class, mapper -> mapper.selectRuntime(id.getId()));
    if (tableConfig != null && !tableConfig.isEmpty()) {
      meta.setTableConfig(tableConfig);
      derby.write(TableRuntimeMapper.class, mapper -> mapper.updateRuntime(meta));
    }
    List<org.apache.amoro.table.StateKey<?>> states =
        new ArrayList<>(DefaultTableRuntime.REQUIRED_STATES);
    states.add(DefaultTableRuntime.DEFAULT_PENDING_INPUT_KEY);
    org.apache.amoro.server.table.DefaultTableRuntimeStore store =
        new org.apache.amoro.server.table.DefaultTableRuntimeStore(
            id, meta, states, Collections.emptyList());
    AmoroTable<?> target = derby.table(id);
    when(target.format()).thenReturn(id.getFormat());
    DefaultTableRuntime runtime = new DefaultTableRuntime(store, () -> target);
    store.setTableRuntime(runtime);
    return runtime;
  }

  @SuppressWarnings("unchecked")
  private static org.apache.amoro.table.StateKey<Object> stateKey(String name) throws Exception {
    for (Field field : DefaultTableRuntime.class.getDeclaredFields()) {
      if (org.apache.amoro.table.StateKey.class.isAssignableFrom(field.getType())) {
        field.setAccessible(true);
        org.apache.amoro.table.StateKey<?> key =
            (org.apache.amoro.table.StateKey<?>) field.get(null);
        if (key != null && name.equals(key.getKey())) {
          return (org.apache.amoro.table.StateKey<Object>) key;
        }
      }
    }
    throw new IllegalArgumentException("Unknown StateKey: " + name);
  }

  private static String authenticate(
      DefaultOptimizingService service, String groupName, int threads) {
    OptimizerRegisterInfo info = new OptimizerRegisterInfo();
    info.setGroupName(groupName);
    info.setResourceId("res-" + groupName);
    info.setThreadCount(threads);
    info.setMemoryMb(1024);
    info.setStartTime(System.currentTimeMillis());
    info.setProperties(
        Collections.singletonMap(OptimizerProperties.OPTIMIZER_HEART_BEAT_INTERVAL, "1000"));
    return service.authenticate(info);
  }

  private static OptimizingTask pollTask(
      DefaultOptimizingService service, String token, int threadId) throws InterruptedException {
    long deadline = System.nanoTime() + WAIT_TIMEOUT_NANOS;
    while (System.nanoTime() < deadline) {
      OptimizingTask task = service.pollTask(token, threadId);
      if (task != null) {
        return task;
      }
      Thread.sleep(10L);
    }
    throw new AssertionError("Timed out waiting for OptimizingTask");
  }

  private static OptimizingTaskResult successResult(OptimizingTask task, int threadId) {
    return new OptimizingTaskResult(task.getTaskId(), threadId)
        .setSummary(task.getProperties())
        .setTaskOutput(SerializationUtil.simpleSerialize(new RewriteFilesOutput(null, null, null)));
  }

  @SuppressWarnings("unchecked")
  private static OptimizingGroupCoordinator groupCoordinator(
      DefaultOptimizingService service, String groupName) throws ReflectiveOperationException {
    Field groupsField = DefaultOptimizingService.class.getDeclaredField("groups");
    groupsField.setAccessible(true);
    Map<String, ?> groups = (Map<String, ?>) groupsField.get(service);
    Object registration = groups.get(groupName);
    assertNotNull(registration, "Missing group registration for " + groupName);
    Field coordField = registration.getClass().getDeclaredField("coordinator");
    coordField.setAccessible(true);
    return (OptimizingGroupCoordinator) coordField.get(registration);
  }

  private static long gaugeValue(MetricRegistry registry, MetricDefine define) {
    Metric metric = registry.getMetrics().get(new MetricKey(define, Collections.emptyMap()));
    assertNotNull(metric, "Missing gauge " + define.getName());
    return ((Gauge<?>) metric).getValue().longValue();
  }

  private static long counterValue(MetricRegistry registry, MetricDefine define) {
    Metric metric = registry.getMetrics().get(new MetricKey(define, Collections.emptyMap()));
    assertNotNull(metric, "Missing counter " + define.getName());
    return ((Counter) metric).getCount();
  }

  private static void await(BooleanSupplier condition) throws InterruptedException {
    long deadline = System.nanoTime() + WAIT_TIMEOUT_NANOS;
    while (!condition.getAsBoolean() && System.nanoTime() < deadline) {
      Thread.sleep(10L);
    }
    assertTrue(condition.getAsBoolean(), "Condition did not converge within timeout");
  }

  private final class ServiceHarness implements AutoCloseable {
    private final FormatLifecyclePluginManager pluginManager;
    private final ExecuteEngineManager engineManager;
    private final DefaultTableService tableService;
    private final DefaultOptimizingService optimizingService;

    private ServiceHarness(
        ServerTableIdentifier tableId,
        AmoroTable<?> amoroTable,
        FormatLifecyclePlugin plugin,
        ExecuteEngine engine,
        Map<String, String> pluginProps)
        throws Exception {
      this(
          Collections.singletonList(tableId),
          Collections.singletonMap(tableId.getId(), amoroTable),
          plugin,
          engine,
          pluginProps);
    }

    private ServiceHarness(
        List<ServerTableIdentifier> tableIds,
        FormatLifecyclePlugin plugin,
        ExecuteEngine engine,
        Map<String, String> pluginProps)
        throws Exception {
      this(tableIds, buildMockTables(tableIds), plugin, engine, pluginProps);
    }

    private ServiceHarness(
        List<ServerTableIdentifier> tableIds,
        Map<Long, AmoroTable<?>> amoroTables,
        FormatLifecyclePlugin plugin,
        ExecuteEngine engine,
        Map<String, String> pluginProps)
        throws Exception {
      Configurations config = new Configurations();
      config.set(AmoroManagementConf.OPTIMIZER_POLLING_TIMEOUT, Duration.ofMillis(50));
      config.set(AmoroManagementConf.OPTIMIZING_BREAK_QUOTA_LIMIT_ENABLED, false);
      config.set(
          AmoroManagementConf.LIFECYCLE_LOCAL_MAINTENANCE_TAKEOVER_SAFETY_WINDOW,
          Duration.ofMillis(500));

      String engineName = engine.name();
      engineManager = mock(ExecuteEngineManager.class);
      when(engineManager.getExecuteEngine(engineName)).thenReturn(engine);
      when(engineManager.hasExecuteEngine(engineName)).thenReturn(true);
      when(engineManager.listExecuteEngines()).thenReturn(Collections.singletonList(engine));
      when(engineManager.executeEngineMap())
          .thenReturn(Collections.singletonMap(engineName, engine));
      when(engineManager.engineResolver())
          .thenReturn(name -> engineName.equals(name) ? engine : null);

      pluginManager =
          new FormatLifecyclePluginManager(
              Collections.singletonList(plugin),
              Collections.singletonList(
                  new PluginConfiguration(plugin.name(), true, 0, pluginProps)));
      pluginManager.initialize(config, engineManager);

      DefaultTableRuntimeFactory runtimeFactory = new DefaultTableRuntimeFactory();
      runtimeFactory.initializeLifecyclePlugins(pluginManager.listEnabledPlugins());

      CatalogManager catalogs = mock(CatalogManager.class);
      CatalogMeta catalogMeta = new CatalogMeta();
      catalogMeta.setCatalogName(tableIds.get(0).getCatalog());
      when(catalogs.listCatalogMetas()).thenReturn(Collections.singletonList(catalogMeta));
      when(catalogs.loadTable(any()))
          .thenAnswer(
              inv -> {
                org.apache.amoro.table.TableIdentifier req = inv.getArgument(0);
                for (ServerTableIdentifier id : tableIds) {
                  if (id.getIdentifier().equals(req)) {
                    return amoroTables.get(id.getId());
                  }
                }
                return null;
              });

      ResourceGroup group = new ResourceGroup.Builder(GROUP, "local").build();
      derby.write(ResourceMapper.class, mapper -> mapper.insertResourceGroup(group));
      OptimizerManager optimizerManager = mock(OptimizerManager.class);
      when(optimizerManager.listResourceGroups()).thenReturn(Collections.singletonList(group));

      tableService =
          new DefaultTableService(config, catalogs, runtimeFactory, null, null, pluginManager);
      optimizingService =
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
      tableService.addHandlerChain(optimizingService.getTableRuntimeHandler());
      tableService.initialize();
    }

    private DefaultTableRuntime runtime(long tableId) {
      return (DefaultTableRuntime) tableService.getRuntime(tableId);
    }

    @Override
    public void close() {
      tableService.dispose();
      optimizingService.dispose();
      pluginManager.close();
      engineManager.close();
    }
  }

  private static Map<Long, AmoroTable<?>> buildMockTables(List<ServerTableIdentifier> tableIds) {
    Map<Long, AmoroTable<?>> map = new HashMap<>();
    for (ServerTableIdentifier id : tableIds) {
      AmoroTable<?> t = mock(AmoroTable.class);
      when(t.id()).thenReturn(id.getIdentifier());
      when(t.format()).thenReturn(id.getFormat());
      map.put(id.getId(), t);
    }
    return map;
  }
}
