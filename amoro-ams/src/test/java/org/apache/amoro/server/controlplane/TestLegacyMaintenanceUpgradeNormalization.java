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
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import org.apache.amoro.ServerTableIdentifier;
import org.apache.amoro.TableFormat;
import org.apache.amoro.TableRuntime;
import org.apache.amoro.config.Configurations;
import org.apache.amoro.controlplane.ControlFailure;
import org.apache.amoro.controlplane.Either;
import org.apache.amoro.controlplane.spi.ActionDescriptor;
import org.apache.amoro.controlplane.spi.ActionPlanContext;
import org.apache.amoro.controlplane.spi.ActionUrgency;
import org.apache.amoro.controlplane.spi.ExecutionMode;
import org.apache.amoro.controlplane.spi.ExecutionRequirement;
import org.apache.amoro.controlplane.spi.FormatLifecyclePlugin;
import org.apache.amoro.controlplane.spi.TableActionClass;
import org.apache.amoro.controlplane.spi.TableActionEvaluation;
import org.apache.amoro.controlplane.spi.TableActionPlan;
import org.apache.amoro.controlplane.spi.TableVersionStamp;
import org.apache.amoro.controlplane.spi.VersionPin;
import org.apache.amoro.process.ExecuteEngine;
import org.apache.amoro.process.ProcessStatus;
import org.apache.amoro.process.ProcessStatusInfo;
import org.apache.amoro.process.SubmitProbeResult;
import org.apache.amoro.process.SubmitRecoveryCapability;
import org.apache.amoro.server.controlplane.dispatch.ReadyProcessRing;
import org.apache.amoro.server.controlplane.dispatch.TaskTimeoutReaper;
import org.apache.amoro.server.controlplane.envelope.ControlPhase;
import org.apache.amoro.server.controlplane.envelope.TableControlEnvelope;
import org.apache.amoro.server.controlplane.optimizing.OptimizingControlPlaneRuntime;
import org.apache.amoro.server.controlplane.persistence.ActionLaneStore;
import org.apache.amoro.server.controlplane.persistence.CommitReceiptStore;
import org.apache.amoro.server.controlplane.persistence.ProcessChannelResolver;
import org.apache.amoro.server.controlplane.persistence.ProcessRecoveryEvidence;
import org.apache.amoro.server.controlplane.persistence.VersionPinStore;
import org.apache.amoro.server.controlplane.reconcile.LifecycleCheckpoint;
import org.apache.amoro.server.controlplane.reconcile.LifecycleMetrics;
import org.apache.amoro.server.controlplane.reconcile.TableLifecycleController;
import org.apache.amoro.server.controlplane.reconcile.TableTransitions;
import org.apache.amoro.server.controlplane.reconcile.UnifiedProcessCancelService;
import org.apache.amoro.server.controlplane.scheduler.AsyncExternalActionTracker;
import org.apache.amoro.server.controlplane.scheduler.BoundedAsyncStagePools;
import org.apache.amoro.server.controlplane.scheduler.SingleFlightMailBoxScheduler.ReconcileResult;
import org.apache.amoro.server.manager.FormatLifecyclePluginManager;
import org.apache.amoro.server.persistence.NestedSqlSession;
import org.apache.amoro.server.persistence.SqlSessionFactoryProvider;
import org.apache.amoro.server.persistence.mapper.TableProcessMapper;
import org.apache.amoro.server.persistence.mapper.TableRuntimeMapper;
import org.apache.amoro.server.process.TableProcessMeta;
import org.apache.amoro.server.table.DefaultTableRuntime;
import org.apache.amoro.server.table.DefaultTableRuntimeStore;
import org.apache.amoro.table.StateKey;
import org.apache.amoro.table.TableCleanupState;
import org.apache.ibatis.executor.Executor;
import org.apache.ibatis.mapping.MappedStatement;
import org.apache.ibatis.plugin.Interceptor;
import org.apache.ibatis.plugin.Intercepts;
import org.apache.ibatis.plugin.Invocation;
import org.apache.ibatis.plugin.Signature;
import org.apache.ibatis.session.ResultHandler;
import org.apache.ibatis.session.RowBounds;
import org.apache.ibatis.session.SqlSession;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.mockito.MockedStatic;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BooleanSupplier;

class TestLegacyMaintenanceUpgradeNormalization {
  private static final long EPOCH = 7L;
  private static final String ENGINE = "sl-spark-http";
  private static final String ACTION = "clean-orphans";
  private final ControlPlaneDerbyFixture derby = new ControlPlaneDerbyFixture();
  private final ServerTableIdentifier id = derby.createTable("upgrade", EPOCH);
  private final long tableId = id.getId();
  private final ExecuteEngine engine = mock(ExecuteEngine.class);
  private final FormatLifecyclePlugin plugin = mock(FormatLifecyclePlugin.class);

  @AfterEach
  void verifyNoResubmissionAndClearTables() {
    try {
      verify(engine, never()).submitTableProcess(any());
      verify(engine, never()).submitTableProcess(any(), any());
    } finally {
      ControlPlaneDerbyFixture.clearAll();
    }
  }

  @Test
  void idleUpgradeTracksEveryRemoteOnceEvenWhenTheFirstPageShrinks() throws Exception {
    save(LifecycleCheckpoint.initial(envelope()));
    assertEquals(ControlPhase.IDLE, checkpoint().getPhase());
    offerNewMaintenance();
    int lastPid = 133;
    derby.write(
        TableProcessMapper.class,
        mapper -> {
          insert(mapper, 1, "local", "old-jvm", ProcessStatus.RUNNING);
          for (long pid = 2; pid <= lastPid; pid++) {
            ProcessStatus status =
                pid % 3 == 0
                    ? ProcessStatus.CANCELING
                    : pid % 3 == 1 ? ProcessStatus.RUNNING : ProcessStatus.UNKNOWN;
            insert(mapper, pid, ENGINE, "job-" + pid, status);
          }
        });
    assertNull(derby.process(1L).getActionClass());
    Set<String> polled = ConcurrentHashMap.newKeySet();
    CountDownLatch overlapping = new CountDownLatch(2);
    CountDownLatch release = new CountDownLatch(1);
    AtomicBoolean finishBatch = new AtomicBoolean();
    AtomicBoolean finishLast = new AtomicBoolean();
    when(engine.getStatusInfo(any()))
        .thenAnswer(
            call -> {
              String job = call.getArgument(0);
              long pid = Long.parseLong(job.substring("job-".length()));
              if (polled.add(job) && (pid == 4 || pid == lastPid)) {
                overlapping.countDown();
                assertTrue(release.await(15, TimeUnit.SECONDS));
              }
              if (pid == lastPid ? !finishLast.get() : !finishBatch.get()) {
                return ProcessStatusInfo.of(ProcessStatus.RUNNING);
              }
              return ProcessStatusInfo.of(
                  pid % 3 == 0 ? ProcessStatus.CANCELED : ProcessStatus.SUCCESS);
            });

    // Scope the interceptor to startup on this thread. Workers use the same Derby database
    // through the normal factory, without changing its global MyBatis configuration.
    SqlSessionFactoryProvider startup = new SqlSessionFactoryProvider();
    startup.init(
        SqlSessionFactoryProvider.getInstance()
            .get()
            .getConfiguration()
            .getEnvironment()
            .getDataSource());
    PageTrace pages = new PageTrace();
    startup.get().getConfiguration().addInterceptor(pages);
    try (Recovery recovery = new Recovery()) {
      try (MockedStatic<SqlSessionFactoryProvider> binding =
          mockStatic(SqlSessionFactoryProvider.class)) {
        binding.when(SqlSessionFactoryProvider::getInstance).thenReturn(startup);
        recovery.start();
      }
      assertEquals(List.of(Long.MIN_VALUE, 128L), pages.cursors);
      assertEquals(ProcessStatus.SUCCESS, derby.process(1L).getStatus());
      assertEquals(ExecutionMode.LOCAL_AMS_MAINTENANCE, checkpoint().getMode());
      assertEquals(ControlPhase.DRAINING, checkpoint().getPhase());
      assertTrue(checkpoint().isLegacyRecoveryBarrierActive());
      assertFalse(recovery.tracker.isTracked(tableId, 1));
      try {
        assertTrue(overlapping.await(10, TimeUnit.SECONDS), "Both pages must poll concurrently");
      } finally {
        release.countDown();
      }
      await(() -> polled.size() == lastPid - 1);
      recovery.step();
      recovery.step();
      assertTrue(checkpoint().isLegacyRecoveryBarrierActive());
      assertEquals(lastPid - 1, recovery.tracker.trackedCount());
      for (long pid = 2; pid <= lastPid; pid++) {
        assertTrue(polled.contains("job-" + pid));
        assertTrue(recovery.tracker.isTracked(tableId, pid));
      }
      verify(engine, never()).getStatusInfo("old-jvm");
      finishBatch.set(true);
      await(() -> recovery.tracker.trackedCount() == 1);
      assertTrue(recovery.tracker.isTracked(tableId, lastPid));
      assertTrue(checkpoint().isLegacyRecoveryBarrierActive());
      recovery.step();
      assertTrue(new ActionLaneStore().loadOrGetActiveLanes(tableId).isEmpty());
      verify(plugin, never()).evaluateAll(any());
      verify(plugin, never()).plan(any());
      finishLast.set(true);
      await(() -> recovery.tracker.trackedCount() == 0);
      assertIdle();
      for (long pid = 2; pid <= lastPid; pid++) {
        assertEquals(
            pid % 3 == 0 ? ProcessStatus.CANCELED : ProcessStatus.SUCCESS,
            derby.process(pid).getStatus(),
            "pid " + pid);
      }
      recovery.step();
      recovery.step();
      verify(recovery.tracker, times(lastPid - 1))
          .adoptRecovered(eq(tableId), anyLong(), any(), any(), any(), any(), any());
      verify(plugin).evaluateAll(any());
      verify(plugin).plan(any());
      assertIdle();
    }
  }

  private void offerNewMaintenance() {
    TableActionClass actionClass = TableActionClass.EXPIRE_VERSIONS;
    String name = "expire-snapshots";
    ActionDescriptor next =
        ActionDescriptor.builder(actionClass, name, ActionUrgency.NORMAL_MAINTENANCE).build();
    when(plugin.supportedActionClasses(id.getFormat())).thenReturn(Set.of(actionClass));
    when(plugin.supportedActionNames(id.getFormat(), actionClass)).thenReturn(List.of(name));
    when(plugin.conflictPolicy(id.getFormat())).thenCallRealMethod();
    when(plugin.isActionEnabled(any(), any())).thenReturn(true);
    when(plugin.evaluateAll(any()))
        .thenReturn(
            List.of(
                TableActionEvaluation.necessaryWithRequirement(
                    next,
                    TableVersionStamp.empty(),
                    TableVersionStamp.empty(),
                    ExecutionRequirement.externalAsyncEngine(ENGINE))));
    // Stop at the planning boundary so no new external job is created by the positive control.
    when(plugin.plan(any()))
        .thenAnswer(
            call -> {
              ActionPlanContext context = call.getArgument(0);
              assertFalse(checkpoint().isLegacyRecoveryBarrierActive());
              assertEquals(ControlPhase.PLANNING, checkpoint().getPhase());
              assertEquals(context.getProcessId(), checkpoint().getProcessId());
              return TableActionPlan.empty(
                  next,
                  ExecutionMode.EXTERNAL_ASYNC_ENGINE,
                  TableVersionStamp.empty(),
                  context.getProcessId());
            });
  }

  @Intercepts(
      @Signature(
          type = Executor.class,
          method = "query",
          args = {MappedStatement.class, Object.class, RowBounds.class, ResultHandler.class}))
  private static final class PageTrace implements Interceptor {
    private final List<Long> cursors = new ArrayList<>();

    @Override
    public Object intercept(Invocation invocation) throws Throwable {
      Object result = invocation.proceed();
      MappedStatement statement = (MappedStatement) invocation.getArgs()[0];
      if (statement
          .getId()
          .equals(TableProcessMapper.class.getName() + ".selectNonTerminalProcesses")) {
        Map<?, ?> parameters = (Map<?, ?>) invocation.getArgs()[1];
        cursors.add((Long) parameters.get("afterProcessId"));
        if (cursors.size() == 1) {
          List<?> page = (List<?>) result;
          assertEquals(128, page.size());
          TableProcessMeta local = (TableProcessMeta) page.get(0);
          assertEquals("local", local.getExecutionEngine());
          // The legacy worker commits independently after the first SELECT has materialized.
          try (SqlSession worker =
              SqlSessionFactoryProvider.getInstance().get().openSession(true)) {
            assertEquals(
                1,
                worker
                    .getMapper(TableProcessMapper.class)
                    .updateProcessIfVersion(
                        local.getTableId(),
                        local.getProcessId(),
                        local.getExternalProcessIdentifier(),
                        ProcessStatus.SUCCESS,
                        "finished",
                        0,
                        System.currentTimeMillis(),
                        null,
                        local.getProcessParameters(),
                        local.getSummary(),
                        local.getStateVersion()));
          }
        }
      }
      return result;
    }
  }

  @ParameterizedTest
  @CsvSource({"11,12", "12,11"})
  void cancellationIsDurableOnlyForTheRequestedPidAcrossRestart(long pidA, long pidB)
      throws Exception {
    save(LifecycleCheckpoint.initial(envelope()));
    remote(pidA, "A", ProcessStatus.RUNNING);
    remote(pidB, "B", ProcessStatus.RUNNING);
    when(engine.getStatusInfo("A")).thenReturn(ProcessStatusInfo.of(ProcessStatus.RUNNING));
    when(engine.getStatusInfo("B")).thenReturn(ProcessStatusInfo.of(ProcessStatus.RUNNING));
    when(engine.tryCancelTableProcess(any(), eq("A"))).thenReturn(ProcessStatus.CANCELING);
    try (Recovery first = new Recovery()) {
      first.start();
      assertTrue(checkpoint().isLegacyRecoveryBarrierActive());
      assertEquals(2, first.tracker.trackedCount());
      LifecycleCheckpoint beforeCancel = checkpoint();
      assertEquals(Math.min(pidA, pidB), beforeCancel.getProcessId());
      TableProcessMeta original = derby.process(pidA);
      UnifiedProcessCancelService canceller =
          UnifiedProcessCancelService.builder()
              .shardOwnershipVerifier(key -> key == tableId)
              .remoteProcessCanceller(
                  (key, pid, reason) -> {
                    assertFalse(NestedSqlSession.hasActiveSession());
                    assertEquals(pidA, pid);
                    assertEquals(beforeCancel.getVersion(), checkpoint().getVersion());
                    assertFalse(checkpoint().isCancelRequested());
                    TableProcessMeta committed = derby.process(pid);
                    assertEquals(ProcessStatus.CANCELING, committed.getStatus());
                    assertEquals(original.getStateVersion() + 1, committed.getStateVersion());
                    assertTrue(first.tracker.cancelProcess(key, pid, reason));
                  })
              .build();
      canceller.cancel(tableId, pidA);
      await(() -> derby.process(pidA).getStateVersion() > original.getStateVersion() + 1);
      assertEquals(ProcessStatus.CANCELING, derby.process(pidA).getStatus());
      // The tracker's acknowledgement may project cancellation only onto its own cursor.
      LifecycleCheckpoint acknowledged = checkpoint();
      assertFalse(acknowledged.getProcessId() == pidB && acknowledged.isCancelRequested());
      assertEquals(ProcessStatus.RUNNING, derby.process(pidB).getStatus());
      assertEquals(0L, derby.process(pidB).getStateVersion());
      // A stale 009 writer must not overwrite the committed cancellation.
      derby.write(
          TableProcessMapper.class,
          mapper ->
              assertEquals(
                  0,
                  mapper.updateProcessIfVersion(
                      tableId,
                      pidA,
                      "A",
                      ProcessStatus.RUNNING,
                      "running",
                      0,
                      0,
                      null,
                      Map.of(),
                      Map.of(),
                      original.getStateVersion())));
    }

    AtomicBoolean stopA = new AtomicBoolean();
    AtomicBoolean completeB = new AtomicBoolean();
    Set<String> resumed = ConcurrentHashMap.newKeySet();
    when(engine.getStatusInfo(any()))
        .thenAnswer(
            call -> {
              String job = call.getArgument(0);
              resumed.add(job);
              if ("A".equals(job)) {
                return ProcessStatusInfo.of(
                    stopA.get() ? ProcessStatus.KILLED : ProcessStatus.CANCELING);
              }
              return ProcessStatusInfo.of(
                  completeB.get() ? ProcessStatus.SUCCESS : ProcessStatus.RUNNING);
            });
    try (Recovery restarted = new Recovery()) {
      restarted.start();
      await(() -> resumed.containsAll(List.of("A", "B")));
      assertTrue(checkpoint().isLegacyRecoveryBarrierActive());
      assertEquals(ProcessStatus.CANCELING, derby.process(pidA).getStatus());
      stopA.set(true);
      await(() -> restarted.tracker.trackedCount() == 1);
      assertEquals(ProcessStatus.KILLED, derby.process(pidA).getStatus());
      assertTrue(checkpoint().isLegacyRecoveryBarrierActive());
      assertTrue(restarted.tracker.isTracked(tableId, pidB));
      assertEquals(ProcessStatus.RUNNING, derby.process(pidB).getStatus());
      assertEquals(0L, derby.process(pidB).getStateVersion());
      completeB.set(true);
      await(() -> restarted.tracker.trackedCount() == 0);
      assertEquals(ProcessStatus.SUCCESS, derby.process(pidB).getStatus());
      assertIdle();
    }
    verify(engine, atLeastOnce()).tryCancelTableProcess(any(), eq("A"));
    verify(engine, never()).tryCancelTableProcess(any(), eq("B"));
  }

  @Test
  void emptyLegacyIdentifierWithoutEvidenceStaysOnHoldAfterRestart() throws Exception {
    save(LifecycleCheckpoint.initial(envelope()));
    remote(21, "", ProcessStatus.PENDING);
    assertEquals(
        ProcessChannelResolver.Outcome.UNKNOWN_SUBMIT_HOLD,
        ProcessChannelResolver.resolve(
                derby.process(21), id.getFormat(), ProcessRecoveryEvidence.none())
            .getOutcome());
    for (int boot = 0; boot < 2; boot++) {
      try (Recovery recovery = new Recovery()) {
        recovery.start();
        await(() -> recovery.metrics.getRemoteUnknownProcesses() == 1);
        recovery.step();
        LifecycleCheckpoint held = checkpoint();
        assertEquals(21L, held.getProcessId());
        assertEquals(ControlPhase.EXECUTING, held.getPhase());
        assertEquals(ProcessRecoveryEvidence.UNKNOWN_SUBMIT_HOLD, held.getRemoteSubmitState());
        assertNull(held.getSubmitIntentKey());
        assertEquals("unknown_submit_hold", derby.process(21).getProcessStage());
        assertNull(derby.process(21).normalizedExternalProcessIdentifier());
        assertTrue(recovery.tracker.isTracked(tableId, 21));
      }
    }
    verify(engine, never()).probeSubmitIntent(any());
    verify(engine, never()).getStatusInfo(any());
  }

  @Test
  void onlyTheDispatchingOwnerMayProbeEvenWhenAnOlderEmptyPidComesFirst() throws Exception {
    remote(31, "", ProcessStatus.PENDING);
    remote(32, "", ProcessStatus.PENDING);
    String intent = ProcessRecoveryEvidence.intentKey(tableId, 32, 0);
    LifecycleCheckpoint dispatching =
        TableTransitions.recoveredCursor(
                LifecycleCheckpoint.initial(envelope()),
                ControlPhase.EXECUTING,
                32,
                ActionDescriptor.builder(
                        TableActionClass.RECLAIM_STORAGE, ACTION, ActionUrgency.NORMAL_MAINTENANCE)
                    .build(),
                TableVersionStamp.empty(),
                ExecutionMode.EXTERNAL_ASYNC_ENGINE)
            .withRemoteSubmission(intent, ProcessRecoveryEvidence.DISPATCHING, 0);
    save(dispatching);
    ProcessRecoveryEvidence evidence = checkpoint().toRecoveryEvidence(0);
    assertEquals(
        ProcessChannelResolver.Outcome.UNKNOWN_SUBMIT_HOLD,
        ProcessChannelResolver.resolve(derby.process(31), id.getFormat(), evidence).getOutcome());
    assertEquals(
        ProcessChannelResolver.Outcome.PROBE_OR_RECOVER_DISPATCHING,
        ProcessChannelResolver.resolve(derby.process(32), id.getFormat(), evidence).getOutcome());
    when(engine.submitRecoveryCapability()).thenReturn(SubmitRecoveryCapability.LOOKUP);
    when(engine.probeSubmitIntent(intent)).thenReturn(SubmitProbeResult.found("found-32"));
    AtomicBoolean finish = new AtomicBoolean();
    when(engine.getStatusInfo("found-32"))
        .thenAnswer(
            call ->
                ProcessStatusInfo.of(finish.get() ? ProcessStatus.SUCCESS : ProcessStatus.RUNNING));
    try (Recovery recovery = new Recovery()) {
      recovery.start();
      await(
          () ->
              recovery.metrics.getRemoteUnknownProcesses() == 1
                  && derby.process(32).getStatus() == ProcessStatus.RUNNING);
      assertEquals(32L, checkpoint().getProcessId());
      assertEquals(intent, checkpoint().getSubmitIntentKey());
      assertEquals(ProcessRecoveryEvidence.TRACKING, checkpoint().getRemoteSubmitState());
      assertEquals("found-32", derby.process(32).normalizedExternalProcessIdentifier());
      assertEquals("unknown_submit_hold", derby.process(31).getProcessStage());
      assertNull(derby.process(31).normalizedExternalProcessIdentifier());
      finish.set(true);
      await(() -> recovery.tracker.trackedCount() == 1);
      assertEquals(ProcessStatus.SUCCESS, derby.process(32).getStatus());
      assertTrue(checkpoint().isLegacyRecoveryBarrierActive());
      assertTrue(recovery.tracker.isTracked(tableId, 31));
      verify(engine).probeSubmitIntent(intent);
      verify(engine).probeSubmitIntent(any());
    }
  }

  @Test
  void disabledYamlPluginCompletesLegacyJobThroughTrackingOnly(@TempDir Path directory)
      throws Exception {
    Path yaml = directory.resolve(FormatLifecyclePluginManager.CONFIG_FILE_NAME);
    Files.writeString(yaml, "lifecycle-plugins:\n  - name: iceberg\n    enabled: false\n");
    when(plugin.name()).thenReturn("iceberg");
    when(plugin.supportedFormats()).thenReturn(Set.of(id.getFormat()));
    when(engine.getStatusInfo("legacy")).thenReturn(ProcessStatusInfo.of(ProcessStatus.SUCCESS));
    derby.write(
        TableProcessMapper.class,
        mapper ->
            mapper.insertProcess(
                tableId,
                41,
                "legacy",
                ProcessStatus.RUNNING,
                ACTION,
                "running",
                ENGINE,
                0,
                1L,
                Map.of(),
                Map.of("clean-orphans-trigger-time", "12345")));
    List<StateKey<?>> states = new ArrayList<>(DefaultTableRuntime.REQUIRED_STATES);
    states.add(DefaultTableRuntime.DEFAULT_PENDING_INPUT_KEY);
    DefaultTableRuntimeStore store =
        new DefaultTableRuntimeStore(
            id,
            derby.read(TableRuntimeMapper.class, mapper -> mapper.selectRuntime(tableId)),
            states,
            List.of());
    DefaultTableRuntime runtime = new DefaultTableRuntime(store, () -> derby.table(id));
    store.setTableRuntime(runtime);
    try (FormatLifecyclePluginManager manager =
        new FormatLifecyclePluginManager(yaml, List.of(plugin))) {
      manager.initialize();
      assertFalse(manager.getPluginConfiguration("iceberg").orElseThrow().isEnabled());
      assertFalse(manager.isFormatEnabled(id.getFormat()));
      try (OptimizingControlPlaneRuntime plane =
          new OptimizingControlPlaneRuntime(
              new Configurations(),
              manager.pluginsByFormat(),
              ignored -> true,
              new TaskTimeoutReaper(1000L, 1000L))) {
        plane.bindEngines(name -> ENGINE.equals(name) ? engine : null);
        assertTrue(plane.shouldManageRuntime(runtime));
        plane.attachAndRecover(runtime, null);
        assertTrue(plane.externalTracker().nudge(tableId, 41));
        await(() -> plane.externalTracker().trackedCount() == 0);
        assertEquals(ProcessStatus.SUCCESS, derby.process(41).getStatus());
        assertEquals(12345L, store.getState(TableCleanupState.KEY).getLastOrphanFilesCleanTime());
        assertIdle();
        assertFalse(plane.shouldManageRuntime(runtime));
      }
    }
    verify(plugin, never()).open(any());
    verify(plugin, never()).recoverExternalAction(any(), any());
    verify(plugin, never()).plan(any());
    verify(engine).getStatusInfo("legacy");
  }

  @Test
  void pinAloneIsNeitherAnOwnershipGrantNorEvidenceOfTermination() throws Exception {
    save(LifecycleCheckpoint.initial(envelope()));
    VersionPin pin = VersionPin.of(51L, TableActionClass.REWRITE_DATA, 123L, 10L, 20L);
    new VersionPinStore().addPin(tableId, pin, EPOCH);
    for (int boot = 0; boot < 2; boot++) {
      try (Recovery recovery = new Recovery()) {
        recovery.start();
        assertIdle();
        assertNull(derby.process(51));
        assertTrue(new ActionLaneStore().loadOrGetActiveLanes(tableId).isEmpty());
        assertEquals(List.of(pin), new VersionPinStore().loadOrGetActivePins(tableId));
        assertEquals(0, recovery.tracker.trackedCount());
      }
    }
  }

  private void remote(long pid, String job, ProcessStatus status) {
    derby.write(TableProcessMapper.class, mapper -> insert(mapper, pid, ENGINE, job, status));
  }

  private void insert(
      TableProcessMapper mapper,
      long pid,
      String executionEngine,
      String job,
      ProcessStatus status) {
    mapper.insertProcess(
        tableId, pid, job, status, ACTION, "running", executionEngine, 0, 1L, Map.of(), Map.of());
  }

  private TableControlEnvelope envelope() {
    TableControlEnvelope envelope = new TableControlEnvelope(tableId, (byte) 1);
    envelope.setShardEpoch(EPOCH);
    return envelope;
  }

  private void save(LifecycleCheckpoint checkpoint) {
    derby.write(
        TableRuntimeMapper.class,
        mapper -> mapper.saveState(tableId, TableTransitions.STATE_KEY, checkpoint.encode()));
  }

  private LifecycleCheckpoint checkpoint() {
    return LifecycleCheckpoint.decode(
        derby.read(
            TableRuntimeMapper.class,
            mapper -> mapper.getState(tableId, TableTransitions.STATE_KEY)));
  }

  private void assertIdle() {
    LifecycleCheckpoint current = checkpoint();
    assertEquals(ControlPhase.IDLE, current.getPhase());
    assertEquals(0L, current.getProcessId());
    assertFalse(current.isLegacyRecoveryBarrierActive());
  }

  private static void await(BooleanSupplier condition) throws InterruptedException {
    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
    while (!condition.getAsBoolean()) {
      assertTrue(System.nanoTime() < deadline, "Timed out waiting for lifecycle recovery");
      Thread.sleep(10);
    }
  }

  /** Recreate all volatile recovery state on each boot. Only Derby and the engine survive. */
  private final class Recovery implements AutoCloseable {
    private final BoundedAsyncStagePools pools = new BoundedAsyncStagePools(1, 1, 4, 256, 1, 256);
    private final LifecycleMetrics metrics = new LifecycleMetrics();
    private final AsyncExternalActionTracker tracker =
        spy(
            new AsyncExternalActionTracker(
                pools,
                50,
                1000,
                System::nanoTime,
                new long[] {10, 20},
                System::currentTimeMillis,
                metrics));
    private final TableLifecycleController controller;

    private Recovery() {
      TableRuntime runtime = mock(TableRuntime.class);
      when(runtime.getTableIdentifier()).thenReturn(id);
      when(runtime.getFormat()).thenReturn(TableFormat.ICEBERG);
      TableTransitions transitions =
          new TableTransitions(
                  new VersionPinStore(),
                  new ActionLaneStore(),
                  new CommitReceiptStore(),
                  new ReadyProcessRing(),
                  tracker,
                  pools,
                  name -> ENGINE.equals(name) ? engine : null,
                  TimeUnit.SECONDS.toNanos(30))
              .enableUnifiedMaintenance(null, metrics, new Configurations());
      controller =
          new TableLifecycleController(
              envelope(),
              runtime,
              plugin,
              () -> derby.table(id),
              () -> EPOCH,
              () -> true,
              ignored -> {},
              transitions);
    }

    private void start() {
      assertEquals(0L, controller.recoverAtStartup());
    }

    // The first call dispatches one stage. The second consumes its result, including failures.
    private void step() throws InterruptedException {
      assertTrue(controller.reconcile().isRight());
      await(() -> !controller.isTransitionActive());
      Either<ControlFailure, ReconcileResult> result = controller.reconcile();
      assertTrue(result.isRight(), () -> String.valueOf(result.getLeft().getCause()));
    }

    @Override
    public void close() {
      tracker.close();
      pools.close();
      metrics.close();
    }
  }
}
