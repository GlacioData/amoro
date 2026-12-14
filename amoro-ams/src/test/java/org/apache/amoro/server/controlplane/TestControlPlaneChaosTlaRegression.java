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
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import org.apache.amoro.Action;
import org.apache.amoro.AmoroTable;
import org.apache.amoro.ServerTableIdentifier;
import org.apache.amoro.TableFormat;
import org.apache.amoro.TableRuntime;
import org.apache.amoro.api.BlockableOperation;
import org.apache.amoro.api.OptimizerRegisterInfo;
import org.apache.amoro.api.OptimizingTaskId;
import org.apache.amoro.client.AmsServerInfo;
import org.apache.amoro.config.Configurations;
import org.apache.amoro.controlplane.spi.ActionConflictPolicy;
import org.apache.amoro.controlplane.spi.ActionDescriptor;
import org.apache.amoro.controlplane.spi.ActionPlanContext;
import org.apache.amoro.controlplane.spi.ActionUrgency;
import org.apache.amoro.controlplane.spi.CapabilityTag;
import org.apache.amoro.controlplane.spi.CommitPublicationProbe;
import org.apache.amoro.controlplane.spi.CommitPublicationProbe.ProbeOutcome;
import org.apache.amoro.controlplane.spi.CommitReceipt;
import org.apache.amoro.controlplane.spi.FormatLifecyclePlugin;
import org.apache.amoro.controlplane.spi.TableActionClass;
import org.apache.amoro.controlplane.spi.TableActionEvaluation;
import org.apache.amoro.controlplane.spi.TableActionPlan;
import org.apache.amoro.controlplane.spi.TableVersionStamp;
import org.apache.amoro.controlplane.spi.VersionPin;
import org.apache.amoro.exception.PersistenceException;
import org.apache.amoro.exception.RuntimeStateConflictException;
import org.apache.amoro.optimizing.RewriteFilesInput;
import org.apache.amoro.optimizing.RewriteFilesOutput;
import org.apache.amoro.optimizing.RewriteStageTask;
import org.apache.amoro.process.ExecuteEngine;
import org.apache.amoro.process.ProcessEvent;
import org.apache.amoro.process.ProcessStatus;
import org.apache.amoro.process.ProcessStatusInfo;
import org.apache.amoro.process.TableProcess;
import org.apache.amoro.resource.Resource;
import org.apache.amoro.resource.ResourceGroup;
import org.apache.amoro.resource.ResourceType;
import org.apache.amoro.server.AmoroManagementConf;
import org.apache.amoro.server.BucketAssignStore;
import org.apache.amoro.server.DefaultOptimizingService;
import org.apache.amoro.server.catalog.CatalogManager;
import org.apache.amoro.server.controlplane.commit.FencedCommitCoordinator;
import org.apache.amoro.server.controlplane.commit.FencedCommitCoordinator.CommitOutcome;
import org.apache.amoro.server.controlplane.dispatch.ReadyProcessRing;
import org.apache.amoro.server.controlplane.envelope.ControlPhase;
import org.apache.amoro.server.controlplane.envelope.TableControlEnvelope;
import org.apache.amoro.server.controlplane.persistence.ActionLaneStore;
import org.apache.amoro.server.controlplane.persistence.CommitReceiptStore;
import org.apache.amoro.server.controlplane.persistence.VersionPinStore;
import org.apache.amoro.server.controlplane.persistence.VersionedTableControlStore;
import org.apache.amoro.server.controlplane.reconcile.ActionArbiter;
import org.apache.amoro.server.controlplane.reconcile.TableLifecycleController;
import org.apache.amoro.server.controlplane.reconcile.TableTransitions;
import org.apache.amoro.server.controlplane.scheduler.AsyncExternalActionTracker;
import org.apache.amoro.server.controlplane.scheduler.BoundedAsyncStagePools;
import org.apache.amoro.server.controlplane.scheduler.SingleFlightMailBoxScheduler;
import org.apache.amoro.server.controlplane.sharding.EpochShardCoordinator;
import org.apache.amoro.server.ha.DataBaseHighAvailabilityContainer;
import org.apache.amoro.server.ha.HighAvailabilityContainer;
import org.apache.amoro.server.optimizing.OptimizingProcess;
import org.apache.amoro.server.optimizing.TaskRuntime;
import org.apache.amoro.server.persistence.TableRuntimeMeta;
import org.apache.amoro.server.persistence.mapper.BucketAssignMapper;
import org.apache.amoro.server.persistence.mapper.HaLeaseMapper;
import org.apache.amoro.server.persistence.mapper.OptimizerMapper;
import org.apache.amoro.server.persistence.mapper.OptimizingProcessMapper;
import org.apache.amoro.server.persistence.mapper.ResourceMapper;
import org.apache.amoro.server.persistence.mapper.TableBlockerMapper;
import org.apache.amoro.server.persistence.mapper.TableRuntimeMapper;
import org.apache.amoro.server.process.DefaultTableProcessStore;
import org.apache.amoro.server.resource.DefaultOptimizerManager;
import org.apache.amoro.server.resource.OptimizerInstance;
import org.apache.amoro.server.resource.TwoPhaseResourceManager;
import org.apache.amoro.server.table.DefaultTableManager;
import org.apache.amoro.server.table.DefaultTableRuntime;
import org.apache.amoro.server.table.DefaultTableRuntimeStore;
import org.apache.amoro.server.table.DefaultTableService;
import org.apache.amoro.server.table.TableService;
import org.apache.amoro.server.table.blocker.TableBlocker;
import org.apache.amoro.table.TableRuntimeFactory;
import org.apache.amoro.utils.SerializationUtil;
import org.apache.iceberg.ContentFile;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DeleteFile;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import java.lang.reflect.Constructor;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.time.Duration;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.LockSupport;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.BooleanSupplier;

/** Fault injections for the counterexamples in control-plane-model-and-tla.md. */
class TestControlPlaneChaosTlaRegression {
  private static final AtomicLong IDS = new AtomicLong(460_000L);
  private static final long EPOCH = 1;
  private static final String GROUP = "chaos-group";
  private static final Action ACTION = Action.register("chaos-maintenance");
  private static final ActionDescriptor REWRITE =
      ActionDescriptor.builder(TableActionClass.REWRITE_DATA, "rewrite-data", ActionUrgency.REWRITE)
          .build();
  private static final CommitPublicationProbe UNCERTAIN = CommitPublicationProbe.unsupported();

  private final ControlPlaneDerbyFixture derby = new ControlPlaneDerbyFixture();

  @BeforeAll
  static void setUpDerby() {
    ControlPlaneDerbyFixture.clearAll();
  }

  @AfterAll
  static void cleanUpDerby() {
    ControlPlaneDerbyFixture.clearAll();
  }

  @Test
  void testTla01_cancelSealsBeforeLateCommitCanPublish() {
    Attempt attempt = attempt("tla01");
    AtomicInteger writes = new AtomicInteger();
    FencedCommitCoordinator coordinator = coordinator(new VersionPinStore());
    assertEquals(
        CommitOutcome.SEALED_ABORTED,
        coordinator.commit(
            attempt.tableId(),
            attempt.pid,
            EPOCH,
            attempt.token(),
            attempt.table(),
            () -> true,
            writes::incrementAndGet,
            UNCERTAIN));
    assertEquals(CommitReceipt.State.SEALED, attempt.receipt().getState());
    assertTrue(transit(attempt.store(), ProcessStatus.CANCELED, ProcessEvent.CANCEL_REQUESTED));
    assertEquals(
        CommitOutcome.SEALED_ABORTED,
        coordinator.commit(
            attempt.tableId(),
            attempt.pid,
            EPOCH,
            attempt.token(),
            attempt.table(),
            () -> false,
            writes::incrementAndGet,
            UNCERTAIN));
    assertEquals(0, writes.get());
    assertEquals(ProcessStatus.CANCELED, derby.process(attempt.pid).getStatus());
  }

  @Test
  void testTla02_outerRollbackNeverPublishesRuntimeProjection() {
    Attempt attempt = attempt("tla02");
    TableRuntimeMeta meta = runtimeMeta(attempt.tableId());
    long initialVersion = meta.getStateVersion();
    AtomicLong memoryVersion = new AtomicLong(initialVersion);
    meta.setGroupName(GROUP);
    VersionedTableControlStore store = new VersionedTableControlStore();
    assertThrows(
        PersistenceException.class,
        () ->
            derby.transaction(
                () -> {
                  store.updateRuntimeCas(
                      meta, EPOCH, initialVersion, () -> memoryVersion.incrementAndGet());
                  assertEquals(GROUP, runtimeMeta(attempt.tableId()).getGroupName());
                  assertEquals(initialVersion, memoryVersion.get());
                  throw new IllegalStateException("Injected failure in outer JDBC transaction");
                }));
    assertEquals("group", runtimeMeta(attempt.tableId()).getGroupName());
    assertEquals(initialVersion, runtimeMeta(attempt.tableId()).getStateVersion());
    assertEquals(initialVersion, memoryVersion.get());
    store.updateRuntimeCas(meta, EPOCH, initialVersion, () -> memoryVersion.incrementAndGet());
    assertEquals(runtimeMeta(attempt.tableId()).getStateVersion(), memoryVersion.get());
  }

  @Test
  void testTla03_finalizeRollbackCannotLeavePartiallySuccessfulProcess() {
    Attempt attempt = attempt("tla03");
    AtomicInteger lakeWrites = new AtomicInteger();
    FencedCommitCoordinator failedFinalizer =
        coordinator(
            new VersionPinStore() {
              @Override
              public void removePin(long tableId, long pid, Long epoch) {
                if (tableId == attempt.tableId()) {
                  throw new IllegalStateException("Injected failure after process terminal update");
                }
                super.removePin(tableId, pid, epoch);
              }
            });
    assertThrows(
        IllegalStateException.class,
        () ->
            failedFinalizer.commit(
                attempt.tableId(),
                attempt.pid,
                EPOCH,
                attempt.token(),
                attempt.table(),
                () -> false,
                lakeWrites::incrementAndGet,
                UNCERTAIN));
    assertEquals(1, lakeWrites.get());
    assertEquals(ProcessStatus.RUNNING, derby.process(attempt.pid).getStatus());
    assertEquals(0L, derby.process(attempt.pid).getFinishTime());
    assertEquals(CommitReceipt.State.IN_FLIGHT, attempt.receipt().getState());
    assertEquals(1, attempt.pins().size());
    assertEquals(
        CommitOutcome.RECONCILED_PUBLISHED,
        coordinator(new VersionPinStore())
            .reconcileInFlightCommit(
                attempt.tableId(),
                attempt.pid,
                EPOCH,
                attempt.table(),
                (table, receipt) -> ProbeOutcome.PUBLISHED));
    assertEquals(1, lakeWrites.get());
    attempt.assertFinalized(ProcessStatus.SUCCESS);
  }

  @Test
  void testTla04_failedScheduleTransactionKeepsPlannedTaskDispatchable() {
    Attempt attempt = attempt("tla04");
    ReadyProcessRing ring = new ReadyProcessRing();
    RewriteStageTask descriptor =
        new RewriteStageTask(attempt.tableId(), "", null, Collections.emptyMap());
    TaskRuntime<RewriteStageTask> task =
        new TaskRuntime<>(new OptimizingTaskId(attempt.pid, 1), descriptor);
    derby.write(
        OptimizingProcessMapper.class,
        mapper -> mapper.insertTaskRuntimes(Collections.singletonList(task)));
    ring.registerProcess(
        attempt.tableId(),
        attempt.pid,
        EPOCH,
        GROUP,
        ActionUrgency.REWRITE,
        1,
        Collections.singletonMap(CapabilityTag.CPU_GENERAL, Collections.singletonList(task)));
    assertThrows(
        PersistenceException.class,
        () ->
            ring.pollTask(
                GROUP,
                null,
                "opt",
                0,
                (entry, planned, token, thread) -> {
                  derby.transaction(
                      () -> {
                        schedule(attempt, token, thread);
                        throw new IllegalStateException("Injected failure after schedule CAS");
                      });
                  return true;
                }));
    assertEquals(1, ring.readyTaskCount());
    assertEquals(TaskRuntime.Status.PLANNED, taskStatus(attempt));
    assertSame(
        task,
        ring.pollTask(
            GROUP,
            null,
            "opt",
            0,
            (entry, planned, token, thread) -> {
              assertEquals(1, ring.readyTaskCount());
              schedule(attempt, token, thread);
              assertEquals(TaskRuntime.Status.SCHEDULED, taskStatus(attempt));
              return true;
            }));
    assertEquals(0, ring.readyTaskCount());
  }

  @Test
  void testTla05_nonConflictingBlockersChainAndLateOptimizeLeaseFencesCommit() {
    Attempt attempt = attempt("tla05");
    DefaultTableManager manager =
        new DefaultTableManager(new Configurations(), mock(CatalogManager.class));
    manager.block(
        attempt.id.getIdentifier().buildTableIdentifier(),
        Collections.singletonList(BlockableOperation.BATCH_WRITE),
        Collections.emptyMap());
    assertEquals(
        ActionArbiter.RejectionReason.NONE,
        arbiter()
            .rejectionReason(
                REWRITE,
                Collections.emptyList(),
                blockers(attempt),
                Collections.emptyList(),
                System.currentTimeMillis()));
    manager.block(
        attempt.id.getIdentifier().buildTableIdentifier(),
        Collections.singletonList(BlockableOperation.OPTIMIZE),
        Collections.emptyMap());
    List<TableBlocker> blockers = blockers(attempt);
    assertEquals(2, blockers.size());
    blockers.sort(java.util.Comparator.comparingLong(TableBlocker::getBlockerId));
    assertEquals(-1L, blockers.get(0).getPrevBlockerId());
    assertEquals(blockers.get(0).getBlockerId(), blockers.get(1).getPrevBlockerId());
    assertEquals(
        ActionArbiter.RejectionReason.BLOCKED_BY_LEASE,
        arbiter()
            .rejectionReason(
                REWRITE,
                Collections.emptyList(),
                blockers,
                Collections.emptyList(),
                System.currentTimeMillis()));
    assertEquals(
        CommitOutcome.SEALED_ABORTED,
        coordinator(new VersionPinStore())
            .commit(
                attempt.tableId(),
                attempt.pid,
                EPOCH,
                attempt.token(),
                attempt.table(),
                () -> false,
                () -> {
                  throw new AssertionError("OPTIMIZE lease was bypassed");
                },
                UNCERTAIN));
    assertEquals(CommitReceipt.State.SEALED, attempt.receipt().getState());
  }

  @Test
  void testTla06_unknownOwnershipRetriesDurablePlanningAndConverges() {
    ServerTableIdentifier id = derby.createTable("tla06", EPOCH);
    long tableId = id.getId();
    long processId = IDS.incrementAndGet();
    TableVersionStamp version = TableVersionStamp.singleDomain(41, 100);
    TableControlEnvelope envelope = new TableControlEnvelope(tableId, (byte) 1);
    envelope.setShardEpoch(EPOCH);
    envelope.setGroupName(GROUP);
    envelope.observeVersions(41, -1);
    TableRuntime runtime = mock(TableRuntime.class);
    when(runtime.getTableIdentifier()).thenReturn(id);
    when(runtime.getFormat()).thenReturn(TableFormat.ICEBERG);
    AmoroTable<?> target = derby.table(id);
    VersionPinStore pins = new VersionPinStore();
    ActionLaneStore lanes = new ActionLaneStore();
    CommitReceiptStore receipts = new CommitReceiptStore();
    ReadyProcessRing ring = new ReadyProcessRing();

    AtomicBoolean failPlanningRead = new AtomicBoolean(true);
    AtomicInteger plans = new AtomicInteger();
    AtomicInteger commits = new AtomicInteger();
    FormatLifecyclePlugin plugin = mock(FormatLifecyclePlugin.class);
    when(plugin.supportedActionClasses(TableFormat.ICEBERG))
        .thenReturn(Collections.singleton(TableActionClass.REWRITE_DATA));
    when(plugin.conflictPolicy(TableFormat.ICEBERG)).thenCallRealMethod();
    when(plugin.publicationProbe(TableFormat.ICEBERG)).thenCallRealMethod();
    when(plugin.evaluateAll(any()))
        .thenReturn(
            Collections.singletonList(TableActionEvaluation.necessary(REWRITE, version, version)));
    when(plugin.plan(any()))
        .thenAnswer(
            call -> {
              ActionPlanContext context = call.getArgument(0);
              plans.incrementAndGet();
              RewriteFilesInput input =
                  new RewriteFilesInput(
                      new DataFile[0],
                      new DataFile[0],
                      new ContentFile<?>[0],
                      new ContentFile<?>[0],
                      null);
              return TableActionPlan.optimizerTasks(
                  context.getDescriptor(),
                  context.getExpectedPinnedVersion(),
                  context.getProcessId(),
                  true,
                  Collections.singletonList(
                      new RewriteStageTask(tableId, "", input, Collections.emptyMap())),
                  Collections.emptyMap(),
                  Collections.emptyMap(),
                  0);
            });
    when(plugin.createCommitter(any())).thenReturn(Optional.of(commits::incrementAndGet));

    AtomicLong clock = new AtomicLong();
    long backoff = TimeUnit.SECONDS.toNanos(1);
    AtomicReference<TableLifecycleController> controller = new AtomicReference<>();
    try (BoundedAsyncStagePools pools = pools();
        AsyncExternalActionTracker external = tracker(pools);
        SingleFlightMailBoxScheduler scheduler =
            new SingleFlightMailBoxScheduler(
                1,
                scheduled -> controller.get().reconcile(scheduled),
                clock::get,
                new long[] {backoff})) {
      TableTransitions transitions =
          new TableTransitions(
              pins,
              lanes,
              receipts,
              ring,
              external,
              pools,
              name -> null,
              () -> processId,
              TimeUnit.SECONDS.toNanos(45));
      controller.set(
          new TableLifecycleController(
              envelope,
              runtime,
              plugin,
              () -> target,
              () -> {
                if (envelope.getPhase() == ControlPhase.PLANNING
                    && failPlanningRead.getAndSet(false)) {
                  throw new IllegalStateException(
                      "Injected transient shard-ownership read failure");
                }
                return derby.read(
                    TableRuntimeMapper.class, mapper -> mapper.selectShardEpoch(tableId));
              },
              () -> false,
              scheduled -> scheduler.wakeUp(scheduled, 0),
              transitions));

      assertTrue(scheduler.register(envelope));
      assertTrue(scheduler.wakeUp(envelope, 0));
      await(() -> scheduler.totalTransientFailures() == 1 && scheduler.queuedCount() == 1);
      assertEquals(ControlPhase.PLANNING, envelope.getPhase());
      assertEquals(processId, envelope.getActiveProcessId());
      assertEquals(1, envelope.getConsecutiveFailures());
      assertFalse(envelope.isDetached());
      assertEquals(1, scheduler.envelopeCount());
      assertEquals(0, plans.get());
      assertNull(derby.process(processId));
      List<VersionPin> durablePins = new VersionPinStore().loadOrGetActivePins(tableId);
      assertEquals(1, durablePins.size());
      assertEquals(
          processId, new ActionLaneStore().loadOrGetActiveLanes(tableId).get(0).getProcessId());
      assertEquals(processId, durablePins.get(0).getProcessId());
      assertEquals(41, durablePins.get(0).getPinnedVersionId());

      long retryAt = envelope.getNextDesiredNanos();
      assertTrue(retryAt - clock.get() >= backoff);
      clock.set(retryAt);
      scheduler.signalTimeAdvanced();
      await(() -> ring.readyTaskCount() == 1);
      assertEquals(ControlPhase.EXECUTING, envelope.getPhase());
      assertEquals(1, plans.get());
      assertEquals(0, envelope.getConsecutiveFailures());

      TaskRuntime<?> task = ring.pollTask(GROUP, null, "tla06-opt", 0, transitions::scheduleTask);
      assertNotNull(task);
      assertEquals(processId, task.getProcessId());
      assertEquals(
          TaskRuntime.Status.SCHEDULED,
          derby
              .read(
                  OptimizingProcessMapper.class,
                  mapper ->
                      mapper.selectOptimizeTaskMeta(
                          tableId, processId, task.getTaskId().getTaskId()))
              .getStatus());
      RewriteFilesOutput output =
          new RewriteFilesOutput(new DataFile[0], new DeleteFile[0], Collections.emptyMap());
      task.getTaskDescriptor().setOutputBytes(SerializationUtil.simpleSerialize(output).array());
      task.setStatus(TaskRuntime.Status.SUCCESS);
      derby.write(OptimizingProcessMapper.class, mapper -> mapper.updateTaskRuntime(task));
      assertTrue(scheduler.wakeUp(envelope, 0));

      await(() -> envelope.getPhase() == ControlPhase.IDLE);
      assertEquals(41, envelope.getLastReconciledVersionId());
      assertFalse(envelope.isDetached());
      assertEquals(1, scheduler.envelopeCount());
      assertEquals(1, scheduler.totalTransientFailures());
      assertEquals(1, commits.get());
      assertEquals(ProcessStatus.SUCCESS, derby.process(processId).getStatus());
      assertTrue(derby.process(processId).getFinishTime() > 0);
      assertTrue(new VersionPinStore().loadOrGetActivePins(tableId).isEmpty());
      assertTrue(new ActionLaneStore().loadOrGetActiveLanes(tableId).isEmpty());
      assertFalse(new CommitReceiptStore().loadOrGetReceipt(tableId).isBound());
      assertEquals(0, ring.readyProcessCount());
    }
  }

  @Test
  void testTla07_restartResolvesPersistedInFlightWithNoSecondNativeWrite() {
    Attempt attempt = attempt("tla07");
    AtomicReference<String> published = new AtomicReference<>();
    assertThrows(
        InjectedCrash.class,
        () ->
            coordinator(new VersionPinStore())
                .commit(
                    attempt.tableId(),
                    attempt.pid,
                    EPOCH,
                    attempt.token(),
                    attempt.table(),
                    () -> false,
                    () -> {
                      published.set(attempt.token());
                      throw new InjectedCrash();
                    },
                    UNCERTAIN));
    assertEquals(
        CommitOutcome.RECONCILE_REQUIRED,
        coordinator(new VersionPinStore())
            .sealOnDrain(attempt.tableId(), attempt.pid, EPOCH, attempt.token()));
    assertEquals(
        CommitOutcome.RECONCILED_PUBLISHED,
        coordinator(new VersionPinStore())
            .reconcileInFlightCommit(
                attempt.tableId(),
                attempt.pid,
                EPOCH,
                attempt.table(),
                (table, receipt) ->
                    published.get().equals(receipt.getCommitToken())
                        ? ProbeOutcome.PUBLISHED
                        : ProbeOutcome.INDETERMINATE));
    attempt.assertFinalized(ProcessStatus.SUCCESS);
  }

  @Test
  void testTla08_emptyAssignmentUnloadsRuntimeAndRejectsStaleCommit() throws Exception {
    Attempt attempt = attempt("tla08");
    EpochShardCoordinator shards = new EpochShardCoordinator();
    derby.write(
        TableRuntimeMapper.class, mapper -> mapper.updateBucketIdIfNull(attempt.tableId(), "t08"));
    assertTrue(shards.transferBucket("tla08", "t08", null, "old:1261", 0));
    TableRuntime runtime = attempt.runtime();
    TableRuntimeFactory factory = mock(TableRuntimeFactory.class);
    TableRuntimeFactory.TableRuntimeCreator creator =
        mock(TableRuntimeFactory.TableRuntimeCreator.class);
    when(factory.accept(any(), any())).thenReturn(Optional.of(creator));
    when(creator.create(any())).thenReturn(runtime);
    AmsServerInfo local = new AmsServerInfo();
    local.setHost("old");
    local.setThriftBindPort(1261);
    HighAvailabilityContainer ha = mock(HighAvailabilityContainer.class);
    when(ha.getOptimizingServiceServerInfo()).thenReturn(local);
    BucketAssignStore assignments = mock(BucketAssignStore.class);
    AtomicReference<List<String>> assigned =
        new AtomicReference<>(Collections.singletonList("t08"));
    when(assignments.getAssignments(local)).thenAnswer(call -> assigned.get());
    Configurations config = new Configurations();
    config.set(AmoroManagementConf.HA_CLUSTER_NAME, "tla08");
    config.set(AmoroManagementConf.HA_USE_MASTER_SLAVE_MODE, true);
    config.set(AmoroManagementConf.HA_BUCKET_TABLE_SYNC_INTERVAL, Duration.ofHours(1));
    DefaultTableService service =
        new DefaultTableService(config, mock(CatalogManager.class), factory, ha, assignments);
    try {
      service.initialize();
      assertSame(runtime, service.getRuntime(attempt.tableId()));
      assertTrue(shards.transferBucket("tla08", "t08", "old:1261", "new:1261", EPOCH));
      assigned.set(Collections.emptyList());
      invoke(service, "syncBucketTables");
      assertNull(service.getRuntime(attempt.tableId()));
      assertEquals(2L, runtimeMeta(attempt.tableId()).getShardEpoch());
      assertThrows(
          RuntimeStateConflictException.class,
          () ->
              coordinator(new VersionPinStore())
                  .commit(
                      attempt.tableId(),
                      attempt.pid,
                      EPOCH,
                      attempt.token(),
                      attempt.table(),
                      () -> false,
                      () -> {
                        throw new AssertionError("Stale owner wrote to storage");
                      },
                      UNCERTAIN));
      verify(runtime, never()).dispose();
    } finally {
      service.dispose();
    }
  }

  @Test
  void testTla09_demotedNodeStillRefreshesWorkerHeartbeat() throws Exception {
    try (HaNode first = new HaNode("tla09", "first");
        HaNode second = new HaNode("tla09", "second")) {
      first.tick.run();
      expireLease("tla09");
      second.tick.run();
      assertTrue(second.container.hasLeadership());
      first.tick.run();
      assertFalse(first.container.hasLeadership());
      String node =
          first.container.getOptimizingServiceServerInfo().getHost()
              + ":"
              + first.container.getOptimizingServiceServerInfo().getThriftBindPort();
      derby.write(
          BucketAssignMapper.class, mapper -> mapper.updateNodeHeartbeat("tla09", node, 0L));
      first.tick.run();
      assertTrue(
          derby
                  .read(BucketAssignMapper.class, mapper -> mapper.selectByNode("tla09", node))
                  .getNodeHeartbeatTs()
              > 0);
      assertTrue(
          second
              .container
              .getAliveNodes()
              .contains(first.container.getOptimizingServiceServerInfo()));
    }
  }

  @Test
  void testTla10_promotionPreservesHealthyOptimizerAndCountsSlowProvisioning() throws Exception {
    Configurations config = new Configurations();
    config.set(AmoroManagementConf.OPTIMIZER_HB_TIMEOUT, Duration.ofSeconds(2));
    CatalogManager catalog = mock(CatalogManager.class);
    DefaultOptimizingService service =
        new DefaultOptimizingService(
            config,
            catalog,
            new DefaultOptimizerManager(config, catalog),
            mock(TableService.class),
            null,
            null,
            null,
            null,
            null);
    try {
      service.createResourceGroup(new ResourceGroup.Builder(GROUP, "chaos-container").build());
      OptimizerRegisterInfo registration = new OptimizerRegisterInfo();
      registration.setGroupName(GROUP).setThreadCount(1).setStartTime(System.currentTimeMillis());
      registration.setProperties(Collections.emptyMap());
      OptimizerInstance optimizer = new OptimizerInstance(registration, "chaos-container");
      derby.write(OptimizerMapper.class, mapper -> mapper.insertOptimizer(optimizer));
      Object keeper = field(service, "optimizerKeeper");
      invoke(keeper, "loadOptimizersFromDatabase");
      long latestTouch = System.currentTimeMillis() + 10_000;
      derby.write(
          OptimizerMapper.class,
          mapper ->
              mapper.updateTouchTimes(Collections.singletonMap(optimizer.getToken(), latestTouch)));
      invoke(keeper, "onBecomeLeader");
      OptimizerInstance cached =
          (OptimizerInstance)
              ((Map<?, ?>) field(service, "authOptimizers")).get(optimizer.getToken());
      assertNotNull(cached);
      assertEquals(latestTouch, cached.getTouchTime());
      service.touch(optimizer.getToken());
    } finally {
      service.dispose();
    }

    TwoPhaseResourceManager resources = new TwoPhaseResourceManager();
    Resource resource =
        new Resource.Builder("chaos-container", GROUP, ResourceType.OPTIMIZER)
            .setThreadCount(4)
            .build();
    long now = System.currentTimeMillis();
    resources.requestResource(
        resource,
        now,
        1000,
        requested -> assertEquals(4, resources.countEffectiveProvisioningThreads(GROUP, now)));
    assertEquals(4, resources.countEffectiveProvisioningThreads(GROUP, now + 999));
    AtomicInteger released = new AtomicInteger();
    resources.reapExpiredProvisioningResources(now + 1001, requested -> released.incrementAndGet());
    assertEquals(1, released.get());
    assertNull(
        derby.read(
            ResourceMapper.class, mapper -> mapper.selectResource(resource.getResourceId())));
  }

  @Test
  void testTla11_expiredLeaderCanAcquireLeaseAgain() throws Exception {
    try (HaNode node = new HaNode("tla11", "re-elect")) {
      node.tick.run();
      assertTrue(node.container.hasLeadership());
      expireLease("tla11");
      AtomicBoolean promotedWrite = new AtomicBoolean();
      node.container.runIfLeaseOwned(() -> promotedWrite.set(true));
      assertFalse(promotedWrite.get());
      node.tick.run();
      assertFalse(node.container.hasLeadership());
      node.tick.run();
      assertTrue(node.container.hasLeadership());
      node.container.runIfLeaseOwned(() -> promotedWrite.set(true));
      assertTrue(promotedWrite.get());
    }
  }

  @Test
  void testTla12_retryBudgetIsSeparateFromPersistedRetryCount() {
    Attempt attempt = attempt("tla12");
    DefaultTableProcessStore store =
        new DefaultTableProcessStore(attempt.runtime(), derby.process(attempt.pid), ACTION);
    assertTrue(transit(store, ProcessStatus.FAILED, ProcessEvent.COMPLETE_FAILED));
    for (int retry = 1; retry <= 2; retry++) {
      store = attempt.store();
      assertTrue(transit(store, ProcessStatus.PENDING, ProcessEvent.RETRY_REQUESTED));
      assertEquals(retry, derby.process(attempt.pid).getRetryNumber());
      assertTrue(transit(store, ProcessStatus.FAILED, ProcessEvent.COMPLETE_FAILED));
    }
    assertFalse(transit(attempt.store(), ProcessStatus.PENDING, ProcessEvent.RETRY_REQUESTED));
    assertEquals(2, derby.process(attempt.pid).getRetryNumber());
    assertEquals(ProcessStatus.FAILED, derby.process(attempt.pid).getStatus());
  }

  @Test
  void testTla13_unknownRemoteStatusKeepsTrackedJobAndNeverSubmitsAgain() throws Exception {
    Attempt attempt = attempt("tla13");
    TableProcess process = mock(TableProcess.class);
    ExecuteEngine engine = mock(ExecuteEngine.class);
    DefaultTableProcessStore store = externalStore(attempt, "spark-unknown");
    CountDownLatch unknowns = new CountDownLatch(2);
    CountDownLatch done = new CountDownLatch(1);
    AtomicBoolean completed = new AtomicBoolean();
    when(engine.getStatusInfo("spark-unknown"))
        .thenAnswer(
            call -> {
              if (completed.get()) {
                return ProcessStatusInfo.of(ProcessStatus.SUCCESS);
              }
              unknowns.countDown();
              return ProcessStatusInfo.of(ProcessStatus.UNKNOWN);
            });
    try (BoundedAsyncStagePools pools = pools();
        AsyncExternalActionTracker tracker = tracker(pools)) {
      assertTrue(
          tracker.adoptRecovered(
              attempt.tableId(),
              attempt.pid,
              process,
              store,
              engine,
              (id, pid, status) -> done.countDown()));
      assertTrue(unknowns.await(5, TimeUnit.SECONDS));
      assertTrue(tracker.isTracked(attempt.tableId(), attempt.pid));
      assertFalse(
          tracker.trackAndSubmit(
              attempt.tableId(),
              attempt.pid,
              process,
              store,
              engine,
              (id, pid, status) -> {
                throw new AssertionError("Duplicate external job");
              }));
      assertEquals(ProcessStatus.RUNNING, derby.process(attempt.pid).getStatus());
      completed.set(true);
      assertTrue(done.await(5, TimeUnit.SECONDS));
      assertEquals(ProcessStatus.SUCCESS, derby.process(attempt.pid).getStatus());
      verify(engine, never()).submitTableProcess(any(), any());
    }
  }

  @Test
  void testTla14_shardHandoffDetachesAndAdoptsTheSameExternalJob() throws Exception {
    Attempt attempt = attempt("tla14");
    EpochShardCoordinator shards = new EpochShardCoordinator();
    derby.write(
        TableRuntimeMapper.class, mapper -> mapper.updateBucketIdIfNull(attempt.tableId(), "t14"));
    assertTrue(shards.transferBucket("tla14", "t14", null, "old", 0));
    TableProcess process = mock(TableProcess.class);
    ExecuteEngine engine = mock(ExecuteEngine.class);
    CountDownLatch oldOwnerPolled = new CountDownLatch(1);
    CountDownLatch newOwnerCompleted = new CountDownLatch(1);
    AtomicBoolean complete = new AtomicBoolean();
    when(engine.getStatusInfo("flink-shared"))
        .thenAnswer(
            call -> {
              oldOwnerPolled.countDown();
              return ProcessStatusInfo.of(
                  complete.get() ? ProcessStatus.SUCCESS : ProcessStatus.RUNNING);
            });
    DefaultTableProcessStore initial = externalStore(attempt, "flink-shared");
    try (BoundedAsyncStagePools oldPools = pools();
        AsyncExternalActionTracker oldOwner = tracker(oldPools);
        BoundedAsyncStagePools newPools = pools();
        AsyncExternalActionTracker newOwner = tracker(newPools)) {
      assertTrue(
          oldOwner.adoptRecovered(
              attempt.tableId(),
              attempt.pid,
              process,
              initial,
              engine,
              (id, pid, result) -> {
                throw new AssertionError("Detached node completed shared job");
              }));
      assertTrue(oldOwnerPolled.await(5, TimeUnit.SECONDS));
      assertTrue(shards.transferBucket("tla14", "t14", "old", "new", EPOCH));
      oldOwner.detachTableWithoutCancel(attempt.tableId());
      assertFalse(oldOwner.isTracked(attempt.tableId(), attempt.pid));
      assertEquals("flink-shared", derby.process(attempt.pid).getExternalProcessIdentifier());
      assertTrue(shards.verifyNodeOwnsBucket("tla14", "t14", "new", 2));
      assertTrue(
          newOwner.adoptRecovered(
              attempt.tableId(),
              attempt.pid,
              process,
              attempt.store(),
              engine,
              (id, pid, result) -> newOwnerCompleted.countDown()));
      complete.set(true);
      assertTrue(newOwnerCompleted.await(5, TimeUnit.SECONDS));
      verify(engine, never()).tryCancelTableProcess(any(), any());
      verify(engine, never()).submitTableProcess(any(), any());
      assertEquals(ProcessStatus.SUCCESS, derby.process(attempt.pid).getStatus());
    }
  }

  @Test
  void testTla15_pinnedBaseSurvivesPlanningAndIndeterminateCommitUntilFinalization() {
    Attempt attempt = attempt("tla15");
    ActionDescriptor expiry =
        ActionDescriptor.builder(
                TableActionClass.EXPIRE_VERSIONS, "expire-versions", ActionUrgency.LOW_GC)
            .build();
    ActionDescriptor reclaim =
        ActionDescriptor.builder(
                TableActionClass.RECLAIM_STORAGE, "reclaim-storage", ActionUrgency.LOW_GC)
            .build();
    assertEquals(CommitReceipt.State.EMPTY, attempt.receipt().getState());
    assertTrue(arbiter().isBlockedByPins(expiry, attempt.pins()));
    assertTrue(arbiter().isBlockedByPins(reclaim, attempt.pins()));
    FencedCommitCoordinator coordinator = coordinator(new VersionPinStore());
    assertEquals(
        CommitOutcome.INDETERMINATE_RETRY,
        coordinator.commit(
            attempt.tableId(),
            attempt.pid,
            EPOCH,
            attempt.token(),
            attempt.table(),
            () -> false,
            () -> {
              throw new IllegalStateException("Storage outcome unknown");
            },
            UNCERTAIN));
    assertEquals(CommitReceipt.State.IN_FLIGHT, attempt.receipt().getState());
    assertEquals(41, attempt.pins().get(0).getPinnedVersionId());
    assertTrue(arbiter().isBlockedByPins(expiry, attempt.pins()));
    assertTrue(arbiter().isBlockedByPins(reclaim, attempt.pins()));
    assertEquals(
        CommitOutcome.RECONCILED_NOT_PUBLISHED,
        coordinator.reconcileInFlightCommit(
            attempt.tableId(),
            attempt.pid,
            EPOCH,
            attempt.table(),
            (table, receipt) -> ProbeOutcome.NOT_PUBLISHED));
    attempt.assertFinalized(ProcessStatus.FAILED);
    assertFalse(arbiter().isBlockedByPins(expiry, attempt.pins()));
    assertFalse(arbiter().isBlockedByPins(reclaim, attempt.pins()));
  }

  @Test
  void testAbbaDisposeLockOrdering() throws Exception {
    ServerTableIdentifier id = derby.createTable("tla-abba", EPOCH);
    DefaultTableRuntimeStore store =
        new DefaultTableRuntimeStore(
            id, runtimeMeta(id.getId()), Collections.emptyList(), Collections.emptyList());
    OptimizingProcess process = mock(OptimizingProcess.class);
    class RuntimeWithProcess extends DefaultTableRuntime {
      RuntimeWithProcess() {
        super(store, () -> derby.table(id));
        optimizingProcess = process;
      }
    }

    DefaultTableRuntime runtime = new RuntimeWithProcess();
    ReentrantLock processLock = new ReentrantLock();
    CountDownLatch processLocked = new CountDownLatch(1);
    CountDownLatch disposeAtProcess = new CountDownLatch(1);
    CountDownLatch acquiredRuntimeLock = new CountDownLatch(1);
    doAnswer(
            call -> {
              disposeAtProcess.countDown();
              assertTrue(
                  processLock.tryLock(5, TimeUnit.SECONDS),
                  "Dispose held the runtime lock while closing the process");
              processLock.unlock();
              return null;
            })
        .when(process)
        .close(false);
    ExecutorService actors =
        Executors.newFixedThreadPool(
            2,
            task -> {
              Thread thread = new Thread(task, "chaos-abba-actor");
              thread.setDaemon(true);
              return thread;
            });
    try {
      Future<?> completer =
          actors.submit(
              () -> {
                processLock.lock();
                try {
                  processLocked.countDown();
                  assertLatch(disposeAtProcess);
                  store.synchronizedInvoke(acquiredRuntimeLock::countDown);
                } finally {
                  processLock.unlock();
                }
              });
      assertTrue(processLocked.await(5, TimeUnit.SECONDS));
      Future<?> disposer = actors.submit(runtime::dispose);
      assertTrue(acquiredRuntimeLock.await(4, TimeUnit.SECONDS));
      completer.get(5, TimeUnit.SECONDS);
      disposer.get(5, TimeUnit.SECONDS);
      assertNull(runtimeMeta(id.getId()));
    } finally {
      actors.shutdownNow();
    }
  }

  private Attempt attempt(String name) {
    ServerTableIdentifier id = derby.createTable(name, EPOCH);
    long pid = IDS.incrementAndGet();
    derby.createRunningProcess(id.getId(), pid);
    new CommitReceiptStore().bindEmpty(id.getId(), CommitReceipt.empty(pid, EPOCH, 1), EPOCH);
    new VersionPinStore()
        .addPin(id.getId(), VersionPin.of(pid, TableActionClass.REWRITE_DATA, 41, 100, 1), EPOCH);
    return new Attempt(id, pid);
  }

  private FencedCommitCoordinator coordinator(VersionPinStore pins) {
    return new FencedCommitCoordinator(new CommitReceiptStore(), pins, new ActionLaneStore());
  }

  private TableRuntimeMeta runtimeMeta(long id) {
    return derby.read(TableRuntimeMapper.class, mapper -> mapper.selectRuntime(id));
  }

  private List<TableBlocker> blockers(Attempt attempt) {
    return derby.read(
        TableBlockerMapper.class,
        mapper ->
            mapper.selectBlockers(
                attempt.id.getCatalog(),
                attempt.id.getDatabase(),
                attempt.id.getTableName(),
                System.currentTimeMillis()));
  }

  private void schedule(Attempt attempt, String token, int thread) {
    derby.write(
        OptimizingProcessMapper.class,
        mapper ->
            assertEquals(
                1,
                mapper.scheduleTaskIfPlanned(
                    attempt.pid,
                    1,
                    token,
                    thread,
                    System.currentTimeMillis(),
                    Collections.emptyMap())));
  }

  private TaskRuntime.Status taskStatus(Attempt attempt) {
    return derby
        .read(
            OptimizingProcessMapper.class,
            mapper -> mapper.selectOptimizeTaskMeta(attempt.tableId(), attempt.pid, 1))
        .getStatus();
  }

  private void expireLease(String cluster) {
    derby.write(
        HaLeaseMapper.class,
        mapper ->
            mapper.releaseLease(
                cluster, "AMS", mapper.selectLease(cluster, "AMS").getNodeId(), 0L));
  }

  private static ActionArbiter arbiter() {
    return new ActionArbiter(ActionConflictPolicy.defaultBaseline());
  }

  private static BoundedAsyncStagePools pools() {
    return new BoundedAsyncStagePools(1, 1, 1, 16, 1, 16);
  }

  private static AsyncExternalActionTracker tracker(BoundedAsyncStagePools pools) {
    return new AsyncExternalActionTracker(
        pools, 10, 30_000, System::nanoTime, new long[] {10, 20, 40});
  }

  private static boolean transit(
      DefaultTableProcessStore store, ProcessStatus status, ProcessEvent event) {
    return store.tryTransitState(
        status,
        event,
        store.getExternalProcessIdentifier(),
        "injected",
        Collections.emptyMap(),
        Collections.emptyMap());
  }

  private static DefaultTableProcessStore externalStore(Attempt attempt, String job) {
    DefaultTableProcessStore store = attempt.store();
    store.begin().updateExternalProcessIdentifier(job).commit();
    return store;
  }

  private static void assertLatch(CountDownLatch latch) {
    try {
      assertTrue(latch.await(5, TimeUnit.SECONDS));
    } catch (InterruptedException interrupted) {
      Thread.currentThread().interrupt();
      throw new AssertionError(interrupted);
    }
  }

  private static void await(BooleanSupplier condition) {
    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
    while (!condition.getAsBoolean() && System.nanoTime() < deadline) {
      LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(1));
    }
    assertTrue(condition.getAsBoolean(), "Timed out waiting for chaos checkpoint");
  }

  private static Object field(Object target, String name) throws ReflectiveOperationException {
    Field field = target.getClass().getDeclaredField(name);
    field.setAccessible(true);
    return field.get(target);
  }

  private static void invoke(Object target, String name) throws ReflectiveOperationException {
    Method method = target.getClass().getDeclaredMethod(name);
    method.setAccessible(true);
    method.invoke(target);
  }

  private static final class HaNode implements AutoCloseable {
    private final DataBaseHighAvailabilityContainer container;
    private final Runnable tick;

    private HaNode(String cluster, String host) throws ReflectiveOperationException {
      Configurations config = new Configurations();
      config.set(AmoroManagementConf.HA_USE_MASTER_SLAVE_MODE, true);
      config.set(AmoroManagementConf.HA_CLUSTER_NAME, cluster);
      config.set(AmoroManagementConf.SERVER_EXPOSE_HOST, host);
      config.set(AmoroManagementConf.HA_LEASE_TTL, Duration.ofSeconds(60));
      ScheduledExecutorService timer = mock(ScheduledExecutorService.class);
      Constructor<DataBaseHighAvailabilityContainer> constructor =
          DataBaseHighAvailabilityContainer.class.getDeclaredConstructor(
              Configurations.class, ScheduledExecutorService.class);
      constructor.setAccessible(true);
      container = constructor.newInstance(config, timer);
      ArgumentCaptor<Runnable> runnable = ArgumentCaptor.forClass(Runnable.class);
      verify(timer)
          .scheduleAtFixedRate(runnable.capture(), anyLong(), anyLong(), eq(TimeUnit.SECONDS));
      tick = runnable.getValue();
    }

    @Override
    public void close() {
      container.close();
    }
  }

  private final class Attempt {
    private final ServerTableIdentifier id;
    private final long pid;

    private Attempt(ServerTableIdentifier id, long pid) {
      this.id = id;
      this.pid = pid;
    }

    private long tableId() {
      return id.getId();
    }

    private org.apache.amoro.AmoroTable<?> table() {
      return derby.table(id);
    }

    private TableRuntime runtime() {
      TableRuntime runtime = mock(TableRuntime.class);
      when(runtime.getTableIdentifier()).thenReturn(id);
      when(runtime.getFormat()).thenReturn(TableFormat.ICEBERG);
      return runtime;
    }

    private DefaultTableProcessStore store() {
      return new DefaultTableProcessStore(pid, runtime(), derby.process(pid), ACTION, 2);
    }

    private String token() {
      return CommitReceipt.defaultCommitToken(pid);
    }

    private CommitReceipt receipt() {
      return new CommitReceiptStore().loadOrGetReceipt(tableId());
    }

    private List<VersionPin> pins() {
      return new VersionPinStore().loadOrGetActivePins(tableId());
    }

    private void assertFinalized(ProcessStatus expected) {
      assertEquals(expected, derby.process(pid).getStatus());
      assertTrue(derby.process(pid).getFinishTime() > 0);
      assertTrue(pins().isEmpty());
      assertFalse(receipt().isBound());
    }
  }

  private static final class InjectedCrash extends VirtualMachineError {}
}
