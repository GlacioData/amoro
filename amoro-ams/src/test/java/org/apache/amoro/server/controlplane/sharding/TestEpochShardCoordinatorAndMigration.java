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

package org.apache.amoro.server.controlplane.sharding;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.same;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import org.apache.amoro.Action;
import org.apache.amoro.AmoroTable;
import org.apache.amoro.ServerTableIdentifier;
import org.apache.amoro.TableFormat;
import org.apache.amoro.TableRuntime;
import org.apache.amoro.api.OptimizingTaskId;
import org.apache.amoro.client.AmsServerInfo;
import org.apache.amoro.config.Configurations;
import org.apache.amoro.controlplane.spi.ActionDescriptor;
import org.apache.amoro.controlplane.spi.ActionUrgency;
import org.apache.amoro.controlplane.spi.ExecutionMode;
import org.apache.amoro.controlplane.spi.TableActionClass;
import org.apache.amoro.controlplane.spi.TableVersionStamp;
import org.apache.amoro.exception.PersistenceException;
import org.apache.amoro.formats.iceberg.controlplane.IcebergFormatLifecyclePlugin;
import org.apache.amoro.optimizing.TaskProperties;
import org.apache.amoro.process.ExecuteEngine;
import org.apache.amoro.process.ProcessEvent;
import org.apache.amoro.process.ProcessStatus;
import org.apache.amoro.process.ProcessStatusInfo;
import org.apache.amoro.process.StagedTaskDescriptor;
import org.apache.amoro.process.TableProcess;
import org.apache.amoro.server.AmoroManagementConf;
import org.apache.amoro.server.BucketAssignStore;
import org.apache.amoro.server.DefaultOptimizingService;
import org.apache.amoro.server.catalog.CatalogManager;
import org.apache.amoro.server.controlplane.dispatch.TaskTimeoutReaper;
import org.apache.amoro.server.controlplane.envelope.ControlPhase;
import org.apache.amoro.server.controlplane.envelope.TableControlEnvelope;
import org.apache.amoro.server.controlplane.reconcile.LifecycleCheckpoint;
import org.apache.amoro.server.controlplane.reconcile.TableTransitions;
import org.apache.amoro.server.controlplane.scheduler.AsyncExternalActionTracker;
import org.apache.amoro.server.controlplane.scheduler.AsyncExternalActionTracker.AttemptGuard;
import org.apache.amoro.server.controlplane.scheduler.AsyncExternalActionTracker.AttemptUpdate;
import org.apache.amoro.server.controlplane.scheduler.AsyncExternalActionTracker.FencedAttemptDelegate;
import org.apache.amoro.server.ha.HighAvailabilityContainer;
import org.apache.amoro.server.manager.FormatLifecyclePluginManager;
import org.apache.amoro.server.optimizing.OptimizingStatus;
import org.apache.amoro.server.optimizing.TaskRuntime;
import org.apache.amoro.server.persistence.PersistentBase;
import org.apache.amoro.server.persistence.SqlSessionFactoryProvider;
import org.apache.amoro.server.persistence.TableRuntimeMeta;
import org.apache.amoro.server.persistence.mapper.TableMetaMapper;
import org.apache.amoro.server.persistence.mapper.TableProcessMapper;
import org.apache.amoro.server.persistence.mapper.TableRuntimeMapper;
import org.apache.amoro.server.process.DefaultTableProcessStore;
import org.apache.amoro.server.process.ExecuteEngineManager;
import org.apache.amoro.server.process.TableProcessMeta;
import org.apache.amoro.server.resource.OptimizerManager;
import org.apache.amoro.server.table.DefaultTableRuntime;
import org.apache.amoro.server.table.DefaultTableRuntimeStore;
import org.apache.amoro.server.table.DefaultTableService;
import org.apache.amoro.server.table.DerbyPersistence;
import org.apache.amoro.server.table.RuntimeHandlerChain;
import org.apache.amoro.table.StateKey;
import org.apache.amoro.table.TableRuntimeFactory;
import org.apache.amoro.table.TableRuntimeStore;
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
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;

class TestEpochShardCoordinatorAndMigration extends PersistentBase {
  private static final String CLUSTER = "pr05-shards";
  private static final Database DATABASE = new Database();
  private static final ThreadLocal<Runnable> AFTER_RUNTIME_PAGE = new ThreadLocal<>();

  @BeforeAll
  static void observeRuntimePageReads() {
    DATABASE.clear();
    SqlSessionFactoryProvider.getInstance()
        .get()
        .getConfiguration()
        .addInterceptor(new RuntimePageProbe());
  }

  @AfterEach
  void clearDatabase() {
    AFTER_RUNTIME_PAGE.remove();
    DATABASE.clear();
  }

  @Test
  void advancesPastTheFirstPageAndRejectsStaleOwnerAndEpoch() {
    EpochShardCoordinator coordinator = new EpochShardCoordinator();
    doAs(
        TableRuntimeMapper.class,
        mapper -> {
          for (long id = 1; id <= EpochShardCoordinator.PAGE_SIZE + 1; id++) {
            mapper.insertRuntime(runtimeMeta(id, "b1"));
          }
          mapper.insertRuntime(runtimeMeta(EpochShardCoordinator.PAGE_SIZE + 2L, "b2"));
        });

    assertTrue(coordinator.transferBucket(CLUSTER, "b1", null, "old:1261", 0));
    assertTrue(coordinator.transferBucket(CLUSTER, "b1", "old:1261", "new:1261", 1));
    assertFalse(coordinator.transferBucket(CLUSTER, "b1", "old:1261", "other:1261", 1));
    assertFalse(coordinator.transferBucket(CLUSTER, "b1", "old:1261", "other:1261", 2));
    assertTrue(coordinator.verifyNodeOwnsBucket(CLUSTER, "b1", "new:1261", 2));
    assertFalse(coordinator.verifyNodeOwnsBucket(CLUSTER, "b1", "old:1261", 1));
    assertEquals(2L, coordinator.getAuthoritativeEpoch(CLUSTER, "b1"));
    assertEquals(2L, epochOf(1));
    assertEquals(2L, epochOf(EpochShardCoordinator.PAGE_SIZE + 1));
    assertEquals(0L, epochOf(EpochShardCoordinator.PAGE_SIZE + 2));
  }

  @Test
  void handoffAdvancesARuntimeAlignedAfterThePageWasRead() {
    EpochShardCoordinator coordinator = new EpochShardCoordinator();
    assertTrue(coordinator.transferBucket(CLUSTER, "b1", null, "old:1261", 0));
    doAs(TableRuntimeMapper.class, mapper -> mapper.insertRuntime(runtimeMeta(1L, "b1")));
    TableRuntimeMeta newer = runtimeMeta(2L, "b1");
    newer.setShardEpoch(3);
    doAs(TableRuntimeMapper.class, mapper -> mapper.insertRuntime(newer));

    AFTER_RUNTIME_PAGE.set(
        () -> {
          try (SqlSession session =
              SqlSessionFactoryProvider.getInstance().get().openSession(true)) {
            assertEquals(
                1, session.getMapper(TableRuntimeMapper.class).updateShardEpochIfMatch(1L, 0, 1));
          }
        });

    assertTrue(coordinator.transferBucket(CLUSTER, "b1", "old:1261", "new:1261", 1));
    assertEquals(2L, epochOf(1L));
    assertEquals(3L, epochOf(2L));
    assertEquals(
        2L, getAs(TableRuntimeMapper.class, mapper -> mapper.selectRuntime(1L)).getStateVersion());
    assertEquals(
        0L, getAs(TableRuntimeMapper.class, mapper -> mapper.selectRuntime(2L)).getStateVersion());
  }

  @Test
  void rollsBackBothOwnerAndRuntimeEpochOnFailedPublication() {
    EpochShardCoordinator coordinator = new EpochShardCoordinator();
    doAs(TableRuntimeMapper.class, mapper -> mapper.insertRuntime(runtimeMeta(1L, "b1")));
    assertTrue(coordinator.transferBucket(CLUSTER, "b1", null, "old:1261", 0));

    assertThrows(
        PersistenceException.class,
        () ->
            doAsTransaction(
                () ->
                    assertTrue(
                        coordinator.transferBucket(CLUSTER, "b1", "old:1261", "new:1261", 1)),
                () -> {
                  throw new IllegalStateException("injected after epoch updates");
                }));
    assertTrue(coordinator.verifyNodeOwnsBucket(CLUSTER, "b1", "old:1261", 1));
    assertEquals(1L, epochOf(1));
  }

  @Test
  void losingLastBucketUnloadsRuntimeAndKeepsItsDatabaseRow() throws Exception {
    ServerTableIdentifier id =
        ServerTableIdentifier.of("catalog", "db", "table", TableFormat.ICEBERG);
    doAs(TableMetaMapper.class, mapper -> mapper.insertTable(id));
    doAs(TableRuntimeMapper.class, mapper -> mapper.insertRuntime(runtimeMeta(id.getId(), "b1")));
    EpochShardCoordinator coordinator = new EpochShardCoordinator();
    assertTrue(coordinator.transferBucket(CLUSTER, "b1", null, "local:1261", 0));

    TableRuntime runtime = mock(TableRuntime.class);
    when(runtime.getTableIdentifier()).thenReturn(id);
    when(runtime.getFormat()).thenReturn(TableFormat.ICEBERG);
    TableRuntimeFactory factory = mock(TableRuntimeFactory.class);
    TableRuntimeFactory.TableRuntimeCreator creator =
        mock(TableRuntimeFactory.TableRuntimeCreator.class);
    when(factory.accept(any(), any())).thenReturn(Optional.of(creator));
    when(creator.create(any())).thenReturn(runtime);

    AmsServerInfo local = new AmsServerInfo();
    local.setHost("local");
    local.setThriftBindPort(1261);
    HighAvailabilityContainer ha = mock(HighAvailabilityContainer.class);
    when(ha.getOptimizingServiceServerInfo()).thenReturn(local);
    BucketAssignStore assignments = mock(BucketAssignStore.class);
    AtomicReference<List<String>> assigned = new AtomicReference<>(Collections.singletonList("b1"));
    when(assignments.getAssignments(local)).thenAnswer(ignored -> assigned.get());

    Configurations config = new Configurations();
    config.set(AmoroManagementConf.HA_CLUSTER_NAME, CLUSTER);
    config.set(AmoroManagementConf.HA_USE_MASTER_SLAVE_MODE, true);
    config.set(AmoroManagementConf.HA_BUCKET_TABLE_SYNC_INTERVAL, Duration.ofHours(1));
    DefaultTableService service =
        new DefaultTableService(config, mock(CatalogManager.class), factory, ha, assignments);
    try {
      service.initialize();
      Field explorers = DefaultTableService.class.getDeclaredField("tableExplorerExecutors");
      explorers.setAccessible(true);
      assertNotNull(explorers.get(service));
      assertSame(runtime, service.getRuntime(id.getId()));
      assertTrue(service.ownsCurrentShard(runtime));
      assertTrue(coordinator.transferBucket(CLUSTER, "b1", "local:1261", "new:1261", 1));
      assertFalse(service.ownsCurrentShard(runtime));
      assigned.set(Collections.emptyList());
      Method sync = DefaultTableService.class.getDeclaredMethod("syncBucketTables");
      sync.setAccessible(true);
      sync.invoke(service);

      assertNull(service.getRuntime(id.getId()));
      assertEquals(2L, epochOf(id.getId()));
      verify(runtime).unregisterMetric();
      verify(runtime, never()).dispose();
    } finally {
      service.dispose();
    }
  }

  @Test
  void failedCatalogLoadLeavesTableRetryableAndDoesNotSkipOtherTablesOrUnloading()
      throws Exception {
    ServerTableIdentifier removed = insertBucketRuntime("removed");
    EpochShardCoordinator coordinator = new EpochShardCoordinator();
    assertTrue(coordinator.transferBucket(CLUSTER, "b1", null, "local:1261", 0));

    TableRuntimeFactory factory = mock(TableRuntimeFactory.class);
    TableRuntimeFactory.TableRuntimeCreator creator =
        mock(TableRuntimeFactory.TableRuntimeCreator.class);
    when(factory.accept(any(), any())).thenReturn(Optional.of(creator));
    TableRuntime removedRuntime = mockRuntime(removed);
    when(creator.create(any())).thenReturn(removedRuntime);
    AmsServerInfo local = new AmsServerInfo();
    local.setHost("local");
    local.setThriftBindPort(1261);
    HighAvailabilityContainer ha = mock(HighAvailabilityContainer.class);
    when(ha.getOptimizingServiceServerInfo()).thenReturn(local);
    BucketAssignStore assignments = mock(BucketAssignStore.class);
    when(assignments.getAssignments(local)).thenReturn(Collections.singletonList("b1"));

    Configurations config = new Configurations();
    config.set(AmoroManagementConf.HA_CLUSTER_NAME, CLUSTER);
    config.set(AmoroManagementConf.HA_USE_MASTER_SLAVE_MODE, true);
    config.set(AmoroManagementConf.HA_BUCKET_TABLE_SYNC_INTERVAL, Duration.ofHours(1));
    CatalogManager catalog = mock(CatalogManager.class);
    DefaultTableService service =
        new DefaultTableService(config, catalog, factory, ha, assignments);
    RuntimeHandlerChain handler = mock(RuntimeHandlerChain.class);
    service.addHandlerChain(handler);
    try {
      service.initialize();
      assertSame(removedRuntime, service.getRuntime(removed.getId()));
      doAs(TableRuntimeMapper.class, mapper -> mapper.deleteRuntime(removed.getId()));
      ServerTableIdentifier failing = insertBucketRuntime("transient");
      ServerTableIdentifier succeeding = insertBucketRuntime("healthy");
      TableRuntime retriedRuntime = mockRuntime(failing);
      TableRuntime healthyRuntime = mockRuntime(succeeding);
      when(creator.create(any()))
          .thenAnswer(
              call -> {
                TableRuntimeStore store = call.getArgument(0);
                return store.getTableIdentifier().equals(failing) ? retriedRuntime : healthyRuntime;
              });
      AmoroTable<?> table = mock(AmoroTable.class);
      doReturn(table).when(catalog).loadTable(succeeding.getIdentifier());
      when(catalog.loadTable(failing.getIdentifier()))
          .thenThrow(new IllegalStateException("HMS unavailable"));

      Method sync = DefaultTableService.class.getDeclaredMethod("syncBucketTables");
      sync.setAccessible(true);
      sync.invoke(service);

      assertNull(service.getRuntime(failing.getId()));
      assertSame(healthyRuntime, service.getRuntime(succeeding.getId()));
      assertNull(service.getRuntime(removed.getId()));
      verify(handler).fireTableRemoved(removedRuntime, TableRemovalCause.SHARD_MIGRATED);
      verify(handler).fireTableAdded(table, healthyRuntime);

      doReturn(table).when(catalog).loadTable(failing.getIdentifier());
      sync.invoke(service);
      assertSame(retriedRuntime, service.getRuntime(failing.getId()));
      assertTrue(service.ownsCurrentShard(retriedRuntime));
      verify(handler).fireTableAdded(table, retriedRuntime);
    } finally {
      service.dispose();
    }
  }

  private ServerTableIdentifier insertBucketRuntime(String name) {
    ServerTableIdentifier id = ServerTableIdentifier.of("catalog", "db", name, TableFormat.ICEBERG);
    doAs(TableMetaMapper.class, mapper -> mapper.insertTable(id));
    doAs(TableRuntimeMapper.class, mapper -> mapper.insertRuntime(runtimeMeta(id.getId(), "b1")));
    return id;
  }

  private TableRuntime mockRuntime(ServerTableIdentifier identifier) {
    TableRuntime runtime = mock(TableRuntime.class);
    when(runtime.getTableIdentifier()).thenReturn(identifier);
    when(runtime.getFormat()).thenReturn(TableFormat.ICEBERG);
    return runtime;
  }

  @Test
  void migrationStopsPollingAndDropCancelsTheExternalProcess() throws Exception {
    Configurations config = new Configurations();
    CatalogManager catalogs = mock(CatalogManager.class);
    DefaultTableService tables =
        new DefaultTableService(config, catalogs, mock(TableRuntimeFactory.class));
    FormatLifecyclePluginManager plugins = mock(FormatLifecyclePluginManager.class);
    when(plugins.pluginsByFormat())
        .thenReturn(
            Collections.singletonMap(TableFormat.ICEBERG, new IcebergFormatLifecyclePlugin()));
    ExecuteEngineManager engines = mock(ExecuteEngineManager.class);
    ExecuteEngine engine = mock(ExecuteEngine.class);
    when(engine.name()).thenReturn("remote");
    when(engine.tryCancelTableProcess(any(), any())).thenReturn(ProcessStatus.CANCELED);
    when(engines.engineResolver()).thenReturn(name -> engine);
    AtomicReference<TableProcess> submitted = new AtomicReference<>();
    when(engine.submitTableProcess(any(), any()))
        .thenAnswer(
            call -> {
              TableProcess job = call.getArgument(0);
              return submitted.getAndSet(job) == null ? "external-1" : "external-2";
            });
    CountDownLatch firstPoll = new CountDownLatch(1);
    CountDownLatch interrupted = new CountDownLatch(1);
    when(engine.getStatusInfo("external-1"))
        .thenAnswer(
            ignored -> {
              firstPoll.countDown();
              try {
                new CountDownLatch(1).await();
              } catch (InterruptedException e) {
                interrupted.countDown();
                throw new IllegalStateException("Injected unchecked remote client interruption", e);
              }
              return ProcessStatusInfo.of(ProcessStatus.RUNNING);
            });
    CountDownLatch secondPoll = new CountDownLatch(1);
    when(engine.getStatusInfo("external-2"))
        .thenReturn(ProcessStatusInfo.of(ProcessStatus.RUNNING));

    DefaultOptimizingService service =
        new DefaultOptimizingService(
            config,
            catalogs,
            mock(OptimizerManager.class),
            tables,
            null,
            null,
            plugins,
            engines,
            null);
    RuntimeHandlerChain handler = service.getTableRuntimeHandler();
    AsyncExternalActionTracker tracker = service.controlPlane().externalTracker();
    ExecutorService pool = service.controlPlane().pools().asyncExternalPollerExecutor();
    TableProcess process = mock(TableProcess.class);
    TableProcess second = mock(TableProcess.class);
    long migrated;
    try {
      tables.addHandlerChain(handler);
      tables.initialize();
      DefaultTableRuntime runtime = externalRuntime("migrated");
      tables.setRuntime(runtime);
      service.controlPlane().attachAndRecover(runtime, null);
      DefaultTableProcessStore store = submit(tracker, runtime, process, engine, () -> {});
      long tableId = store.getTableId();
      migrated = store.getProcessId();
      assertTrue(firstPoll.await(10, TimeUnit.SECONDS));
      assertTrue(
          store.tryTransitState(
              ProcessStatus.RUNNING,
              ProcessEvent.SUBMIT_REQUESTED,
              "external-1",
              "Running",
              Collections.emptyMap(),
              Collections.emptyMap()));
      assertTrue(tracker.isTracked(tableId, migrated));
      handler.fireTableRemoved(runtime, TableRemovalCause.SHARD_MIGRATED);
      assertFalse(tracker.isTracked(tableId, migrated));
      assertFalse(tracker.nudge(tableId, migrated));
      // The detached worker may still be blocked in the client. No new poll can be scheduled.
      assertEquals(0, tracker.trackedCount());
      assertEquals(ProcessStatus.RUNNING, statusOf(migrated));
      verify(engine, never()).tryCancelTableProcess(any(), any());

      // Drop preparation targets all active processes of a table. Use a separate local table
      // so the migrated job remains owned by the other shard.
      DefaultTableRuntime local = externalRuntime("dropped");
      tables.setRuntime(local);
      service.controlPlane().attachAndRecover(local, null);
      long dropped = submit(tracker, local, second, engine, secondPoll::countDown).getProcessId();
      assertTrue(secondPoll.await(10, TimeUnit.SECONDS));
      verify(engine, atLeastOnce()).getStatusInfo("external-2");
      assertSame(local, submitted.get().getTableRuntime());
      assertEquals(ProcessStatus.RUNNING, statusOf(dropped));
      DefaultTableService.DropGuard guard = tables.prepareTableDrop(local.getTableIdentifier());
      try {
        handler.fireTableRemoved(local, TableRemovalCause.TABLE_DROPPED);
        assertEquals(ProcessStatus.CANCELED, statusOf(dropped));
        assertEquals(ProcessStatus.RUNNING, statusOf(migrated));
        verify(engine).tryCancelTableProcess(same(submitted.get()), eq("external-2"));
      } finally {
        tables.releaseDropGuard(guard);
      }
    } finally {
      // Shutdown must interrupt any remote call that outlived its shard, without canceling it.
      service.dispose();
      tables.dispose();
    }
    assertTrue(interrupted.await(10, TimeUnit.SECONDS));
    assertTrue(pool.awaitTermination(10, TimeUnit.SECONDS));
    assertEquals(ProcessStatus.RUNNING, statusOf(migrated));
    verify(engine, never()).tryCancelTableProcess(any(), eq("external-1"));
    verify(engine, times(2)).submitTableProcess(any(), any());
    verify(engine, times(1)).getStatusInfo("external-1");
    verify(process, never()).afterComplete(any());
    verify(second, never()).afterComplete(any());
  }

  private DefaultTableRuntime externalRuntime(String name) {
    ServerTableIdentifier id = insertBucketRuntime(name);
    TableRuntimeMeta meta =
        getAs(TableRuntimeMapper.class, mapper -> mapper.selectRuntime(id.getId()));
    List<StateKey<?>> states = new ArrayList<>(DefaultTableRuntime.REQUIRED_STATES);
    states.add(DefaultTableRuntime.DEFAULT_PENDING_INPUT_KEY);
    DefaultTableRuntimeStore store =
        new DefaultTableRuntimeStore(id, meta, states, Collections.emptyList());
    AmoroTable<?> table = mock(AmoroTable.class);
    when(table.id()).thenReturn(id.getIdentifier());
    when(table.format()).thenReturn(id.getFormat());
    DefaultTableRuntime runtime = new DefaultTableRuntime(store, () -> table);
    store.setTableRuntime(runtime);
    return runtime;
  }

  private DefaultTableProcessStore submit(
      AsyncExternalActionTracker tracker,
      DefaultTableRuntime runtime,
      TableProcess process,
      ExecuteEngine engine,
      Runnable onRunning)
      throws InterruptedException {
    when(process.getTableRuntime()).thenReturn(runtime);
    when(process.getTableIdentifier()).thenReturn(runtime.getTableIdentifier());
    when(process.getAction()).thenReturn(Action.register("PR05_MIGRATION_TEST"));
    when(process.getExecutionEngine()).thenReturn("remote");
    when(process.getProcessStage()).thenReturn("default");
    TableProcessMeta meta = TableProcessMeta.createProcessMeta(process);
    long tableId = meta.getTableId();
    long pid = meta.getProcessId();
    doAs(
        TableProcessMapper.class,
        mapper ->
            mapper.insertProcessWithActionClass(
                tableId,
                pid,
                "",
                ProcessStatus.PENDING,
                meta.getProcessType(),
                meta.getProcessStage(),
                engine.name(),
                0,
                meta.getCreateTime(),
                Collections.emptyMap(),
                Collections.emptyMap(),
                TableActionClass.EXPIRE_VERSIONS.name()));
    DefaultTableProcessStore store =
        new DefaultTableProcessStore(pid, runtime, meta, process.getAction(), 0);
    CountDownLatch submitted = new CountDownLatch(1);
    // Keep the submit cursor in memory. The process rows and drop intent live in Derby.
    FencedAttemptDelegate attempt =
        new FencedAttemptDelegate() {
          private LifecycleCheckpoint checkpoint =
              TableTransitions.recoveredCursor(
                  LifecycleCheckpoint.initial(new TableControlEnvelope(tableId, (byte) 0)),
                  ControlPhase.EXECUTING,
                  pid,
                  ActionDescriptor.builder(
                          TableActionClass.EXPIRE_VERSIONS,
                          meta.getProcessType(),
                          ActionUrgency.NORMAL_MAINTENANCE)
                      .build(),
                  TableVersionStamp.empty(),
                  ExecutionMode.EXTERNAL_ASYNC_ENGINE);

          @Override
          public LifecycleCheckpoint checkpoint() {
            return checkpoint;
          }

          @Override
          public AttemptUpdate commit(int retry, Function<AttemptGuard, AttemptUpdate> decide) {
            store.syncFromPersisted(
                getAs(TableProcessMapper.class, mapper -> mapper.getProcessMeta(pid)));
            if (retry != store.getRetryNumber()) {
              return null;
            }
            boolean cancel = store.getStatus() == ProcessStatus.CANCELING;
            AttemptUpdate change = decide.apply(new AttemptGuard(cancel, true, false, 0, 0));
            if (change == null) {
              return null;
            }
            ProcessStatus status = change.getStatus();
            ProcessEvent event =
                status == ProcessStatus.CANCELED
                    ? ProcessEvent.CANCEL_REQUESTED
                    : ProcessEvent.SUBMIT_REQUESTED;
            if (!store.tryTransitState(
                status,
                event,
                change.getExternalId(),
                change.getMessage(),
                change.getProcessParameters(),
                change.getSummary())) {
              return null;
            }
            checkpoint = change.applyTo(checkpoint);
            if (status == ProcessStatus.SUBMITTED) {
              submitted.countDown();
            } else if (status == ProcessStatus.RUNNING) {
              onRunning.run();
            }
            return change;
          }
        };
    assertTrue(
        tracker.trackAndSubmit(
            tableId, pid, process, store, engine, attempt, (tid, id, status) -> {}));
    assertTrue(submitted.await(10, TimeUnit.SECONDS));
    assertTrue(tracker.nudge(tableId, pid));
    return store;
  }

  @Test
  void reaperScopesOwnershipAndRevalidatesStateAndAttempt() {
    TaskRuntime<?> owned = task(1, TaskRuntime.Status.SCHEDULED);
    TaskRuntime<?> foreign = task(2, TaskRuntime.Status.ACKED);
    TaskRuntime<?> completedDuringScan = task(3, TaskRuntime.Status.ACKED);
    TaskRuntime<?> reassignedDuringScan = task(4, TaskRuntime.Status.ACKED);
    TaskRuntime<?> dead = task(5, TaskRuntime.Status.ACKED);
    when(dead.getStartTime()).thenReturn(990L);
    when(dead.getToken()).thenReturn("dead");

    AtomicInteger resets = new AtomicInteger();
    TaskTimeoutReaper reaper = new TaskTimeoutReaper(100, 200);
    reaper.reap(
        Arrays.asList(owned, foreign, completedDuringScan, reassignedDuringScan, dead),
        1000,
        candidate -> candidate != foreign,
        "dead"::equals,
        (task, guard) -> {
          if (task == completedDuringScan) {
            when(task.getStatus()).thenReturn(TaskRuntime.Status.SUCCESS);
          } else if (task == reassignedDuringScan) {
            when(task.getTaskDescriptor().getProperties())
                .thenReturn(Collections.singletonMap(TaskProperties.TASK_ATTEMPT_ID, "2"));
          }
          if (guard.test(task)) {
            assertTrue(task == owned || task == dead);
            resets.incrementAndGet();
          }
        });
    assertEquals(2, resets.get());
  }

  @SuppressWarnings({"rawtypes", "unchecked"})
  private TaskRuntime<?> task(long processId, TaskRuntime.Status status) {
    TaskRuntime task = mock(TaskRuntime.class);
    StagedTaskDescriptor descriptor = mock(StagedTaskDescriptor.class);
    when(descriptor.getProperties())
        .thenReturn(Collections.singletonMap(TaskProperties.TASK_ATTEMPT_ID, "1"));
    when(task.getTaskDescriptor()).thenReturn(descriptor);
    when(task.getTaskId()).thenReturn(new OptimizingTaskId(processId, 1));
    when(task.getStartTime()).thenReturn(100L);
    when(task.getStatus()).thenReturn(status);
    return task;
  }

  private TableRuntimeMeta runtimeMeta(long id, String bucket) {
    TableRuntimeMeta meta = new TableRuntimeMeta();
    meta.setTableId(id);
    meta.setGroupName("group");
    meta.setStatusCode(OptimizingStatus.IDLE.getCode());
    meta.setBucketId(bucket);
    meta.setTableConfig(Collections.emptyMap());
    return meta;
  }

  private long epochOf(long id) {
    Long epoch = getAs(TableRuntimeMapper.class, mapper -> mapper.selectShardEpoch(id));
    assertNotNull(epoch);
    return epoch;
  }

  private ProcessStatus statusOf(long processId) {
    return getAs(TableProcessMapper.class, mapper -> mapper.getProcessMeta(processId)).getStatus();
  }

  @Intercepts(
      @Signature(
          type = Executor.class,
          method = "query",
          args = {MappedStatement.class, Object.class, RowBounds.class, ResultHandler.class}))
  public static class RuntimePageProbe implements Interceptor {
    @Override
    public Object intercept(Invocation invocation) throws Throwable {
      Object page = invocation.proceed();
      Runnable afterRead = AFTER_RUNTIME_PAGE.get();
      if (afterRead != null
          && ((MappedStatement) invocation.getArgs()[0])
              .getId()
              .equals(TableRuntimeMapper.class.getName() + ".selectRuntimesByBucketIdsAfterId")) {
        AFTER_RUNTIME_PAGE.remove();
        afterRead.run();
      }
      return page;
    }
  }

  private static class Database extends DerbyPersistence {
    void clear() {
      after();
    }
  }
}
