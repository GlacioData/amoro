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
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import org.apache.amoro.AmoroTable;
import org.apache.amoro.ServerTableIdentifier;
import org.apache.amoro.TableFormat;
import org.apache.amoro.api.OptimizingTask;
import org.apache.amoro.api.OptimizingTaskResult;
import org.apache.amoro.config.Configurations;
import org.apache.amoro.controlplane.spi.CapabilityTag;
import org.apache.amoro.controlplane.spi.ExecutionMode;
import org.apache.amoro.controlplane.spi.TableActionClass;
import org.apache.amoro.formats.iceberg.IcebergTable;
import org.apache.amoro.formats.iceberg.controlplane.IcebergFormatLifecyclePlugin;
import org.apache.amoro.formats.lance.LanceCompactionExecutor;
import org.apache.amoro.formats.lance.LanceCompactionInput;
import org.apache.amoro.formats.lance.LanceCompactionOutput;
import org.apache.amoro.formats.lance.LanceFormatLifecyclePlugin;
import org.apache.amoro.formats.lance.LanceTable;
import org.apache.amoro.formats.mixed.MixedTable;
import org.apache.amoro.formats.paimon.PaimonTable;
import org.apache.amoro.formats.paimon.controlplane.PaimonFormatLifecyclePlugin;
import org.apache.amoro.io.AuthenticatedFileIOs;
import org.apache.amoro.metrics.MetricRegistry;
import org.apache.amoro.optimizing.TaskProperties;
import org.apache.amoro.process.ExecuteEngine;
import org.apache.amoro.process.ProcessStatus;
import org.apache.amoro.process.ProcessStatusInfo;
import org.apache.amoro.process.TableProcess;
import org.apache.amoro.server.AmoroManagementConf;
import org.apache.amoro.server.controlplane.dispatch.TaskTimeoutReaper;
import org.apache.amoro.server.controlplane.envelope.ControlPhase;
import org.apache.amoro.server.controlplane.optimizing.OptimizingControlPlaneRuntime;
import org.apache.amoro.server.controlplane.optimizing.OptimizingGroupCoordinator;
import org.apache.amoro.server.controlplane.optimizing.OptimizingRecoveryCoordinator;
import org.apache.amoro.server.controlplane.persistence.ActionLaneStore;
import org.apache.amoro.server.controlplane.persistence.CommitReceiptStore;
import org.apache.amoro.server.controlplane.persistence.VersionPinStore;
import org.apache.amoro.server.controlplane.reconcile.LifecycleCheckpoint;
import org.apache.amoro.server.controlplane.reconcile.TableTransitions;
import org.apache.amoro.server.controlplane.sharding.OwnerLivenessProbe;
import org.apache.amoro.server.manager.FormatLifecyclePluginManager;
import org.apache.amoro.server.manager.MetricManager;
import org.apache.amoro.server.manager.PluginConfiguration;
import org.apache.amoro.server.optimizing.OptimizingOwnership;
import org.apache.amoro.server.optimizing.OptimizingStatus;
import org.apache.amoro.server.optimizing.TestPaimonOptimizingE2E;
import org.apache.amoro.server.persistence.DataSourceFactory;
import org.apache.amoro.server.persistence.PersistentBase;
import org.apache.amoro.server.persistence.SqlSessionFactoryProvider;
import org.apache.amoro.server.persistence.TableRuntimeMeta;
import org.apache.amoro.server.persistence.TableRuntimeState;
import org.apache.amoro.server.persistence.mapper.TableMetaMapper;
import org.apache.amoro.server.persistence.mapper.TableProcessMapper;
import org.apache.amoro.server.persistence.mapper.TableRuntimeMapper;
import org.apache.amoro.server.process.TableProcessMeta;
import org.apache.amoro.server.table.DefaultTableRuntime;
import org.apache.amoro.server.table.DefaultTableRuntimeFactory;
import org.apache.amoro.server.table.DefaultTableRuntimeStore;
import org.apache.amoro.server.table.DefaultTableService;
import org.apache.amoro.table.BasicUnkeyedTable;
import org.apache.amoro.table.TableCleanupState;
import org.apache.amoro.table.TableMetaStore;
import org.apache.amoro.table.TableProperties;
import org.apache.amoro.table.TableRuntimeFactory;
import org.apache.amoro.utils.SerializationUtil;
import org.apache.commons.dbcp2.BasicDataSource;
import org.apache.hadoop.conf.Configuration;
import org.apache.ibatis.session.SqlSessionFactory;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.hadoop.HadoopTables;
import org.apache.iceberg.types.Types;
import org.apache.paimon.catalog.Catalog;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.AfterAllCallback;
import org.junit.jupiter.api.extension.BeforeAllCallback;
import org.junit.jupiter.api.extension.ExtensionContext;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;
import org.mockito.MockedStatic;

import java.lang.reflect.Field;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;

/** One live mailbox scheduler, one engine resolver and one Derby database for all four formats. */
@Isolated
public class TestUnifiedThreeChannelExecution {
  private static final String SPARK = "sl-spark-http";
  private static final String TOKEN = "lance-worker";
  private static final long EPOCH = 11L;
  @RegisterExtension static final Derby DB = new Derby();

  @Test
  void fourFormatsFinishOnTheSameControlPlane(@TempDir Path warehouse) throws Exception {
    Configurations config = new Configurations();
    ExecuteEngine engine = mock(ExecuteEngine.class);
    when(engine.name()).thenReturn(SPARK);
    try (Catalog catalog = TestPaimonOptimizingE2E.fsCatalog(warehouse.resolve("paimon"));
        FormatLifecyclePluginManager plugins = plugins()) {
      plugins.initialize(config, Collections.singletonList(engine));
      DefaultTableRuntimeFactory factory = UnifiedLifecycleTestFixtures.runtimeFactoryWithLance();
      factory.initializeLifecyclePlugins(plugins.listEnabledPlugins());
      Map<Long, AmoroTable<?>> targets = new HashMap<>();
      factory.withTableLoader(id -> targets.get(id.getId()));

      Table iceberg = snapshots(warehouse.resolve("iceberg"));
      Table mixed = snapshots(warehouse.resolve("mixed"));
      long oldIceberg = iceberg.currentSnapshot().parentId();
      long oldMixed = mixed.currentSnapshot().parentId();
      long latestIceberg = iceberg.currentSnapshot().snapshotId();
      long latestMixed = mixed.currentSnapshot().snapshotId();
      Map<String, String> expire = new HashMap<>();
      expire.put(TableProperties.ENABLE_SELF_OPTIMIZING, "false");
      expire.put(TableProperties.ENABLE_TABLE_EXPIRE, "true");
      expire.put(TableProperties.SNAPSHOT_KEEP_DURATION, "0");
      expire.put(TableProperties.SNAPSHOT_MIN_COUNT, "1");
      ServerTableIdentifier icebergId = DB.createTable("iceberg", TableFormat.ICEBERG, expire);
      ServerTableIdentifier mixedId = DB.createTable("mixed", TableFormat.MIXED_ICEBERG, expire);
      targets.put(
          icebergId.getId(),
          IcebergTable.newIcebergTable(
              icebergId.getIdentifier(), iceberg, TableMetaStore.EMPTY, Collections.emptyMap()));
      targets.put(
          mixedId.getId(),
          new MixedTable(
              new BasicUnkeyedTable(
                  mixedId.getIdentifier(),
                  mixed,
                  AuthenticatedFileIOs.buildAdaptIcebergFileIO(TableMetaStore.EMPTY, mixed.io()),
                  Collections.emptyMap()),
              TableFormat.MIXED_ICEBERG));

      // The production Paimon evaluator requires write-only, self-optimizing and >10 snapshots.
      org.apache.paimon.table.Table nativePaimon =
          TestPaimonOptimizingE2E.createBucketUnawareAppendTable(catalog, "paimon", 11);
      ServerTableIdentifier paimonId =
          DB.createTable("paimon", TableFormat.PAIMON, nativePaimon.options());
      PaimonTable paimon = new PaimonTable(paimonId.getIdentifier(), nativePaimon);
      assertTrue(paimon.snapshotCount() > 10);
      targets.put(paimonId.getId(), paimon);
      LanceTable lance =
          UnifiedLifecycleTestFixtures.createLanceTable(warehouse.resolve("lance"), "lance", 3);
      Map<String, String> optimize = new HashMap<>();
      optimize.put(TableProperties.ENABLE_SELF_OPTIMIZING, "true");
      optimize.put(TableProperties.SELF_OPTIMIZING_MIN_PLAN_INTERVAL, "0");
      ServerTableIdentifier lanceId = DB.createTable("lance", lance.format(), optimize);
      targets.put(lanceId.getId(), lance);
      DefaultTableRuntime icebergRuntime = DB.runtime(factory, icebergId);
      DefaultTableRuntime mixedRuntime = DB.runtime(factory, mixedId);
      DefaultTableRuntime paimonRuntime = DB.runtime(factory, paimonId);
      DefaultTableRuntime lanceRuntime = DB.runtime(factory, lanceId);
      List<DefaultTableRuntime> tables =
          Arrays.asList(icebergRuntime, mixedRuntime, paimonRuntime, lanceRuntime);
      List<String> events = trackRemoteJobs(engine, paimonId.getId());
      try (OptimizingControlPlaneRuntime plane = controlPlane(config, plugins, engine)) {
        OptimizingGroupCoordinator group =
            plane.createGroup(
                "group", new OptimizingGroupCoordinator.Config(1, 1, 0, 0, false, null, () -> 1L));
        try {
          for (DefaultTableRuntime table : tables) {
            assertTrue(plane.supports(table.getFormat()));
            assertTrue(DB.processes(table.getTableIdentifier().getId()).isEmpty());
            assertEquals(0L, table.getState(TableCleanupState.KEY).getLastSnapshotsExpiringTime());
            assertEquals(0L, table.getState(TableCleanupState.KEY).getLastOrphanFilesCleanTime());
            plane.attachAndRecover(table, table == lanceRuntime ? group : null);
            assertTrue(table.hasManagedLifecycle());
          }
          for (DefaultTableRuntime table : tables) {
            table.requestManagedEvaluation();
          }

          runLanceTasks(group, lanceRuntime, lance);
          assertRemoteMaintenance(plane, paimonRuntime, engine, events);
          assertExpired(icebergRuntime, iceberg, oldIceberg, latestIceberg);
          assertExpired(mixedRuntime, mixed, oldMixed, latestMixed);
          for (DefaultTableRuntime table : tables) {
            assertIdle(table, table == lanceRuntime || table == paimonRuntime ? 2 : 1);
          }
        } finally {
          plane.detach(lanceRuntime);
          group.close();
        }
      }
    }
  }

  private static void runLanceTasks(
      OptimizingGroupCoordinator group, DefaultTableRuntime runtime, LanceTable lance)
      throws Exception {
    long tableId = runtime.getTableIdentifier().getId();
    long initialVersion = lance.manifest().version();
    List<String> rows = LanceTable.readRows(lance.manifest().fragments());
    long rewrite =
        execute(group, tableId, TableActionClass.REWRITE_DATA, CapabilityTag.CPU_GENERAL);
    assertEquals(initialVersion + 1, lance.manifest().version());
    assertEquals(1, lance.manifest().fragments().size());
    assertEquals(rows, LanceTable.readRows(lance.manifest().fragments()));

    runtime.requestManagedEvaluation();
    long index = execute(group, tableId, TableActionClass.BUILD_INDEX, CapabilityTag.GPU_VECTOR);
    assertNotEquals(rewrite, index);
    assertEquals(initialVersion + 2, lance.manifest().version());
    assertEquals(
        "IVF_PQ@" + (initialVersion + 1), Files.readAllLines(lance.manifest().indexPath()).get(0));
    assertEquals(rows, LanceTable.readRows(lance.manifest().fragments()));
  }

  private static List<String> trackRemoteJobs(ExecuteEngine engine, long tableId) {
    List<String> events = new CopyOnWriteArrayList<>();
    Set<String> seen = ConcurrentHashMap.newKeySet();
    when(engine.submitTableProcess(any(TableProcess.class), any()))
        .thenAnswer(
            invocation -> {
              TableProcess process = invocation.getArgument(0);
              LifecycleCheckpoint cursor =
                  DB.checkpoint(process.getTableRuntime().getTableIdentifier().getId());
              events.add(cursor.getRemoteSubmitState());
              return "spark-" + cursor.getProcessId();
            });
    when(engine.getStatusInfo(any()))
        .thenAnswer(
            invocation -> {
              events.add(DB.checkpoint(tableId).getRemoteSubmitState());
              String jobId = invocation.getArgument(0);
              return ProcessStatusInfo.of(
                  seen.add(jobId) ? ProcessStatus.RUNNING : ProcessStatus.SUCCESS);
            });
    return events;
  }

  private static void assertRemoteMaintenance(
      OptimizingControlPlaneRuntime plane,
      DefaultTableRuntime runtime,
      ExecuteEngine engine,
      List<String> events)
      throws InterruptedException {
    long id = runtime.getTableIdentifier().getId();
    // Ask the real tracker to poll promptly, without waiting for its production five-second timer.
    await(
        () -> {
          List<TableProcessMeta> processes = DB.processes(id);
          for (TableProcessMeta process : processes) {
            if (!OptimizingRecoveryCoordinator.isTerminal(process.getStatus())) {
              plane.externalTracker().nudge(id, process.getProcessId());
            }
          }
          return processes.size() >= 2
              && processes.stream()
                  .allMatch(
                      process -> OptimizingRecoveryCoordinator.isTerminal(process.getStatus()));
        },
        "Paimon expiry and orphan cleanup");
    List<TableProcessMeta> jobs = DB.processes(id);
    assertEquals(2, jobs.size());
    // The mapper returns newest first.
    TableProcessMeta expiry = jobs.get(1);
    TableProcessMeta cleanup = jobs.get(0);
    assertEquals(TableActionClass.EXPIRE_VERSIONS.name(), expiry.getActionClass());
    assertEquals(TableActionClass.RECLAIM_STORAGE.name(), cleanup.getActionClass());
    assertTrue(expiry.getProcessParameters().get("hql").contains("CALL sys.expire_snapshots"));
    assertTrue(cleanup.getProcessParameters().get("hql").contains("CALL sys.remove_orphan_files"));
    for (TableProcessMeta job : jobs) {
      assertEquals(ProcessStatus.SUCCESS, job.getStatus(), job.getFailMessage());
      assertEquals(SPARK, job.getExecutionEngine());
      assertEquals("spark-" + job.getProcessId(), job.getExternalProcessIdentifier());
      verify(engine)
          .submitTableProcess(
              any(TableProcess.class), eq("amoro-" + id + "-" + job.getProcessId() + "-r0"));
      verify(engine, times(2)).getStatusInfo(job.getExternalProcessIdentifier());
    }
    assertEquals(
        Arrays.asList("DISPATCHING", "TRACKING", "TRACKING", "DISPATCHING", "TRACKING", "TRACKING"),
        events);
    await(() -> plane.externalTracker().trackedCount() == 0, "remote tracker release");
    assertExpiryWatermark(runtime);
    long trigger = Long.parseLong(cleanup.getProcessParameters().get("clean-orphans-trigger-time"));
    assertTrue(trigger > 0L);
    assertEquals(trigger, DB.cleanup(id).getLastOrphanFilesCleanTime());
    await(
        () -> trigger == runtime.getState(TableCleanupState.KEY).getLastOrphanFilesCleanTime(),
        "orphan cleanup watermark projection");
  }

  private static void assertExpiryWatermark(DefaultTableRuntime table) throws InterruptedException {
    long timestamp = DB.cleanup(table.getTableIdentifier().getId()).getLastSnapshotsExpiringTime();
    assertTrue(timestamp > 0L);
    await(
        () -> timestamp == table.getState(TableCleanupState.KEY).getLastSnapshotsExpiringTime(),
        table.getFormat() + " snapshot expiry watermark projection");
  }

  private static void assertIdle(DefaultTableRuntime table, int actions)
      throws InterruptedException {
    long id = table.getTableIdentifier().getId();
    await(
        () -> DB.checkpoint(id).getPhase() == ControlPhase.IDLE && table.getProcessId() == 0L,
        table.getFormat() + " idle");
    assertEquals(actions, DB.processes(id).size());
    assertEquals(0L, DB.checkpoint(id).getProcessId());
    assertNull(DB.checkpoint(id).getAction());
    assertTrue(new ActionLaneStore().loadOrGetActiveLanes(id).isEmpty());
    assertTrue(new VersionPinStore().loadOrGetActivePins(id).isEmpty());
    assertFalse(new CommitReceiptStore().loadOrGetReceipt(id).isBound());
  }

  private static FormatLifecyclePluginManager plugins() {
    IcebergFormatLifecyclePlugin iceberg = new IcebergFormatLifecyclePlugin();
    PaimonFormatLifecyclePlugin paimon = new PaimonFormatLifecyclePlugin();
    LanceFormatLifecyclePlugin lance = new LanceFormatLifecyclePlugin();
    Map<String, String> expiryOnly = new HashMap<>();
    expiryOnly.put("optimizing.enabled", "false");
    expiryOnly.put("expire-snapshots.enabled", "true");
    expiryOnly.put("clean-orphan-files.enabled", "false");
    expiryOnly.put("clean-dangling-delete-files.enabled", "false");
    expiryOnly.put("auto-create-tags.enabled", "false");
    expiryOnly.put("expire-data.enabled", "false");
    Map<String, String> remote = new HashMap<>();
    remote.put("optimizing.enabled", "false");
    remote.put("expire-snapshots.enabled", "true");
    remote.put("expire-snapshots.engine", SPARK);
    remote.put("sync-table-meta.enabled", "false");
    remote.put("clean-orphans.enabled", "true");
    remote.put("clean-orphans.engine", SPARK);
    return new FormatLifecyclePluginManager(
        Arrays.asList(iceberg, paimon, lance),
        Arrays.asList(
            new PluginConfiguration(iceberg.name(), true, 0, expiryOnly),
            new PluginConfiguration(paimon.name(), true, 0, remote),
            new PluginConfiguration(
                lance.name(), true, 0, Collections.singletonMap("optimizing.enabled", "true"))));
  }

  private static OptimizingControlPlaneRuntime controlPlane(
      Configurations config, FormatLifecyclePluginManager plugins, ExecuteEngine engine) {
    // Use an in-process registry so constructing AMS cannot start a configured reporter.
    MetricManager metrics = mock(MetricManager.class);
    when(metrics.getGlobalRegistry()).thenReturn(new MetricRegistry());
    try (MockedStatic<MetricManager> manager = mockStatic(MetricManager.class)) {
      manager.when(MetricManager::getInstance).thenReturn(metrics);
      return new OptimizingControlPlaneRuntime(
          config,
          plugins.pluginsByFormat(),
          name -> SPARK.equals(name) ? engine : null,
          DB.localWorkers(),
          null,
          new TaskTimeoutReaper(60_000, 60_000),
          unused -> OptimizingOwnership.OWNED,
          unused -> true);
    }
  }

  private static Table snapshots(Path location) {
    Schema schema = new Schema(Types.NestedField.required(1, "id", Types.IntegerType.get()));
    Table table =
        new HadoopTables(new Configuration())
            .create(schema, PartitionSpec.unpartitioned(), location.toString());
    table.newFastAppend().commit();
    table.newFastAppend().commit();
    return table;
  }

  private static void assertExpired(
      DefaultTableRuntime runtime, Table table, long oldId, long latestId)
      throws InterruptedException {
    long id = runtime.getTableIdentifier().getId();
    await(() -> !DB.processes(id).isEmpty(), runtime.getFormat() + " local publication");
    TableProcessMeta process = DB.processes(id).get(0);
    awaitSuccess(process.getProcessId());
    assertEquals("LOCAL_AMS", process.getExecutionEngine());
    assertEquals(TableActionClass.EXPIRE_VERSIONS.name(), process.getActionClass());
    assertExpiryWatermark(runtime);
    table.refresh();
    assertNull(table.snapshot(oldId));
    assertEquals(latestId, table.currentSnapshot().snapshotId());
  }

  private static long execute(
      OptimizingGroupCoordinator group,
      long tableId,
      TableActionClass action,
      CapabilityTag capability)
      throws Exception {
    OptimizingTask task = null;
    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(15);
    while (task == null && System.nanoTime() < deadline) {
      task =
          group.pollTask(
              Collections.singleton(capability), TOKEN, 0, TimeUnit.MILLISECONDS.toNanos(100));
    }
    assertNotNull(task, () -> "No " + action + " task. Processes: " + DB.processes(tableId));
    long pid = task.getTaskId().getProcessId();
    assertEquals(tableId, DB.process(pid).getTableId());
    assertEquals(action.name(), DB.process(pid).getActionClass());
    assertEquals(ExecutionMode.OPTIMIZER_TASKS, DB.checkpoint(tableId).getMode());
    assertEquals(pid, new ActionLaneStore().loadOrGetActiveLanes(tableId).get(0).getProcessId());
    assertTrue(group.ackTask(TOKEN, 0, task.getTaskId()));
    LanceCompactionInput input = SerializationUtil.simpleDeserialize(task.getTaskInput());
    assertEquals(action, input.getActionClass());
    LanceCompactionOutput output = new LanceCompactionExecutor(input).execute();
    Map<String, String> summary = new HashMap<>(output.summary());
    summary.put(
        TaskProperties.TASK_ATTEMPT_ID, task.getProperties().get(TaskProperties.TASK_ATTEMPT_ID));
    assertTrue(
        group.completeTask(
            TOKEN,
            new OptimizingTaskResult(task.getTaskId(), 0)
                .setSummary(summary)
                .setTaskOutput(SerializationUtil.simpleSerialize(output))));
    awaitSuccess(pid);
    return pid;
  }

  private static void awaitSuccess(long pid) throws InterruptedException {
    await(
        () -> OptimizingRecoveryCoordinator.isTerminal(DB.process(pid).getStatus()),
        "terminal process " + pid);
    TableProcessMeta row = DB.process(pid);
    assertEquals(ProcessStatus.SUCCESS, row.getStatus(), row.getFailMessage());
  }

  private static void await(BooleanSupplier condition, String description)
      throws InterruptedException {
    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(25);
    while (!condition.getAsBoolean()) {
      assertTrue(System.nanoTime() < deadline, "Timed out waiting for " + description);
      Thread.sleep(15);
    }
  }

  /**
   * Both suites run workers outside the JUnit thread, so a thread-local static mock would leave
   * their transactions on a different database. Scope the factory to each isolated test class.
   */
  public static final class Derby extends PersistentBase
      implements BeforeAllCallback, AfterAllCallback {
    private final String url = "jdbc:derby:memory:arbitration" + UUID.randomUUID();
    private final Field factoryField;
    private SqlSessionFactory previous;
    private BasicDataSource source;

    public Derby() {
      try {
        factoryField = SqlSessionFactoryProvider.class.getDeclaredField("sqlSessionFactory");
        factoryField.setAccessible(true);
      } catch (ReflectiveOperationException e) {
        throw new IllegalStateException(e);
      }
    }

    @Override
    public void beforeAll(ExtensionContext context) throws Exception {
      Configurations config = new Configurations();
      config.set(AmoroManagementConf.DB_CONNECTION_URL, url + ";create=true");
      config.set(AmoroManagementConf.DB_TYPE, AmoroManagementConf.DB_TYPE_DERBY);
      config.set(AmoroManagementConf.DB_DRIVER_CLASS_NAME, "org.apache.derby.jdbc.EmbeddedDriver");
      previous = (SqlSessionFactory) factoryField.get(SqlSessionFactoryProvider.getInstance());
      source = (BasicDataSource) DataSourceFactory.createDataSource(config);
      SqlSessionFactoryProvider provider = new SqlSessionFactoryProvider();
      provider.init(source);
      factoryField.set(SqlSessionFactoryProvider.getInstance(), provider.get());
    }

    @Override
    public void afterAll(ExtensionContext context) throws Exception {
      factoryField.set(SqlSessionFactoryProvider.getInstance(), previous);
      if (source != null) {
        source.close();
        // Derby signals successful in-memory database removal with SQLState 08006.
        SQLException dropped =
            assertThrows(SQLException.class, () -> DriverManager.getConnection(url + ";drop=true"));
        assertEquals("08006", dropped.getSQLState(), dropped::getMessage);
      }
    }

    public ServerTableIdentifier createTable(
        String name, TableFormat format, Map<String, String> options) {
      ServerTableIdentifier id =
          ServerTableIdentifier.of(
              "catalog", format == TableFormat.PAIMON ? "db1" : "db", name, format);
      doAs(TableMetaMapper.class, mapper -> mapper.insertTable(id));
      TableRuntimeMeta meta = new TableRuntimeMeta();
      meta.setTableId(id.getId());
      meta.setGroupName("group");
      meta.setStatusCode(OptimizingStatus.IDLE.getCode());
      meta.setShardEpoch(EPOCH);
      meta.setTableConfig(new HashMap<>(options));
      doAs(TableRuntimeMapper.class, mapper -> mapper.insertRuntime(meta));
      return id;
    }

    DefaultTableRuntime runtime(DefaultTableRuntimeFactory factory, ServerTableIdentifier id) {
      return runtime(factory, id, true);
    }

    public DefaultTableRuntime runtime(
        DefaultTableRuntimeFactory factory, ServerTableIdentifier id, boolean hasGroup) {
      TableRuntimeMeta meta =
          getAs(TableRuntimeMapper.class, mapper -> mapper.selectRuntime(id.getId()));
      // Derby requires a non-null group_name. Simulate an unbound group on the loaded runtime.
      if (!hasGroup) {
        meta.setGroupName(null);
      }
      TableRuntimeFactory.TableRuntimeCreator creator =
          factory
              .accept(id, meta.getTableConfig())
              .orElseThrow(() -> new AssertionError(id.getFormat()));
      DefaultTableRuntimeStore store =
          new DefaultTableRuntimeStore(
              id, meta, creator.requiredStateKeys(), Collections.emptyList());
      DefaultTableRuntime runtime = (DefaultTableRuntime) creator.create(store);
      store.setTableRuntime(runtime);
      return runtime;
    }

    public DefaultTableService localWorkers() {
      DefaultTableService tables = mock(DefaultTableService.class);
      when(tables.localOwnerNodeKey()).thenReturn("local");
      when(tables.localOwnerIncarnationId()).thenReturn("incarnation");
      when(tables.ownerLivenessProbe()).thenReturn(mock(OwnerLivenessProbe.class));
      DefaultTableService.LocalWorker worker = mock(DefaultTableService.LocalWorker.class);
      when(worker.canStart()).thenReturn(true);
      when(tables.registerLocalWorker(any(), anyLong(), anyLong(), eq(EPOCH), any()))
          .thenReturn(worker);
      return tables;
    }

    public TableProcessMeta process(long pid) {
      return getAs(TableProcessMapper.class, mapper -> mapper.getProcessMeta(pid));
    }

    List<TableProcessMeta> processes(long id) {
      return getAs(TableProcessMapper.class, mapper -> mapper.listProcessMeta(id, null, null));
    }

    public void save(long id, LifecycleCheckpoint cursor) {
      doAs(
          TableRuntimeMapper.class,
          mapper -> mapper.saveState(id, TableTransitions.STATE_KEY, cursor.encode()));
    }

    public LifecycleCheckpoint checkpoint(long id) {
      TableRuntimeState state =
          getAs(
              TableRuntimeMapper.class, mapper -> mapper.getState(id, TableTransitions.STATE_KEY));
      return state == null ? null : LifecycleCheckpoint.decode(state);
    }

    TableCleanupState cleanup(long id) {
      TableRuntimeState state =
          getAs(
              TableRuntimeMapper.class,
              mapper -> mapper.getState(id, TableCleanupState.KEY.getKey()));
      return TableCleanupState.KEY.deserialize(state.getStateValue());
    }
  }
}
