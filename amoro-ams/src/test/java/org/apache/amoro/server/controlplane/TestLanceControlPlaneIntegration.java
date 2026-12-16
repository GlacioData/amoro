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
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import org.apache.amoro.Action;
import org.apache.amoro.OptimizerProperties;
import org.apache.amoro.ServerTableIdentifier;
import org.apache.amoro.api.CatalogMeta;
import org.apache.amoro.api.OptimizerRegisterInfo;
import org.apache.amoro.api.OptimizingTask;
import org.apache.amoro.api.OptimizingTaskResult;
import org.apache.amoro.config.Configurations;
import org.apache.amoro.controlplane.spi.ActionConflictPolicy;
import org.apache.amoro.controlplane.spi.ActionEvalContext;
import org.apache.amoro.controlplane.spi.ActionUrgency;
import org.apache.amoro.controlplane.spi.CapabilityTag;
import org.apache.amoro.controlplane.spi.ExecutionMode;
import org.apache.amoro.controlplane.spi.ExecutionRequirement;
import org.apache.amoro.controlplane.spi.FormatLifecyclePlugin;
import org.apache.amoro.controlplane.spi.TableActionClass;
import org.apache.amoro.controlplane.spi.TableActionEvaluation;
import org.apache.amoro.formats.lance.LanceCompactionExecutor;
import org.apache.amoro.formats.lance.LanceCompactionInput;
import org.apache.amoro.formats.lance.LanceFormatLifecyclePlugin;
import org.apache.amoro.formats.lance.LanceTable;
import org.apache.amoro.metrics.Gauge;
import org.apache.amoro.metrics.MetricKey;
import org.apache.amoro.process.ProcessStatus;
import org.apache.amoro.resource.ResourceGroup;
import org.apache.amoro.server.AmoroManagementConf;
import org.apache.amoro.server.DefaultOptimizingService;
import org.apache.amoro.server.catalog.CatalogManager;
import org.apache.amoro.server.controlplane.UnifiedLifecycleTestFixtures.StubLanceMaintainer;
import org.apache.amoro.server.controlplane.UnifiedLifecycleTestFixtures.StubLanceMaintainerProvider;
import org.apache.amoro.server.controlplane.optimizing.OptimizingControlPlaneRuntime;
import org.apache.amoro.server.controlplane.persistence.ActionLaneEntry;
import org.apache.amoro.server.controlplane.reconcile.ActionArbiter;
import org.apache.amoro.server.controlplane.reconcile.ActionArbiter.ActionCandidate;
import org.apache.amoro.server.controlplane.reconcile.ActionArbiter.AdmissionDecision;
import org.apache.amoro.server.controlplane.reconcile.ActionArbiter.RejectionReason;
import org.apache.amoro.server.controlplane.reconcile.LifecycleCheckpoint;
import org.apache.amoro.server.controlplane.scheduler.LocalMaintenanceExecutor;
import org.apache.amoro.server.manager.FormatLifecyclePluginManager;
import org.apache.amoro.server.manager.MetricManager;
import org.apache.amoro.server.optimizing.OptimizingStatus;
import org.apache.amoro.server.optimizing.maintainer.TableMaintainerRegistry;
import org.apache.amoro.server.persistence.TableRuntimeMeta;
import org.apache.amoro.server.persistence.mapper.ResourceMapper;
import org.apache.amoro.server.persistence.mapper.TableProcessMapper;
import org.apache.amoro.server.persistence.mapper.TableRuntimeMapper;
import org.apache.amoro.server.process.ExecuteEngineManager;
import org.apache.amoro.server.process.TableProcessMeta;
import org.apache.amoro.server.resource.OptimizerManager;
import org.apache.amoro.server.table.DefaultTableRuntime;
import org.apache.amoro.server.table.DefaultTableRuntimeFactory;
import org.apache.amoro.server.table.DefaultTableService;
import org.apache.amoro.table.TableProperties;
import org.apache.amoro.utils.SerializationUtil;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * End-to-end integration tests verifying the real {@link LanceFormatLifecyclePlugin} running inside
 * the unified AMS control plane across:
 *
 * <ul>
 *   <li>Unified {@code test-lifecycle-plugins.yaml} discovery & single-instance plugin loading;
 *   <li>5-condition {@code ams_self_optimizing_tables} metric closure;
 *   <li>Distributed {@code REWRITE_DATA} ({@link CapabilityTag#CPU_GENERAL}) and {@code
 *       BUILD_INDEX} ({@link CapabilityTag#GPU_VECTOR}) routing with {@link
 *       ActionConflictPolicy#lanceVectorIndexSafe()};
 *   <li>{@link ExecutionMode#LOCAL_AMS_MAINTENANCE} interface reservation for {@code
 *       PRUNE_VERSIONS} and {@code RECLAIM_STORAGE} delegating to an injected {@link
 *       StubLanceMaintainerProvider}.
 * </ul>
 */
class TestLanceControlPlaneIntegration {

  private static final AtomicLong RUN_SEQ = new AtomicLong(System.nanoTime());

  static {
    Action.register(LanceFormatLifecyclePlugin.PRUNE_VERSIONS_ACTION_NAME);
    Action.register(TableActionClass.RECLAIM_STORAGE.defaultActionName());
  }

  private Object previousMetrics;

  @BeforeEach
  void resetSharedFixtures() throws Exception {
    ControlPlaneDerbyFixture.clearAll();
    previousMetrics = swapMetricManager(null);
  }

  @AfterEach
  void restoreSharedFixtures() throws Exception {
    try {
      MetricManager.dispose();
    } finally {
      try {
        swapMetricManager(previousMetrics);
      } finally {
        previousMetrics = null;
        ControlPlaneDerbyFixture.clearAll();
      }
    }
  }

  @Test
  void realLancePluginRoutesRewriteGpuIndexAndLocalMaintenanceEndToEnd(@TempDir Path tempDir)
      throws Exception {
    ControlPlaneDerbyFixture derby = new ControlPlaneDerbyFixture();
    Path yaml = UnifiedLifecycleTestFixtures.copyTestLifecyclePluginsYaml(tempDir.resolve("conf"));
    Configurations config = new Configurations();
    config.set(AmoroManagementConf.OPTIMIZER_POLLING_TIMEOUT, Duration.ofMillis(100));

    ExecuteEngineManager engineManager = new ExecuteEngineManager();
    engineManager.initialize();
    FormatLifecyclePluginManager pluginManager = new FormatLifecyclePluginManager(yaml);
    pluginManager.initialize(config, engineManager);

    FormatLifecyclePlugin loadedPlugin = pluginManager.getPluginForFormat(LanceTable.LANCE_FORMAT);
    assertTrue(loadedPlugin instanceof LanceFormatLifecyclePlugin);
    assertTrue(pluginManager.isOptimizingEnabled(LanceTable.LANCE_FORMAT));

    DefaultTableRuntimeFactory runtimeFactory =
        UnifiedLifecycleTestFixtures.runtimeFactoryWithLance();
    runtimeFactory.initializeLifecyclePlugins(pluginManager.listEnabledPlugins());

    StubLanceMaintainerProvider stubProvider =
        UnifiedLifecycleTestFixtures.stubLanceMaintainerProvider().executeOnLanceTable();

    Path tableDir = tempDir.resolve("lance-vectors");
    LanceTable lanceTable = UnifiedLifecycleTestFixtures.createLanceTable(tableDir, "vectors", 3);
    assertEquals(3, lanceTable.manifest().fragments().size());
    assertNull(lanceTable.manifest().indexPath());

    ServerTableIdentifier tableId = derby.createTable("vectors", LanceTable.LANCE_FORMAT, 0);
    String groupName = "lance-group-" + RUN_SEQ.incrementAndGet();
    ResourceGroup group = new ResourceGroup.Builder(groupName, "local").build();
    derby.write(ResourceMapper.class, mapper -> mapper.insertResourceGroup(group));

    Map<String, String> tableProps = new HashMap<>();
    tableProps.put(TableProperties.ENABLE_SELF_OPTIMIZING, "true");
    tableProps.put(TableProperties.SELF_OPTIMIZING_GROUP, groupName);
    tableProps.put(TableProperties.SELF_OPTIMIZING_MIN_PLAN_INTERVAL, "0");
    derby.transaction(
        () -> {
          TableRuntimeMeta meta =
              derby.read(TableRuntimeMapper.class, mapper -> mapper.selectRuntime(tableId.getId()));
          meta.setGroupName(groupName);
          meta.setTableConfig(tableProps);
          derby.write(
              TableRuntimeMapper.class,
              mapper -> mapper.updateRuntimeIfVersion(meta, 0L, meta.getStateVersion()));
        });

    CatalogManager catalogs = mock(CatalogManager.class);
    CatalogMeta catalogMeta = new CatalogMeta();
    catalogMeta.setCatalogName(tableId.getCatalog());
    when(catalogs.listCatalogMetas()).thenReturn(Collections.singletonList(catalogMeta));
    when(catalogs.loadTable(any())).thenAnswer(ignored -> lanceTable);

    OptimizerManager optimizerManager = mock(OptimizerManager.class);
    when(optimizerManager.listResourceGroups()).thenReturn(Collections.singletonList(group));

    DefaultTableService tables =
        new DefaultTableService(config, catalogs, runtimeFactory, null, null, pluginManager);
    DefaultOptimizingService service =
        new DefaultOptimizingService(
            config,
            catalogs,
            optimizerManager,
            tables,
            null,
            null,
            pluginManager,
            engineManager,
            null);

    injectLanceMaintainerRegistry(
        service.controlPlane(),
        UnifiedLifecycleTestFixtures.maintainerRegistryWithLance(stubProvider));

    try {
      tables.addHandlerChain(service.getTableRuntimeHandler());
      tables.initialize();

      DefaultTableRuntime runtime = (DefaultTableRuntime) tables.getRuntime(tableId.getId());
      assertNotNull(runtime);
      attachLanceRuntime(service, runtime);
      assertTrue(runtime.hasManagedLifecycle());
      runtime.requestManagedEvaluation();

      // Condition 5: counted with 0 online optimizers before any optimizer registers.
      assertSelfOptimizingGauge(tableId.getCatalog(), 1L, 0L);

      // Step 1: Register CPU-only optimizer -> receives REWRITE_DATA (CPU_GENERAL), never
      // BUILD_INDEX (GPU_VECTOR).
      String cpuToken = authenticate(service, groupName, CapabilityTag.CPU_GENERAL);
      OptimizingTask rewriteTask = poll(service, cpuToken);
      long rewritePid = rewriteTask.getTaskId().getProcessId();
      LanceCompactionInput rewriteInput =
          SerializationUtil.simpleDeserialize(rewriteTask.getTaskInput());
      assertEquals(TableActionClass.REWRITE_DATA, rewriteInput.getActionClass());
      // Strict serial slot: while REWRITE_DATA is executing, no second task is scheduled.
      assertNull(service.pollTask(cpuToken, 0));

      service.ackTask(cpuToken, 0, rewriteTask.getTaskId());
      service.completeTask(
          cpuToken,
          new OptimizingTaskResult(rewriteTask.getTaskId(), 0)
              .setSummary(rewriteTask.getProperties())
              .setTaskOutput(
                  SerializationUtil.simpleSerialize(
                      new LanceCompactionExecutor(rewriteInput).execute())));

      await(
          () ->
              lanceTable.manifest().fragments().size() == 1
                  && lanceTable.manifest().version() == 2L
                  && derby.process(rewritePid).getStatus() == ProcessStatus.SUCCESS);
      // PRUNE_VERSIONS may already have run while BUILD_INDEX waits for a GPU optimizer.
      assertTrue(lanceTable.hasHistory() || stubProvider.expireSnapshotsCalls() >= 1);

      // Step 2: Now BUILD_INDEX (GPU_VECTOR) is pending; CPU-only optimizer cannot poll it.
      runtime.requestManagedEvaluation();
      for (int i = 0; i < 3; i++) {
        assertNull(service.pollTask(cpuToken, 0));
      }

      // Register GPU optimizer -> receives BUILD_INDEX (GPU_VECTOR).
      String gpuToken = authenticate(service, groupName, CapabilityTag.GPU_VECTOR);
      OptimizingTask indexTask = poll(service, gpuToken);
      long indexPid = indexTask.getTaskId().getProcessId();
      LanceCompactionInput indexInput =
          SerializationUtil.simpleDeserialize(indexTask.getTaskInput());
      assertEquals(TableActionClass.BUILD_INDEX, indexInput.getActionClass());

      service.ackTask(gpuToken, 0, indexTask.getTaskId());
      service.completeTask(
          gpuToken,
          new OptimizingTaskResult(indexTask.getTaskId(), 0)
              .setSummary(indexTask.getProperties())
              .setTaskOutput(
                  SerializationUtil.simpleSerialize(
                      new LanceCompactionExecutor(indexInput).execute())));

      await(
          () ->
              lanceTable.manifest().indexPath() != null
                  && Files.exists(lanceTable.manifest().indexPath())
                  && lanceTable.manifest().version() == 3L
                  && derby.process(indexPid).getStatus() == ProcessStatus.SUCCESS
                  && runtime.getOptimizingStatus() == OptimizingStatus.IDLE);

      // Step 3: LOCAL_AMS_MAINTENANCE interface reservations drive PRUNE_VERSIONS then
      // RECLAIM_STORAGE end-to-end through LocalMaintenanceExecutor -> StubLanceMaintainerProvider.
      runtime.requestManagedEvaluation();
      await(
          () ->
              stubProvider.expireSnapshotsCalls() >= 1
                  && !lanceTable.hasHistory()
                  && hasSucceededProcess(
                      tableId.getId(),
                      derby,
                      LanceFormatLifecyclePlugin.PRUNE_VERSIONS_ACTION_NAME));

      // Now unreferenced fragments exist on disk and PRUNE_VERSIONS has settled; wake evaluation
      // for RECLAIM_STORAGE.
      runtime.requestManagedEvaluation();
      await(
          () ->
              stubProvider.cleanOrphanFilesCalls() >= 1
                  && !lanceTable.hasUnreferencedFragments()
                  && hasSucceededProcess(
                      tableId.getId(),
                      derby,
                      TableActionClass.RECLAIM_STORAGE.defaultActionName()));

      List<TableProcessMeta> allProcesses =
          derby.read(
              TableProcessMapper.class,
              mapper -> mapper.listProcessMeta(tableId.getId(), null, null));
      assertProcessSucceeded(
          allProcesses,
          LanceFormatLifecyclePlugin.PRUNE_VERSIONS_ACTION_NAME,
          TableActionClass.EXPIRE_VERSIONS,
          ActionArbiter.LOCAL_AMS_ENGINE);
      assertProcessSucceeded(
          allProcesses,
          TableActionClass.RECLAIM_STORAGE.defaultActionName(),
          TableActionClass.RECLAIM_STORAGE,
          ActionArbiter.LOCAL_AMS_ENGINE);
      TableProcessMeta rewriteMeta = derby.process(rewritePid);
      assertNotNull(rewriteMeta);
      assertEquals(ProcessStatus.SUCCESS, rewriteMeta.getStatus());
      assertEquals(TableActionClass.REWRITE_DATA.name(), rewriteMeta.getActionClass());
      assertEquals(ActionArbiter.OPTIMIZER_ENGINE, rewriteMeta.getExecutionEngine());
      TableProcessMeta indexMeta = derby.process(indexPid);
      assertNotNull(indexMeta);
      assertEquals(ProcessStatus.SUCCESS, indexMeta.getStatus());
      assertEquals(TableActionClass.BUILD_INDEX.name(), indexMeta.getActionClass());
      assertEquals(ActionArbiter.OPTIMIZER_ENGINE, indexMeta.getExecutionEngine());

      StubLanceMaintainer lastMaintainer = stubProvider.lastCreated();
      assertNotNull(lastMaintainer);
      assertTrue(Files.exists(lanceTable.manifest().fragments().get(0)));
      assertTrue(Files.exists(lanceTable.manifest().indexPath()));

      await(() -> runtime.getOptimizingStatus() == OptimizingStatus.IDLE);
    } finally {
      service.dispose();
      tables.dispose();
      pluginManager.close();
      engineManager.close();
    }
  }

  @Test
  void fiveConditionSelfOptimizingTableMetricClosureForLance(@TempDir Path tempDir)
      throws Exception {
    ControlPlaneDerbyFixture derby = new ControlPlaneDerbyFixture();
    Path enabledYaml =
        UnifiedLifecycleTestFixtures.copyTestLifecyclePluginsYaml(tempDir.resolve("enabled-conf"));
    Configurations config = new Configurations();

    // Part A: Plugin enabled + optimizing.enabled=true -> groupless table AND 0-core grouped table
    // both count under enabled=true, and table-level switch flips count immediately.
    ExecuteEngineManager engineManager = new ExecuteEngineManager();
    engineManager.initialize();
    FormatLifecyclePluginManager enabledPlugins = new FormatLifecyclePluginManager(enabledYaml);
    enabledPlugins.initialize(config, engineManager);

    DefaultTableRuntimeFactory runtimeFactory =
        UnifiedLifecycleTestFixtures.runtimeFactoryWithLance();
    runtimeFactory.initializeLifecyclePlugins(enabledPlugins.listEnabledPlugins());

    LanceTable grouplessLance =
        UnifiedLifecycleTestFixtures.createLanceTable(tempDir.resolve("groupless"), "groupless", 2);
    LanceTable zeroCoreLance =
        UnifiedLifecycleTestFixtures.createLanceTable(tempDir.resolve("zerocore"), "zerocore", 2);

    ServerTableIdentifier grouplessId = derby.createTable("groupless", LanceTable.LANCE_FORMAT, 0);
    ServerTableIdentifier zeroCoreId = derby.createTable("zerocore", LanceTable.LANCE_FORMAT, 0);

    String zeroCoreGroup = "zero-core-group-" + RUN_SEQ.incrementAndGet();
    ResourceGroup group = new ResourceGroup.Builder(zeroCoreGroup, "local").build();
    derby.write(ResourceMapper.class, mapper -> mapper.insertResourceGroup(group));

    derby.transaction(
        () -> {
          TableRuntimeMeta m1 =
              derby.read(
                  TableRuntimeMapper.class, mapper -> mapper.selectRuntime(grouplessId.getId()));
          m1.setGroupName("missing-group");
          m1.setTableConfig(
              Collections.singletonMap(TableProperties.ENABLE_SELF_OPTIMIZING, "true"));
          derby.write(TableRuntimeMapper.class, mapper -> mapper.updateRuntime(m1));

          TableRuntimeMeta m2 =
              derby.read(
                  TableRuntimeMapper.class, mapper -> mapper.selectRuntime(zeroCoreId.getId()));
          m2.setGroupName(zeroCoreGroup);
          Map<String, String> props2 = new HashMap<>();
          props2.put(TableProperties.ENABLE_SELF_OPTIMIZING, "true");
          props2.put(TableProperties.SELF_OPTIMIZING_GROUP, zeroCoreGroup);
          m2.setTableConfig(props2);
          derby.write(TableRuntimeMapper.class, mapper -> mapper.updateRuntime(m2));
        });

    CatalogManager catalogs = mock(CatalogManager.class);
    CatalogMeta catalogMeta = new CatalogMeta();
    catalogMeta.setCatalogName(grouplessId.getCatalog());
    when(catalogs.listCatalogMetas()).thenReturn(Collections.singletonList(catalogMeta));
    when(catalogs.loadTable(any()))
        .thenAnswer(
            inv -> {
              ServerTableIdentifier req = inv.getArgument(0);
              return req.getId().equals(grouplessId.getId()) ? grouplessLance : zeroCoreLance;
            });

    DefaultTableService tables =
        new DefaultTableService(config, catalogs, runtimeFactory, null, null, enabledPlugins);
    try {
      tables.initialize();
      DefaultTableRuntime r1 = (DefaultTableRuntime) tables.getRuntime(grouplessId.getId());
      DefaultTableRuntime r2 = (DefaultTableRuntime) tables.getRuntime(zeroCoreId.getId());
      assertNotNull(r1);
      assertNotNull(r2);
      assertEquals("missing-group", r1.getGroupName());
      assertSelfOptimizingGauge(grouplessId.getCatalog(), 2L, 0L);

      // Condition 3: table self-optimizing.enabled=false flips r1 to enabled=false.
      r1.getTableConfig().put(TableProperties.ENABLE_SELF_OPTIMIZING, "false");
      assertSelfOptimizingGauge(grouplessId.getCatalog(), 1L, 1L);
      r1.getTableConfig().put(TableProperties.ENABLE_SELF_OPTIMIZING, "true");
      assertSelfOptimizingGauge(grouplessId.getCatalog(), 2L, 0L);
    } finally {
      tables.dispose();
      enabledPlugins.close();
      engineManager.close();
    }

    // Part B: Condition 2 (plugin optimizing.enabled="false") -> flips all Lance tables to
    // enabled=false even when table self-optimizing.enabled=true.
    MetricManager.dispose();
    swapMetricManager(null);

    Path disabledOptDir = tempDir.resolve("disabled-opt-conf");
    Files.createDirectories(disabledOptDir);
    Path disabledOptYaml = disabledOptDir.resolve(FormatLifecyclePluginManager.CONFIG_FILE_NAME);
    String disabledYamlContent =
        "lifecycle-plugins:\n"
            + "  - name: lance\n"
            + "    enabled: true\n"
            + "    priority: 100\n"
            + "    properties:\n"
            + "      optimizing.enabled: \"false\"\n"
            + "      prune-versions.enabled: \"true\"\n"
            + "      reclaim-storage.enabled: \"true\"\n";
    Files.write(disabledOptYaml, disabledYamlContent.getBytes(StandardCharsets.UTF_8));

    ExecuteEngineManager engineManager2 = new ExecuteEngineManager();
    engineManager2.initialize();
    FormatLifecyclePluginManager disabledOptPlugins =
        new FormatLifecyclePluginManager(disabledOptYaml);
    disabledOptPlugins.initialize(config, engineManager2);
    assertFalse(disabledOptPlugins.isOptimizingEnabled(LanceTable.LANCE_FORMAT));

    DefaultTableRuntimeFactory runtimeFactory2 =
        UnifiedLifecycleTestFixtures.runtimeFactoryWithLance();
    runtimeFactory2.initializeLifecyclePlugins(disabledOptPlugins.listEnabledPlugins());
    DefaultTableService tables2 =
        new DefaultTableService(config, catalogs, runtimeFactory2, null, null, disabledOptPlugins);
    try {
      tables2.initialize();
      assertSelfOptimizingGauge(grouplessId.getCatalog(), 0L, 2L);
    } finally {
      tables2.dispose();
      disabledOptPlugins.close();
      engineManager2.close();
    }
  }

  @Test
  void actionConflictPolicyLanceVectorIndexSafeAndCapabilityRoutingDirect(@TempDir Path tempDir)
      throws Exception {
    Path yaml = UnifiedLifecycleTestFixtures.copyTestLifecyclePluginsYaml(tempDir.resolve("conf"));
    try (FormatLifecyclePluginManager pluginManager = new FormatLifecyclePluginManager(yaml)) {
      pluginManager.initialize();
      FormatLifecyclePlugin plugin = pluginManager.getPluginForFormat(LanceTable.LANCE_FORMAT);
      assertNotNull(plugin);

      LanceTable table =
          UnifiedLifecycleTestFixtures.createLanceTable(tempDir.resolve("table"), "vec_direct", 2);
      DefaultTableRuntime runtime = mock(DefaultTableRuntime.class);
      when(runtime.getFormat()).thenReturn(LanceTable.LANCE_FORMAT);
      when(runtime.getTableIdentifier())
          .thenReturn(
              ServerTableIdentifier.of(
                  9001L, "catalog", "db", "vec_direct", LanceTable.LANCE_FORMAT));

      TableActionEvaluation rewriteEval =
          plugin.evaluate(
              ActionEvalContext.builder(runtime, TableActionClass.REWRITE_DATA)
                  .table(table)
                  .build());
      TableActionEvaluation indexEval =
          plugin.evaluate(
              ActionEvalContext.builder(runtime, TableActionClass.BUILD_INDEX)
                  .table(table)
                  .build());
      assertTrue(rewriteEval.isNecessary());
      assertTrue(indexEval.isNecessary());
      assertEquals(
          ExecutionRequirement.optimizerTasks(CapabilityTag.CPU_GENERAL),
          rewriteEval.getExecutionRequirement());
      assertEquals(
          ExecutionRequirement.optimizerTasks(CapabilityTag.GPU_VECTOR),
          indexEval.getExecutionRequirement());

      // Conflict policy matches ActionConflictPolicy.lanceVectorIndexSafe(): REWRITE_DATA <->
      // BUILD_INDEX mutually exclusive in both directions.
      ActionConflictPolicy policy = plugin.conflictPolicy(LanceTable.LANCE_FORMAT);
      assertTrue(policy.conflictsWith(rewriteEval.getDescriptor(), indexEval.getDescriptor()));
      assertTrue(policy.conflictsWith(indexEval.getDescriptor(), rewriteEval.getDescriptor()));

      ActionArbiter arbiter = new ActionArbiter(policy);
      ActionCandidate rewriteCandidate =
          ActionCandidate.of(
              LifecycleCheckpoint.actionKey(rewriteEval.getDescriptor()), rewriteEval, null);
      ActionCandidate indexCandidate =
          ActionCandidate.of(
              LifecycleCheckpoint.actionKey(indexEval.getDescriptor()), indexEval, null);

      AdmissionDecision first =
          arbiter.admitNewAction(
              java.util.Arrays.asList(indexCandidate, rewriteCandidate),
              false,
              Collections.emptyList(),
              Collections.emptyList(),
              Collections.emptyList(),
              1_000L);
      assertTrue(first.isAdmitted());
      assertEquals(
          TableActionClass.REWRITE_DATA, first.getWinnerDescriptor().get().getActionClass());
      assertEquals(
          CapabilityTag.CPU_GENERAL, first.getWinnerRequirement().get().getRequiredCapability());

      // While REWRITE_DATA holds the single active lane, BUILD_INDEX is rejected with
      // ACTIVE_CONFLICT.
      ActionLaneEntry activeRewriteLane =
          new ActionLaneEntry(
              101L,
              TableActionClass.REWRITE_DATA,
              rewriteEval.getDescriptor().getActionName(),
              ActionUrgency.REWRITE,
              ActionArbiter.OPTIMIZER_ENGINE,
              null,
              1_000L);
      AdmissionDecision blocked =
          arbiter.admitNewAction(
              Collections.singletonList(indexCandidate),
              false,
              Collections.singletonList(activeRewriteLane),
              Collections.emptyList(),
              Collections.emptyList(),
              1_000L);
      assertFalse(blocked.isAdmitted());
      assertEquals(RejectionReason.ACTIVE_CONFLICT, blocked.getTableRejectionReason());

      // Once lane clears and REWRITE_DATA is no longer needed, BUILD_INDEX (GPU_VECTOR) is
      // admitted.
      AdmissionDecision second =
          arbiter.admitNewAction(
              Collections.singletonList(indexCandidate),
              false,
              Collections.emptyList(),
              Collections.emptyList(),
              Collections.emptyList(),
              2_000L);
      assertTrue(second.isAdmitted());
      assertEquals(
          TableActionClass.BUILD_INDEX, second.getWinnerDescriptor().get().getActionClass());
      assertEquals(
          CapabilityTag.GPU_VECTOR, second.getWinnerRequirement().get().getRequiredCapability());
    }
  }

  private static void attachLanceRuntime(
      DefaultOptimizingService service, DefaultTableRuntime runtime)
      throws ReflectiveOperationException {
    Method attach =
        DefaultOptimizingService.class.getDeclaredMethod(
            "attachTableStartup", DefaultTableRuntime.class);
    attach.setAccessible(true);
    attach.invoke(service, runtime);
  }

  private static void injectLanceMaintainerRegistry(
      OptimizingControlPlaneRuntime controlPlane, TableMaintainerRegistry customRegistry)
      throws ReflectiveOperationException {
    Field executorField =
        OptimizingControlPlaneRuntime.class.getDeclaredField("localMaintenanceExecutor");
    executorField.setAccessible(true);
    LocalMaintenanceExecutor executor = (LocalMaintenanceExecutor) executorField.get(controlPlane);
    assertNotNull(executor, "Expected LocalMaintenanceExecutor to be wired");
    Field maintainersField = LocalMaintenanceExecutor.class.getDeclaredField("maintainers");
    maintainersField.setAccessible(true);
    maintainersField.set(executor, customRegistry);
  }

  private static boolean hasSucceededProcess(
      long tableId, ControlPlaneDerbyFixture derby, String expectedActionName) {
    List<TableProcessMeta> procs =
        derby.read(
            TableProcessMapper.class,
            mapper -> mapper.listProcessMeta(tableId, null, ProcessStatus.SUCCESS));
    return procs != null
        && procs.stream().anyMatch(proc -> expectedActionName.equals(proc.getProcessType()));
  }

  private static void assertProcessSucceeded(
      List<TableProcessMeta> processes,
      String expectedActionName,
      TableActionClass expectedActionClass,
      String expectedEngine) {
    assertTrue(
        processes.stream()
            .anyMatch(
                proc ->
                    expectedActionName.equals(proc.getProcessType())
                        && expectedActionClass.name().equals(proc.getActionClass())
                        && expectedEngine.equals(proc.getExecutionEngine())
                        && proc.getStatus() == ProcessStatus.SUCCESS),
        "Expected SUCCESS process for action="
            + expectedActionName
            + ", class="
            + expectedActionClass
            + ", engine="
            + expectedEngine
            + ", got="
            + processes);
  }

  private static String authenticate(
      DefaultOptimizingService service, String group, CapabilityTag capability) {
    Map<String, String> props =
        Collections.singletonMap(OptimizerProperties.OPTIMIZER_CAPABILITIES, capability.value());
    return service.authenticate(
        new OptimizerRegisterInfo()
            .setGroupName(group)
            .setThreadCount(1)
            .setProperties(props)
            .setStartTime(System.currentTimeMillis()));
  }

  private static OptimizingTask poll(DefaultOptimizingService service, String token)
      throws InterruptedException {
    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
    do {
      OptimizingTask task = service.pollTask(token, 0);
      if (task != null) {
        return task;
      }
      Thread.sleep(10);
    } while (System.nanoTime() < deadline);
    throw new AssertionError("No managed optimizer task became ready");
  }

  private static void assertSelfOptimizingGauge(
      String catalog, long expectedEnabled, long expectedDisabled) {
    assertEquals(expectedEnabled, gauge(catalog, true));
    assertEquals(expectedDisabled, gauge(catalog, false));
  }

  private static long gauge(String catalog, boolean enabled) {
    Map<String, String> tags = new HashMap<>();
    tags.put("catalog", catalog);
    tags.put("format", LanceTable.LANCE_FORMAT.name());
    tags.put("enabled", Boolean.toString(enabled));
    return MetricManager.getInstance().getGlobalRegistry().getMetrics().entrySet().stream()
        .filter(
            entry -> {
              MetricKey key = entry.getKey();
              return key.getDefine().getName().equals("ams_self_optimizing_tables")
                  && tags.entrySet().stream()
                      .allMatch(tag -> tag.getValue().equals(key.valueOfTag(tag.getKey())));
            })
        .mapToLong(entry -> ((Number) ((Gauge<?>) entry.getValue()).getValue()).longValue())
        .findFirst()
        .orElseThrow(() -> new AssertionError("Missing ams_self_optimizing_tables gauge " + tags));
  }

  @FunctionalInterface
  private interface CheckedCondition {
    boolean getAsBoolean() throws Exception;
  }

  private static void await(CheckedCondition condition) throws Exception {
    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(15);
    while (!condition.getAsBoolean() && System.nanoTime() < deadline) {
      Thread.sleep(10);
    }
    assertTrue(condition.getAsBoolean(), "Control-plane condition did not converge in time");
  }

  private static Object swapMetricManager(Object next) throws ReflectiveOperationException {
    Field field = MetricManager.class.getDeclaredField("INSTANCE");
    field.setAccessible(true);
    Object previous = field.get(null);
    field.set(null, next);
    return previous;
  }
}
