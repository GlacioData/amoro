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

import org.apache.amoro.ServerTableIdentifier;
import org.apache.amoro.TableFormat;
import org.apache.amoro.api.CatalogMeta;
import org.apache.amoro.api.OptimizerRegisterInfo;
import org.apache.amoro.api.OptimizingTask;
import org.apache.amoro.api.OptimizingTaskResult;
import org.apache.amoro.config.Configurations;
import org.apache.amoro.formats.iceberg.IcebergTable;
import org.apache.amoro.formats.iceberg.process.IcebergProcessFactory;
import org.apache.amoro.formats.paimon.PaimonTable;
import org.apache.amoro.formats.paimon.optimizing.PaimonCompactionExecutor;
import org.apache.amoro.formats.paimon.optimizing.PaimonCompactionExecutorFactory;
import org.apache.amoro.formats.paimon.optimizing.PaimonCompactionInput;
import org.apache.amoro.formats.paimon.process.PaimonProcessFactory;
import org.apache.amoro.metrics.Gauge;
import org.apache.amoro.metrics.MetricKey;
import org.apache.amoro.optimizing.OptimizingExecutorFactory;
import org.apache.amoro.optimizing.TableOptimizing;
import org.apache.amoro.optimizing.TaskProperties;
import org.apache.amoro.process.ProcessStatus;
import org.apache.amoro.resource.ResourceGroup;
import org.apache.amoro.server.AmoroManagementConf;
import org.apache.amoro.server.AmoroServiceContainer;
import org.apache.amoro.server.DefaultOptimizingService;
import org.apache.amoro.server.catalog.CatalogManager;
import org.apache.amoro.server.controlplane.persistence.CommitReceiptStore;
import org.apache.amoro.server.controlplane.persistence.VersionPinStore;
import org.apache.amoro.server.controlplane.reconcile.TableTransitions;
import org.apache.amoro.server.manager.MetricManager;
import org.apache.amoro.server.optimizing.OptimizerGroupMetrics;
import org.apache.amoro.server.optimizing.OptimizingStatus;
import org.apache.amoro.server.optimizing.TestPaimonOptimizingE2E;
import org.apache.amoro.server.persistence.SqlSessionFactoryProvider;
import org.apache.amoro.server.persistence.mapper.OptimizingProcessMapper;
import org.apache.amoro.server.persistence.mapper.ResourceMapper;
import org.apache.amoro.server.persistence.mapper.TableRuntimeMapper;
import org.apache.amoro.server.process.ProcessService.ExecuteEngineManager;
import org.apache.amoro.server.process.TableProcessFactoryManager;
import org.apache.amoro.server.resource.OptimizerManager;
import org.apache.amoro.server.table.DefaultTableRuntime;
import org.apache.amoro.server.table.DefaultTableRuntimeFactory;
import org.apache.amoro.server.table.DefaultTableService;
import org.apache.amoro.server.table.TableOptimizingMetrics;
import org.apache.amoro.shade.jackson2.com.fasterxml.jackson.databind.JsonNode;
import org.apache.amoro.shade.jackson2.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.amoro.table.TableMetaStore;
import org.apache.amoro.table.TableProperties;
import org.apache.amoro.utils.SerializationUtil;
import org.apache.hadoop.conf.Configuration;
import org.apache.ibatis.executor.Executor;
import org.apache.ibatis.mapping.MappedStatement;
import org.apache.ibatis.plugin.Interceptor;
import org.apache.ibatis.plugin.Intercepts;
import org.apache.ibatis.plugin.Invocation;
import org.apache.ibatis.plugin.Signature;
import org.apache.ibatis.session.ResultHandler;
import org.apache.ibatis.session.RowBounds;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.data.GenericAppenderFactory;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.encryption.EncryptedFiles;
import org.apache.iceberg.hadoop.HadoopTables;
import org.apache.iceberg.io.DataWriter;
import org.apache.iceberg.types.Types;
import org.apache.paimon.Snapshot;
import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.schema.SchemaChange;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.Table;
import org.apache.paimon.table.sink.BatchTableCommit;
import org.apache.paimon.table.sink.BatchTableWrite;
import org.apache.paimon.table.sink.BatchWriteBuilder;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.MockedConstruction;

import java.nio.file.Path;
import java.time.Duration;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BooleanSupplier;

class TestControlPlaneProductionCutover {
  private static final AtomicLong RUN_SEQ = new AtomicLong(System.nanoTime());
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

  private static Object swapMetricManager(Object next) throws ReflectiveOperationException {
    java.lang.reflect.Field field = MetricManager.class.getDeclaredField("INSTANCE");
    field.setAccessible(true);
    Object previous = field.get(null);
    field.set(null, next);
    return previous;
  }

  @Test
  void productionRpcCompactsRealPaimonTable(@TempDir Path warehouse) throws Exception {
    ControlPlaneDerbyFixture.clearAll();
    ControlPlaneDerbyFixture derby = new ControlPlaneDerbyFixture();
    ServerTableIdentifier tableId = derby.createTable("cutover", TableFormat.PAIMON, 0);
    long seq = RUN_SEQ.incrementAndGet();
    ResourceGroup group = new ResourceGroup.Builder("cutover-paimon-" + seq, "local").build();
    ResourceGroup movedGroup = new ResourceGroup.Builder("cutover-moved-" + seq, "local").build();
    LifecycleProbe probe = new LifecycleProbe(tableId.getId());
    SqlSessionFactoryProvider.getInstance().get().getConfiguration().addInterceptor(probe);
    try (Catalog catalog = TestPaimonOptimizingE2E.fsCatalog(warehouse)) {
      TestPaimonOptimizingE2E.createBucketUnawareAppendTable(catalog, "cutover", 6);
      Identifier nativeId = Identifier.create("db1", "cutover");
      catalog.alterTable(
          nativeId,
          Arrays.asList(
              SchemaChange.setOption(TableProperties.SELF_OPTIMIZING_GROUP, group.getName()),
              SchemaChange.setOption(TableProperties.SELF_OPTIMIZING_MIN_PLAN_INTERVAL, "600000")),
          false);
      PaimonTable table = new PaimonTable(tableId.getIdentifier(), catalog.getTable(nativeId));
      derby.transaction(
          () -> {
            org.apache.amoro.server.persistence.TableRuntimeMeta meta =
                derby.read(
                    TableRuntimeMapper.class, mapper -> mapper.selectRuntime(tableId.getId()));
            meta.setTableConfig(table.properties());
            meta.setGroupName(group.getName());
            derby.write(
                TableRuntimeMapper.class,
                mapper -> mapper.updateRuntimeIfVersion(meta, 0, meta.getStateVersion()));
          });
      PaimonProcessFactory factory = new PaimonProcessFactory();
      factory.open(Collections.singletonMap(PaimonProcessFactory.OPTIMIZER_ENABLED.key(), "true"));
      DefaultTableRuntimeFactory runtimeFactory = new DefaultTableRuntimeFactory();
      runtimeFactory.initialize(Collections.singletonList(factory));
      CatalogManager catalogs = mock(CatalogManager.class);
      CatalogMeta catalogMeta = new CatalogMeta();
      catalogMeta.setCatalogName(tableId.getCatalog());
      when(catalogs.listCatalogMetas()).thenReturn(Collections.singletonList(catalogMeta));
      when(catalogs.loadTable(any()))
          .thenAnswer(
              ignored -> new PaimonTable(tableId.getIdentifier(), catalog.getTable(nativeId)));
      OptimizerManager manager = mock(OptimizerManager.class);
      when(manager.listResourceGroups()).thenReturn(Arrays.asList(group, movedGroup));
      Configurations config = new Configurations();
      config.set(AmoroManagementConf.OPTIMIZER_POLLING_TIMEOUT, Duration.ofMillis(100));
      DefaultTableService tables = new DefaultTableService(config, catalogs, runtimeFactory);
      DefaultOptimizingService service =
          new DefaultOptimizingService(
              config, catalogs, manager, tables, null, null, Collections.singletonList(factory));
      try {
        derby.write(ResourceMapper.class, mapper -> mapper.insertResourceGroup(group));
        derby.write(ResourceMapper.class, mapper -> mapper.insertResourceGroup(movedGroup));
        tables.addHandlerChain(service.getTableRuntimeHandler());
        tables.initialize();
        DefaultTableRuntime runtime = (DefaultTableRuntime) tables.getRuntime(tableId.getId());
        assertTrue(runtime.hasManagedLifecycle(), "Table was not registered for managed lifecycle");
        assertTrue(runtime.getOptimizingConfig().isEnabled(), runtime.getTableConfig().toString());
        runtime.setLastPlanTime(System.currentTimeMillis());
        runtime.refresh(table);
        assertTrue(runtime.getCurrentSnapshotId() >= 0, "Missing observed snapshot");
        String token = authenticate(service, group.getName());
        await(() -> runtime.getOptimizingStatus() == OptimizingStatus.PENDING);
        org.apache.amoro.server.table.DefaultTableManager managerWithBlockers =
            new org.apache.amoro.server.table.DefaultTableManager(config, catalogs);
        org.apache.amoro.api.TableIdentifier thriftId =
            tableId.getIdentifier().buildTableIdentifier();
        managerWithBlockers.bindBlockerChanges(
            id ->
                service
                    .controlPlane()
                    .blockerChanged(org.apache.amoro.table.TableIdentifier.of(id)));
        org.apache.amoro.api.Blocker blocker =
            managerWithBlockers.block(
                thriftId,
                Collections.singletonList(org.apache.amoro.api.BlockableOperation.OPTIMIZE),
                Collections.emptyMap());
        runtime.setLastPlanTime(0);
        assertNull(service.pollTask(token, 0));
        assertEquals(OptimizingStatus.PENDING, runtime.getOptimizingStatus());
        org.apache.amoro.table.TableSummary summaryWhileBlocked =
            derby
                .read(TableRuntimeMapper.class, mapper -> mapper.selectRuntime(tableId.getId()))
                .getTableSummary();
        assertTrue(summaryWhileBlocked.getPendingFileCount() > 0);
        assertTrue(summaryWhileBlocked.getPendingFileSize() > 0);
        managerWithBlockers.renewBlocker(thriftId, blocker.getBlockerId());
        managerWithBlockers.releaseBlocker(thriftId, blocker.getBlockerId());
        OptimizingTask task = poll(service, token);
        long pid = task.getTaskId().getProcessId();
        DeniedTaskOutput.read.set(false);
        service.ackTask(token, 0, task.getTaskId());
        service.completeTask(
            token,
            new OptimizingTaskResult(task.getTaskId(), 0)
                .setSummary(task.getProperties())
                .setTaskOutput(SerializationUtil.simpleSerialize(new DeniedTaskOutput())));
        assertFalse(DeniedTaskOutput.read.get());
        task = poll(service, token);
        assertEquals(pid, task.getTaskId().getProcessId());
        probe.queryThread = Thread.currentThread();
        try {
          for (int read = 0; read < 100; read++) {
            assertEquals(pid, runtime.getProcessId());
          }
        } finally {
          probe.queryThread = null;
        }
        assertEquals(0, probe.selects.get());
        assertNotNull(runtime.getOptimizingProcess());
        assertTrue(runtime.getOptimizingStatus().isProcessing());
        assertEquals(
            runtime.getOptimizingStatus().getCode(),
            derby
                .read(TableRuntimeMapper.class, mapper -> mapper.selectRuntime(tableId.getId()))
                .getStatusCode());
        Map<String, String> groupTag = Collections.singletonMap("group", group.getName());
        assertEquals(
            1L, gauge(OptimizerGroupMetrics.OPTIMIZER_GROUP_EXECUTING_TABLES.getName(), groupTag));
        assertTrue(
            gauge(OptimizerGroupMetrics.OPTIMIZER_GROUP_PENDING_TASKS.getName(), groupTag) > 0);
        Map<String, String> enabledTable = new HashMap<>();
        enabledTable.put("catalog", tableId.getCatalog());
        enabledTable.put("format", TableFormat.PAIMON.name());
        enabledTable.put("enabled", "true");
        assertEquals(1L, gauge("ams_self_optimizing_tables", enabledTable));
        assertTrue(new CommitReceiptStore().loadOrGetReceipt(tableId.getId()).isBound());
        do {
          assertEquals(pid, task.getTaskId().getProcessId());
          assertEquals(
              PaimonCompactionExecutorFactory.class.getName(),
              task.getProperties().get(TaskProperties.TASK_EXECUTOR_FACTORY_IMPL));
          service.ackTask(token, 0, task.getTaskId());
          assertEquals(
              1L, gauge(OptimizerGroupMetrics.OPTIMIZER_GROUP_EXECUTING_TASKS.getName(), groupTag));
          PaimonCompactionInput input = SerializationUtil.simpleDeserialize(task.getTaskInput());
          service.completeTask(
              token,
              new OptimizingTaskResult(task.getTaskId(), 0)
                  .setSummary(task.getProperties())
                  .setTaskOutput(
                      SerializationUtil.simpleSerialize(
                          new PaimonCompactionExecutor(input).execute())));
          task = service.pollTask(token, 0);
        } while (task != null);
        assertTrue(probe.finalWrite.await(10, TimeUnit.SECONDS));
        try {
          assertEquals(pid, runtime.getProcessId());
          assertNotNull(runtime.getOptimizingProcess());
        } finally {
          probe.allowCommit.countDown();
        }
        await(
            () ->
                runtime.getProcessId() == 0
                    && runtime.getOptimizingStatus() == OptimizingStatus.IDLE);
        assertEquals(ProcessStatus.SUCCESS, derby.process(pid).getStatus());
        assertTrue(Long.parseLong(derby.process(pid).getSummary().get("output-data-files")) > 0L);
        assertFalse(
            derby
                .read(
                    OptimizingProcessMapper.class,
                    mapper -> mapper.selectTaskQuotasByTime(tableId.getId(), pid))
                .isEmpty());
        assertNull(runtime.getOptimizingProcess());
        assertTrue(new VersionPinStore().loadOrGetActivePins(tableId.getId()).isEmpty());
        Snapshot snapshot =
            ((FileStoreTable) catalog.getTable(nativeId)).snapshotManager().latestSnapshot();
        assertEquals(Snapshot.CommitKind.COMPACT, snapshot.commitKind());
        assertTrue(runtime.getLastOptimizedSnapshotId() >= 0L);
        assertEquals(
            Arrays.asList("EVALUATING", "PENDING", "PLANNING", "EXECUTING", "COMMITTING", "IDLE"),
            probe.phases);
        assertEquals(
            1L, gauge(OptimizerGroupMetrics.OPTIMIZER_GROUP_IDLE_TABLES.getName(), groupTag));

        long maintenanceId = 79;
        org.apache.amoro.process.TableProcessStore maintenance =
            mock(org.apache.amoro.process.TableProcessStore.class);
        org.apache.amoro.process.ExecuteEngine maintenanceEngine =
            mock(org.apache.amoro.process.ExecuteEngine.class);
        when(maintenance.getExternalProcessIdentifier()).thenReturn("independent-job");
        when(maintenance.getStatus()).thenReturn(ProcessStatus.RUNNING);
        when(maintenanceEngine.getStatusInfo("independent-job"))
            .thenReturn(org.apache.amoro.process.ProcessStatusInfo.of(ProcessStatus.RUNNING));
        assertTrue(
            service
                .controlPlane()
                .externalTracker()
                .adoptRecovered(
                    tableId.getId(),
                    maintenanceId,
                    mock(org.apache.amoro.process.TableProcess.class),
                    maintenance,
                    maintenanceEngine,
                    (tableIdValue, processId, status) -> {}));

        catalog.alterTable(
            nativeId,
            Arrays.asList(
                SchemaChange.setOption(TableProperties.SELF_OPTIMIZING_GROUP, movedGroup.getName()),
                SchemaChange.setOption(TableProperties.SELF_OPTIMIZING_MIN_PLAN_INTERVAL, "0")),
            false);
        Table moved = catalog.getTable(nativeId);
        appendFiles(moved);
        runtime.refresh(new PaimonTable(tableId.getIdentifier(), catalog.getTable(nativeId)));
        assertEquals(movedGroup.getName(), runtime.getGroupName());
        assertTrue(
            service.controlPlane().externalTracker().isTracked(tableId.getId(), maintenanceId));
        String tableIdleMetric = TableOptimizingMetrics.TABLE_OPTIMIZING_STATUS_IN_IDLE.getName();
        Map<String, String> tableTags = new HashMap<>();
        tableTags.put("catalog", tableId.getCatalog());
        tableTags.put("database", tableId.getDatabase());
        tableTags.put("table", tableId.getTableName());
        tableTags.put("group", group.getName());
        assertFalse(
            MetricManager.getInstance().getGlobalRegistry().getMetrics().keySet().stream()
                .anyMatch(key -> matches(key, tableIdleMetric, tableTags)));
        tableTags.put("group", movedGroup.getName());
        gauge(tableIdleMetric, tableTags);
        assertNull(service.pollTask(token, 0));
        String movedToken = authenticate(service, movedGroup.getName());
        OptimizingTask canceled = poll(service, movedToken);
        assertEquals(
            0L, gauge(OptimizerGroupMetrics.OPTIMIZER_GROUP_IDLE_TABLES.getName(), groupTag));
        assertTrue(service.cancelProcess(canceled.getTaskId().getProcessId()));
        await(
            () ->
                runtime.getProcessId() == 0
                    && runtime.getOptimizingStatus() == OptimizingStatus.IDLE);
        assertEquals(
            ProcessStatus.CLOSED, derby.process(canceled.getTaskId().getProcessId()).getStatus());
        appendFiles(catalog.getTable(nativeId));
        runtime.refresh(new PaimonTable(tableId.getIdentifier(), catalog.getTable(nativeId)));
        long retiredPid = poll(service, movedToken).getTaskId().getProcessId();
        service.deleteResourceGroup(movedGroup.getName());
        await(
            () ->
                derby.process(retiredPid).getStatus() == ProcessStatus.CLOSED
                    && runtime.getProcessId() == 0);
        assertFalse(new CommitReceiptStore().loadOrGetReceipt(tableId.getId()).isBound());
        assertTrue(new VersionPinStore().loadOrGetActivePins(tableId.getId()).isEmpty());

        await(() -> !service.controlPlane().isRetiringGroup(movedGroup.getName()));
        service.createResourceGroup(movedGroup);
        appendFiles(catalog.getTable(nativeId));
        runtime.refresh(new PaimonTable(tableId.getIdentifier(), catalog.getTable(nativeId)));
        runtime.refreshManagedLifecycle();
        String reopened = authenticate(service, movedGroup.getName());
        long droppedPid = poll(service, reopened).getTaskId().getProcessId();
        probe.captureDropOrder = true;
        try {
          tables.disposeTable(tableId);
        } finally {
          probe.captureDropOrder = false;
        }
        assertEquals(
            Arrays.asList("deleteTableIdById", "lockRuntimeRow", "deleteRuntime"),
            probe.dropStatements);
        assertFalse(
            service.controlPlane().externalTracker().isTracked(tableId.getId(), maintenanceId));
        assertEquals(ProcessStatus.CLOSED, derby.process(droppedPid).getStatus());
        assertTrue(
            derby
                .read(
                    OptimizingProcessMapper.class,
                    mapper ->
                        mapper.selectOptimizeTaskMetasWithoutFailReasonByProcess(
                            tableId.getId(), droppedPid))
                .stream()
                .allMatch(
                    taskMeta ->
                        taskMeta.getStatus()
                            == org.apache.amoro.server.optimizing.TaskRuntime.Status.CANCELED));
        assertFalse(new CommitReceiptStore().loadOrGetReceipt(tableId.getId()).isBound());
        assertTrue(new VersionPinStore().loadOrGetActivePins(tableId.getId()).isEmpty());
        assertNull(tables.getRuntime(tableId.getId()));
        assertEquals(0L, gauge("ams_self_optimizing_tables", enabledTable));
        assertNull(service.pollTask(reopened, 0));
      } finally {
        probe.allowCommit.countDown();
        service.dispose();
        tables.dispose();
      }
    } finally {
      probe.active = false;
      ControlPlaneDerbyFixture.clearAll();
    }
  }

  @Test
  void serviceContainerWiresIcebergCutoverAndStampsFence(@TempDir Path warehouse) throws Exception {
    ControlPlaneDerbyFixture.clearAll();
    ControlPlaneDerbyFixture derby = new ControlPlaneDerbyFixture();
    ServerTableIdentifier id = derby.createTable("cutover_iceberg", TableFormat.ICEBERG, 0);
    ResourceGroup group =
        new ResourceGroup.Builder("cutover-iceberg-" + RUN_SEQ.incrementAndGet(), "local").build();
    HadoopTables catalog = new HadoopTables(new Configuration());
    String location = warehouse.resolve("iceberg").toUri().toString();
    Schema schema = new Schema(Types.NestedField.required(1, "id", Types.IntegerType.get()));
    Map<String, String> properties = new HashMap<>();
    properties.put(TableProperties.ENABLE_SELF_OPTIMIZING, "true");
    properties.put(TableProperties.SELF_OPTIMIZING_GROUP, group.getName());
    properties.put(TableProperties.SELF_OPTIMIZING_MINOR_TRIGGER_FILE_CNT, "2");
    org.apache.iceberg.Table raw =
        catalog.create(schema, PartitionSpec.unpartitioned(), properties, location);
    GenericAppenderFactory files = new GenericAppenderFactory(schema, raw.spec());
    for (int file = 0; file < 3; file++) {
      String path = warehouse.resolve("input-" + file + ".parquet").toUri().toString();
      DataWriter<Record> writer =
          files.newDataWriter(
              EncryptedFiles.plainAsEncryptedOutput(raw.io().newOutputFile(path)),
              FileFormat.PARQUET,
              null);
      try (DataWriter<Record> opened = writer) {
        Record row = GenericRecord.create(schema);
        row.setField("id", file);
        opened.write(row);
      }
      raw.newAppend().appendFile(writer.toDataFile()).commit();
    }
    derby.transaction(
        () -> {
          org.apache.amoro.server.persistence.TableRuntimeMeta runtime =
              derby.read(TableRuntimeMapper.class, mapper -> mapper.selectRuntime(id.getId()));
          runtime.setGroupName(group.getName());
          runtime.setTableConfig(raw.properties());
          derby.write(TableRuntimeMapper.class, mapper -> mapper.updateRuntime(runtime));
        });
    IcebergProcessFactory factory = new IcebergProcessFactory();
    CatalogManager catalogs = mock(CatalogManager.class);
    CatalogMeta catalogMeta = new CatalogMeta();
    catalogMeta.setCatalogName(id.getCatalog());
    when(catalogs.listCatalogMetas()).thenReturn(Collections.singletonList(catalogMeta));
    when(catalogs.loadTable(any()))
        .thenAnswer(
            ignored ->
                IcebergTable.newIcebergTable(
                    id.getIdentifier(),
                    catalog.load(location),
                    TableMetaStore.EMPTY,
                    Collections.emptyMap()));
    OptimizerManager manager = mock(OptimizerManager.class);
    when(manager.listResourceGroups()).thenReturn(Collections.singletonList(group));
    Configurations config = new Configurations();
    config.set(AmoroManagementConf.OPTIMIZER_POLLING_TIMEOUT, Duration.ofMillis(100));
    AmoroServiceContainer container =
        mock(AmoroServiceContainer.class, org.mockito.Mockito.CALLS_REAL_METHODS);
    setContainerField(container, "serviceConfig", config);
    setContainerField(container, "catalogManager", catalogs);
    setContainerField(container, "optimizerManager", manager);
    setContainerField(
        container,
        "tableManager",
        new org.apache.amoro.server.table.DefaultTableManager(config, catalogs));
    try (MockedConstruction<TableProcessFactoryManager> ignoredFactories =
            org.mockito.Mockito.mockConstruction(
                TableProcessFactoryManager.class,
                (plugins, context) ->
                    when(plugins.installedPlugins())
                        .thenReturn(Collections.singletonList(factory)));
        MockedConstruction<ExecuteEngineManager> ignoredEngines =
            org.mockito.Mockito.mockConstruction(
                ExecuteEngineManager.class,
                (plugins, context) ->
                    when(plugins.installedPlugins()).thenReturn(Collections.emptyList()))) {
      java.lang.reflect.Method initialize =
          AmoroServiceContainer.class.getDeclaredMethod("initializeOptimizingService");
      initialize.setAccessible(true);
      derby.write(ResourceMapper.class, mapper -> mapper.insertResourceGroup(group));
      initialize.invoke(container);
      DefaultTableService tables = (DefaultTableService) container.getTableService();
      java.lang.reflect.Field optimizing =
          AmoroServiceContainer.class.getDeclaredField("optimizingService");
      optimizing.setAccessible(true);
      DefaultOptimizingService service = (DefaultOptimizingService) optimizing.get(container);
      DefaultTableRuntime runtime = (DefaultTableRuntime) tables.getRuntime(id.getId());
      runtime.refresh(runtime.loadTable());
      String token = authenticate(service, group.getName());
      OptimizingTask task = poll(service, token);
      long pid = task.getTaskId().getProcessId();
      do {
        assertEquals(pid, task.getTaskId().getProcessId());
        service.ackTask(token, 0, task.getTaskId());
        service.completeTask(token, execute(task));
        task = service.pollTask(token, 0);
      } while (task != null);
      await(
          () ->
              runtime.getProcessId() == 0
                  && runtime.getOptimizingStatus() == OptimizingStatus.IDLE);
      assertEquals(ProcessStatus.SUCCESS, derby.process(pid).getStatus());
      Map<String, String> summary = catalog.load(location).currentSnapshot().summary();
      assertEquals(Long.toString(pid), summary.get("amoro.process-id"));
      assertNotNull(summary.get("amoro.commit-token"));
      assertTrue(new VersionPinStore().loadOrGetActivePins(id.getId()).isEmpty());
      tables.disposeTable(id);
    } finally {
      container.disposeOptimizingService();
      ControlPlaneDerbyFixture.clearAll();
    }
  }

  private static final class DeniedTaskOutput implements java.io.Serializable {
    private static final long serialVersionUID = 1L;
    private static final java.util.concurrent.atomic.AtomicBoolean read =
        new java.util.concurrent.atomic.AtomicBoolean();

    private void readObject(java.io.ObjectInputStream in)
        throws java.io.IOException, ClassNotFoundException {
      read.set(true);
      in.defaultReadObject();
    }
  }

  private static void setContainerField(AmoroServiceContainer container, String name, Object value)
      throws ReflectiveOperationException {
    java.lang.reflect.Field field = AmoroServiceContainer.class.getDeclaredField(name);
    field.setAccessible(true);
    field.set(container, value);
  }

  @SuppressWarnings("unchecked")
  private static OptimizingTaskResult execute(OptimizingTask task) throws Exception {
    OptimizingExecutorFactory<TableOptimizing.OptimizingInput> factory =
        (OptimizingExecutorFactory<TableOptimizing.OptimizingInput>)
            Class.forName(task.getProperties().get(TaskProperties.TASK_EXECUTOR_FACTORY_IMPL))
                .getDeclaredConstructor()
                .newInstance();
    factory.initialize(task.getProperties());
    TableOptimizing.OptimizingOutput output =
        factory.createExecutor(SerializationUtil.simpleDeserialize(task.getTaskInput())).execute();
    Map<String, String> summary = new HashMap<>(output.summary());
    summary.put(
        TaskProperties.TASK_ATTEMPT_ID, task.getProperties().get(TaskProperties.TASK_ATTEMPT_ID));
    return new OptimizingTaskResult(task.getTaskId(), 0)
        .setSummary(summary)
        .setTaskOutput(SerializationUtil.simpleSerialize(output));
  }

  private static String authenticate(DefaultOptimizingService service, String group) {
    return service.authenticate(
        new OptimizerRegisterInfo()
            .setGroupName(group)
            .setThreadCount(1)
            .setProperties(Collections.emptyMap())
            .setStartTime(System.currentTimeMillis()));
  }

  private static long gauge(String name, Map<String, String> tags) {
    return MetricManager.getInstance().getGlobalRegistry().getMetrics().entrySet().stream()
        .filter(entry -> matches(entry.getKey(), name, tags))
        .mapToLong(entry -> ((Number) ((Gauge<?>) entry.getValue()).getValue()).longValue())
        .findFirst()
        .orElseThrow(() -> new AssertionError("Missing gauge " + name + " " + tags));
  }

  private static boolean matches(MetricKey key, String name, Map<String, String> tags) {
    return key.getDefine().getName().equals(name)
        && tags.entrySet().stream()
            .allMatch(tag -> tag.getValue().equals(key.valueOfTag(tag.getKey())));
  }

  private static void appendFiles(Table table) throws Exception {
    for (int id = 10; id < 16; id++) {
      BatchWriteBuilder builder = table.newBatchWriteBuilder();
      try (BatchTableWrite write = builder.newWrite();
          BatchTableCommit commit = builder.newCommit()) {
        write.write(GenericRow.of(id, BinaryString.fromString("new-" + id)));
        commit.commit(write.prepareCommit());
      }
    }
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

  @Intercepts({
    @Signature(
        type = Executor.class,
        method = "update",
        args = {MappedStatement.class, Object.class}),
    @Signature(
        type = Executor.class,
        method = "query",
        args = {MappedStatement.class, Object.class, RowBounds.class, ResultHandler.class})
  })
  private static final class LifecycleProbe implements Interceptor {
    private final long tableId;
    private final ObjectMapper json = new ObjectMapper();
    private final List<String> phases = new CopyOnWriteArrayList<>();
    private final CountDownLatch finalWrite = new CountDownLatch(1);
    private final CountDownLatch allowCommit = new CountDownLatch(1);
    private final AtomicInteger selects = new AtomicInteger();
    private volatile Thread queryThread;
    private volatile boolean captureDropOrder;
    private volatile boolean active = true;
    private final List<String> dropStatements = new CopyOnWriteArrayList<>();

    private LifecycleProbe(long tableId) {
      this.tableId = tableId;
    }

    @Override
    public Object intercept(Invocation invocation) throws Throwable {
      if (!active) {
        return invocation.proceed();
      }
      if ("query".equals(invocation.getMethod().getName())) {
        if (Thread.currentThread() == queryThread) {
          selects.incrementAndGet();
        }
        return invocation.proceed();
      }
      Object parameter = invocation.getArgs()[1];
      if (!(parameter instanceof Map)) {
        return invocation.proceed();
      }
      Map<?, ?> args = (Map<?, ?>) parameter;
      if (captureDropOrder
          && args.containsKey("tableId")
          && Long.valueOf(tableId).equals(args.get("tableId"))) {
        String statement = ((MappedStatement) invocation.getArgs()[0]).getId();
        String method = statement.substring(statement.lastIndexOf('.') + 1);
        if (Arrays.asList("deleteTableIdById", "lockRuntimeRow", "deleteRuntime")
            .contains(method)) {
          dropStatements.add(method);
        }
      }
      if (!args.containsKey("stateKey")
          || !args.containsKey("tableId")
          || !TableTransitions.STATE_KEY.equals(args.get("stateKey"))
          || !Long.valueOf(tableId).equals(args.get("tableId"))) {
        return invocation.proceed();
      }
      JsonNode checkpoint = json.readTree((String) args.get("stateValue"));
      String phase = checkpoint.get("phase").asText();
      if ("IDLE".equals(phase) && checkpoint.get("processId").asLong() != 0) {
        phase = "PENDING";
      }
      if (phases.isEmpty() || !phases.get(phases.size() - 1).equals(phase)) {
        phases.add(phase);
      }
      Object result = invocation.proceed();
      if ("IDLE".equals(phase) && phases.contains("COMMITTING")) {
        finalWrite.countDown();
        assertTrue(allowCommit.await(10, TimeUnit.SECONDS));
      }
      return result;
    }
  }

  private static void await(BooleanSupplier condition) throws InterruptedException {
    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
    while (!condition.getAsBoolean() && System.nanoTime() < deadline) {
      Thread.sleep(10);
    }
    assertTrue(condition.getAsBoolean(), "Control-plane condition did not converge");
  }
}
