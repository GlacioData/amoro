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

package org.apache.amoro.server.optimizing;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import org.apache.amoro.ServerTableIdentifier;
import org.apache.amoro.TableFormat;
import org.apache.amoro.TableRuntime;
import org.apache.amoro.config.Configurations;
import org.apache.amoro.controlplane.spi.CapabilityTag;
import org.apache.amoro.controlplane.spi.FormatLifecyclePlugin;
import org.apache.amoro.controlplane.spi.TableActionClass;
import org.apache.amoro.metrics.MetricRegistry;
import org.apache.amoro.optimizing.OptimizingType;
import org.apache.amoro.process.ProcessStatus;
import org.apache.amoro.resource.ResourceGroup;
import org.apache.amoro.server.DefaultOptimizingService;
import org.apache.amoro.server.catalog.CatalogManager;
import org.apache.amoro.server.controlplane.ControlPlaneDerbyFixture;
import org.apache.amoro.server.controlplane.commit.FencedCommitCoordinator;
import org.apache.amoro.server.controlplane.envelope.TableControlEnvelope;
import org.apache.amoro.server.controlplane.optimizing.ManagedProcessFinalizer;
import org.apache.amoro.server.controlplane.optimizing.ManagedReadyProcessRing;
import org.apache.amoro.server.controlplane.optimizing.OptimizingRecoveryCoordinator;
import org.apache.amoro.server.controlplane.optimizing.PlanningMemoryBudget;
import org.apache.amoro.server.controlplane.optimizing.QuotaLedger;
import org.apache.amoro.server.controlplane.persistence.ActionLaneStore;
import org.apache.amoro.server.controlplane.persistence.CommitReceiptStore;
import org.apache.amoro.server.controlplane.persistence.VersionPinStore;
import org.apache.amoro.server.controlplane.scheduler.SingleFlightMailBoxScheduler;
import org.apache.amoro.server.manager.FormatLifecyclePluginManager;
import org.apache.amoro.server.manager.MetricManager;
import org.apache.amoro.server.manager.PluginConfiguration;
import org.apache.amoro.server.persistence.PersistenceFailureReporter;
import org.apache.amoro.server.persistence.PersistenceUnavailableDuringStartupException;
import org.apache.amoro.server.persistence.TableRuntimeMeta;
import org.apache.amoro.server.persistence.mapper.ResourceMapper;
import org.apache.amoro.server.persistence.mapper.TableMetaMapper;
import org.apache.amoro.server.persistence.mapper.TableProcessMapper;
import org.apache.amoro.server.persistence.mapper.TableRuntimeMapper;
import org.apache.amoro.server.resource.OptimizerManager;
import org.apache.amoro.server.table.DefaultTableRuntime;
import org.apache.amoro.server.table.DefaultTableRuntimeFactory;
import org.apache.amoro.server.table.DefaultTableRuntimeStore;
import org.apache.amoro.server.table.TableService;
import org.apache.ibatis.exceptions.PersistenceException;
import org.apache.iceberg.common.DynFields;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.net.SocketTimeoutException;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

class TestOptimizingStartupDatabaseFailure {
  private static final String GROUP_NAME = "startup-failure";
  private static final DynFields.UnboundField<MetricManager> MANAGER =
      DynFields.builder().hiddenImpl(MetricManager.class, "INSTANCE").build();
  private MetricManager previous;
  private MetricRegistry registry;
  private ControlPlaneDerbyFixture derby;

  @BeforeEach
  void setup() {
    ControlPlaneDerbyFixture.clearAll();
    derby = new ControlPlaneDerbyFixture();
    derby.write(
        ResourceMapper.class,
        mapper ->
            mapper.insertResourceGroup(new ResourceGroup.Builder(GROUP_NAME, "local").build()));
    previous = MANAGER.asStatic().get();
    MetricManager manager = mock(MetricManager.class);
    registry = new MetricRegistry();
    when(manager.getGlobalRegistry()).thenReturn(registry);
    MANAGER.asStatic().set(manager);
  }

  @AfterEach
  void cleanup() {
    MANAGER.asStatic().set(previous);
    ControlPlaneDerbyFixture.clearAll();
  }

  @Test
  void startupStopsAfterFirstDatabaseFailureAndUnregistersMetrics() {
    DefaultTableRuntime first = runtime(1, OptimizingStatus.MAJOR_OPTIMIZING, "missing-group");
    DefaultTableRuntime next = runtime(2, OptimizingStatus.MAJOR_OPTIMIZING, "missing-group");
    when(first.getProcessId())
        .thenThrow(new PersistenceException(new SQLException("lost", "08006")));
    // A large startup recovery list must not incur one connection timeout per remaining table.
    List<TableRuntime> tables = new ArrayList<>(Collections.nCopies(1780, next));
    tables.set(0, first);
    TableService tableService = mock(TableService.class);
    when(tableService.isCurrentRuntime(any())).thenReturn(true);
    try (PersistenceFailureReporter.StartupScope scope =
        PersistenceFailureReporter.startupScope()) {
      DefaultOptimizingService service = newService(tableService, Collections.emptyList());
      try {
        assertThrows(
            PersistenceUnavailableDuringStartupException.class,
            () -> service.getTableRuntimeHandler().initialize(tables));
        assertThrows(PersistenceUnavailableDuringStartupException.class, scope::check);
      } finally {
        service.dispose();
      }
    }
    verify(next, never()).getProcessId();
    assertTrue(registry.getMetrics().isEmpty(), "Failed startup must release its gauges");
  }

  @Test
  void swallowedCleanupFailureOnLastTableAlsoAborts() {
    DefaultTableRuntime runtime = runtime(1, OptimizingStatus.IDLE, GROUP_NAME);
    TableService tableService = mock(TableService.class);
    when(tableService.isCurrentRuntime(runtime))
        .thenAnswer(
            ignored -> {
              PersistenceFailureReporter.record(
                  PersistenceFailureReporter.Phase.POOL_CLEANUP,
                  new SQLException("rollback failed", "08006"));
              return false;
            });
    try (PersistenceFailureReporter.StartupScope scope =
        PersistenceFailureReporter.startupScope()) {
      DefaultOptimizingService service = newService(tableService, Collections.emptyList());
      try {
        assertThrows(
            PersistenceUnavailableDuringStartupException.class,
            () -> service.getTableRuntimeHandler().initialize(Collections.singletonList(runtime)));
      } finally {
        service.dispose();
      }
    }
    assertTrue(registry.getMetrics().isEmpty());
  }

  @Test
  void failedScopeIsCheckedBeforeAnyTableIsRecovered() {
    DefaultTableRuntime runtime = runtime(1, OptimizingStatus.MAJOR_OPTIMIZING, GROUP_NAME);
    TableService tableService = mock(TableService.class);
    when(tableService.isCurrentRuntime(any())).thenReturn(true);
    try (PersistenceFailureReporter.StartupScope scope =
        PersistenceFailureReporter.startupScope()) {
      PersistenceFailureReporter.record(
          PersistenceFailureReporter.Phase.ACQUIRE, new SQLException("pool unavailable"));
      DefaultOptimizingService service = newService(tableService, Collections.emptyList());
      try {
        assertThrows(
            PersistenceUnavailableDuringStartupException.class,
            () -> service.getTableRuntimeHandler().initialize(Collections.singletonList(runtime)));
      } finally {
        service.dispose();
      }
    }
    verify(runtime, never()).getProcessId();
    assertTrue(registry.getMetrics().isEmpty());
  }

  @Test
  void catalogTimeoutRemainsPerTableRecoveryFailure() throws Exception {
    DefaultTableRuntime first = realRuntimeWithRunningProcess("catalog_timeout_1", 1001L);
    DefaultTableRuntime second = realRuntimeWithRunningProcess("catalog_timeout_2", 1002L);
    TableService tableService = mock(TableService.class);
    when(tableService.isCurrentRuntime(any())).thenReturn(true);
    FormatLifecyclePlugin plugin = mock(FormatLifecyclePlugin.class);
    when(plugin.name()).thenReturn("paimon");
    when(plugin.supportedFormats()).thenReturn(Collections.singleton(TableFormat.PAIMON));
    when(plugin.supportedActionClasses(TableFormat.PAIMON))
        .thenReturn(Collections.singleton(TableActionClass.REWRITE_DATA));
    when(plugin.isOptimizingEnabled(TableFormat.PAIMON)).thenReturn(true);
    when(plugin.isOptimizingEligible(any())).thenReturn(true);
    try (PersistenceFailureReporter.StartupScope scope =
        PersistenceFailureReporter.startupScope()) {
      SingleFlightMailBoxScheduler scheduler = mock(SingleFlightMailBoxScheduler.class);
      TableControlEnvelope firstEnvelope =
          new TableControlEnvelope(first.getTableIdentifier().getId(), (byte) 0);
      firstEnvelope.setGroupName(GROUP_NAME);
      firstEnvelope.setShardEpoch(first.shardEpoch());
      ManagedReadyProcessRing ring = new ManagedReadyProcessRing();
      ring.configure(GROUP_NAME, 1, null);
      CommitReceiptStore receipts = new CommitReceiptStore();
      OptimizingRecoveryCoordinator recovery =
          newFailingRecoveryCoordinator(
              ring,
              receipts,
              () -> {
                throw new IllegalStateException(new SocketTimeoutException("HDFS"));
              });
      // Non-JDBC timeouts (such as HDFS/catalog SocketTimeoutException) stay per-table retry
      // failures so startup scope succeeds and later tables keep recovering.
      OptimizingRecoveryCoordinator.Result firstResult =
          recovery.recover(
              firstEnvelope,
              plugin,
              new QuotaLedger(),
              false,
              CapabilityTag.CPU_GENERAL,
              first,
              null,
              ignored -> 0,
              scheduler);
      assertEquals(OptimizingRecoveryCoordinator.Route.RETRY, firstResult.route);
      scope.check();

      DefaultOptimizingService service =
          newService(tableService, Collections.singletonList(plugin));
      try {
        service.getTableRuntimeHandler().initialize(Arrays.asList(second));
        scope.check();
        assertTrue(second.hasManagedLifecycle());
      } finally {
        service.dispose();
      }
      assertEquals(0, registry.getMetrics().size());
    }
  }

  @Test
  void runtimeOwnershipRecoveryKeepsExistingRetryBehavior() throws Exception {
    ManagedReadyProcessRing ring = new ManagedReadyProcessRing();
    ring.configure(GROUP_NAME, 1, null);
    DefaultTableRuntime runtime = realRuntimeWithRunningProcess("runtime_retry_table", 1003L);
    TableControlEnvelope envelope =
        new TableControlEnvelope(runtime.getTableIdentifier().getId(), (byte) 0);
    envelope.setGroupName(GROUP_NAME);
    envelope.setShardEpoch(runtime.shardEpoch());
    CommitReceiptStore receipts = new CommitReceiptStore();
    OptimizingRecoveryCoordinator failingRecovery =
        newFailingRecoveryCoordinator(
            ring,
            receipts,
            () -> {
              throw new PersistenceException(new SQLException("lost", "08006"));
            });
    FormatLifecyclePlugin plugin = mock(FormatLifecyclePlugin.class);
    when(plugin.isOptimizingEligible(any())).thenReturn(true);

    OptimizingRecoveryCoordinator.Result result =
        failingRecovery.recover(
            envelope,
            plugin,
            new QuotaLedger(),
            false,
            CapabilityTag.CPU_GENERAL,
            runtime,
            null,
            ignored -> 0,
            mock(SingleFlightMailBoxScheduler.class));
    assertEquals(OptimizingRecoveryCoordinator.Route.RETRY, result.route);
    PersistenceFailureReporter.throwIfStartupFailed();
  }

  private static OptimizingRecoveryCoordinator newFailingRecoveryCoordinator(
      ManagedReadyProcessRing ring, CommitReceiptStore receipts, Runnable taskLoaderFailure)
      throws Exception {
    ManagedProcessFinalizer finalizer =
        new ManagedProcessFinalizer(
            new FencedCommitCoordinator(receipts, new VersionPinStore(), new ActionLaneStore()),
            receipts,
            new VersionPinStore(),
            new ActionLaneStore());
    Class<?> loaderClass =
        Class.forName(
            "org.apache.amoro.server.controlplane.optimizing.OptimizingRecoveryCoordinator$TaskLoader");
    Object failingLoader =
        java.lang.reflect.Proxy.newProxyInstance(
            OptimizingRecoveryCoordinator.class.getClassLoader(),
            new Class<?>[] {loaderClass},
            (ignored, method, args) -> {
              taskLoaderFailure.run();
              return Collections.emptyList();
            });
    java.lang.reflect.Constructor<OptimizingRecoveryCoordinator> ctor =
        OptimizingRecoveryCoordinator.class.getDeclaredConstructor(
            ManagedReadyProcessRing.class,
            PlanningMemoryBudget.class,
            CommitReceiptStore.class,
            ManagedProcessFinalizer.class,
            java.util.function.LongSupplier.class,
            loaderClass);
    ctor.setAccessible(true);
    return ctor.newInstance(
        ring,
        new PlanningMemoryBudget(1024L),
        receipts,
        finalizer,
        (java.util.function.LongSupplier) System::currentTimeMillis,
        failingLoader);
  }

  private DefaultOptimizingService newService(
      TableService tableService, List<FormatLifecyclePlugin> plugins) {
    FormatLifecyclePluginManager pluginManager = null;
    if (plugins != null && !plugins.isEmpty()) {
      List<PluginConfiguration> configs = new ArrayList<>();
      for (int i = 0; i < plugins.size(); i++) {
        configs.add(
            new PluginConfiguration(plugins.get(i).name(), true, i, Collections.emptyMap()));
      }
      pluginManager = new FormatLifecyclePluginManager(plugins, configs);
      pluginManager.initialize(new Configurations(), Collections.emptyList());
    }
    return new DefaultOptimizingService(
        new Configurations(),
        mock(CatalogManager.class),
        mock(OptimizerManager.class),
        tableService,
        null,
        null,
        pluginManager,
        null,
        null);
  }

  private DefaultTableRuntime runtime(long id, OptimizingStatus status, String groupName) {
    DefaultTableRuntime runtime = mock(DefaultTableRuntime.class);
    when(runtime.getTableIdentifier())
        .thenReturn(ServerTableIdentifier.of(id, "catalog", "db", "t" + id, TableFormat.PAIMON));
    when(runtime.getFormat()).thenReturn(TableFormat.PAIMON);
    when(runtime.getGroupName()).thenReturn(groupName);
    when(runtime.getOptimizingStatus()).thenReturn(status);
    return runtime;
  }

  private DefaultTableRuntime realRuntimeWithRunningProcess(String tableName, long processId) {
    ServerTableIdentifier id =
        ServerTableIdentifier.of("catalog", "db", tableName, TableFormat.PAIMON);
    derby.write(TableMetaMapper.class, mapper -> mapper.insertTable(id));
    TableRuntimeMeta meta = new TableRuntimeMeta();
    meta.setTableId(id.getId());
    meta.setGroupName(GROUP_NAME);
    meta.setStatusCode(OptimizingStatus.MAJOR_OPTIMIZING.getCode());
    meta.setShardEpoch(1L);
    derby.write(TableRuntimeMapper.class, mapper -> mapper.insertRuntime(meta));
    derby.write(
        TableProcessMapper.class,
        mapper ->
            mapper.insertProcessWithActionClass(
                id.getId(),
                processId,
                "",
                ProcessStatus.RUNNING,
                OptimizingType.MAJOR.name(),
                "executing",
                "AMORO",
                0,
                System.currentTimeMillis(),
                Collections.emptyMap(),
                Collections.emptyMap(),
                "REWRITE_DATA"));
    DefaultTableRuntimeFactory factory = new DefaultTableRuntimeFactory();
    DefaultTableRuntimeStore store =
        new DefaultTableRuntimeStore(
            id, meta, DefaultTableRuntime.REQUIRED_STATES, Collections.emptyList());
    DefaultTableRuntime runtime =
        (DefaultTableRuntime) factory.accept(id, Collections.emptyMap()).get().create(store);
    store.setTableRuntime(runtime);
    assertTrue(runtime.tryAcquireProcessOwner(processId));
    return runtime;
  }
}
