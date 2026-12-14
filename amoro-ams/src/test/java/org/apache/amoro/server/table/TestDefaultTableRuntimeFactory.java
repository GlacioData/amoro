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

package org.apache.amoro.server.table;

import org.apache.amoro.Action;
import org.apache.amoro.AmoroTable;
import org.apache.amoro.ServerTableIdentifier;
import org.apache.amoro.TableFormat;
import org.apache.amoro.config.Configurations;
import org.apache.amoro.controlplane.spi.FormatLifecyclePlugin;
import org.apache.amoro.controlplane.spi.TableActionEvaluation;
import org.apache.amoro.controlplane.spi.TableVersionStamp;
import org.apache.amoro.formats.paimon.PaimonTableCreationTime;
import org.apache.amoro.formats.paimon.controlplane.PaimonFormatLifecyclePlugin;
import org.apache.amoro.optimizing.OptimizingType;
import org.apache.amoro.process.ExecuteEngine;
import org.apache.amoro.process.ProcessEvent;
import org.apache.amoro.process.ProcessStatus;
import org.apache.amoro.process.ProcessStatusInfo;
import org.apache.amoro.process.TableProcess;
import org.apache.amoro.process.TableProcessStore;
import org.apache.amoro.server.controlplane.ControlPlaneDerbyFixture;
import org.apache.amoro.server.controlplane.dispatch.TaskTimeoutReaper;
import org.apache.amoro.server.controlplane.optimizing.OptimizingControlPlaneRuntime;
import org.apache.amoro.server.controlplane.optimizing.OptimizingGroupCoordinator;
import org.apache.amoro.server.controlplane.scheduler.AsyncExternalActionTracker;
import org.apache.amoro.server.optimizing.OptimizingProcess;
import org.apache.amoro.server.persistence.TableRuntimeMeta;
import org.apache.amoro.server.persistence.mapper.TableProcessMapper;
import org.apache.amoro.server.persistence.mapper.TableRuntimeMapper;
import org.apache.amoro.server.process.DefaultTableProcessStore;
import org.apache.amoro.server.process.TableProcessMeta;
import org.apache.amoro.table.StateKey;
import org.apache.amoro.table.TableRuntimeStore;
import org.junit.Assert;
import org.junit.Test;
import org.mockito.Mockito;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;

public class TestDefaultTableRuntimeFactory {

  @Test
  public void testLegacyFormatsKeepTheirOriginalStateSet() {
    DefaultTableRuntimeFactory factory = new DefaultTableRuntimeFactory();
    for (TableFormat format :
        new TableFormat[] {
          TableFormat.ICEBERG, TableFormat.MIXED_ICEBERG, TableFormat.MIXED_HIVE
        }) {
      ServerTableIdentifier id = ServerTableIdentifier.of("catalog", "database", "table", format);
      java.util.List<org.apache.amoro.table.StateKey<?>> states =
          factory.accept(id, Collections.emptyMap()).get().requiredStateKeys();
      Assert.assertFalse(
          states.stream().anyMatch(key -> key.getKey().equals("paimon_health_comparison_v1")));
      Assert.assertFalse(
          states.stream().anyMatch(key -> key.getKey().equals("paimon_table_creation_time")));
      Assert.assertTrue(states.stream().anyMatch(key -> key.getKey().equals("pending_input")));
    }
  }

  @Test
  public void testAcceptPaimonWithDefaultLifecycleStates() {
    DefaultTableRuntimeFactory factory = new DefaultTableRuntimeFactory();
    ServerTableIdentifier identifier =
        ServerTableIdentifier.of("catalog", "database", "table", TableFormat.PAIMON);

    Assert.assertTrue(factory.accept(identifier, Collections.emptyMap()).isPresent());
    Assert.assertTrue(
        factory.accept(identifier, Collections.emptyMap()).get().requiredStateKeys().stream()
            .anyMatch(key -> key.getKey().equals("paimon_table_creation_time")));
    Assert.assertTrue(
        factory.accept(identifier, Collections.emptyMap()).get().requiredStateKeys().stream()
            .anyMatch(
                key -> key.getKey().equals(DefaultTableRuntime.LEGACY_COMMIT_GUARD_KEY.getKey())));
  }

  @Test
  public void testInitializeLifecyclePluginsRegistersRequiredStatesWithoutDuplicates() {
    StateKey<String> customStateKey =
        StateKey.stateKey("custom_lifecycle_state").jsonType(String.class).defaultValue("default");
    FormatLifecyclePlugin paimonPlugin = Mockito.mock(FormatLifecyclePlugin.class);
    Mockito.when(paimonPlugin.name()).thenReturn("custom-paimon");
    Mockito.when(paimonPlugin.supportedFormats())
        .thenReturn(Collections.singleton(TableFormat.PAIMON));
    Mockito.when(paimonPlugin.requiredStates(TableFormat.PAIMON))
        .thenReturn(Collections.singletonList(customStateKey));

    DefaultTableRuntimeFactory factory = new DefaultTableRuntimeFactory();
    factory.initializeLifecyclePlugins(
        Arrays.asList(new PaimonFormatLifecyclePlugin(), paimonPlugin));

    ServerTableIdentifier identifier =
        ServerTableIdentifier.of("catalog", "database", "table", TableFormat.PAIMON);
    List<StateKey<?>> states =
        factory.accept(identifier, Collections.emptyMap()).get().requiredStateKeys();
    long creationKeyCount =
        states.stream()
            .filter(key -> key.getKey().equals(PaimonTableCreationTime.KEY.getKey()))
            .count();
    long customKeyCount =
        states.stream().filter(key -> key.getKey().equals(customStateKey.getKey())).count();
    Assert.assertEquals(1L, creationKeyCount);
    Assert.assertEquals(1L, customKeyCount);
  }

  @Test
  public void testInitializeLifecyclePluginsRejectsDuplicateStateKeys() {
    FormatLifecyclePlugin duplicatePlugin = Mockito.mock(FormatLifecyclePlugin.class);
    Mockito.when(duplicatePlugin.name()).thenReturn("duplicate-paimon");
    Mockito.when(duplicatePlugin.supportedFormats())
        .thenReturn(Collections.singleton(TableFormat.PAIMON));
    Mockito.when(duplicatePlugin.requiredStates(TableFormat.PAIMON))
        .thenReturn(Collections.singletonList(PaimonTableCreationTime.KEY));

    DefaultTableRuntimeFactory factory = new DefaultTableRuntimeFactory();
    factory.initializeLifecyclePlugins(Collections.singletonList(duplicatePlugin));

    ServerTableIdentifier identifier =
        ServerTableIdentifier.of("catalog", "database", "table", TableFormat.PAIMON);
    Assert.assertThrows(
        IllegalStateException.class,
        () -> factory.accept(identifier, Collections.emptyMap()).get().requiredStateKeys());
  }

  @Test
  public void testProcessStatesSupportReadOnlySnapshotsAndActionFiltering() {
    Action expireAction = Action.register("test-expire-snapshots");
    Action cleanupAction = Action.register("test-clean-orphans");
    Action unknownAction = Action.register("test-unknown-action");

    TableProcessStore expireStore = Mockito.mock(TableProcessStore.class);
    Mockito.when(expireStore.getAction()).thenReturn(expireAction);
    TableProcessStore cleanupStore = Mockito.mock(TableProcessStore.class);
    Mockito.when(cleanupStore.getAction()).thenReturn(cleanupAction);

    AbstractTableRuntime runtime =
        new AbstractTableRuntime(Mockito.mock(TableRuntimeStore.class)) {
          @Override
          public AmoroTable<?> loadTable() {
            return null;
          }

          @Override
          public void registerMetric(org.apache.amoro.metrics.MetricRegistry metricRegistry) {}

          @Override
          public void unregisterMetric() {}
        };

    Assert.assertTrue(runtime.getProcessStates().isEmpty());
    Assert.assertTrue(runtime.getProcessStates(null).isEmpty());
    Assert.assertTrue(runtime.getProcessStates(unknownAction).isEmpty());
    Assert.assertThrows(
        UnsupportedOperationException.class, () -> runtime.getProcessStates().add(expireStore));
    Assert.assertThrows(
        UnsupportedOperationException.class, () -> runtime.getProcessStates(null).add(expireStore));

    List<TableProcessStore> backing = new ArrayList<>();
    backing.add(expireStore);
    backing.add(null);
    backing.add(cleanupStore);
    runtime.bindProcessStateReader(() -> backing);

    List<TableProcessStore> allStates = runtime.getProcessStates();
    Assert.assertEquals(2, allStates.size());
    Assert.assertEquals(Arrays.asList(expireStore, cleanupStore), allStates);
    Assert.assertThrows(UnsupportedOperationException.class, () -> allStates.add(expireStore));
    Assert.assertThrows(UnsupportedOperationException.class, allStates::clear);

    List<TableProcessStore> expireOnly = runtime.getProcessStates(expireAction);
    Assert.assertEquals(Collections.singletonList(expireStore), expireOnly);
    Assert.assertThrows(UnsupportedOperationException.class, () -> expireOnly.add(cleanupStore));
    Assert.assertTrue(runtime.getProcessStates(unknownAction).isEmpty());
    Assert.assertTrue(runtime.getProcessStates(null).isEmpty());

    runtime.bindProcessStateReader(null);
    Assert.assertTrue(runtime.getProcessStates().isEmpty());
    Assert.assertTrue(runtime.getProcessStates(expireAction).isEmpty());
  }

  @Test
  public void testControlPlaneRuntimeBindsReadOnlyProcessStatesAndExcludesTerminal() {
    ControlPlaneDerbyFixture fixture = new ControlPlaneDerbyFixture();
    try {
      ServerTableIdentifier tableId = fixture.createTable("process_state_view_tbl", 1L);
      TableRuntimeMeta meta =
          fixture.read(TableRuntimeMapper.class, mapper -> mapper.selectRuntime(tableId.getId()));
      DefaultTableRuntimeStore runtimeStore =
          new DefaultTableRuntimeStore(
              tableId, meta, DefaultTableRuntime.REQUIRED_STATES, Collections.emptyList());
      DefaultTableRuntime runtime = new DefaultTableRuntime(runtimeStore, () -> null);

      FormatLifecyclePlugin plugin = Mockito.mock(FormatLifecyclePlugin.class);
      Mockito.when(plugin.supportedFormats())
          .thenReturn(Collections.singleton(TableFormat.ICEBERG));
      Mockito.when(plugin.supportedActionClasses(TableFormat.ICEBERG))
          .thenReturn(Collections.emptySet());
      Mockito.when(plugin.evaluate(Mockito.any()))
          .thenReturn(TableActionEvaluation.notNecessary(TableVersionStamp.empty()));

      OptimizingControlPlaneRuntime controlPlane =
          new OptimizingControlPlaneRuntime(
              new Configurations(),
              Collections.singletonMap(TableFormat.ICEBERG, plugin),
              rt -> true,
              new TaskTimeoutReaper(60_000L, 60_000L));
      try {
        controlPlane.attach(runtime, null);
        Assert.assertTrue(runtime.getProcessStates().isEmpty());

        Action externalAction = Action.register("test-ext-clean");
        TableProcess externalProcess = Mockito.mock(TableProcess.class);
        ExecuteEngine engine = Mockito.mock(ExecuteEngine.class);
        Mockito.when(engine.getStatusInfo("ext-job-1"))
            .thenReturn(ProcessStatusInfo.of(ProcessStatus.RUNNING, "running"));

        AtomicReference<ProcessStatus> extStatus = new AtomicReference<>(ProcessStatus.RUNNING);
        AtomicReference<String> extStage = new AtomicReference<>("running");
        Map<String, String> params = new HashMap<>();
        params.put("paramKey", "paramValue");
        Map<String, String> summary = new HashMap<>();
        summary.put("summaryKey", "summaryValue");

        TableProcessStore externalStore = Mockito.mock(TableProcessStore.class);
        Mockito.when(externalStore.getProcessId()).thenReturn(101L);
        Mockito.when(externalStore.getTableId()).thenReturn(tableId.getId());
        Mockito.when(externalStore.getExternalProcessIdentifier()).thenReturn("ext-job-1");
        Mockito.when(externalStore.getStatus()).thenAnswer(inv -> extStatus.get());
        Mockito.when(externalStore.getProcessStage()).thenAnswer(inv -> extStage.get());
        Mockito.when(externalStore.getProcessType()).thenReturn(externalAction.getName());
        Mockito.when(externalStore.getExecutionEngine()).thenReturn("FLINK");
        Mockito.when(externalStore.getAction()).thenReturn(externalAction);
        Mockito.when(externalStore.getProcessParameters()).thenReturn(params);
        Mockito.when(externalStore.getSummary()).thenReturn(summary);

        AsyncExternalActionTracker tracker = controlPlane.externalTracker();
        Assert.assertTrue(
            tracker.adoptRecovered(
                tableId.getId(), 101L, externalProcess, externalStore, engine, (t, p, s) -> {}));

        OptimizingProcess runningOptimizing = Mockito.mock(OptimizingProcess.class);
        Mockito.when(runningOptimizing.getProcessId()).thenReturn(202L);
        Mockito.when(runningOptimizing.getTableId()).thenReturn(tableId.getId());
        Mockito.when(runningOptimizing.getStatus()).thenReturn(ProcessStatus.RUNNING);
        Mockito.when(runningOptimizing.getOptimizingType()).thenReturn(OptimizingType.MINOR);
        Mockito.when(runningOptimizing.getPlanTime()).thenReturn(12345L);
        Mockito.when(runningOptimizing.isClosed()).thenReturn(false);
        runtime.publishManagedProcess(runningOptimizing);

        List<TableProcessStore> activeStates = runtime.getProcessStates();
        Assert.assertEquals(2, activeStates.size());
        Assert.assertThrows(
            UnsupportedOperationException.class, () -> activeStates.add(externalStore));
        Assert.assertThrows(UnsupportedOperationException.class, activeStates::clear);

        List<TableProcessStore> extOnly = runtime.getProcessStates(externalAction);
        Assert.assertEquals(1, extOnly.size());
        TableProcessStore readOnlyExternal = extOnly.get(0);
        Assert.assertEquals(101L, readOnlyExternal.getProcessId());
        Assert.assertEquals("paramValue", readOnlyExternal.getProcessParameters().get("paramKey"));
        Assert.assertEquals("summaryValue", readOnlyExternal.getSummary().get("summaryKey"));
        Assert.assertThrows(
            UnsupportedOperationException.class,
            () -> readOnlyExternal.getProcessParameters().put("x", "y"));
        Assert.assertThrows(
            UnsupportedOperationException.class, () -> readOnlyExternal.getSummary().put("x", "y"));
        Assert.assertThrows(UnsupportedOperationException.class, readOnlyExternal::begin);
        Assert.assertThrows(UnsupportedOperationException.class, readOnlyExternal::dispose);
        Assert.assertThrows(
            UnsupportedOperationException.class,
            () ->
                readOnlyExternal.tryTransitState(
                    ProcessStatus.SUCCESS,
                    ProcessEvent.COMPLETE_SUCCESS,
                    "ext-job-1",
                    "done",
                    Collections.emptyMap(),
                    Collections.emptyMap()));

        Assert.assertTrue(
            runtime.getProcessStates(Action.register("unknown-action-name")).isEmpty());
        Assert.assertTrue(runtime.getProcessStates(null).isEmpty());

        // Terminal FAILED with failed_terminal stage and closed optimizing process are excluded.
        extStatus.set(ProcessStatus.FAILED);
        extStage.set(TableProcessMeta.FAILED_TERMINAL_STAGE);
        Assert.assertTrue(tracker.activeProcessStores(tableId.getId()).isEmpty());
        Mockito.when(runningOptimizing.getStatus()).thenReturn(ProcessStatus.SUCCESS);
        Assert.assertTrue(runtime.getProcessStates().isEmpty());

        // Non-terminal active process re-appears, then disappears after detach.
        extStatus.set(ProcessStatus.RUNNING);
        extStage.set("running");
        Assert.assertEquals(1, runtime.getProcessStates().size());

        controlPlane.detach(runtime);
        Assert.assertTrue(runtime.getProcessStates().isEmpty());
      } finally {
        controlPlane.close();
      }
    } finally {
      ControlPlaneDerbyFixture.clearAll();
    }
  }

  @Test
  public void testSameRuntimeGroupSwitchPreservesProcessStateReader() {
    ControlPlaneDerbyFixture fixture = new ControlPlaneDerbyFixture();
    try {
      ServerTableIdentifier tableId = fixture.createTable("group_switch_reader_tbl", 1L);
      TableRuntimeMeta meta =
          fixture.read(TableRuntimeMapper.class, mapper -> mapper.selectRuntime(tableId.getId()));
      DefaultTableRuntimeStore runtimeStore =
          new DefaultTableRuntimeStore(
              tableId, meta, DefaultTableRuntime.REQUIRED_STATES, Collections.emptyList());
      DefaultTableRuntime runtime = new DefaultTableRuntime(runtimeStore, () -> null);

      FormatLifecyclePlugin plugin = Mockito.mock(FormatLifecyclePlugin.class);
      Mockito.when(plugin.supportedFormats())
          .thenReturn(Collections.singleton(TableFormat.ICEBERG));
      Mockito.when(plugin.supportedActionClasses(TableFormat.ICEBERG))
          .thenReturn(Collections.emptySet());
      Mockito.when(plugin.evaluate(Mockito.any()))
          .thenReturn(TableActionEvaluation.notNecessary(TableVersionStamp.empty()));

      OptimizingControlPlaneRuntime controlPlane =
          new OptimizingControlPlaneRuntime(
              new Configurations(),
              Collections.singletonMap(TableFormat.ICEBERG, plugin),
              rt -> true,
              new TaskTimeoutReaper(60_000L, 60_000L));
      try {
        OptimizingGroupCoordinator groupA =
            controlPlane.createGroup(
                "group-a", new OptimizingGroupCoordinator.Config(1, 1, 1, 1, false, null));
        OptimizingGroupCoordinator groupB =
            controlPlane.createGroup(
                "group-b", new OptimizingGroupCoordinator.Config(1, 1, 1, 1, false, null));

        controlPlane.attach(runtime, groupA);

        Action externalAction = Action.register("test-group-switch-ext");
        TableProcess externalProcess = Mockito.mock(TableProcess.class);
        ExecuteEngine engine = Mockito.mock(ExecuteEngine.class);
        Mockito.when(engine.getStatusInfo("ext-job-switch"))
            .thenReturn(ProcessStatusInfo.of(ProcessStatus.RUNNING, "running"));

        TableProcessStore externalStore = Mockito.mock(TableProcessStore.class);
        Mockito.when(externalStore.getProcessId()).thenReturn(301L);
        Mockito.when(externalStore.getTableId()).thenReturn(tableId.getId());
        Mockito.when(externalStore.getExternalProcessIdentifier()).thenReturn("ext-job-switch");
        Mockito.when(externalStore.getStatus()).thenReturn(ProcessStatus.RUNNING);
        Mockito.when(externalStore.getProcessStage()).thenReturn("running");
        Mockito.when(externalStore.getProcessType()).thenReturn(externalAction.getName());
        Mockito.when(externalStore.getExecutionEngine()).thenReturn("FLINK");
        Mockito.when(externalStore.getAction()).thenReturn(externalAction);
        Mockito.when(externalStore.getProcessParameters()).thenReturn(Collections.emptyMap());
        Mockito.when(externalStore.getSummary()).thenReturn(Collections.emptyMap());

        Assert.assertTrue(
            controlPlane
                .externalTracker()
                .adoptRecovered(
                    tableId.getId(),
                    301L,
                    externalProcess,
                    externalStore,
                    engine,
                    (t, p, s) -> {}));
        Assert.assertEquals(1, runtime.getProcessStates().size());
        Assert.assertEquals(1, runtime.getProcessStates(externalAction).size());

        // Rebind the same runtime from Group A to Group B (previous.runtime == runtime).
        controlPlane.attach(runtime, groupB);

        List<TableProcessStore> afterSwitch = runtime.getProcessStates();
        Assert.assertEquals(1, afterSwitch.size());
        Assert.assertEquals(301L, afterSwitch.get(0).getProcessId());

        List<TableProcessStore> filteredAfterSwitch = runtime.getProcessStates(externalAction);
        Assert.assertEquals(1, filteredAfterSwitch.size());
        Assert.assertEquals(301L, filteredAfterSwitch.get(0).getProcessId());

        controlPlane.detach(runtime);
        Assert.assertTrue(runtime.getProcessStates().isEmpty());
      } finally {
        controlPlane.close();
      }
    } finally {
      ControlPlaneDerbyFixture.clearAll();
    }
  }

  @Test
  public void testTrackerAndRuntimeReturnImmutableValueSnapshotsIsolatedFromLiveTransitions() {
    ControlPlaneDerbyFixture fixture = new ControlPlaneDerbyFixture();
    try {
      ServerTableIdentifier tableId = fixture.createTable("immutable_snapshot_tbl", 1L);
      TableRuntimeMeta runtimeMeta =
          fixture.read(TableRuntimeMapper.class, mapper -> mapper.selectRuntime(tableId.getId()));
      DefaultTableRuntimeStore runtimeStore =
          new DefaultTableRuntimeStore(
              tableId, runtimeMeta, DefaultTableRuntime.REQUIRED_STATES, Collections.emptyList());
      DefaultTableRuntime runtime = new DefaultTableRuntime(runtimeStore, () -> null);

      FormatLifecyclePlugin plugin = Mockito.mock(FormatLifecyclePlugin.class);
      Mockito.when(plugin.supportedFormats())
          .thenReturn(Collections.singleton(TableFormat.ICEBERG));
      Mockito.when(plugin.supportedActionClasses(TableFormat.ICEBERG))
          .thenReturn(Collections.emptySet());
      Mockito.when(plugin.evaluate(Mockito.any()))
          .thenReturn(TableActionEvaluation.notNecessary(TableVersionStamp.empty()));

      OptimizingControlPlaneRuntime controlPlane =
          new OptimizingControlPlaneRuntime(
              new Configurations(),
              Collections.singletonMap(TableFormat.ICEBERG, plugin),
              rt -> true,
              new TaskTimeoutReaper(60_000L, 60_000L));
      try {
        controlPlane.attach(runtime, null);

        long pid = 401L;
        Action externalAction = Action.register("test-snapshot-isolation");
        fixture.write(
            TableProcessMapper.class,
            mapper ->
                mapper.insertProcessWithActionClass(
                    tableId.getId(),
                    pid,
                    "ext-job-snap",
                    ProcessStatus.RUNNING,
                    externalAction.getName(),
                    "running",
                    "FLINK",
                    0,
                    System.currentTimeMillis(),
                    Collections.singletonMap("param", "v1"),
                    Collections.singletonMap("tag", "a"),
                    "EXPIRE_SNAPSHOTS"));
        TableProcessMeta processMeta =
            fixture.read(TableProcessMapper.class, mapper -> mapper.getProcessMeta(pid));
        DefaultTableProcessStore liveStore =
            new DefaultTableProcessStore(pid, runtime, processMeta, externalAction, 1);

        TableProcess externalProcess = Mockito.mock(TableProcess.class);
        ExecuteEngine engine = Mockito.mock(ExecuteEngine.class);
        Mockito.when(engine.getStatusInfo("ext-job-snap"))
            .thenReturn(ProcessStatusInfo.of(ProcessStatus.RUNNING, "running"));

        AsyncExternalActionTracker tracker = controlPlane.externalTracker();
        Assert.assertTrue(
            tracker.adoptRecovered(
                tableId.getId(), pid, externalProcess, liveStore, engine, (t, p, s) -> {}));

        List<TableProcessStore> trackerSnapshots = tracker.activeProcessStores(tableId.getId());
        List<TableProcessStore> runtimeSnapshots = runtime.getProcessStates();
        Assert.assertEquals(1, trackerSnapshots.size());
        Assert.assertEquals(1, runtimeSnapshots.size());

        TableProcessStore trackerSnapshot = trackerSnapshots.get(0);
        TableProcessStore runtimeSnapshot = runtimeSnapshots.get(0);
        for (TableProcessStore snapshot : Arrays.asList(trackerSnapshot, runtimeSnapshot)) {
          Assert.assertEquals(ProcessStatus.RUNNING, snapshot.getStatus());
          Assert.assertEquals("a", snapshot.getSummary().get("tag"));
          Assert.assertThrows(UnsupportedOperationException.class, snapshot::begin);
          Assert.assertThrows(UnsupportedOperationException.class, snapshot::dispose);
          Assert.assertThrows(
              UnsupportedOperationException.class,
              () ->
                  snapshot.tryTransitState(
                      ProcessStatus.SUCCESS,
                      ProcessEvent.COMPLETE_SUCCESS,
                      "ext-job-snap",
                      "done",
                      Collections.emptyMap(),
                      Collections.emptyMap()));
        }

        // Mutate the underlying store RUNNING {tag=a} -> CANCELING {tag=b} -> SUCCESS.
        Assert.assertTrue(
            liveStore.tryTransitState(
                ProcessStatus.CANCELING,
                ProcessEvent.CANCEL_REQUESTED,
                "ext-job-snap",
                "cancel",
                Collections.emptyMap(),
                Collections.singletonMap("tag", "b")));

        Assert.assertEquals(ProcessStatus.RUNNING, trackerSnapshot.getStatus());
        Assert.assertEquals("a", trackerSnapshot.getSummary().get("tag"));
        Assert.assertEquals(ProcessStatus.RUNNING, runtimeSnapshot.getStatus());
        Assert.assertEquals("a", runtimeSnapshot.getSummary().get("tag"));

        Assert.assertTrue(
            liveStore.tryTransitState(
                ProcessStatus.SUCCESS,
                ProcessEvent.COMPLETE_SUCCESS,
                "ext-job-snap",
                "done",
                Collections.emptyMap(),
                Collections.singletonMap("tag", "c")));

        Assert.assertEquals(ProcessStatus.RUNNING, trackerSnapshot.getStatus());
        Assert.assertEquals("a", trackerSnapshot.getSummary().get("tag"));
        Assert.assertEquals(ProcessStatus.RUNNING, runtimeSnapshot.getStatus());
        Assert.assertEquals("a", runtimeSnapshot.getSummary().get("tag"));

        Assert.assertTrue(tracker.activeProcessStores(tableId.getId()).isEmpty());
        Assert.assertTrue(runtime.getProcessStates().isEmpty());
      } finally {
        controlPlane.close();
      }
    } finally {
      ControlPlaneDerbyFixture.clearAll();
    }
  }
}
