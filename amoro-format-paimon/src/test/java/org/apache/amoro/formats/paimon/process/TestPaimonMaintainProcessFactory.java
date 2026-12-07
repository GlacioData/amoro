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

package org.apache.amoro.formats.paimon.process;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.apache.amoro.Action;
import org.apache.amoro.AmoroTable;
import org.apache.amoro.PaimonActions;
import org.apache.amoro.ServerTableIdentifier;
import org.apache.amoro.TableFormat;
import org.apache.amoro.TableRuntime;
import org.apache.amoro.TableSnapshot;
import org.apache.amoro.config.ConfigurationException;
import org.apache.amoro.formats.paimon.optimizing.PaimonOptimizingEligibility;
import org.apache.amoro.process.HttpRemoteSparkStandAloneSubmit;
import org.apache.amoro.process.LocalExecutionEngine;
import org.apache.amoro.process.ProcessStatus;
import org.apache.amoro.process.ProcessTriggerStrategy;
import org.apache.amoro.process.TableProcess;
import org.apache.amoro.process.TableProcessStore;
import org.apache.amoro.table.TableCleanupState;
import org.apache.paimon.CoreOptions;
import org.apache.paimon.FileStore;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.utils.SnapshotManager;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;

import java.time.Duration;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.Function;

public class TestPaimonMaintainProcessFactory {

  @Test
  public void testSupportedActionAndTriggerStrategy() {
    PaimonMaintainProcessFactory factory = new PaimonMaintainProcessFactory();
    Map<String, String> properties = new HashMap<>();
    properties.put("sync-table-meta.enabled", "true");
    properties.put("sync-table-meta.interval", "2 h");
    properties.put("sync-table-meta.trigger-parallelism", "3");
    factory.open(properties);

    assertTrue(
        factory.supportedActions().getOrDefault(TableFormat.PAIMON, Collections.emptySet()).stream()
            .anyMatch(action -> action.equals(PaimonActions.SYNC_TABLE_META)));

    ProcessTriggerStrategy strategy =
        factory.triggerStrategy(TableFormat.PAIMON, PaimonActions.SYNC_TABLE_META);
    assertEquals(3, strategy.getTriggerParallelism());
    assertEquals(2 * 60 * 60 * 1000L, strategy.getTriggerInterval().toMillis());
  }

  @Test
  public void testExpireSnapshotsActionAndTriggerStrategy() {
    PaimonMaintainProcessFactory factory = new PaimonMaintainProcessFactory();
    Map<String, String> properties = new HashMap<>();
    properties.put("sync-table-meta.enabled", "false");
    properties.put("expire-snapshots.enabled", "true");
    properties.put("expire-snapshots.interval", "24h");
    properties.put("spark-version", "321");
    factory.open(properties);

    assertTrue(
        factory.supportedActions().getOrDefault(TableFormat.PAIMON, Collections.emptySet()).stream()
            .anyMatch(action -> action.equals(PaimonActions.EXPIRE_SNAPSHOTS)));

    ProcessTriggerStrategy strategy =
        factory.triggerStrategy(TableFormat.PAIMON, PaimonActions.EXPIRE_SNAPSHOTS);
    assertEquals(Duration.ofHours(24), strategy.getTriggerInterval());
  }

  @Test
  public void testExpireSnapshotsUsesTableTimeRetainedGreaterThanOneHour() {
    PaimonMaintainProcessFactory factory = new PaimonMaintainProcessFactory();
    Map<String, String> properties = new HashMap<>();
    properties.put("sync-table-meta.enabled", "false");
    properties.put("expire-snapshots.enabled", "true");
    properties.put("expire-snapshots.interval", "24h");
    factory.open(properties);

    TableRuntime runtime = Mockito.mock(TableRuntime.class);
    Mockito.when(runtime.getTableConfig())
        .thenReturn(Collections.singletonMap("snapshot.time-retained", "2 h"));

    assertEquals(
        Duration.ofHours(2),
        factory.getTriggerInterval(runtime, TableFormat.PAIMON, PaimonActions.EXPIRE_SNAPSHOTS));
  }

  @Test
  public void testExpireSnapshotsFallsBackToGlobalIntervalForUnsupportedRetentions() {
    PaimonMaintainProcessFactory factory = new PaimonMaintainProcessFactory();
    Map<String, String> properties = new HashMap<>();
    properties.put("sync-table-meta.enabled", "false");
    properties.put("expire-snapshots.enabled", "true");
    properties.put("expire-snapshots.interval", "6h");
    factory.open(properties);

    TableRuntime runtime = Mockito.mock(TableRuntime.class);

    Mockito.when(runtime.getTableConfig()).thenReturn(Collections.emptyMap());
    assertEquals(
        Duration.ofHours(6),
        factory.getTriggerInterval(runtime, TableFormat.PAIMON, PaimonActions.EXPIRE_SNAPSHOTS));

    Mockito.when(runtime.getTableConfig())
        .thenReturn(Collections.singletonMap("snapshot.time-retained", "1 h"));
    assertEquals(
        Duration.ofHours(6),
        factory.getTriggerInterval(runtime, TableFormat.PAIMON, PaimonActions.EXPIRE_SNAPSHOTS));

    Mockito.when(runtime.getTableConfig())
        .thenReturn(Collections.singletonMap("snapshot.time-retained", "30 min"));
    assertEquals(
        Duration.ofHours(6),
        factory.getTriggerInterval(runtime, TableFormat.PAIMON, PaimonActions.EXPIRE_SNAPSHOTS));

    Mockito.when(runtime.getTableConfig())
        .thenReturn(Collections.singletonMap("snapshot.time-retained", "invalid"));
    assertEquals(
        Duration.ofHours(6),
        factory.getTriggerInterval(runtime, TableFormat.PAIMON, PaimonActions.EXPIRE_SNAPSHOTS));
  }

  @Test
  public void testTriggerAndRecoverUseLocalEngine() throws Exception {
    PaimonMaintainProcessFactory factory = new PaimonMaintainProcessFactory();
    factory.open(Collections.singletonMap("sync-table-meta.enabled", "true"));

    TableRuntime runtime = Mockito.mock(TableRuntime.class);
    Mockito.when(runtime.getFormat()).thenReturn(TableFormat.PAIMON);

    Optional<TableProcess> process = factory.trigger(runtime, PaimonActions.SYNC_TABLE_META);
    assertTrue(process.isPresent());
    assertEquals(LocalExecutionEngine.ENGINE_NAME, process.get().getExecutionEngine());
  }

  @Test
  public void testMaintenanceActionsRequireEligibilityBeforeTableAccess() {
    PaimonMaintainProcessFactory factory = new PaimonMaintainProcessFactory();
    Map<String, String> properties = new HashMap<>();
    properties.put("sync-table-meta.enabled", "false");
    properties.put("expire-snapshots.enabled", "true");
    properties.put("clean-orphans.enabled", "true");
    factory.open(properties);

    HttpRemoteSparkStandAloneSubmit engine = new HttpRemoteSparkStandAloneSubmit();
    engine.open(Collections.singletonMap("execute.user", "amoro"));
    factory.availableExecuteEngines(Collections.singletonList(engine));

    Map<String, String> selfOptimizingDisabled = new HashMap<>();
    selfOptimizingDisabled.put(CoreOptions.WRITE_ONLY.key(), "true");
    selfOptimizingDisabled.put(PaimonOptimizingEligibility.SELF_OPTIMIZING_ENABLED, "false");
    Map<String, String> onlyWriteOnly =
        Collections.singletonMap(CoreOptions.WRITE_ONLY.key(), "true");
    Map<String, String> onlySelfOptimizing =
        Collections.singletonMap(PaimonOptimizingEligibility.SELF_OPTIMIZING_ENABLED, "true");
    for (Map<String, String> tableConfig :
        Arrays.<Map<String, String>>asList(
            Collections.emptyMap(), onlyWriteOnly, onlySelfOptimizing, selfOptimizingDisabled)) {
      for (Action action :
          new Action[] {PaimonActions.EXPIRE_SNAPSHOTS, PaimonActions.CLEAN_ORPHANS}) {
        TableRuntime runtime = Mockito.mock(TableRuntime.class);
        Mockito.when(runtime.getTableConfig()).thenReturn(tableConfig);
        Mockito.when(runtime.getTableIdentifier())
            .thenReturn(ServerTableIdentifier.of("catalog", "db", "tbl", TableFormat.PAIMON));
        Mockito.when(runtime.getState(TableCleanupState.KEY)).thenReturn(new TableCleanupState());
        if (PaimonActions.EXPIRE_SNAPSHOTS.equals(action)) {
          mockSnapshotCount(runtime, 11);
        } else {
          mockCurrentSnapshot(runtime, System.currentTimeMillis());
        }

        assertFalse(factory.trigger(runtime, action).isPresent());
        Mockito.verify(runtime, Mockito.never()).loadTable();
        Mockito.verify(runtime, Mockito.never()).getState(Mockito.any());
      }
    }
  }

  @Test
  public void testTriggerExpireSnapshotsUseHttpSparkEngine() {
    PaimonMaintainProcessFactory factory = new PaimonMaintainProcessFactory();
    Map<String, String> properties = new HashMap<>();
    properties.put("sync-table-meta.enabled", "false");
    properties.put("expire-snapshots.enabled", "true");
    properties.put("expire-snapshots.interval", "24h");
    properties.put("spark-version", "321");
    factory.open(properties);

    HttpRemoteSparkStandAloneSubmit engine = new HttpRemoteSparkStandAloneSubmit();
    engine.open(Collections.singletonMap("execute.user", "amoro"));
    factory.availableExecuteEngines(Collections.singletonList(engine));

    TableRuntime runtime = Mockito.mock(TableRuntime.class);
    Mockito.when(runtime.getFormat()).thenReturn(TableFormat.PAIMON);
    Mockito.when(runtime.getTableIdentifier())
        .thenReturn(ServerTableIdentifier.of("catalog", "db", "tbl", TableFormat.PAIMON));
    Mockito.when(runtime.getTableConfig()).thenReturn(eligibleTableConfig());
    Mockito.when(runtime.getState(TableCleanupState.KEY)).thenReturn(new TableCleanupState());
    mockSnapshotCount(runtime, 11);

    Optional<TableProcess> process = factory.trigger(runtime, PaimonActions.EXPIRE_SNAPSHOTS);

    assertTrue(process.isPresent());
    assertTrue(process.get() instanceof PaimonExpireSnapshotProcess);
    assertEquals(HttpRemoteSparkStandAloneSubmit.ENGINE_NAME, process.get().getExecutionEngine());
    assertEquals("321", process.get().getProcessParameters().get("sparkVersion"));
  }

  @Test
  public void testCleanOrphansStaticTableThresholdDefaultsToSixDays() {
    assertEquals(
        Duration.ofDays(6),
        PaimonMaintainProcessFactory.CLEAN_ORPHANS_STATIC_TABLE_THRESHOLD.defaultValue());
  }

  @Test
  public void testTriggerCleanOrphansUsesConfiguredStaticTableThreshold() {
    PaimonMaintainProcessFactory factory = new PaimonMaintainProcessFactory();
    Map<String, String> properties = new HashMap<>();
    properties.put("sync-table-meta.enabled", "false");
    properties.put("clean-orphans.static-table-threshold", "4d");
    factory.open(properties);

    HttpRemoteSparkStandAloneSubmit engine = new HttpRemoteSparkStandAloneSubmit();
    engine.open(Collections.singletonMap("execute.user", "amoro"));
    factory.availableExecuteEngines(Collections.singletonList(engine));

    TableRuntime runtime = Mockito.mock(TableRuntime.class);
    Mockito.when(runtime.getFormat()).thenReturn(TableFormat.PAIMON);
    Mockito.when(runtime.getTableIdentifier())
        .thenReturn(ServerTableIdentifier.of("catalog", "db", "tbl", TableFormat.PAIMON));
    Mockito.when(runtime.getTableConfig()).thenReturn(eligibleTableConfig());
    Mockito.when(runtime.getState(TableCleanupState.KEY)).thenReturn(new TableCleanupState());
    mockCurrentSnapshot(runtime, System.currentTimeMillis() - Duration.ofDays(5).toMillis());

    assertFalse(factory.trigger(runtime, PaimonActions.CLEAN_ORPHANS).isPresent());
  }

  @Test
  public void testOpenRejectsZeroCleanOrphansStaticTableThreshold() {
    PaimonMaintainProcessFactory factory = new PaimonMaintainProcessFactory();
    assertThrows(
        IllegalArgumentException.class,
        () -> factory.open(Collections.singletonMap("clean-orphans.static-table-threshold", "0s")));
  }

  @Test
  public void testOpenRejectsNegativeCleanOrphansStaticTableThreshold() {
    PaimonMaintainProcessFactory factory = new PaimonMaintainProcessFactory();
    assertThrows(
        ConfigurationException.class,
        () ->
            factory.open(Collections.singletonMap("clean-orphans.static-table-threshold", "-1s")));
  }

  @Test
  public void testTriggerExpireSnapshotsSkipWhenIntervalNotReached() {
    PaimonMaintainProcessFactory factory = new PaimonMaintainProcessFactory();
    Map<String, String> properties = new HashMap<>();
    properties.put("sync-table-meta.enabled", "false");
    properties.put("expire-snapshots.enabled", "true");
    properties.put("expire-snapshots.interval", "24h");
    factory.open(properties);

    HttpRemoteSparkStandAloneSubmit engine = new HttpRemoteSparkStandAloneSubmit();
    engine.open(Collections.singletonMap("execute.user", "amoro"));
    factory.availableExecuteEngines(Collections.singletonList(engine));

    TableRuntime runtime = Mockito.mock(TableRuntime.class);
    Mockito.when(runtime.getFormat()).thenReturn(TableFormat.PAIMON);
    Mockito.when(runtime.getTableIdentifier())
        .thenReturn(ServerTableIdentifier.of("catalog", "db", "tbl", TableFormat.PAIMON));
    Mockito.when(runtime.getTableConfig()).thenReturn(eligibleTableConfig());
    Mockito.when(runtime.getState(TableCleanupState.KEY))
        .thenReturn(
            new TableCleanupState().setLastSnapshotsExpiringTime(System.currentTimeMillis()));

    Optional<TableProcess> process = factory.trigger(runtime, PaimonActions.EXPIRE_SNAPSHOTS);

    assertFalse(process.isPresent());
  }

  @Test
  public void testTriggerExpireSnapshotsWithoutHttpSparkEngineReturnsEmpty() {
    PaimonMaintainProcessFactory factory = new PaimonMaintainProcessFactory();
    Map<String, String> properties = new HashMap<>();
    properties.put("sync-table-meta.enabled", "false");
    properties.put("expire-snapshots.enabled", "true");
    factory.open(properties);
    factory.availableExecuteEngines(Collections.singletonList(new LocalExecutionEngine()));

    TableRuntime runtime = Mockito.mock(TableRuntime.class);
    Mockito.when(runtime.getFormat()).thenReturn(TableFormat.PAIMON);
    Mockito.when(runtime.getTableConfig()).thenReturn(eligibleTableConfig());

    Optional<TableProcess> process = factory.trigger(runtime, PaimonActions.EXPIRE_SNAPSHOTS);

    assertFalse(process.isPresent());
  }

  @Test
  public void testRecoverExpireSnapshotsUseHttpSparkEngine() throws Exception {
    PaimonMaintainProcessFactory factory = new PaimonMaintainProcessFactory();
    Map<String, String> properties = new HashMap<>();
    properties.put("sync-table-meta.enabled", "false");
    properties.put("expire-snapshots.enabled", "true");
    properties.put("spark-version", "321");
    factory.open(properties);

    HttpRemoteSparkStandAloneSubmit engine = new HttpRemoteSparkStandAloneSubmit();
    engine.open(Collections.singletonMap("execute.user", "amoro"));
    factory.availableExecuteEngines(Collections.singletonList(engine));

    TableRuntime runtime = Mockito.mock(TableRuntime.class);
    Mockito.when(runtime.getTableIdentifier())
        .thenReturn(ServerTableIdentifier.of("catalog", "db", "tbl", TableFormat.PAIMON));
    Mockito.when(runtime.getTableConfig()).thenReturn(Collections.emptyMap());
    TableProcessStore store = Mockito.mock(TableProcessStore.class);
    Mockito.when(store.getAction()).thenReturn(PaimonActions.EXPIRE_SNAPSHOTS);

    TableProcess process = factory.recover(runtime, store);

    assertTrue(process instanceof PaimonExpireSnapshotProcess);
    assertEquals(HttpRemoteSparkStandAloneSubmit.ENGINE_NAME, process.getExecutionEngine());
    assertEquals("321", process.getProcessParameters().get("sparkVersion"));
  }

  @Test
  public void testOpenWithEmptyPropertiesUseDefaults() {
    PaimonMaintainProcessFactory factory = new PaimonMaintainProcessFactory();
    factory.open(Collections.emptyMap());

    Set<Action> actions =
        factory.supportedActions().getOrDefault(TableFormat.PAIMON, Collections.emptySet());
    assertTrue(actions.contains(PaimonActions.SYNC_TABLE_META));
    assertTrue(actions.contains(PaimonActions.CLEAN_ORPHANS));
    assertFalse(actions.contains(PaimonActions.EXPIRE_SNAPSHOTS));

    ProcessTriggerStrategy syncStrategy =
        factory.triggerStrategy(TableFormat.PAIMON, PaimonActions.SYNC_TABLE_META);
    assertEquals(1, syncStrategy.getTriggerParallelism());
    assertEquals(60 * 60 * 1000L, syncStrategy.getTriggerInterval().toMillis());

    ProcessTriggerStrategy cleanOrphansStrategy =
        factory.triggerStrategy(TableFormat.PAIMON, PaimonActions.CLEAN_ORPHANS);
    assertEquals(Duration.ofHours(48), cleanOrphansStrategy.getTriggerInterval());
  }

  @Test
  public void testTriggerCleanOrphansUseHttpSparkEngine() {
    PaimonMaintainProcessFactory factory = new PaimonMaintainProcessFactory();
    Map<String, String> properties = new HashMap<>();
    properties.put("sync-table-meta.enabled", "false");
    properties.put("clean-orphans.enabled", "true");
    properties.put("clean-orphans.interval", "48h");
    properties.put("spark-version", "321");
    factory.open(properties);

    HttpRemoteSparkStandAloneSubmit engine = new HttpRemoteSparkStandAloneSubmit();
    engine.open(Collections.singletonMap("execute.user", "amoro"));
    factory.availableExecuteEngines(Collections.singletonList(engine));

    TableRuntime runtime = Mockito.mock(TableRuntime.class);
    Mockito.when(runtime.getFormat()).thenReturn(TableFormat.PAIMON);
    Mockito.when(runtime.getTableIdentifier())
        .thenReturn(ServerTableIdentifier.of("catalog", "db", "tbl", TableFormat.PAIMON));
    Mockito.when(runtime.getTableConfig()).thenReturn(eligibleTableConfig());
    Mockito.when(runtime.getState(TableCleanupState.KEY)).thenReturn(new TableCleanupState());
    mockCurrentSnapshot(runtime, System.currentTimeMillis());

    Optional<TableProcess> process = factory.trigger(runtime, PaimonActions.CLEAN_ORPHANS);

    assertTrue(process.isPresent());
    assertTrue(process.get() instanceof PaimonCleanOrphansProcess);
    assertEquals(HttpRemoteSparkStandAloneSubmit.ENGINE_NAME, process.get().getExecutionEngine());
    assertEquals("321", process.get().getProcessParameters().get("sparkVersion"));
  }

  @Test
  public void testTriggerCleanOrphansWithoutHttpSparkEngineReturnsEmpty() {
    PaimonMaintainProcessFactory factory = new PaimonMaintainProcessFactory();
    Map<String, String> properties = new HashMap<>();
    properties.put("sync-table-meta.enabled", "false");
    properties.put("clean-orphans.enabled", "true");
    factory.open(properties);
    factory.availableExecuteEngines(Collections.singletonList(new LocalExecutionEngine()));

    TableRuntime runtime = Mockito.mock(TableRuntime.class);
    Mockito.when(runtime.getFormat()).thenReturn(TableFormat.PAIMON);
    Mockito.when(runtime.getTableConfig()).thenReturn(eligibleTableConfig());

    Optional<TableProcess> process = factory.trigger(runtime, PaimonActions.CLEAN_ORPHANS);

    assertFalse(process.isPresent());
  }

  @Test
  public void testRecoverCleanOrphansUseHttpSparkEngine() throws Exception {
    PaimonMaintainProcessFactory factory = new PaimonMaintainProcessFactory();
    Map<String, String> properties = new HashMap<>();
    properties.put("sync-table-meta.enabled", "false");
    properties.put("clean-orphans.enabled", "true");
    properties.put("spark-version", "321");
    factory.open(properties);

    HttpRemoteSparkStandAloneSubmit engine = new HttpRemoteSparkStandAloneSubmit();
    engine.open(Collections.singletonMap("execute.user", "amoro"));
    factory.availableExecuteEngines(Collections.singletonList(engine));

    TableRuntime runtime = Mockito.mock(TableRuntime.class);
    Mockito.when(runtime.getTableIdentifier())
        .thenReturn(ServerTableIdentifier.of("catalog", "db", "tbl", TableFormat.PAIMON));
    TableProcessStore store = Mockito.mock(TableProcessStore.class);
    Mockito.when(store.getAction()).thenReturn(PaimonActions.CLEAN_ORPHANS);
    Mockito.when(store.getSummary())
        .thenReturn(Collections.singletonMap("clean-orphans-trigger-time", "123456789"));

    TableProcess process = factory.recover(runtime, store);

    assertTrue(process instanceof PaimonCleanOrphansProcess);
    assertEquals(HttpRemoteSparkStandAloneSubmit.ENGINE_NAME, process.getExecutionEngine());
    assertEquals("321", process.getProcessParameters().get("sparkVersion"));
    process.afterComplete(ProcessStatus.SUCCESS);

    @SuppressWarnings("unchecked")
    ArgumentCaptor<Function<TableCleanupState, TableCleanupState>> updaterCaptor =
        (ArgumentCaptor) ArgumentCaptor.forClass(Function.class);
    Mockito.verify(runtime).updateState(Mockito.eq(TableCleanupState.KEY), updaterCaptor.capture());
    assertEquals(
        123456789L,
        updaterCaptor.getValue().apply(new TableCleanupState()).getLastOrphanFilesCleanTime());
  }

  @Test
  public void testRecoverCleanOrphansWithoutHttpSparkEngineFails() {
    PaimonMaintainProcessFactory factory = new PaimonMaintainProcessFactory();
    Map<String, String> properties = new HashMap<>();
    properties.put("sync-table-meta.enabled", "false");
    properties.put("clean-orphans.enabled", "true");
    factory.open(properties);

    TableRuntime runtime = Mockito.mock(TableRuntime.class);
    TableProcessStore store = Mockito.mock(TableProcessStore.class);
    Mockito.when(store.getAction()).thenReturn(PaimonActions.CLEAN_ORPHANS);

    Exception e = assertThrows(Exception.class, () -> factory.recover(runtime, store));
    assertTrue(e.getMessage().contains("clean orphans"));
    assertTrue(e.getMessage().contains(HttpRemoteSparkStandAloneSubmit.ENGINE_NAME));
  }

  @Test
  public void testDisableCleanOrphansAction() {
    PaimonMaintainProcessFactory factory = new PaimonMaintainProcessFactory();
    Map<String, String> properties = new HashMap<>();
    properties.put("clean-orphans.enabled", "false");
    factory.open(properties);

    Set<Action> actions =
        factory.supportedActions().getOrDefault(TableFormat.PAIMON, Collections.emptySet());
    assertFalse(actions.contains(PaimonActions.CLEAN_ORPHANS));
  }

  @Test
  public void testOpenShouldResetPreviousActions() {
    PaimonMaintainProcessFactory factory = new PaimonMaintainProcessFactory();
    factory.open(Collections.emptyMap());

    Map<String, String> disabled = new HashMap<>();
    disabled.put("sync-table-meta.enabled", "false");
    factory.open(disabled);

    Set<Action> actions =
        factory.supportedActions().getOrDefault(TableFormat.PAIMON, Collections.emptySet());
    assertFalse(actions.contains(PaimonActions.SYNC_TABLE_META));
    assertTrue(actions.contains(PaimonActions.CLEAN_ORPHANS));
    assertFalse(actions.contains(PaimonActions.EXPIRE_SNAPSHOTS));
  }

  @Test
  public void testCloseShouldClearActions() {
    PaimonMaintainProcessFactory factory = new PaimonMaintainProcessFactory();
    factory.open(Collections.emptyMap());
    factory.close();

    Set<Action> actions =
        factory.supportedActions().getOrDefault(TableFormat.PAIMON, Collections.emptySet());
    assertTrue(actions.isEmpty());
  }

  @SuppressWarnings({"unchecked", "rawtypes"})
  private void mockSnapshotCount(TableRuntime runtime, long snapshotCount) {
    AmoroTable<?> amoroTable = Mockito.mock(AmoroTable.class);
    FileStoreTable fileStoreTable = Mockito.mock(FileStoreTable.class);
    FileStore<?> fileStore = Mockito.mock(FileStore.class);
    SnapshotManager snapshotManager = Mockito.mock(SnapshotManager.class);
    Mockito.when(((AmoroTable) amoroTable).originalTable()).thenReturn(fileStoreTable);
    Mockito.doReturn(fileStore).when(fileStoreTable).store();
    Mockito.when(fileStore.snapshotManager()).thenReturn(snapshotManager);
    try {
      Mockito.when(snapshotManager.snapshotCount()).thenReturn(snapshotCount);
    } catch (Exception e) {
      throw new RuntimeException(e);
    }
    Mockito.doReturn(amoroTable).when(runtime).loadTable();
  }

  private Map<String, String> eligibleTableConfig() {
    Map<String, String> properties = new HashMap<>();
    properties.put(CoreOptions.WRITE_ONLY.key(), "true");
    properties.put(PaimonOptimizingEligibility.SELF_OPTIMIZING_ENABLED, "true");
    return properties;
  }

  @SuppressWarnings("rawtypes")
  private void mockCurrentSnapshot(TableRuntime runtime, long snapshotCommitTime) {
    AmoroTable<?> amoroTable = Mockito.mock(AmoroTable.class);
    TableSnapshot snapshot = Mockito.mock(TableSnapshot.class);
    Mockito.when(snapshot.commitTime()).thenReturn(snapshotCommitTime);
    Mockito.when(((AmoroTable) amoroTable).currentSnapshot()).thenReturn(snapshot);
    Mockito.doReturn(amoroTable).when(runtime).loadTable();
  }
}
