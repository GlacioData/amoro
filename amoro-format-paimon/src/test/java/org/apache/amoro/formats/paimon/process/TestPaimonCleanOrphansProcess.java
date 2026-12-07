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

import org.apache.amoro.AmoroTable;
import org.apache.amoro.ServerTableIdentifier;
import org.apache.amoro.TableFormat;
import org.apache.amoro.TableRuntime;
import org.apache.amoro.TableSnapshot;
import org.apache.amoro.process.HttpRemoteSparkStandAloneSubmit;
import org.apache.amoro.process.ProcessStatus;
import org.apache.amoro.table.TableCleanupState;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;

import java.time.Duration;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import java.util.function.Function;

public class TestPaimonCleanOrphansProcess {

  private static final Duration CLEAN_ORPHANS_INTERVAL = Duration.ofHours(48);
  private static final Duration STATIC_TABLE_THRESHOLD = Duration.ofDays(6);

  @Test
  public void testGetProcessParametersUseExecuteUser() {
    HttpRemoteSparkStandAloneSubmit engine = new HttpRemoteSparkStandAloneSubmit();
    Map<String, String> engineProps = new HashMap<>();
    engineProps.put("execute.user", "sl_real_time_merger");
    engine.open(engineProps);

    TableRuntime runtime = Mockito.mock(TableRuntime.class);
    Mockito.when(runtime.getTableIdentifier())
        .thenReturn(ServerTableIdentifier.of("catalog", "db", "tbl", TableFormat.PAIMON));
    Mockito.when(runtime.getFormat()).thenReturn(TableFormat.PAIMON);

    PaimonCleanOrphansProcess process = new PaimonCleanOrphansProcess(runtime, engine, 354);

    Map<String, String> params = process.getProcessParameters();
    assertEquals("sl_real_time_merger", params.get("curUser"));
    assertEquals("sl_real_time_merger", params.get("logUser"));
    assertEquals("AMORO", params.get("sourceTag"));
    assertEquals("354", params.get("sparkVersion"));
    assertEquals(
        "{\"sparkVersion\":\"354\",\"spark.custom.paimon.version\":\"1.3\"}", params.get("conf"));
  }

  @Test
  public void testActionNameUsesCleanOrphans() {
    TableRuntime runtime = Mockito.mock(TableRuntime.class);
    Mockito.when(runtime.getTableIdentifier())
        .thenReturn(ServerTableIdentifier.of("catalog", "db", "tbl", TableFormat.PAIMON));

    HttpRemoteSparkStandAloneSubmit engine = new HttpRemoteSparkStandAloneSubmit();
    engine.open(Collections.singletonMap("execute.user", "amoro"));

    PaimonCleanOrphansProcess process = new PaimonCleanOrphansProcess(runtime, engine, 354);

    assertEquals("CLEAN-ORPHANS", process.getAction().getName());
  }

  @Test
  public void testBuildCleanOrphansSqlOnlyContainsTable() {
    TableRuntime runtime = Mockito.mock(TableRuntime.class);
    Mockito.when(runtime.getTableIdentifier())
        .thenReturn(ServerTableIdentifier.of("catalog", "default", "orders", TableFormat.PAIMON));

    HttpRemoteSparkStandAloneSubmit engine = new HttpRemoteSparkStandAloneSubmit();
    engine.open(Collections.singletonMap("execute.user", "amoro"));

    PaimonCleanOrphansProcess process = new PaimonCleanOrphansProcess(runtime, engine, 354);
    String sql = process.buildCleanOrphansSql();

    assertEquals("CALL sys.remove_orphan_files(table => 'default.orders')", sql);
    assertFalse(sql.contains("older_than"));
    assertFalse(sql.contains("dry_run"));
    assertFalse(sql.contains("parallelism"));
    assertFalse(sql.contains("mode"));
  }

  @Test
  @SuppressWarnings({"unchecked", "rawtypes"})
  public void testAfterCompleteSuccessUpdatesLastCleanTime() {
    TableRuntime runtime = Mockito.mock(TableRuntime.class);
    Mockito.when(runtime.getTableIdentifier())
        .thenReturn(ServerTableIdentifier.of("catalog", "default", "orders", TableFormat.PAIMON));

    HttpRemoteSparkStandAloneSubmit engine = new HttpRemoteSparkStandAloneSubmit();
    engine.open(Collections.singletonMap("execute.user", "amoro"));

    PaimonCleanOrphansProcess process = new PaimonCleanOrphansProcess(runtime, engine, 354);
    long triggerTime = Long.parseLong(process.getSummary().get("clean-orphans-trigger-time"));
    process.afterComplete(ProcessStatus.SUCCESS);

    ArgumentCaptor<Function<TableCleanupState, TableCleanupState>> updaterCaptor =
        (ArgumentCaptor) ArgumentCaptor.forClass(Function.class);
    Mockito.verify(runtime).updateState(Mockito.eq(TableCleanupState.KEY), updaterCaptor.capture());

    TableCleanupState updated = updaterCaptor.getValue().apply(new TableCleanupState());
    assertEquals(triggerTime, updated.getLastOrphanFilesCleanTime());
  }

  @Test
  public void testAfterCompleteFailureDoesNotUpdateLastCleanTime() {
    TableRuntime runtime = Mockito.mock(TableRuntime.class);
    Mockito.when(runtime.getTableIdentifier())
        .thenReturn(ServerTableIdentifier.of("catalog", "default", "orders", TableFormat.PAIMON));

    PaimonCleanOrphansProcess process = new PaimonCleanOrphansProcess(runtime, openedEngine(), 354);
    process.afterComplete(ProcessStatus.FAILED);

    Mockito.verify(runtime, Mockito.never())
        .updateState(Mockito.eq(TableCleanupState.KEY), Mockito.any());
  }

  @Test
  public void testTriggerSkipsWithinInterval() {
    TableRuntime runtime = Mockito.mock(TableRuntime.class);
    Mockito.when(runtime.getTableIdentifier())
        .thenReturn(ServerTableIdentifier.of("catalog", "default", "orders", TableFormat.PAIMON));
    Mockito.when(runtime.getState(TableCleanupState.KEY))
        .thenReturn(
            new TableCleanupState().setLastOrphanFilesCleanTime(System.currentTimeMillis()));

    HttpRemoteSparkStandAloneSubmit engine = new HttpRemoteSparkStandAloneSubmit();
    engine.open(Collections.singletonMap("execute.user", "amoro"));

    Optional<PaimonCleanOrphansProcess> process =
        PaimonCleanOrphansProcess.trigger(
            runtime, engine, 354, CLEAN_ORPHANS_INTERVAL, STATIC_TABLE_THRESHOLD);

    assertFalse(process.isPresent());
    Mockito.verify(runtime, Mockito.never()).loadTable();
  }

  @Test
  public void testTriggerSkipsStaticTableAndRecordsCheckTime() {
    long beforeTrigger = System.currentTimeMillis();
    TableRuntime runtime =
        runtimeWithSnapshot(beforeTrigger - STATIC_TABLE_THRESHOLD.toMillis() - 1, 0L);

    Optional<PaimonCleanOrphansProcess> process = trigger(runtime);

    assertFalse(process.isPresent());
    assertTrue(updatedLastCleanTime(runtime) >= beforeTrigger);
  }

  @Test
  public void testTriggerRefreshesStaticTableCheckTime() {
    long beforeTrigger = System.currentTimeMillis();
    TableRuntime runtime =
        runtimeWithSnapshot(
            beforeTrigger - STATIC_TABLE_THRESHOLD.toMillis() - 1,
            beforeTrigger - CLEAN_ORPHANS_INTERVAL.toMillis() - 1);

    Optional<PaimonCleanOrphansProcess> process = trigger(runtime);

    assertFalse(process.isPresent());
    assertTrue(updatedLastCleanTime(runtime) >= beforeTrigger);
  }

  @Test
  public void testTriggerSkipsWhenNoNewSnapshotSinceLastCleanOrStaticCheck() {
    long now = System.currentTimeMillis();
    TableRuntime runtime =
        runtimeWithSnapshot(
            now - Duration.ofDays(3).toMillis(), now - CLEAN_ORPHANS_INTERVAL.toMillis() - 1);

    Optional<PaimonCleanOrphansProcess> process = trigger(runtime);

    assertFalse(process.isPresent());
    Mockito.verify(runtime, Mockito.never())
        .updateState(Mockito.eq(TableCleanupState.KEY), Mockito.any());
  }

  @Test
  public void testTriggerCreatesProcessForNewNonStaticSnapshot() {
    long now = System.currentTimeMillis();
    TableRuntime runtime =
        runtimeWithSnapshot(
            now - Duration.ofHours(1).toMillis(), now - CLEAN_ORPHANS_INTERVAL.toMillis() - 1);

    assertTrue(trigger(runtime).isPresent());
  }

  @Test
  public void testTriggerCreatesProcessForSnapshotCommittedAfterPreviousTrigger() {
    TableRuntime firstRuntime = runtimeWithSnapshot(System.currentTimeMillis(), 0L);
    PaimonCleanOrphansProcess firstProcess = trigger(firstRuntime).get();
    firstProcess.afterComplete(ProcessStatus.SUCCESS);
    long firstTriggerTime = updatedLastCleanTime(firstRuntime);

    TableRuntime nextRuntime = runtimeWithSnapshot(firstTriggerTime + 1, firstTriggerTime);
    Optional<PaimonCleanOrphansProcess> nextProcess =
        PaimonCleanOrphansProcess.trigger(
            nextRuntime, openedEngine(), 354, Duration.ZERO, STATIC_TABLE_THRESHOLD);

    assertTrue(nextProcess.isPresent());
  }

  @Test
  public void testTriggerSkipsNewSnapshotWhenItHasBecomeStatic() {
    long beforeTrigger = System.currentTimeMillis();
    TableRuntime runtime =
        runtimeWithSnapshot(
            beforeTrigger - Duration.ofDays(7).toMillis(),
            beforeTrigger - Duration.ofDays(10).toMillis());

    Optional<PaimonCleanOrphansProcess> process = trigger(runtime);

    assertFalse(process.isPresent());
    assertTrue(updatedLastCleanTime(runtime) >= beforeTrigger);
  }

  @Test
  public void testTriggerFailsWhenNoSnapshotExists() {
    TableRuntime runtime = runtimeWithSnapshot(null, 0L);

    IllegalStateException e = assertThrows(IllegalStateException.class, () -> trigger(runtime));
    assertTrue(e.getMessage().contains("no Paimon snapshot exists"));
    assertTrue(e.getMessage().contains("orders"));
  }

  @Test
  @SuppressWarnings("rawtypes")
  public void testTriggerFailsWhenSnapshotCannotBeRead() {
    TableRuntime runtime = Mockito.mock(TableRuntime.class);
    Mockito.when(runtime.getTableIdentifier())
        .thenReturn(ServerTableIdentifier.of("catalog", "default", "orders", TableFormat.PAIMON));
    Mockito.when(runtime.getState(TableCleanupState.KEY)).thenReturn(new TableCleanupState());
    AmoroTable<?> amoroTable = Mockito.mock(AmoroTable.class);
    Mockito.when(((AmoroTable) amoroTable).currentSnapshot())
        .thenThrow(new RuntimeException("metadata unavailable"));
    Mockito.doReturn(amoroTable).when(runtime).loadTable();

    IllegalStateException e = assertThrows(IllegalStateException.class, () -> trigger(runtime));
    assertTrue(e.getMessage().contains("Cannot read latest Paimon snapshot"));
    assertTrue(e.getMessage().contains("orders"));
    assertEquals("metadata unavailable", e.getCause().getMessage());
  }

  private Optional<PaimonCleanOrphansProcess> trigger(TableRuntime runtime) {
    return PaimonCleanOrphansProcess.trigger(
        runtime, openedEngine(), 354, CLEAN_ORPHANS_INTERVAL, STATIC_TABLE_THRESHOLD);
  }

  @SuppressWarnings("rawtypes")
  private TableRuntime runtimeWithSnapshot(Long snapshotCommitTime, long lastCleanTime) {
    TableRuntime runtime = Mockito.mock(TableRuntime.class);
    Mockito.when(runtime.getTableIdentifier())
        .thenReturn(ServerTableIdentifier.of("catalog", "default", "orders", TableFormat.PAIMON));
    Mockito.when(runtime.getState(TableCleanupState.KEY))
        .thenReturn(new TableCleanupState().setLastOrphanFilesCleanTime(lastCleanTime));
    AmoroTable<?> amoroTable = Mockito.mock(AmoroTable.class);
    if (snapshotCommitTime != null) {
      TableSnapshot snapshot = Mockito.mock(TableSnapshot.class);
      Mockito.when(snapshot.commitTime()).thenReturn(snapshotCommitTime);
      Mockito.when(((AmoroTable) amoroTable).currentSnapshot()).thenReturn(snapshot);
    }
    Mockito.doReturn(amoroTable).when(runtime).loadTable();
    return runtime;
  }

  private HttpRemoteSparkStandAloneSubmit openedEngine() {
    HttpRemoteSparkStandAloneSubmit engine = new HttpRemoteSparkStandAloneSubmit();
    engine.open(Collections.singletonMap("execute.user", "amoro"));
    return engine;
  }

  @SuppressWarnings({"unchecked", "rawtypes"})
  private long updatedLastCleanTime(TableRuntime runtime) {
    ArgumentCaptor<Function<TableCleanupState, TableCleanupState>> updaterCaptor =
        (ArgumentCaptor) ArgumentCaptor.forClass(Function.class);
    Mockito.verify(runtime).updateState(Mockito.eq(TableCleanupState.KEY), updaterCaptor.capture());
    return updaterCaptor.getValue().apply(new TableCleanupState()).getLastOrphanFilesCleanTime();
  }
}
