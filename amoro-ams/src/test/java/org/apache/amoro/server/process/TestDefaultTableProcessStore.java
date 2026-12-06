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

package org.apache.amoro.server.process;

import org.apache.amoro.Action;
import org.apache.amoro.ServerTableIdentifier;
import org.apache.amoro.TableFormat;
import org.apache.amoro.TableRuntime;
import org.apache.amoro.controlplane.spi.TableActionClass;
import org.apache.amoro.exception.PersistenceException;
import org.apache.amoro.exception.RuntimeStateConflictException;
import org.apache.amoro.process.ProcessEvent;
import org.apache.amoro.process.ProcessStatus;
import org.apache.amoro.process.TableProcess;
import org.apache.amoro.server.persistence.PersistentBase;
import org.apache.amoro.server.persistence.mapper.TableProcessMapper;
import org.apache.amoro.server.table.DerbyPersistence;
import org.apache.amoro.utils.SnowflakeIdGenerator;
import org.junit.Assert;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.lang.reflect.Modifier;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

public class TestDefaultTableProcessStore {

  private static final Action TEST_ACTION = Action.register("terminal_summary_test");
  private final Persistency persistency = new Persistency();

  @BeforeAll
  static void initializeDerby() {
    new DerbyPersistence();
  }

  @Test
  void processMetadataFieldsReadWithoutLockAreSafelyPublished() throws Exception {
    for (String field :
        new String[] {"createTime", "finishTime", "failMessage", "processParameters", "summary"}) {
      Assert.assertTrue(
          field,
          Modifier.isVolatile(TableProcessMeta.class.getDeclaredField(field).getModifiers()));
    }
  }

  @Test
  void processServiceRecoveryKeepsRetryBudgetForARunningProcess() {
    TableProcessMeta meta = runningProcess();
    ServerTableIdentifier identifier =
        ServerTableIdentifier.of(
            meta.getTableId(), "catalog", "db", "recovered", TableFormat.ICEBERG);
    TableRuntime runtime = Mockito.mock(TableRuntime.class);
    Mockito.when(runtime.getTableIdentifier()).thenReturn(identifier);
    Mockito.when(runtime.getFormat()).thenReturn(TableFormat.ICEBERG);

    ActionCoordinatorScheduler scheduler = Mockito.mock(ActionCoordinatorScheduler.class);
    Mockito.when(scheduler.getAction()).thenReturn(TEST_ACTION);
    Mockito.when(scheduler.formatSupported(TableFormat.ICEBERG)).thenReturn(true);
    TableProcess process = Mockito.mock(TableProcess.class);
    Mockito.when(process.getTableIdentifier()).thenReturn(identifier);
    Mockito.when(scheduler.recover(Mockito.eq(runtime), Mockito.any())).thenReturn(process);
    ProcessService service = new ProcessService(null);
    try {
      service
          .getActionCoordinators()
          .put(TEST_ACTION.getName(), Collections.singletonList(scheduler));
      service.recoverProcesses(Collections.singletonList(runtime));
      DefaultTableProcessStore recovered =
          (DefaultTableProcessStore)
              service.getTableProcessInstances(identifier).get(meta.getProcessId()).getStore();
      Assert.assertEquals(0, recovered.getRetryNumber());
      Assert.assertTrue(transit(recovered, ProcessStatus.FAILED, ProcessEvent.COMPLETE_FAILED));
      Assert.assertTrue(transit(recovered, ProcessStatus.PENDING, ProcessEvent.RETRY_REQUESTED));
      Assert.assertEquals(1, persistency.get(meta.getProcessId()).getRetryNumber());
    } finally {
      service.dispose();
    }
  }

  @Test
  void recoveredStoreUsesTheSchedulerRetryBudget() {
    TableProcessMeta meta = runningProcess();
    DefaultTableProcessStore initial = new DefaultTableProcessStore(null, meta, TEST_ACTION);
    for (int retry = 0; retry < ActionCoordinatorScheduler.PROCESS_MAX_RETRY_NUMBER; retry++) {
      Assert.assertTrue(transit(initial, ProcessStatus.FAILED, ProcessEvent.COMPLETE_FAILED));
      TableProcessMeta recovered = persistency.get(meta.getProcessId());
      DefaultTableProcessStore restored =
          new DefaultTableProcessStore(null, recovered, TEST_ACTION);
      Assert.assertTrue(transit(restored, ProcessStatus.PENDING, ProcessEvent.RETRY_REQUESTED));
      Assert.assertTrue(transit(restored, ProcessStatus.RUNNING, ProcessEvent.SUBMIT_REQUESTED));
      // Resume from the last durable snapshot for the next retry cycle.
      initial = restored;
    }
    Assert.assertTrue(transit(initial, ProcessStatus.FAILED, ProcessEvent.COMPLETE_FAILED));
    DefaultTableProcessStore exhausted =
        new DefaultTableProcessStore(null, persistency.get(meta.getProcessId()), TEST_ACTION);
    Assert.assertFalse(transit(exhausted, ProcessStatus.PENDING, ProcessEvent.RETRY_REQUESTED));
  }

  @Test
  void legacyBridgeActionNamesResolveToTheSameClasses() {
    TableProcessMeta meta = new TableProcessMeta();
    meta.setProcessType("clean-orphans");
    Assert.assertEquals(TableActionClass.RECLAIM_STORAGE, meta.resolveActionClass());
    meta.setProcessType("expire-data");
    Assert.assertEquals(TableActionClass.EXPIRE_VERSIONS, meta.resolveActionClass());
    meta.setProcessType("rewrite");
    Assert.assertEquals(TableActionClass.REWRITE_DATA, meta.resolveActionClass());
    meta.setProcessType("sync-hive-tables");
    Assert.assertEquals(TableActionClass.SYNC_METADATA, meta.resolveActionClass());
  }

  @Test
  void invalidKillDoesNotPoisonFutureTransitions() {
    TableProcessMeta meta = runningProcess();
    DefaultTableProcessStore store = new DefaultTableProcessStore(null, meta, TEST_ACTION);
    Assert.assertFalse(transit(store, ProcessStatus.CANCELED, ProcessEvent.KILL_REQUESTED));
    Assert.assertTrue(transit(store, ProcessStatus.SUCCESS, ProcessEvent.COMPLETE_SUCCESS));
    Assert.assertEquals(ProcessStatus.SUCCESS, persistency.get(meta.getProcessId()).getStatus());
  }

  @Test
  void nestedKillRollbackLeavesCommittedMetaAndTransitionsIntact() {
    TableProcessMeta meta = runningProcess();
    DefaultTableProcessStore store = new DefaultTableProcessStore(null, meta, TEST_ACTION);
    Assert.assertThrows(
        PersistenceException.class,
        () ->
            persistency.transaction(
                () -> {
                  Assert.assertTrue(
                      transit(store, ProcessStatus.KILLED, ProcessEvent.KILL_REQUESTED));
                  Assert.assertEquals(ProcessStatus.KILLED, store.getStatus());
                  Assert.assertEquals(ProcessStatus.RUNNING, meta.getStatus());
                  Assert.assertEquals(0, meta.getStateVersion());
                  throw new PersistenceException("rollback");
                }));
    Assert.assertEquals(ProcessStatus.RUNNING, store.getStatus());
    Assert.assertEquals(0, persistency.get(meta.getProcessId()).getStateVersion());
    Assert.assertTrue(transit(store, ProcessStatus.SUCCESS, ProcessEvent.COMPLETE_SUCCESS));
    Assert.assertEquals(1, meta.getStateVersion());
  }

  @Test
  void concurrentProcessUpdatesRejectTheStaleVersion() throws Exception {
    TableProcessMeta meta = runningProcess();
    TableProcessMeta duplicate = persistency.get(meta.getProcessId());
    DefaultTableProcessStore first = new DefaultTableProcessStore(null, meta, TEST_ACTION);
    DefaultTableProcessStore second = new DefaultTableProcessStore(null, duplicate, TEST_ACTION);
    CountDownLatch ready = new CountDownLatch(2);
    CountDownLatch go = new CountDownLatch(1);
    ExecutorService workers = Executors.newFixedThreadPool(2);
    try {
      Future<Boolean> a = workers.submit(() -> compete(first, ready, go));
      Future<Boolean> b = workers.submit(() -> compete(second, ready, go));
      Assert.assertTrue(ready.await(5, TimeUnit.SECONDS));
      go.countDown();
      Assert.assertNotEquals(a.get(10, TimeUnit.SECONDS), b.get(10, TimeUnit.SECONDS));
      TableProcessMeta persisted = persistency.get(meta.getProcessId());
      Assert.assertEquals(1, persisted.getStateVersion());
      Assert.assertEquals(ProcessStatus.SUCCESS, persisted.getStatus());
    } finally {
      go.countDown();
      workers.shutdownNow();
    }
  }

  @Test
  void newlyPersistedProcessCanRetryAfterItsFirstFailure() {
    long tableId = SnowflakeIdGenerator.INSTANCE.generateId();
    TableRuntime runtime = Mockito.mock(TableRuntime.class);
    ServerTableIdentifier identifier =
        ServerTableIdentifier.of(tableId, "catalog", "db", "retry", TableFormat.ICEBERG);
    Mockito.when(runtime.getTableIdentifier()).thenReturn(identifier);
    TableProcess process = Mockito.mock(TableProcess.class);
    Mockito.when(process.getTableRuntime()).thenReturn(runtime);
    Mockito.when(process.getTableIdentifier()).thenReturn(identifier);
    Mockito.when(process.getAction()).thenReturn(TEST_ACTION);
    Mockito.when(process.getProcessStage()).thenReturn("test");
    Mockito.when(process.getExecutionEngine()).thenReturn("test-engine");
    ProcessService service = new ProcessService(null);
    try {
      DefaultTableProcessStore store = service.persistTableProcess(process);
      Assert.assertTrue(transit(store, ProcessStatus.FAILED, ProcessEvent.COMPLETE_FAILED));
      Assert.assertTrue(transit(store, ProcessStatus.PENDING, ProcessEvent.RETRY_REQUESTED));
      TableProcessMeta persisted = persistency.get(store.getProcessId());
      Assert.assertEquals(ProcessStatus.PENDING, persisted.getStatus());
      Assert.assertEquals(1, persisted.getRetryNumber());
    } finally {
      service.dispose();
    }
  }

  @Test
  void legacyAndExplicitActionClassesAreReadable() {
    TableProcessMeta meta = runningProcess();
    meta.setProcessType("CLEAN-DANGLING-DELETE-FILES");
    Assert.assertEquals(TableActionClass.RECLAIM_STORAGE, meta.resolveActionClass());
    meta.setProcessType("AUTO-CREATE-TAGS");
    Assert.assertEquals(TableActionClass.EXPIRE_VERSIONS, meta.resolveActionClass());
    meta.setProcessType("FULL");
    Assert.assertEquals(TableActionClass.REWRITE_DATA, meta.resolveActionClass());

    long processId = SnowflakeIdGenerator.INSTANCE.generateId();
    persistency.insertWithActionClass(meta.getTableId(), processId);
    TableProcessMeta explicit = persistency.get(processId).copy();
    Assert.assertEquals("BUILD_INDEX", explicit.getActionClass());
    Assert.assertEquals(TableActionClass.BUILD_INDEX, explicit.resolveActionClass());
  }

  private static boolean compete(
      DefaultTableProcessStore store, CountDownLatch ready, CountDownLatch go) throws Exception {
    ready.countDown();
    Assert.assertTrue(go.await(5, TimeUnit.SECONDS));
    try {
      Assert.assertTrue(transit(store, ProcessStatus.SUCCESS, ProcessEvent.COMPLETE_SUCCESS));
      return true;
    } catch (RuntimeStateConflictException expected) {
      Assert.assertEquals(ProcessStatus.RUNNING, store.getStatus());
      return false;
    }
  }

  private static boolean transit(
      DefaultTableProcessStore store, ProcessStatus status, ProcessEvent event) {
    return store.tryTransitState(
        status, event, "", "test", Collections.emptyMap(), Collections.emptyMap());
  }

  private TableProcessMeta runningProcess() {
    long processId = SnowflakeIdGenerator.INSTANCE.generateId();
    TableProcessMeta meta =
        TableProcessMeta.of(
            processId, processId, TEST_ACTION.getName(), "test-engine", Collections.emptyMap());
    meta.setStatus(ProcessStatus.RUNNING);
    persistency.persist(meta);
    return meta;
  }

  @Test
  public void testCompleteSuccessPersistsSummary() {
    String trackUri = "http://spark.example.com/proxy/application_success/";
    Map<String, String> summary = new HashMap<>();
    summary.put("existingKey", "existingValue");
    summary.put("trackUri", trackUri);

    TableProcessMeta persistedMeta =
        completeAndReload(ProcessStatus.SUCCESS, ProcessEvent.COMPLETE_SUCCESS, "", summary);

    Assert.assertEquals(ProcessStatus.SUCCESS, persistedMeta.getStatus());
    Assert.assertTrue(persistedMeta.getFinishTime() > 0);
    Assert.assertEquals(summary, persistedMeta.getSummary());
  }

  @Test
  public void testCompleteFailedPersistsSummaryAndFailureMessage() {
    String failureMessage = "remote spark failure";
    String trackUri = "https://spark.example.com/proxy/application_failed/";
    Map<String, String> summary = Collections.singletonMap("trackUri", trackUri);

    TableProcessMeta persistedMeta =
        completeAndReload(
            ProcessStatus.FAILED, ProcessEvent.COMPLETE_FAILED, failureMessage, summary);

    Assert.assertEquals(ProcessStatus.FAILED, persistedMeta.getStatus());
    Assert.assertTrue(persistedMeta.getFinishTime() > 0);
    Assert.assertEquals(failureMessage, persistedMeta.getFailMessage());
    Assert.assertEquals(summary, persistedMeta.getSummary());
  }

  private TableProcessMeta completeAndReload(
      ProcessStatus terminalStatus,
      ProcessEvent processEvent,
      String reason,
      Map<String, String> summary) {
    long processId = SnowflakeIdGenerator.INSTANCE.generateId();
    TableProcessMeta meta =
        TableProcessMeta.of(
            processId, processId, TEST_ACTION.getName(), "test-engine", Collections.emptyMap());
    meta.setStatus(ProcessStatus.RUNNING);
    meta.setExternalProcessIdentifier("qid-" + processId);
    persistency.persist(meta);

    DefaultTableProcessStore store = new DefaultTableProcessStore(null, meta, TEST_ACTION);
    boolean transitioned =
        store.tryTransitState(
            terminalStatus,
            processEvent,
            meta.getExternalProcessIdentifier(),
            reason,
            Collections.emptyMap(),
            summary);

    Assert.assertTrue(transitioned);
    return persistency.get(processId);
  }

  private static class Persistency extends PersistentBase {

    private void transaction(Runnable operation) {
      doAsTransaction(operation);
    }

    private void insertWithActionClass(long tableId, long processId) {
      doAs(
          TableProcessMapper.class,
          mapper ->
              mapper.insertProcessWithActionClass(
                  tableId,
                  processId,
                  "",
                  ProcessStatus.RUNNING,
                  "custom-index",
                  "test",
                  "engine",
                  0,
                  System.currentTimeMillis(),
                  Collections.emptyMap(),
                  Collections.emptyMap(),
                  TableActionClass.BUILD_INDEX.name()));
    }

    private void persist(TableProcessMeta meta) {
      doAs(
          TableProcessMapper.class,
          mapper ->
              mapper.insertProcess(
                  meta.getTableId(),
                  meta.getProcessId(),
                  meta.getExternalProcessIdentifier(),
                  meta.getStatus(),
                  meta.getProcessType(),
                  meta.getProcessStage(),
                  meta.getExecutionEngine(),
                  meta.getRetryNumber(),
                  meta.getCreateTime(),
                  meta.getProcessParameters(),
                  meta.getSummary()));
    }

    private TableProcessMeta get(long processId) {
      return getAs(TableProcessMapper.class, mapper -> mapper.getProcessMeta(processId));
    }
  }
}
