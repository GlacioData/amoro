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

import org.apache.amoro.BasicTableTestHelper;
import org.apache.amoro.TableFormat;
import org.apache.amoro.api.OptimizingTask;
import org.apache.amoro.catalog.BasicCatalogTestHelper;
import org.apache.amoro.config.Configurations;
import org.apache.amoro.controlplane.spi.CapabilityTag;
import org.apache.amoro.controlplane.spi.FormatLifecyclePlugin;
import org.apache.amoro.exception.RuntimeStateConflictException;
import org.apache.amoro.formats.iceberg.controlplane.IcebergFormatLifecyclePlugin;
import org.apache.amoro.io.MixedDataTestHelpers;
import org.apache.amoro.metrics.MetricKey;
import org.apache.amoro.metrics.MetricRegistry;
import org.apache.amoro.process.ProcessStatus;
import org.apache.amoro.resource.ResourceGroup;
import org.apache.amoro.server.controlplane.commit.FencedCommitCoordinator;
import org.apache.amoro.server.controlplane.dispatch.TaskTimeoutReaper;
import org.apache.amoro.server.controlplane.envelope.ControlPhase;
import org.apache.amoro.server.controlplane.envelope.TableControlEnvelope;
import org.apache.amoro.server.controlplane.optimizing.ManagedProcessFinalizer;
import org.apache.amoro.server.controlplane.optimizing.OptimizingControlPlaneRuntime;
import org.apache.amoro.server.controlplane.optimizing.OptimizingGroupCoordinator;
import org.apache.amoro.server.controlplane.persistence.ActionLaneStore;
import org.apache.amoro.server.controlplane.persistence.CommitReceiptStore;
import org.apache.amoro.server.controlplane.persistence.VersionPinStore;
import org.apache.amoro.server.controlplane.reconcile.TableTransitions;
import org.apache.amoro.server.manager.MetricManager;
import org.apache.amoro.server.persistence.PersistentBase;
import org.apache.amoro.server.persistence.TableRuntimeMeta;
import org.apache.amoro.server.persistence.TableRuntimeState;
import org.apache.amoro.server.persistence.mapper.OptimizingProcessMapper;
import org.apache.amoro.server.persistence.mapper.TableProcessMapper;
import org.apache.amoro.server.persistence.mapper.TableRuntimeMapper;
import org.apache.amoro.server.process.TableProcessMeta;
import org.apache.amoro.server.resource.OptimizerThread;
import org.apache.amoro.server.table.AMSTableTestBase;
import org.apache.amoro.server.table.DefaultTableRuntime;
import org.apache.amoro.server.table.DefaultTableRuntimeFactory;
import org.apache.amoro.server.table.DefaultTableRuntimeStore;
import org.apache.amoro.shade.guava32.com.google.common.collect.Lists;
import org.apache.amoro.shade.jackson2.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.amoro.shade.jackson2.com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.amoro.table.MixedTable;
import org.apache.amoro.table.TableProperties;
import org.apache.amoro.table.UnkeyedTable;
import org.apache.iceberg.AppendFiles;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.data.Record;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;

public class TestOptimizingProcessStrictCompletion extends AMSTableTestBase {

  private static final String GROUP_NAME = "strict-completion";
  private static final long TIMEOUT_MILLIS = 10_000L;

  private final Persistency persistency = new Persistency();
  private final OptimizerThread optimizerThread =
      new OptimizerThread(1, null) {
        @Override
        public String getToken() {
          return "strict-test";
        }
      };

  public TestOptimizingProcessStrictCompletion() {
    super(
        new BasicCatalogTestHelper(TableFormat.ICEBERG),
        new BasicTableTestHelper(false, true),
        true);
  }

  @Before
  public void clearMetrics() {
    MetricRegistry registry = MetricManager.getInstance().getGlobalRegistry();
    List<MetricKey> keys = new ArrayList<>();
    for (MetricKey key : registry.getMetrics().keySet()) {
      if (GROUP_NAME.equals(key.valueOfTag(OptimizerGroupMetrics.GROUP_TAG))) {
        keys.add(key);
      }
    }
    keys.forEach(registry::unregister);
  }

  @Test
  public void strictCloseWinnerAtomicallyClosesProcessTasksAndTable() throws Exception {
    DefaultTableRuntime runtime = runtimeWithProcessInput();
    try (OptimizingControlPlaneRuntime controlPlane = controlPlane()) {
      OptimizingGroupCoordinator group = group(controlPlane, GROUP_NAME);
      controlPlane.attachAndRecover(runtime, group);
      OptimizingTask task =
          group.pollTask(
              Collections.singleton(CapabilityTag.CPU_GENERAL),
              optimizerThread.getToken(),
              optimizerThread.getThreadId(),
              TimeUnit.SECONDS.toNanos(5));
      Assert.assertNotNull(task);
      OptimizingProcess process = runtime.getOptimizingProcess();
      Assert.assertNotNull(process);
      long processId = process.getProcessId();

      process.close(false);
      await(
          () ->
              runtime.getProcessId() == 0L
                  && runtime.getOptimizingStatus() == OptimizingStatus.IDLE);

      Assert.assertEquals(ProcessStatus.CLOSED, persistency.process(processId).getStatus());
      Assert.assertEquals(
          TaskRuntime.Status.CANCELED, persistency.tasks(processId).get(0).getStatus());
      Assert.assertEquals(0L, runtime.getProcessId());
      Assert.assertEquals(OptimizingStatus.IDLE, runtime.getOptimizingStatus());
      Assert.assertNull(runtime.getOptimizingProcess());
    }
  }

  @Test
  public void strictCloseCasLoserRollsBackProcessAndTaskUpdates() throws Exception {
    DefaultTableRuntime runtime = runtimeWithProcessInput();
    try (OptimizingControlPlaneRuntime controlPlane = controlPlane()) {
      OptimizingGroupCoordinator group = group(controlPlane, GROUP_NAME);
      controlPlane.attachAndRecover(runtime, group);
      OptimizingTask task =
          group.pollTask(
              Collections.singleton(CapabilityTag.CPU_GENERAL),
              optimizerThread.getToken(),
              optimizerThread.getThreadId(),
              TimeUnit.SECONDS.toNanos(5));
      Assert.assertNotNull(task);
      OptimizingProcess process = runtime.getOptimizingProcess();
      Assert.assertNotNull(process);
      long processId = process.getProcessId();
      long competingProcessId = processId + 1L;
      long epoch = runtime.shardEpoch();
      controlPlane.detach(runtime);

      persistency.takeOverLifecycleOwner(runtime.getTableIdentifier().getId(), competingProcessId);

      TableControlEnvelope staleEnvelope =
          new TableControlEnvelope(runtime.getTableIdentifier().getId(), (byte) 0);
      staleEnvelope.setShardEpoch(epoch);
      RuntimeStateConflictException failure =
          Assert.assertThrows(
              RuntimeStateConflictException.class,
              () ->
                  finalizer()
                      .settle(
                          staleEnvelope,
                          processId,
                          epoch,
                          ProcessStatus.CLOSED,
                          "stale strict close",
                          () -> {}));

      Assert.assertTrue(hasCause(failure, RuntimeStateConflictException.class));
      Assert.assertEquals(ProcessStatus.RUNNING, persistency.process(processId).getStatus());
      Assert.assertEquals(
          TaskRuntime.Status.SCHEDULED, persistency.tasks(processId).get(0).getStatus());
      Assert.assertEquals(
          competingProcessId,
          TableTransitions.persistedProcessId(
              persistency.lifecycleState(runtime.getTableIdentifier().getId())));
      Assert.assertNull(runtime.getOptimizingProcess());

      // Restore ownership to processId and close cleanly so AMSTableTestBase teardown can dispose
      // the table without deferring disposal into subsequent test methods.
      persistency.takeOverLifecycleOwner(runtime.getTableIdentifier().getId(), processId);
      DefaultTableRuntime cleanupRuntime = reloadRuntime(runtime);
      controlPlane.attachAndRecover(cleanupRuntime, group);
      if (cleanupRuntime.getOptimizingProcess() != null) {
        cleanupRuntime.getOptimizingProcess().close(false);
        await(
            () ->
                cleanupRuntime.getProcessId() == 0L
                    && cleanupRuntime.getOptimizingStatus() == OptimizingStatus.IDLE);
      }
    }
  }

  @Test
  public void overlappingOwnersAllowOnlyOneStrictCloseTransaction() throws Exception {
    DefaultTableRuntime firstRuntime = runtimeWithProcessInput();
    OptimizingControlPlaneRuntime firstControlPlane = controlPlane();
    OptimizingControlPlaneRuntime secondControlPlane = controlPlane();
    ExecutorService closeExecutor = Executors.newFixedThreadPool(2);
    try {
      OptimizingGroupCoordinator firstGroup = group(firstControlPlane, GROUP_NAME);
      firstControlPlane.attachAndRecover(firstRuntime, firstGroup);
      OptimizingTask task =
          firstGroup.pollTask(
              Collections.singleton(CapabilityTag.CPU_GENERAL),
              optimizerThread.getToken(),
              optimizerThread.getThreadId(),
              TimeUnit.SECONDS.toNanos(5));
      Assert.assertNotNull(task);
      long processId = firstRuntime.getProcessId();
      long tableId = firstRuntime.getTableIdentifier().getId();
      long staleEpoch = firstRuntime.shardEpoch();
      long nextEpoch = staleEpoch + 1L;
      persistency.advanceShardEpoch(tableId, staleEpoch, nextEpoch);

      DefaultTableRuntime secondRuntime = reloadRuntime(firstRuntime);
      OptimizingGroupCoordinator secondGroup =
          group(secondControlPlane, GROUP_NAME + "-second-owner");
      secondRuntime.store().begin().updateGroup(ignored -> GROUP_NAME + "-second-owner").commit();
      secondControlPlane.attachAndRecover(secondRuntime, secondGroup);
      Assert.assertEquals(processId, secondRuntime.getProcessId());
      Assert.assertNotNull(secondRuntime.getOptimizingProcess());

      CountDownLatch start = new CountDownLatch(1);
      TableControlEnvelope staleEnvelope = new TableControlEnvelope(tableId, (byte) 0);
      staleEnvelope.setShardEpoch(staleEpoch);
      Future<Throwable> first =
          closeExecutor.submit(
              () ->
                  closeOutcome(
                      () ->
                          finalizer()
                              .settle(
                                  staleEnvelope,
                                  processId,
                                  staleEpoch,
                                  ProcessStatus.CLOSED,
                                  "stale owner close",
                                  () -> {}),
                      start));
      Future<Throwable> second =
          closeExecutor.submit(
              () ->
                  closeOutcome(
                      () -> {
                        secondRuntime.getOptimizingProcess().close(false);
                        await(
                            () ->
                                secondRuntime.getProcessId() == 0L
                                    && secondRuntime.getOptimizingStatus()
                                        == OptimizingStatus.IDLE);
                      },
                      start));
      start.countDown();

      Throwable firstFailure = first.get(10L, TimeUnit.SECONDS);
      Throwable secondFailure = second.get(10L, TimeUnit.SECONDS);
      int conflicts =
          (hasCause(firstFailure, RuntimeStateConflictException.class) ? 1 : 0)
              + (hasCause(secondFailure, RuntimeStateConflictException.class) ? 1 : 0);

      Assert.assertEquals(1, conflicts);
      Assert.assertNull(secondFailure);
      Assert.assertEquals(ProcessStatus.CLOSED, persistency.process(processId).getStatus());
      Assert.assertEquals(
          TaskRuntime.Status.CANCELED, persistency.tasks(processId).get(0).getStatus());
      Assert.assertEquals(0L, secondRuntime.getProcessId());
      Assert.assertEquals(OptimizingStatus.IDLE, secondRuntime.getOptimizingStatus());
    } finally {
      closeExecutor.shutdownNow();
      firstControlPlane.close();
      secondControlPlane.close();
    }
  }

  private static Throwable closeOutcome(ThrowingRunnable action, CountDownLatch start) {
    try {
      start.await();
      action.run();
      return null;
    } catch (Throwable t) {
      return t;
    }
  }

  private DefaultTableRuntime runtimeWithProcessInput() {
    MixedTable mixedTable =
        (MixedTable) tableService().loadTable(serverTableIdentifier()).originalTable();
    mixedTable
        .updateProperties()
        .set(TableProperties.SELF_OPTIMIZING_GROUP, GROUP_NAME)
        .set(TableProperties.SELF_OPTIMIZING_MIN_PLAN_INTERVAL, "10")
        .set(TableProperties.SELF_OPTIMIZING_MINOR_TRIGGER_INTERVAL, "10")
        .commit();
    appendData(mixedTable.asUnkeyedTable(), 1);
    appendData(mixedTable.asUnkeyedTable(), 2);
    DefaultTableRuntime runtime = getDefaultTableRuntime(serverTableIdentifier().getId());
    optimizingService().controlPlane().detach(runtime);
    runtime.bindManagedRefresh(() -> {});
    runtime.publishManagedProcess(null);
    ((DefaultTableRuntimeStore) runtime.store()).setRuntimeHandler(null);
    runtime.refresh(tableService().loadTable(serverTableIdentifier()));
    runtime
        .store()
        .begin()
        .updateStatusCode(ignored -> OptimizingStatus.PENDING.getCode())
        .updateGroup(ignored -> GROUP_NAME)
        .commit();
    return runtime;
  }

  private DefaultTableRuntime reloadRuntime(DefaultTableRuntime original) {
    long tableId = original.getTableIdentifier().getId();
    TableRuntimeMeta meta = persistency.runtimeMeta(tableId);
    List<TableRuntimeState> states = persistency.runtimeStates(tableId);
    DefaultTableRuntimeStore store =
        new DefaultTableRuntimeStore(
            original.getTableIdentifier(), meta, DefaultTableRuntime.REQUIRED_STATES, states);
    DefaultTableRuntimeFactory factory = new DefaultTableRuntimeFactory();
    DefaultTableRuntime reloaded =
        (DefaultTableRuntime)
            factory
                .accept(original.getTableIdentifier(), meta.getTableConfig())
                .get()
                .create(store);
    store.setTableRuntime(reloaded);
    reloaded.enableManagedLifecycle();
    return reloaded;
  }

  private OptimizingControlPlaneRuntime controlPlane() {
    IcebergFormatLifecyclePlugin iceberg = new IcebergFormatLifecyclePlugin();
    iceberg.open(
        Collections.singletonMap(IcebergFormatLifecyclePlugin.OPTIMIZING_ENABLED_KEY, "true"));
    Map<TableFormat, FormatLifecyclePlugin> plugins = new HashMap<>();
    for (TableFormat format : iceberg.supportedFormats()) {
      plugins.put(format, iceberg);
    }
    return new OptimizingControlPlaneRuntime(
        new Configurations(), plugins, ignored -> true, new TaskTimeoutReaper(60_000L, 60_000L));
  }

  private OptimizingGroupCoordinator group(
      OptimizingControlPlaneRuntime controlPlane, String groupName) {
    ResourceGroup resourceGroup = new ResourceGroup.Builder(groupName, "local").build();
    return controlPlane.createGroup(
        groupName,
        new OptimizingGroupCoordinator.Config(
            1, 1, 3, 0, true, SchedulingPolicy.sorterFor(resourceGroup), () -> 1));
  }

  private static ManagedProcessFinalizer finalizer() {
    CommitReceiptStore receipts = new CommitReceiptStore();
    VersionPinStore pins = new VersionPinStore();
    ActionLaneStore lanes = new ActionLaneStore();
    return new ManagedProcessFinalizer(
        new FencedCommitCoordinator(receipts, pins, lanes), receipts, pins, lanes);
  }

  private void appendData(UnkeyedTable table, int id) {
    ArrayList<Record> records =
        Lists.newArrayList(
            MixedDataTestHelpers.createRecord(
                table.schema(), id, "111", 0L, "2022-01-01T12:00:00"));
    List<DataFile> dataFiles = MixedDataTestHelpers.writeBaseStore(table, 0L, records, false);
    AppendFiles appendFiles = table.newAppend();
    dataFiles.forEach(appendFiles::appendFile);
    appendFiles.commit();
  }

  private static void await(BooleanSupplier condition) throws InterruptedException {
    long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(TIMEOUT_MILLIS);
    while (!condition.getAsBoolean() && System.nanoTime() < deadline) {
      Thread.sleep(10L);
    }
    Assert.assertTrue("Control-plane condition did not converge", condition.getAsBoolean());
  }

  private static boolean hasCause(Throwable throwable, Class<? extends Throwable> type) {
    Throwable current = throwable;
    while (current != null) {
      if (type.isInstance(current)) {
        return true;
      }
      current = current.getCause();
    }
    return false;
  }

  @FunctionalInterface
  private interface ThrowingRunnable {
    void run() throws Exception;
  }

  private static class Persistency extends PersistentBase {
    private TableProcessMeta process(long processId) {
      return getAs(TableProcessMapper.class, mapper -> mapper.getProcessMeta(processId));
    }

    private List<OptimizingTaskMeta> tasks(long processId) {
      return getAs(
          OptimizingProcessMapper.class,
          mapper -> mapper.selectOptimizeTaskMetas(Collections.singletonList(processId)));
    }

    private TableRuntimeMeta runtimeMeta(long tableId) {
      return getAs(TableRuntimeMapper.class, mapper -> mapper.selectRuntime(tableId));
    }

    private List<TableRuntimeState> runtimeStates(long tableId) {
      return getAs(
          TableRuntimeMapper.class,
          mapper -> mapper.selectStatesByTableIds(Collections.singletonList(tableId)));
    }

    private TableRuntimeState lifecycleState(long tableId) {
      return getAs(
          TableRuntimeMapper.class, mapper -> mapper.getState(tableId, TableTransitions.STATE_KEY));
    }

    private void advanceShardEpoch(long tableId, long expectedEpoch, long nextEpoch) {
      Assert.assertEquals(
          1L,
          updateAs(
                  TableRuntimeMapper.class,
                  mapper -> mapper.updateShardEpochIfMatch(tableId, expectedEpoch, nextEpoch))
              .longValue());
    }

    private void takeOverLifecycleOwner(long tableId, long competingProcessId) {
      doAsTransaction(
          () ->
              doAs(
                  TableRuntimeMapper.class,
                  mapper -> {
                    TableRuntimeState current =
                        mapper.getCurrentState(tableId, TableTransitions.STATE_KEY);
                    Assert.assertNotNull(current);
                    try {
                      ObjectNode json =
                          (ObjectNode) new ObjectMapper().readTree(current.getStateValue());
                      json.put("phase", ControlPhase.EXECUTING.name());
                      json.put("processId", competingProcessId);
                      Assert.assertEquals(
                          1,
                          mapper.setStateValueIfVersion(
                              tableId,
                              TableTransitions.STATE_KEY,
                              current.getStateVersion(),
                              json.toString()));
                    } catch (Exception e) {
                      throw new RuntimeException(e);
                    }
                  }));
    }
  }
}
