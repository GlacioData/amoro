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

import static org.apache.amoro.server.optimizing.OptimizerGroupMetrics.GROUP_TAG;
import static org.apache.amoro.server.optimizing.OptimizerGroupMetrics.OPTIMIZER_GROUP_COMMITTING_TABLES;
import static org.apache.amoro.server.optimizing.OptimizerGroupMetrics.OPTIMIZER_GROUP_EXECUTING_TABLES;
import static org.apache.amoro.server.optimizing.OptimizerGroupMetrics.OPTIMIZER_GROUP_EXECUTING_TASKS;
import static org.apache.amoro.server.optimizing.OptimizerGroupMetrics.OPTIMIZER_GROUP_IDLE_TABLES;
import static org.apache.amoro.server.optimizing.OptimizerGroupMetrics.OPTIMIZER_GROUP_MEMORY_BYTES_ALLOCATED;
import static org.apache.amoro.server.optimizing.OptimizerGroupMetrics.OPTIMIZER_GROUP_OPTIMIZER_INSTANCES;
import static org.apache.amoro.server.optimizing.OptimizerGroupMetrics.OPTIMIZER_GROUP_PENDING_TABLES;
import static org.apache.amoro.server.optimizing.OptimizerGroupMetrics.OPTIMIZER_GROUP_PENDING_TASKS;
import static org.apache.amoro.server.optimizing.OptimizerGroupMetrics.OPTIMIZER_GROUP_PLANING_TABLES;
import static org.apache.amoro.server.optimizing.OptimizerGroupMetrics.OPTIMIZER_GROUP_THREADS;

import org.apache.amoro.AmoroTable;
import org.apache.amoro.BasicTableTestHelper;
import org.apache.amoro.ServerTableIdentifier;
import org.apache.amoro.TableFormat;
import org.apache.amoro.TableSnapshot;
import org.apache.amoro.TableTestHelper;
import org.apache.amoro.api.OptimizerRegisterInfo;
import org.apache.amoro.api.OptimizingTask;
import org.apache.amoro.api.OptimizingTaskId;
import org.apache.amoro.api.OptimizingTaskResult;
import org.apache.amoro.catalog.BasicCatalogTestHelper;
import org.apache.amoro.catalog.CatalogTestHelper;
import org.apache.amoro.config.Configurations;
import org.apache.amoro.config.OptimizingConfig;
import org.apache.amoro.controlplane.spi.ActionEvalContext;
import org.apache.amoro.controlplane.spi.ActionPlanContext;
import org.apache.amoro.controlplane.spi.ActionUrgency;
import org.apache.amoro.controlplane.spi.CapabilityTag;
import org.apache.amoro.controlplane.spi.FormatLifecyclePlugin;
import org.apache.amoro.controlplane.spi.LegacyProcessFactoryBridge;
import org.apache.amoro.controlplane.spi.TableActionClass;
import org.apache.amoro.controlplane.spi.TableActionEvaluation;
import org.apache.amoro.controlplane.spi.TableActionPlan;
import org.apache.amoro.controlplane.spi.TableVersionStamp;
import org.apache.amoro.formats.iceberg.controlplane.IcebergFormatLifecyclePlugin;
import org.apache.amoro.formats.paimon.PaimonTable;
import org.apache.amoro.formats.paimon.controlplane.PaimonFormatLifecyclePlugin;
import org.apache.amoro.formats.paimon.optimizing.PaimonCompactionExecutorFactory;
import org.apache.amoro.formats.paimon.optimizing.PaimonCompactionInput;
import org.apache.amoro.formats.paimon.optimizing.PaimonCompactionOutput;
import org.apache.amoro.formats.paimon.optimizing.PaimonCompactionTask;
import org.apache.amoro.io.MixedDataTestHelpers;
import org.apache.amoro.metrics.Gauge;
import org.apache.amoro.metrics.MetricKey;
import org.apache.amoro.metrics.MetricRegistry;
import org.apache.amoro.optimizing.FormatTableAnalysis;
import org.apache.amoro.optimizing.PendingInputResult;
import org.apache.amoro.optimizing.RewriteFilesOutput;
import org.apache.amoro.optimizing.TableOptimizing;
import org.apache.amoro.optimizing.TableOptimizingCommitter;
import org.apache.amoro.optimizing.TableOptimizingCommitter.CommitMode;
import org.apache.amoro.optimizing.TableOptimizingPlanner;
import org.apache.amoro.optimizing.TaskProperties;
import org.apache.amoro.process.ProcessFactory;
import org.apache.amoro.process.ProcessStatus;
import org.apache.amoro.resource.ResourceGroup;
import org.apache.amoro.server.controlplane.dispatch.TaskTimeoutReaper;
import org.apache.amoro.server.controlplane.envelope.TableControlEnvelope;
import org.apache.amoro.server.controlplane.optimizing.ManagedOptimizingProcess;
import org.apache.amoro.server.controlplane.optimizing.ManagedReadyProcessRing;
import org.apache.amoro.server.controlplane.optimizing.OptimizingControlPlaneRuntime;
import org.apache.amoro.server.controlplane.optimizing.OptimizingGroupCoordinator;
import org.apache.amoro.server.controlplane.optimizing.PlanningAdmissionCoordinator;
import org.apache.amoro.server.controlplane.optimizing.PlanningMemoryBudget;
import org.apache.amoro.server.controlplane.persistence.CommitReceiptStore;
import org.apache.amoro.server.controlplane.reconcile.TableTransitions;
import org.apache.amoro.server.manager.MetricManager;
import org.apache.amoro.server.persistence.PersistentBase;
import org.apache.amoro.server.persistence.TableRuntimeMeta;
import org.apache.amoro.server.persistence.TableRuntimeState;
import org.apache.amoro.server.persistence.TaskFilesPersistence;
import org.apache.amoro.server.persistence.mapper.OptimizingProcessMapper;
import org.apache.amoro.server.persistence.mapper.TableProcessMapper;
import org.apache.amoro.server.persistence.mapper.TableRuntimeMapper;
import org.apache.amoro.server.process.TableProcessMeta;
import org.apache.amoro.server.resource.OptimizerInstance;
import org.apache.amoro.server.table.AMSTableTestBase;
import org.apache.amoro.server.table.DefaultTableRuntime;
import org.apache.amoro.server.table.DefaultTableRuntimeStore;
import org.apache.amoro.shade.guava32.com.google.common.collect.ImmutableMap;
import org.apache.amoro.shade.guava32.com.google.common.collect.Lists;
import org.apache.amoro.table.FormatPendingInput;
import org.apache.amoro.table.MixedTable;
import org.apache.amoro.table.TableProperties;
import org.apache.amoro.table.UnkeyedTable;
import org.apache.amoro.table.health.TableAnalysisKey;
import org.apache.amoro.table.health.TableHealthDetails;
import org.apache.amoro.utils.SerializationUtil;
import org.apache.iceberg.AppendFiles;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.Record;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;
import org.mockito.Mockito;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;

@RunWith(Parameterized.class)
public class TestLegacyScheduling extends AMSTableTestBase {

  private static final String TEST_GROUP = "test";
  private static final String TOKEN = "aah";

  private final Map<TableFormat, FormatLifecyclePlugin> plugins = icebergPlugins();

  private OptimizingControlPlaneRuntime controlPlane;
  private OptimizerGroupMetrics metrics;

  private static Map<TableFormat, FormatLifecyclePlugin> icebergPlugins() {
    IcebergFormatLifecyclePlugin plugin = new IcebergFormatLifecyclePlugin();
    Map<String, String> props = new HashMap<>();
    props.put(IcebergFormatLifecyclePlugin.OPTIMIZING_ENABLED_KEY, "true");
    props.put(IcebergFormatLifecyclePlugin.EXPIRE_SNAPSHOTS_ENABLED_KEY, "false");
    props.put(IcebergFormatLifecyclePlugin.CLEAN_ORPHAN_FILES_ENABLED_KEY, "false");
    props.put(IcebergFormatLifecyclePlugin.CLEAN_DANGLING_DELETE_FILES_ENABLED_KEY, "false");
    props.put(IcebergFormatLifecyclePlugin.EXPIRE_DATA_ENABLED_KEY, "false");
    props.put(IcebergFormatLifecyclePlugin.AUTO_CREATE_TAGS_ENABLED_KEY, "false");
    props.put(IcebergFormatLifecyclePlugin.SYNC_HIVE_TABLES_ENABLED_KEY, "false");
    plugin.open(props);
    Map<TableFormat, FormatLifecyclePlugin> map = new HashMap<>();
    for (TableFormat format : plugin.supportedFormats()) {
      map.put(format, plugin);
    }
    return map;
  }

  public TestLegacyScheduling(
      CatalogTestHelper catalogTestHelper, TableTestHelper tableTestHelper) {
    super(catalogTestHelper, tableTestHelper, true);
  }

  @Parameterized.Parameters(name = "{0}, {1}")
  public static Object[] parameters() {
    return new Object[][] {
      {new BasicCatalogTestHelper(TableFormat.ICEBERG), new BasicTableTestHelper(false, true)}
    };
  }

  protected static ResourceGroup testResourceGroup() {
    return new ResourceGroup.Builder(TEST_GROUP, "local").build();
  }

  @Before
  public void setUp() {
    clearGroupMetrics();
  }

  @After
  public void tearDown() {
    if (metrics != null) {
      metrics.unregister();
      metrics = null;
    }
    if (controlPlane != null) {
      controlPlane.close();
      controlPlane = null;
    }
    clearGroupMetrics();
  }

  private void clearGroupMetrics() {
    MetricRegistry registry = MetricManager.getInstance().getGlobalRegistry();
    String testGroupName = testResourceGroup().getName();
    List<MetricKey> keysToRemove = new ArrayList<>();
    for (MetricKey key : registry.getMetrics().keySet()) {
      if (key.getDefine().getName().startsWith("optimizer_group_")
          && testGroupName.equals(key.valueOfTag(GROUP_TAG))) {
        keysToRemove.add(key);
      }
    }
    keysToRemove.forEach(registry::unregister);
  }

  private OptimizingGroupCoordinator buildControlPlane(DefaultTableRuntime... runtimes) {
    return buildControlPlane(plugins, 1, false, runtimes);
  }

  private OptimizingGroupCoordinator buildControlPlane(
      Map<TableFormat, FormatLifecyclePlugin> activePlugins,
      int taskQuota,
      boolean breakQuotaLimit,
      DefaultTableRuntime... runtimes) {
    if (controlPlane != null) {
      controlPlane.close();
    }
    controlPlane =
        new OptimizingControlPlaneRuntime(
            new Configurations(),
            activePlugins,
            ignored -> true,
            new TaskTimeoutReaper(60_000L, 60_000L));
    OptimizingGroupCoordinator group =
        controlPlane.createGroup(
            TEST_GROUP,
            new OptimizingGroupCoordinator.Config(
                2,
                taskQuota,
                3,
                2,
                breakQuotaLimit,
                SchedulingPolicy.sorterFor(testResourceGroup())));
    for (DefaultTableRuntime runtime : runtimes) {
      bindToTestControlPlane(runtime);
      controlPlane.attach(runtime, group);
      runtime.requestManagedEvaluation();
    }
    return group;
  }

  private void bindToTestControlPlane(DefaultTableRuntime runtime) {
    optimizingService().controlPlane().detach(runtime);
    // Completion refreshes the runtime. Keep it from reattaching to the default service.
    OptimizingControlPlaneRuntime testPlane = controlPlane;
    runtime.bindManagedRefresh(() -> testPlane.refresh(runtime));
    if (runtime.store() instanceof DefaultTableRuntimeStore) {
      ((DefaultTableRuntimeStore) runtime.store()).setRuntimeHandler(null);
    }
  }

  @Test
  public void testPollNoTask() {
    DefaultTableRuntime runtime = buildIdleRuntime();
    OptimizingGroupCoordinator group = buildControlPlane(runtime);
    Assert.assertNull(pollOnce(group, 1));
  }

  @Test
  public void testRefreshAndReleaseTable() throws Exception {
    DefaultTableRuntime runtime = buildIdleRuntime();
    controlPlane =
        new OptimizingControlPlaneRuntime(
            new Configurations(),
            plugins,
            ignored -> true,
            new TaskTimeoutReaper(60_000L, 60_000L));
    OptimizingGroupCoordinator group =
        controlPlane.createGroup(
            TEST_GROUP, new OptimizingGroupCoordinator.Config(1, 1, 0, 0, false, null));
    Assert.assertEquals(0, group.tableCount(OptimizingStatus.IDLE));

    bindToTestControlPlane(runtime);
    controlPlane.attach(runtime, group);
    Assert.assertEquals(1, group.tableCount(OptimizingStatus.IDLE));

    controlPlane.detach(runtime);
    Assert.assertEquals(0, group.tableCount(OptimizingStatus.IDLE));

    controlPlane.attach(runtime, group);
    Assert.assertEquals(1, group.tableCount(OptimizingStatus.IDLE));
  }

  @Test
  public void testPollTask() throws Exception {
    DefaultTableRuntime tableRuntime = initTableWithFiles();
    OptimizingGroupCoordinator group = buildControlPlane(tableRuntime);

    OptimizingTask task = pollUntilTask(group, 1);
    Assert.assertNotNull(task);
    Assert.assertNull(pollOnce(group, 1));
  }

  @Test
  public void testPollTaskWithOverQuotaDisabled() throws Exception {
    DefaultTableRuntime tableRuntime = initTableWithPartitionedFiles();
    OptimizingGroupCoordinator group = buildControlPlane(plugins, 1, false, tableRuntime);

    OptimizingTask task = pollUntilTask(group, 1);
    Assert.assertNotNull(task);
    Assert.assertTrue(group.ackTask(TOKEN, 1, task.getTaskId()));
    Assert.assertEquals(1, group.executingTaskCount());

    // Thread 2 cannot exceed per-table quota when breakQuotaLimit is false.
    Assert.assertNull(pollOnce(group, 2));

    Assert.assertTrue(group.completeTask(TOKEN, buildOptimizingTaskResult(task.getTaskId(), 1)));
    OptimizingTask nextTask = pollUntilTask(group, 1);
    Assert.assertNotNull(nextTask);
  }

  @Test
  public void testPollTaskWithOverQuotaEnabled() throws Exception {
    DefaultTableRuntime tableRuntime = initTableWithPartitionedFiles();
    OptimizingGroupCoordinator group = buildControlPlane(plugins, 1, true, tableRuntime);

    OptimizingTask task = pollUntilTask(group, 1);
    Assert.assertNotNull(task);
    Assert.assertTrue(group.ackTask(TOKEN, 1, task.getTaskId()));
    Assert.assertEquals(1, group.executingTaskCount());

    // With breakQuotaLimit enabled, another thread can pull the second task over quota.
    OptimizingTask task2 = pollUntilTask(group, 2);
    Assert.assertNotNull(task2);
    Assert.assertNotEquals(task.getTaskId(), task2.getTaskId());

    Assert.assertTrue(group.completeTask(TOKEN, buildOptimizingTaskResult(task.getTaskId(), 1)));
    group.configure(new OptimizingGroupCoordinator.Config(2, 1, 3, 2, false, null));
    Assert.assertNull(pollOnce(group, 2));

    group.configure(new OptimizingGroupCoordinator.Config(2, 1, 3, 2, true, null));
    OptimizingTask task3 = pollUntilTask(group, 2);
    Assert.assertNotNull(task3);
  }

  @Test
  public void testQuotaSchedulePolicy() throws Exception {
    DefaultTableRuntime tableRuntime = initTableWithFiles();
    OptimizingGroupCoordinator group = buildControlPlane(plugins, 1, false, tableRuntime);

    OptimizingTask task = pollUntilTask(group, 1);
    Assert.assertEquals(
        tableRuntime.getTableIdentifier().getId().longValue(),
        persistedProcess(task.getTaskId().getProcessId()).getTableId());
    Assert.assertTrue(group.ackTask(TOKEN, 1, task.getTaskId()));
    long firstProcessId = task.getTaskId().getProcessId();
    Assert.assertTrue(group.completeTask(TOKEN, buildOptimizingTaskResult(task.getTaskId(), 1)));
    await(
        () ->
            tableRuntime.getProcessId() == 0L
                && tableRuntime.getOptimizingStatus() == OptimizingStatus.IDLE);
    Assert.assertEquals(ProcessStatus.SUCCESS, persistedProcess(firstProcessId).getStatus());

    DefaultTableRuntime tableRuntime1 = initTableWithPartitionedFiles();
    ServerTableIdentifier secondId =
        ServerTableIdentifier.of(
            org.apache.amoro.table.TableIdentifier.of(
                serverTableIdentifier().getCatalog(), "db", "new_table"),
            TableFormat.ICEBERG);
    DefaultTableRuntime tableRuntime2 = createTable(secondId);

    OptimizingGroupCoordinator fairGroup =
        buildControlPlane(plugins, 1, false, tableRuntime1, tableRuntime2);
    Assert.assertTrue(tableRuntime1.requestManagedEvaluationAndAwait(10_000L));
    Assert.assertTrue(tableRuntime2.requestManagedEvaluationAndAwait(10_000L));
    OptimizingTask task2 = pollUntilTask(fairGroup, 1);
    await(
        () ->
            tableRuntime1.getProcessId() > 0L
                && tableRuntime2.getProcessId() > 0L
                && fairGroup.process(tableRuntime1.getProcessId()) != null
                && fairGroup.process(tableRuntime2.getProcessId()) != null);
    OptimizingTask task3 = pollUntilTask(fairGroup, 1);
    Assert.assertNotNull(task2);
    Assert.assertNotNull(task3);
    long t1 = persistedProcess(task2.getTaskId().getProcessId()).getTableId();
    long t2 = persistedProcess(task3.getTaskId().getProcessId()).getTableId();
    Assert.assertNotEquals("Each table receives a fair initial share", t1, t2);
  }

  @Test
  public void testPollTaskFillsAndRespectsPlanningSlotCapacity() throws Exception {
    PlanningMemoryBudget budget = new PlanningMemoryBudget(1024 * 1024);
    ManagedReadyProcessRing ring = new ManagedReadyProcessRing();
    ring.configure(TEST_GROUP, 1, null);
    PlanningAdmissionCoordinator admission = new PlanningAdmissionCoordinator(budget, ring);
    admission.configure(TEST_GROUP, 2);

    CountDownLatch twoEntered = new CountDownLatch(2);
    CountDownLatch release = new CountDownLatch(1);
    ExecutorService executor = Executors.newFixedThreadPool(3);
    try {
      List<Future<Boolean>> futures = new ArrayList<>();
      for (int i = 1; i <= 3; i++) {
        TableControlEnvelope envelope = new TableControlEnvelope(100L + i, (byte) 1);
        envelope.setGroupName(TEST_GROUP);
        envelope.setShardEpoch(1L);
        futures.add(
            executor.submit(
                () ->
                    admission.plan(
                        envelope,
                        () -> true,
                        () -> true,
                        () -> {
                          twoEntered.countDown();
                          try {
                            release.await(10, TimeUnit.SECONDS);
                          } catch (InterruptedException interrupted) {
                            Thread.currentThread().interrupt();
                          }
                          return null;
                        })));
      }
      Assert.assertTrue(twoEntered.await(10, TimeUnit.SECONDS));
      Assert.assertEquals(0, admission.availableSlots(TEST_GROUP));
      release.countDown();
      int started = 0;
      for (Future<Boolean> future : futures) {
        future.get(10, TimeUnit.SECONDS);
        started++;
      }
      Assert.assertEquals(3, started);
      Assert.assertEquals(2, admission.availableSlots(TEST_GROUP));
    } finally {
      release.countDown();
      executor.shutdownNow();
    }
  }

  @Test
  public void testConcurrentPollDoesNotSubmitDuplicatePlanningForSameTable() throws Exception {
    PlanningMemoryBudget budget = new PlanningMemoryBudget(1024 * 1024);
    ManagedReadyProcessRing ring = new ManagedReadyProcessRing();
    ring.configure(TEST_GROUP, 1, null);
    PlanningAdmissionCoordinator admission = new PlanningAdmissionCoordinator(budget, ring);
    admission.configure(TEST_GROUP, 2);

    TableControlEnvelope envelope = new TableControlEnvelope(777L, (byte) 1);
    envelope.setGroupName(TEST_GROUP);
    envelope.setShardEpoch(1L);
    CountDownLatch entered = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    AtomicInteger plannerInvocations = new AtomicInteger();
    ExecutorService executor = Executors.newFixedThreadPool(2);
    try {
      Future<Boolean> first =
          executor.submit(
              () ->
                  admission.plan(
                      envelope,
                      () -> true,
                      () -> true,
                      () -> {
                        plannerInvocations.incrementAndGet();
                        entered.countDown();
                        try {
                          release.await(10, TimeUnit.SECONDS);
                        } catch (InterruptedException interrupted) {
                          Thread.currentThread().interrupt();
                        }
                        return null;
                      }));
      Assert.assertTrue(entered.await(10, TimeUnit.SECONDS));
      Assert.assertFalse(admission.plan(envelope, () -> true, () -> true, () -> null));
      release.countDown();
      first.get(10, TimeUnit.SECONDS);
      Assert.assertEquals(1, plannerInvocations.get());
      Assert.assertEquals(2, admission.availableSlots(TEST_GROUP));
    } finally {
      release.countDown();
      executor.shutdownNow();
    }
  }

  @Test(expected = IllegalArgumentException.class)
  public void testNegativePlanningParallelismIsRejected() {
    new OptimizingGroupCoordinator.Config(-1, 1, 0, 0, false, null);
  }

  @Test
  public void testRetryTask() throws Exception {
    DefaultTableRuntime tableRuntime = initTableWithFiles();
    OptimizingGroupCoordinator group = buildControlPlane(tableRuntime);

    OptimizingTask task = pollUntilTask(group, 1);
    long processId = task.getTaskId().getProcessId();
    for (int i = 0; i < TableProperties.SELF_OPTIMIZING_EXECUTE_RETRY_NUMBER_DEFAULT; i++) {
      OptimizingTask retryTask = i == 0 ? task : pollUntilTask(group, 1);
      Assert.assertEquals(task.getTaskId(), retryTask.getTaskId());
      Assert.assertTrue(group.ackTask(TOKEN, 1, retryTask.getTaskId()));
      Assert.assertTrue(
          group.completeTask(TOKEN, buildOptimizingTaskFailed(retryTask.getTaskId(), 1)));
      Assert.assertEquals(
          TaskRuntime.Status.PLANNED,
          persistedTask(
                  tableRuntime.getTableIdentifier().getId(),
                  processId,
                  task.getTaskId().getTaskId())
              .getStatus());
    }

    OptimizingTask finalTask = pollUntilTask(group, 1);
    Assert.assertEquals(task.getTaskId(), finalTask.getTaskId());
    Assert.assertTrue(group.ackTask(TOKEN, 1, finalTask.getTaskId()));
    Assert.assertTrue(
        group.completeTask(TOKEN, buildOptimizingTaskFailed(finalTask.getTaskId(), 1)));
    await(
        () ->
            tableRuntime.getProcessId() == 0L
                && tableRuntime.getOptimizingStatus() == OptimizingStatus.IDLE);
    Assert.assertEquals(
        TaskRuntime.Status.FAILED,
        persistedTask(
                tableRuntime.getTableIdentifier().getId(), processId, task.getTaskId().getTaskId())
            .getStatus());
  }

  @Test
  public void testStaleAckAfterRepollIsRejected() throws Exception {
    DefaultTableRuntime tableRuntime = initTableWithPartitionedFiles();
    OptimizingGroupCoordinator group = buildControlPlane(plugins, 2, false, tableRuntime);

    OptimizingTask taskA = pollUntilTask(group, 1);
    long processId = taskA.getTaskId().getProcessId();
    long attemptA = attemptId(taskA);
    Assert.assertTrue(ack(group, TOKEN, 1, taskA.getTaskId(), attemptA));

    // Same thread polls again -> resets stale ACKED task A to PLANNED and schedules task B.
    OptimizingTask taskB = pollUntilTask(group, 1);
    Assert.assertNotEquals(taskA.getTaskId(), taskB.getTaskId());
    Assert.assertEquals(
        TaskRuntime.Status.PLANNED,
        persistedTask(
                tableRuntime.getTableIdentifier().getId(), processId, taskA.getTaskId().getTaskId())
            .getStatus());

    Assert.assertFalse(ack(group, TOKEN, 1, taskA.getTaskId(), attemptA));
    Assert.assertEquals(
        TaskRuntime.Status.PLANNED,
        persistedTask(
                tableRuntime.getTableIdentifier().getId(), processId, taskA.getTaskId().getTaskId())
            .getStatus());
  }

  @Test
  public void testStaleCompleteAfterRepollIsIgnored() throws Exception {
    DefaultTableRuntime tableRuntime = initTableWithFiles();
    OptimizingGroupCoordinator group = buildControlPlane(tableRuntime);

    OptimizingTask task = pollUntilTask(group, 1);
    long attempt1 = attemptId(task);
    Assert.assertTrue(ack(group, TOKEN, 1, task.getTaskId(), attempt1));

    // Same thread repolls single task -> resets ACKED task and re-schedules it as SCHEDULED.
    OptimizingTask repolled = pollUntilTask(group, 1);
    Assert.assertEquals(task.getTaskId(), repolled.getTaskId());
    Assert.assertFalse(group.completeTask(TOKEN, buildOptimizingTaskResult(task.getTaskId(), 1)));
    OptimizingTaskMeta persisted =
        persistedTask(
            tableRuntime.getTableIdentifier().getId(),
            task.getTaskId().getProcessId(),
            task.getTaskId().getTaskId());
    Assert.assertEquals(TaskRuntime.Status.SCHEDULED, persisted.getStatus());
  }

  @Test
  public void testStaleCompleteFromPreviousAttemptIsIgnored() throws Exception {
    DefaultTableRuntime tableRuntime = initTableWithFiles();
    OptimizingGroupCoordinator group = buildControlPlane(tableRuntime);

    OptimizingTask task = pollUntilTask(group, 1);
    String firstAttempt = task.getProperties().get(TaskProperties.TASK_ATTEMPT_ID);
    Assert.assertNotNull(firstAttempt);
    Assert.assertTrue(ack(group, TOKEN, 1, task.getTaskId(), Long.parseLong(firstAttempt)));

    OptimizingTask repolled = pollUntilTask(group, 1);
    String secondAttempt = repolled.getProperties().get(TaskProperties.TASK_ATTEMPT_ID);
    Assert.assertNotEquals(firstAttempt, secondAttempt);
    Assert.assertTrue(ack(group, TOKEN, 1, repolled.getTaskId(), Long.parseLong(secondAttempt)));

    OptimizingTaskResult staleResult = buildOptimizingTaskResult(task.getTaskId(), 1);
    staleResult.setSummary(ImmutableMap.of(TaskProperties.TASK_ATTEMPT_ID, firstAttempt));
    Assert.assertFalse(group.completeTask(TOKEN, staleResult));
    Assert.assertEquals(
        TaskRuntime.Status.ACKED,
        persistedTask(
                tableRuntime.getTableIdentifier().getId(),
                task.getTaskId().getProcessId(),
                task.getTaskId().getTaskId())
            .getStatus());

    OptimizingTaskResult currentResult = buildOptimizingTaskResult(task.getTaskId(), 1);
    currentResult.setSummary(ImmutableMap.of(TaskProperties.TASK_ATTEMPT_ID, secondAttempt));
    Assert.assertTrue(group.completeTask(TOKEN, currentResult));
    Assert.assertEquals(
        TaskRuntime.Status.SUCCESS,
        persistedTask(
                tableRuntime.getTableIdentifier().getId(),
                task.getTaskId().getProcessId(),
                task.getTaskId().getTaskId())
            .getStatus());
  }

  @Test
  public void testCommitTask() throws Exception {
    DefaultTableRuntime tableRuntime = initTableWithFiles();
    OptimizingGroupCoordinator group = buildControlPlane(tableRuntime);
    Assert.assertEquals(0, group.tasks().size());

    OptimizingTask task = pollUntilTask(group, 1);
    long processId = task.getTaskId().getProcessId();
    Assert.assertTrue(ack(group, TOKEN, 1, task.getTaskId(), attemptId(task)));
    Assert.assertEquals(1, group.executingTaskCount());
    Assert.assertTrue(group.completeTask(TOKEN, buildOptimizingTaskResult(task.getTaskId(), 1)));

    await(
        () ->
            tableRuntime.getProcessId() == 0L
                && tableRuntime.getOptimizingStatus() == OptimizingStatus.IDLE);
    Assert.assertEquals(ProcessStatus.SUCCESS, persistedProcess(processId).getStatus());
    Assert.assertNull(tableRuntime.getOptimizingProcess());
    Assert.assertEquals(0, group.tasks().size());
  }

  @Test
  public void testCommitTaskWithFailed() throws Exception {
    DefaultTableRuntime tableRuntime = initTableWithPartitionedFiles();
    OptimizingGroupCoordinator group = buildControlPlane(plugins, 2, false, tableRuntime);

    OptimizingTask firstTask = pollUntilTask(group, 1);
    long processId = firstTask.getTaskId().getProcessId();
    Assert.assertTrue(group.ackTask(TOKEN, 1, firstTask.getTaskId()));
    Assert.assertTrue(
        group.completeTask(TOKEN, buildOptimizingTaskResult(firstTask.getTaskId(), 1)));

    OptimizingTask secondTask = pollUntilTask(group, 1);
    Assert.assertTrue(group.ackTask(TOKEN, 1, secondTask.getTaskId()));
    Assert.assertTrue(
        group.completeTask(TOKEN, buildOptimizingTaskResult(secondTask.getTaskId(), 1)));

    // Exhaust retries on the remaining third task so the process terminates FAILED.
    OptimizingTask thirdTask = pollUntilTask(group, 1);
    for (int i = 0; i <= TableProperties.SELF_OPTIMIZING_EXECUTE_RETRY_NUMBER_DEFAULT; i++) {
      OptimizingTask current = i == 0 ? thirdTask : pollUntilTask(group, 1);
      Assert.assertEquals(thirdTask.getTaskId(), current.getTaskId());
      Assert.assertTrue(group.ackTask(TOKEN, 1, current.getTaskId()));
      Assert.assertTrue(
          group.completeTask(TOKEN, buildOptimizingTaskFailed(current.getTaskId(), 1)));
    }

    await(
        () ->
            tableRuntime.getProcessId() == 0L
                && tableRuntime.getOptimizingStatus() == OptimizingStatus.IDLE);
    Assert.assertEquals(ProcessStatus.FAILED, persistedProcess(processId).getStatus());
    Assert.assertNull(tableRuntime.getOptimizingProcess());
    Assert.assertEquals(0, group.tasks().size());
  }

  @Test
  @SuppressWarnings("unchecked")
  public void testTaskAndTableMetrics() throws Exception {
    DefaultTableRuntime tableRuntime = initTableWithFiles();
    controlPlane =
        new OptimizingControlPlaneRuntime(
            new Configurations(),
            plugins,
            ignored -> true,
            new TaskTimeoutReaper(60_000L, 60_000L));
    OptimizingGroupCoordinator group =
        controlPlane.createGroup(
            TEST_GROUP, new OptimizingGroupCoordinator.Config(2, 1, 3, 2, false, null));
    MetricRegistry registry = MetricManager.getInstance().getGlobalRegistry();
    metrics = new OptimizerGroupMetrics(TEST_GROUP, registry, group);
    metrics.register();

    bindToTestControlPlane(tableRuntime);
    controlPlane.attach(tableRuntime, group);
    tableRuntime.requestManagedEvaluation();

    Map<String, String> tagValues = ImmutableMap.of(GROUP_TAG, TEST_GROUP);
    Gauge<Integer> queueTasksGauge =
        (Gauge<Integer>)
            registry.getMetrics().get(new MetricKey(OPTIMIZER_GROUP_PENDING_TASKS, tagValues));
    Gauge<Integer> executingTasksGauge =
        (Gauge<Integer>)
            registry.getMetrics().get(new MetricKey(OPTIMIZER_GROUP_EXECUTING_TASKS, tagValues));
    Gauge<Long> executingTablesGauge =
        (Gauge<Long>)
            registry.getMetrics().get(new MetricKey(OPTIMIZER_GROUP_EXECUTING_TABLES, tagValues));
    Gauge<Long> idleTablesGauge =
        (Gauge<Long>)
            registry.getMetrics().get(new MetricKey(OPTIMIZER_GROUP_IDLE_TABLES, tagValues));

    OptimizingTask task = pollUntilTask(group, 1);
    Assert.assertEquals(1, queueTasksGauge.getValue().longValue());
    Assert.assertEquals(0, executingTasksGauge.getValue().longValue());
    Assert.assertEquals(1, executingTablesGauge.getValue().longValue());
    Assert.assertEquals(0, idleTablesGauge.getValue().longValue());

    Assert.assertTrue(ack(group, TOKEN, 1, task.getTaskId(), attemptId(task)));
    Assert.assertEquals(0, queueTasksGauge.getValue().longValue());
    Assert.assertEquals(1, executingTasksGauge.getValue().longValue());

    Assert.assertTrue(group.completeTask(TOKEN, buildOptimizingTaskResult(task.getTaskId(), 1)));
    await(
        () ->
            tableRuntime.getProcessId() == 0L
                && tableRuntime.getOptimizingStatus() == OptimizingStatus.IDLE);
    Assert.assertEquals(0, queueTasksGauge.getValue().longValue());
    Assert.assertEquals(0, executingTasksGauge.getValue().longValue());
    Assert.assertEquals(0, executingTablesGauge.getValue().longValue());
    Assert.assertEquals(1, idleTablesGauge.getValue().longValue());
    Assert.assertNotNull(
        registry.getMetrics().get(new MetricKey(OPTIMIZER_GROUP_PLANING_TABLES, tagValues)));
    Assert.assertNotNull(
        registry.getMetrics().get(new MetricKey(OPTIMIZER_GROUP_PENDING_TABLES, tagValues)));
    Assert.assertNotNull(
        registry.getMetrics().get(new MetricKey(OPTIMIZER_GROUP_COMMITTING_TABLES, tagValues)));
  }

  @Test
  @SuppressWarnings("unchecked")
  public void testAddAndRemoveOptimizers() {
    OptimizingGroupCoordinator group = buildControlPlane();
    MetricRegistry registry = MetricManager.getInstance().getGlobalRegistry();
    metrics = new OptimizerGroupMetrics(TEST_GROUP, registry, group);
    metrics.register();

    Map<String, String> tagValues = ImmutableMap.of(GROUP_TAG, TEST_GROUP);
    OptimizerRegisterInfo optimizerRegisterInfo =
        new OptimizerRegisterInfo(2, 2048, System.currentTimeMillis(), TEST_GROUP);
    OptimizerInstance optimizer = new OptimizerInstance(optimizerRegisterInfo, "test_container");

    Gauge<Integer> optimizerCountGauge =
        (Gauge<Integer>)
            registry
                .getMetrics()
                .get(new MetricKey(OPTIMIZER_GROUP_OPTIMIZER_INSTANCES, tagValues));
    Gauge<Long> optimizerMemoryGauge =
        (Gauge<Long>)
            registry
                .getMetrics()
                .get(new MetricKey(OPTIMIZER_GROUP_MEMORY_BYTES_ALLOCATED, tagValues));
    Gauge<Long> optimizerThreadsGauge =
        (Gauge<Long>) registry.getMetrics().get(new MetricKey(OPTIMIZER_GROUP_THREADS, tagValues));

    metrics.addOptimizer(optimizer);
    Assert.assertEquals(1, optimizerCountGauge.getValue().longValue());
    Assert.assertEquals((long) 2048 * 1024 * 1024, optimizerMemoryGauge.getValue().longValue());
    Assert.assertEquals(2, optimizerThreadsGauge.getValue().longValue());

    metrics.removeOptimizer(optimizer);
    Assert.assertEquals(0, optimizerCountGauge.getValue().longValue());
    Assert.assertEquals(0, optimizerMemoryGauge.getValue().longValue());
    Assert.assertEquals(0, optimizerThreadsGauge.getValue().longValue());
  }

  @Test
  public void testProcessCloseKeepsLastOptimizedSnapshotId() throws Exception {
    DefaultTableRuntime tableRuntime = initTableWithFiles();
    long snapshotIdBeforePlanning = tableRuntime.getLastOptimizedSnapshotId();
    long changeSnapshotIdBeforePlanning = tableRuntime.getLastOptimizedChangeSnapshotId();
    OptimizingGroupCoordinator group = buildControlPlane(tableRuntime);

    OptimizingTask task = pollUntilTask(group, 1);
    ManagedOptimizingProcess process = group.process(task.getTaskId().getProcessId());
    Assert.assertNotNull(process);
    Assert.assertTrue(process.requestCancel(false));
    await(
        () ->
            tableRuntime.getProcessId() == 0L
                && tableRuntime.getOptimizingStatus() == OptimizingStatus.IDLE);

    Assert.assertEquals(snapshotIdBeforePlanning, tableRuntime.getLastOptimizedSnapshotId());
    Assert.assertEquals(
        changeSnapshotIdBeforePlanning, tableRuntime.getLastOptimizedChangeSnapshotId());
    Assert.assertEquals(OptimizingStatus.IDLE, tableRuntime.getOptimizingStatus());
    Assert.assertNull(tableRuntime.getOptimizingProcess());
  }

  @Test
  public void testTableRescheduledAfterProcessClose() throws Exception {
    DefaultTableRuntime tableRuntime = initTableWithFiles();
    OptimizingGroupCoordinator group = buildControlPlane(tableRuntime);

    OptimizingTask task = pollUntilTask(group, 1);
    long firstPid = task.getTaskId().getProcessId();
    Assert.assertTrue(group.process(firstPid).requestCancel(false));
    await(
        () ->
            tableRuntime.getProcessId() == 0L
                && tableRuntime.getOptimizingStatus() == OptimizingStatus.IDLE);

    Assert.assertNotEquals(
        tableRuntime.getLastOptimizedSnapshotId(), tableRuntime.getCurrentSnapshotId());

    tableRuntime.requestManagedEvaluation();
    OptimizingTask task2 = pollUntilTask(group, 1);
    Assert.assertNotNull(task2);
    Assert.assertNotEquals(firstPid, task2.getTaskId().getProcessId());
  }

  @Test
  public void testRecoveredIneligiblePaimonProcessPropagatesRecoveryReplayMode() throws Exception {
    RecordingCommitter recordingCommitter = new RecordingCommitter();
    DefaultTableRuntime runtime = initTableWithFiles();
    long tableId = runtime.getTableIdentifier().getId();
    OptimizingGroupCoordinator firstGroup = buildControlPlane(runtime);
    OptimizingTask task = pollUntilTask(firstGroup, 1);
    long processId = task.getTaskId().getProcessId();
    controlPlane.detach(runtime);
    controlPlane.close();
    controlPlane = null;

    // Seed pre-lifecycle COMMITTING durable process for Paimon recovery with ineligible flag.
    PaimonCompactionInput paimonInput =
        new PaimonCompactionInput(
            null, new byte[] {1, 2, 3}, 1, "paimon-recovery-user", "p=0", 10L, processId);
    PaimonCompactionTask paimonTask =
        new PaimonCompactionTask(
            tableId,
            "p=0",
            paimonInput,
            Collections.singletonMap(
                TaskProperties.TASK_EXECUTOR_FACTORY_IMPL,
                PaimonCompactionExecutorFactory.class.getName()));
    paimonTask.setOutputBytes(
        SerializationUtil.simpleSerialize(
                new PaimonCompactionOutput(new byte[] {4, 5}, 1, 1L, 10L, 1L, 10L))
            .array());
    TaskRuntime<PaimonCompactionTask> paimonTaskRuntime =
        new TaskRuntime<>(new OptimizingTaskId(processId, 1), paimonTask);
    paimonTaskRuntime.setStatus(TaskRuntime.Status.SUCCESS);
    new PersistentBase() {
      void seed() {
        doAs(
            OptimizingProcessMapper.class,
            mapper -> {
              mapper.deleteTaskRuntimesByProcessIds(tableId, Collections.singletonList(processId));
              mapper.insertTaskRuntimes(Collections.singletonList(paimonTaskRuntime));
              mapper.updateEncodedProcessInputFiles(
                  processId,
                  TaskFilesPersistence.encodeTaskInputs(
                      Collections.singletonList(paimonTaskRuntime)));
            });
        doAs(
            TableRuntimeMapper.class,
            mapper -> {
              TableRuntimeState lifecycle = mapper.getState(tableId, TableTransitions.STATE_KEY);
              if (lifecycle != null) {
                mapper.removeState(lifecycle.getStateId());
              }
              TableRuntimeState receipt = mapper.getState(tableId, CommitReceiptStore.STATE_KEY);
              if (receipt != null) {
                mapper.removeState(receipt.getStateId());
              }
              if (mapper.getState(tableId, "process_id") == null) {
                mapper.saveState(tableId, "process_id", Long.toString(processId));
              } else {
                mapper.setStateValue(tableId, "process_id", Long.toString(processId));
              }
              TableRuntimeMeta meta = mapper.selectRuntime(tableId);
              meta.setStatusCode(OptimizingStatus.COMMITTING.getCode());
              mapper.updateRuntime(meta);
            });
      }
    }.seed();

    AmoroTable<?> realTable = runtime.loadTable();
    AmoroTable<?> paimonTable = Mockito.spy(realTable);
    Mockito.doReturn(TableFormat.PAIMON).when(paimonTable).format();
    DefaultTableRuntime paimonRuntime = Mockito.spy(runtime);
    Mockito.doReturn(TableFormat.PAIMON).when(paimonRuntime).getFormat();
    Mockito.doReturn(paimonTable).when(paimonRuntime).loadTable();
    Mockito.doReturn(new OptimizingConfig().setEnabled(true).setAllowPartialCommit(false))
        .when(paimonRuntime)
        .getOptimizingConfig();
    FormatLifecyclePlugin plugin = Mockito.spy(new PaimonFormatLifecyclePlugin());
    Assert.assertFalse(plugin.isOptimizingEligible(paimonRuntime));
    Mockito.doReturn(Optional.of(recordingCommitter)).when(plugin).createCommitter(Mockito.any());

    controlPlane =
        new OptimizingControlPlaneRuntime(
            new Configurations(),
            Collections.singletonMap(TableFormat.PAIMON, plugin),
            ignored -> true,
            new TaskTimeoutReaper(60_000L, 60_000L));
    OptimizingGroupCoordinator recoveryGroup =
        controlPlane.createGroup(
            TEST_GROUP, new OptimizingGroupCoordinator.Config(1, 1, 0, 0, false, null));
    bindToTestControlPlane(paimonRuntime);
    controlPlane.attachAndRecover(paimonRuntime, recoveryGroup);
    await(
        () ->
            recordingCommitter.commitCount == 1
                && paimonRuntime.getProcessId() == 0L
                && paimonRuntime.getOptimizingStatus() == OptimizingStatus.IDLE);

    Assert.assertEquals(CommitMode.RECOVERY_REPLAY, recordingCommitter.commitMode);
    Assert.assertEquals(0, recordingCommitter.legacyCommitCount);
    Assert.assertEquals(ProcessStatus.SUCCESS, persistedProcess(processId).getStatus());
  }

  @Test
  public void testSkipPlanningForUnsupportedFormat() throws Exception {
    TableFormat unsupportedFormat = TableFormat.register("UNSUPPORTED_TEST_FORMAT");
    DefaultTableRuntime unsupported = Mockito.mock(DefaultTableRuntime.class);
    Mockito.when(unsupported.getFormat()).thenReturn(unsupportedFormat);
    Mockito.when(unsupported.store()).thenReturn(Mockito.mock(DefaultTableRuntimeStore.class));
    ServerTableIdentifier unsupportedId =
        ServerTableIdentifier.of("mock", "db", "unsupported_tbl", unsupportedFormat);
    unsupportedId.setId(9999L);
    Mockito.when(unsupported.getTableIdentifier()).thenReturn(unsupportedId);

    OptimizingControlPlaneRuntime plane =
        new OptimizingControlPlaneRuntime(
            new Configurations(),
            plugins,
            ignored -> true,
            new TaskTimeoutReaper(60_000L, 60_000L));
    try {
      Assert.assertFalse(plane.supports(unsupportedFormat));
      OptimizingGroupCoordinator group =
          plane.createGroup(
              TEST_GROUP, new OptimizingGroupCoordinator.Config(1, 1, 0, 0, false, null));
      plane.attach(unsupported, group);
      Mockito.verify(unsupported, Mockito.never()).beginPlanning();
    } finally {
      plane.close();
    }
  }

  @Test
  public void testDisabledTableDoesNotPlan() throws Exception {
    DefaultTableRuntime runtime = buildIdleRuntime();
    MixedTable mixedTable =
        (MixedTable) tableService().loadTable(serverTableIdentifier()).originalTable();
    mixedTable
        .updateProperties()
        .set(TableProperties.ENABLE_SELF_OPTIMIZING, "false")
        .set(TableProperties.SELF_OPTIMIZING_GROUP, TEST_GROUP)
        .commit();
    appendData(mixedTable.asUnkeyedTable(), 1);
    appendData(mixedTable.asUnkeyedTable(), 2);
    runtime.refresh(tableService().loadTable(serverTableIdentifier()));
    OptimizingGroupCoordinator group = buildControlPlane(runtime);
    Thread.sleep(150);
    Assert.assertNull(pollOnce(group, 1));
    Assert.assertEquals(0L, runtime.getProcessId());
  }

  @Test
  public void testPlanTakesCurrentAnalysisAndPassesToFactoryViaPlugin() {
    TableAnalysisKey key = analysisKey(TableFormat.PAIMON, 11L);
    FormatTableAnalysis analysis = analysis(key);
    ProcessFactory mockFactory = Mockito.mock(ProcessFactory.class);
    Mockito.when(mockFactory.name()).thenReturn(PaimonFormatLifecyclePlugin.PLUGIN_NAME);
    Mockito.when(mockFactory.supportedFormats())
        .thenReturn(Collections.singleton(TableFormat.PAIMON));
    Mockito.when(mockFactory.isOptimizingEligible(Mockito.any())).thenReturn(true);
    TableOptimizingPlanner mockPlanner = Mockito.mock(TableOptimizingPlanner.class);
    Mockito.when(mockPlanner.isNecessary()).thenReturn(false);
    Mockito.when(
            mockFactory.createPlanner(
                Mockito.any(),
                Mockito.any(),
                Mockito.anyDouble(),
                Mockito.anyLong(),
                Mockito.any()))
        .thenReturn(mockPlanner);
    PaimonFormatLifecyclePlugin paimonPlugin = new PaimonFormatLifecyclePlugin();
    LegacyProcessFactoryBridge bridge = new LegacyProcessFactoryBridge(mockFactory);

    DefaultTableRuntime runtime = Mockito.mock(DefaultTableRuntime.class);
    Mockito.when(runtime.getFormat()).thenReturn(TableFormat.PAIMON);
    Mockito.when(runtime.getTableConfig())
        .thenReturn(
            ImmutableMap.of("write-only", "true", TableProperties.ENABLE_SELF_OPTIMIZING, "true"));
    ServerTableIdentifier paimonId = ServerTableIdentifier.of("c", "d", "t", TableFormat.PAIMON);
    paimonId.setId(555L);
    Mockito.when(runtime.getTableIdentifier()).thenReturn(paimonId);
    PaimonTable table = Mockito.mock(PaimonTable.class);
    Mockito.when(table.format()).thenReturn(TableFormat.PAIMON);
    TableSnapshot snapshot = Mockito.mock(TableSnapshot.class);
    Mockito.when(snapshot.id()).thenReturn("11");
    Mockito.when(snapshot.commitTime()).thenReturn(1L);
    Mockito.when(table.currentSnapshot()).thenReturn(snapshot);
    FormatPendingInput pendingInput = analysis.pendingInput();
    Mockito.when(table.evaluatePendingInput(Mockito.any(), Mockito.anyInt()))
        .thenReturn(Optional.of(new PendingInputResult(pendingInput, true, analysis)));

    TableActionEvaluation evaluation =
        paimonPlugin.evaluate(
            ActionEvalContext.builder(runtime, TableActionClass.REWRITE_DATA)
                .table(table)
                .observedVersion(TableVersionStamp.singleDomain(11L, 1L))
                .evaluateTimeMillis(1000L)
                .build());
    Assert.assertTrue(evaluation.isNecessary());
    Assert.assertEquals(analysis, evaluation.getReusableAnalysis());

    bridge.plan(
        ActionPlanContext.builder(runtime, evaluation.getDescriptor())
            .table(table)
            .processId(1001L)
            .expectedPinnedVersion(evaluation.getPinVersion())
            .reusableAnalysis(evaluation.getReusableAnalysis())
            .build());
    Mockito.verify(mockFactory)
        .createPlanner(
            Mockito.eq(runtime),
            Mockito.eq(table),
            Mockito.anyDouble(),
            Mockito.anyLong(),
            Mockito.eq(Optional.of(analysis)));
  }

  @Test
  public void testConcurrentAnalysisSlotConsumedOnlyOnce() throws Exception {
    DefaultTableRuntime runtime = buildIdleRuntime();
    TableAnalysisKey key = analysisKey(TableFormat.PAIMON, 31L);
    FormatTableAnalysis analysis = analysis(key);
    FormatPendingInput pendingInput = analysis.pendingInput();
    PaimonTable mockTable = Mockito.mock(PaimonTable.class);
    Mockito.when(mockTable.format()).thenReturn(TableFormat.PAIMON);
    Mockito.when(mockTable.properties()).thenReturn(runtime.getTableConfig());
    Mockito.when(mockTable.currentAnalysisKey(runtime)).thenReturn(Optional.of(key));
    Mockito.when(mockTable.evaluatePendingInput(Mockito.eq(runtime), Mockito.anyInt()))
        .thenReturn(Optional.of(new PendingInputResult(pendingInput, true, analysis)));
    runtime.refresh(mockTable);
    Assert.assertTrue(runtime.evaluatePendingInputAndTransition(mockTable, 20));
    ExecutorService executor = Executors.newFixedThreadPool(2);
    CountDownLatch start = new CountDownLatch(1);
    Queue<Optional<FormatTableAnalysis>> results = new ConcurrentLinkedQueue<>();
    try {
      Future<?> first =
          executor.submit(
              () -> {
                awaitLatch(start);
                results.add(runtime.takeTableAnalysis(key));
              });
      Future<?> second =
          executor.submit(
              () -> {
                awaitLatch(start);
                results.add(runtime.takeTableAnalysis(key));
              });
      start.countDown();
      first.get(5, TimeUnit.SECONDS);
      second.get(5, TimeUnit.SECONDS);
      Assert.assertEquals(2, results.size());
      Assert.assertEquals(1, results.stream().filter(Optional::isPresent).count());
      Assert.assertEquals(1, results.stream().filter(v -> !v.isPresent()).count());
    } finally {
      executor.shutdownNow();
    }
  }

  @Test
  public void testPlanUsesLegacyFactoryPathWhenFormatHasNoAnalysisKey() {
    ProcessFactory mockFactory = Mockito.mock(ProcessFactory.class);
    Mockito.when(mockFactory.supportedFormats())
        .thenReturn(Collections.singleton(TableFormat.ICEBERG));
    Mockito.when(mockFactory.isOptimizingEligible(Mockito.any())).thenReturn(true);
    TableOptimizingPlanner mockPlanner = Mockito.mock(TableOptimizingPlanner.class);
    Mockito.when(mockPlanner.isNecessary()).thenReturn(false);
    Mockito.when(
            mockFactory.createPlanner(
                Mockito.any(),
                Mockito.any(),
                Mockito.anyDouble(),
                Mockito.anyLong(),
                Mockito.any()))
        .thenReturn(mockPlanner);
    LegacyProcessFactoryBridge bridge = new LegacyProcessFactoryBridge(mockFactory);

    DefaultTableRuntime runtime = Mockito.mock(DefaultTableRuntime.class);
    Mockito.when(runtime.getFormat()).thenReturn(TableFormat.ICEBERG);
    AmoroTable<?> table = Mockito.mock(AmoroTable.class);
    Mockito.when(table.format()).thenReturn(TableFormat.ICEBERG);
    TableActionPlan plan =
        bridge.plan(
            ActionPlanContext.builder(
                    runtime,
                    org.apache.amoro.controlplane.spi.ActionDescriptor.builder(
                            TableActionClass.REWRITE_DATA, "rewrite-data", ActionUrgency.REWRITE)
                        .build())
                .table(table)
                .processId(2002L)
                .expectedPinnedVersion(TableVersionStamp.singleDomain(21L, 1L))
                .build());
    Assert.assertFalse(plan.isReady());
    Mockito.verify(mockFactory)
        .createPlanner(
            Mockito.eq(runtime),
            Mockito.eq(table),
            Mockito.anyDouble(),
            Mockito.anyLong(),
            Mockito.eq(Optional.empty()));
  }

  protected DefaultTableRuntime buildIdleRuntime() {
    MixedTable mixedTable =
        (MixedTable) tableService().loadTable(serverTableIdentifier()).originalTable();
    mixedTable
        .updateProperties()
        .set(TableProperties.SELF_OPTIMIZING_GROUP, TEST_GROUP)
        .set(TableProperties.SELF_OPTIMIZING_MIN_PLAN_INTERVAL, "0")
        .set(TableProperties.SELF_OPTIMIZING_MINOR_TRIGGER_INTERVAL, "10")
        .commit();
    DefaultTableRuntime runtime =
        (DefaultTableRuntime) tableService().getRuntime(serverTableIdentifier().getId());
    runtime.refresh(tableService().loadTable(serverTableIdentifier()));
    return runtime;
  }

  protected DefaultTableRuntime initTableWithFiles() {
    MixedTable mixedTable =
        (MixedTable) tableService().loadTable(serverTableIdentifier()).originalTable();
    mixedTable
        .updateProperties()
        .set(TableProperties.SELF_OPTIMIZING_GROUP, TEST_GROUP)
        .set(TableProperties.SELF_OPTIMIZING_MIN_PLAN_INTERVAL, "0")
        .set(TableProperties.SELF_OPTIMIZING_MINOR_TRIGGER_INTERVAL, "10")
        .set(TableProperties.SELF_OPTIMIZING_MINOR_TRIGGER_FILE_CNT, "2")
        .commit();
    appendData(mixedTable.asUnkeyedTable(), 1);
    appendData(mixedTable.asUnkeyedTable(), 2);
    DefaultTableRuntime tableRuntime =
        (DefaultTableRuntime) tableService().getRuntime(serverTableIdentifier().getId());
    tableRuntime.refresh(tableService().loadTable(serverTableIdentifier()));
    return tableRuntime;
  }

  protected DefaultTableRuntime initTableWithPartitionedFiles() {
    MixedTable mixedTable =
        (MixedTable) tableService().loadTable(serverTableIdentifier()).originalTable();
    mixedTable
        .updateProperties()
        .set(TableProperties.SELF_OPTIMIZING_GROUP, TEST_GROUP)
        .set(TableProperties.SELF_OPTIMIZING_MIN_PLAN_INTERVAL, "0")
        .set(TableProperties.SELF_OPTIMIZING_MINOR_TRIGGER_INTERVAL, "10")
        .set(TableProperties.SELF_OPTIMIZING_MINOR_TRIGGER_FILE_CNT, "2")
        .commit();
    appendPartitionedData(mixedTable.asUnkeyedTable(), 1);
    appendPartitionedData(mixedTable.asUnkeyedTable(), 2);
    DefaultTableRuntime tableRuntime =
        (DefaultTableRuntime) tableService().getRuntime(serverTableIdentifier().getId());
    tableRuntime.refresh(tableService().loadTable(serverTableIdentifier()));
    return tableRuntime;
  }

  private void appendPartitionedData(UnkeyedTable table, int id) {
    ArrayList<Record> newRecords =
        Lists.newArrayList(
            MixedDataTestHelpers.createRecord(
                table.schema(), id, "111", 0L, "2022-01-01T12:00:00"));
    newRecords.add(
        MixedDataTestHelpers.createRecord(table.schema(), id, "222", 0L, "2022-01-02T12:00:00"));
    newRecords.add(
        MixedDataTestHelpers.createRecord(table.schema(), id, "333", 0L, "2022-01-03T12:00:00"));
    List<DataFile> dataFiles = MixedDataTestHelpers.writeBaseStore(table, 0L, newRecords, false);
    AppendFiles appendFiles = table.newAppend();
    dataFiles.forEach(appendFiles::appendFile);
    appendFiles.commit();
  }

  private void appendData(UnkeyedTable table, int id) {
    ArrayList<Record> newRecords =
        Lists.newArrayList(
            MixedDataTestHelpers.createRecord(
                table.schema(), id, "111", 0L, "2022-01-01T12:00:00"));
    List<DataFile> dataFiles = MixedDataTestHelpers.writeBaseStore(table, 0L, newRecords, false);
    AppendFiles appendFiles = table.newAppend();
    dataFiles.forEach(appendFiles::appendFile);
    appendFiles.commit();
  }

  private DefaultTableRuntime createTable(ServerTableIdentifier serverTableIdentifier) {
    org.apache.iceberg.catalog.Catalog catalog =
        catalogTestHelper().buildIcebergCatalog(catalogMeta());
    Map<String, String> props = new HashMap<>(tableTestHelper().tableProperties());
    props.put(TableProperties.SELF_OPTIMIZING_GROUP, TEST_GROUP);
    props.put(TableProperties.SELF_OPTIMIZING_MIN_PLAN_INTERVAL, "0");
    props.put(TableProperties.SELF_OPTIMIZING_MINOR_TRIGGER_INTERVAL, "10");
    props.put(TableProperties.SELF_OPTIMIZING_MINOR_TRIGGER_FILE_CNT, "2");
    catalog.createTable(
        TableIdentifier.of(
            serverTableIdentifier.getDatabase(), serverTableIdentifier.getTableName()),
        tableTestHelper().tableSchema(),
        tableTestHelper().partitionSpec(),
        props);
    exploreTableRuntimes();
    serverTableIdentifier =
        tableManager()
            .getServerTableIdentifier(serverTableIdentifier.getIdentifier().buildTableIdentifier());

    MixedTable mixedTable =
        (MixedTable) tableService().loadTable(serverTableIdentifier).originalTable();
    appendPartitionedData(mixedTable.asUnkeyedTable(), 1);
    appendPartitionedData(mixedTable.asUnkeyedTable(), 2);

    DefaultTableRuntime tableRuntime =
        (DefaultTableRuntime) tableService().getRuntime(serverTableIdentifier.getId());
    tableRuntime.refresh(tableService().loadTable(serverTableIdentifier));
    return tableRuntime;
  }

  private static boolean ack(
      OptimizingGroupCoordinator group,
      String token,
      int threadId,
      OptimizingTaskId taskId,
      long attemptId) {
    ManagedOptimizingProcess process = group.process(taskId.getProcessId());
    return process != null && process.ack(taskId, token, threadId, attemptId);
  }

  private static OptimizingTask pollUntilTask(OptimizingGroupCoordinator group, int threadId)
      throws InterruptedException {
    long deadline = System.currentTimeMillis() + TimeUnit.SECONDS.toMillis(30);
    while (System.currentTimeMillis() < deadline) {
      OptimizingTask task = pollOnce(group, threadId);
      if (task != null) {
        return task;
      }
      Thread.sleep(20);
    }
    throw new AssertionError("Timed out waiting for task");
  }

  private static OptimizingTask pollOnce(OptimizingGroupCoordinator group, int threadId) {
    try {
      return group.pollTask(Collections.singleton(CapabilityTag.CPU_GENERAL), TOKEN, threadId, 0L);
    } catch (InterruptedException interrupted) {
      Thread.currentThread().interrupt();
      throw new RuntimeException(interrupted);
    }
  }

  private static long attemptId(OptimizingTask task) {
    return Long.parseLong(task.getProperties().getOrDefault(TaskProperties.TASK_ATTEMPT_ID, "1"));
  }

  private static void await(BooleanSupplier condition) throws InterruptedException {
    long deadline = System.currentTimeMillis() + TimeUnit.SECONDS.toMillis(30);
    while (System.currentTimeMillis() < deadline) {
      if (condition.getAsBoolean()) {
        return;
      }
      Thread.sleep(20);
    }
    Assert.assertTrue("Condition did not converge within 30s", condition.getAsBoolean());
  }

  private void awaitLatch(CountDownLatch latch) {
    try {
      latch.await();
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new RuntimeException(e);
    }
  }

  private OptimizingTaskResult buildOptimizingTaskResult(OptimizingTaskId taskId, int threadId) {
    TableOptimizing.OptimizingOutput output = new RewriteFilesOutput(null, null, null);
    OptimizingTaskResult optimizingTaskResult = new OptimizingTaskResult(taskId, threadId);
    optimizingTaskResult.setTaskOutput(SerializationUtil.simpleSerialize(output));
    return optimizingTaskResult;
  }

  private OptimizingTaskResult buildOptimizingTaskFailed(OptimizingTaskId taskId, int threadId) {
    OptimizingTaskResult optimizingTaskResult = new OptimizingTaskResult(taskId, threadId);
    optimizingTaskResult.setErrorMessage("error");
    return optimizingTaskResult;
  }

  private static TableProcessMeta persistedProcess(long processId) {
    try (org.apache.ibatis.session.SqlSession session =
        org.apache.amoro.server.persistence.SqlSessionFactoryProvider.getInstance()
            .get()
            .openSession(true)) {
      return session.getMapper(TableProcessMapper.class).getProcessMeta(processId);
    }
  }

  private static OptimizingTaskMeta persistedTask(long tableId, long processId, int taskId) {
    try (org.apache.ibatis.session.SqlSession session =
        org.apache.amoro.server.persistence.SqlSessionFactoryProvider.getInstance()
            .get()
            .openSession(true)) {
      return session
          .getMapper(OptimizingProcessMapper.class)
          .selectOptimizeTaskMeta(tableId, processId, taskId);
    }
  }

  private static TableAnalysisKey analysisKey(TableFormat format, long snapshotId) {
    return new TableAnalysisKey(
        "analysis_catalog.analysis_database.analysis_table",
        format,
        snapshotId,
        TableAnalysisKey.NO_CHANGE_SNAPSHOT,
        1L,
        "config",
        "formula",
        TableAnalysisKey.NO_BASELINE,
        TableAnalysisKey.NO_BASELINE_TIME);
  }

  private static FormatTableAnalysis analysis(TableAnalysisKey key) {
    FormatTableAnalysis analysis = Mockito.mock(FormatTableAnalysis.class);
    FormatPendingInput pendingInput = new FormatPendingInput.EmptyFormatPendingInput();
    TableHealthDetails healthDetails =
        new TableHealthDetails(
            "v1",
            key.getSnapshotId(),
            key.getChangeSnapshotId(),
            key.getSchemaId(),
            key.getScoringConfigFingerprint(),
            key.encoded(),
            Collections.emptyList(),
            Collections.emptyMap(),
            Collections.emptyList());
    Mockito.when(analysis.key()).thenReturn(key);
    Mockito.when(analysis.pendingInput()).thenReturn(pendingInput);
    Mockito.when(analysis.healthDetails()).thenReturn(healthDetails);
    return analysis;
  }

  private static class RecordingCommitter implements TableOptimizingCommitter {
    private volatile CommitMode commitMode;
    private volatile int legacyCommitCount;
    private volatile int commitCount;

    @Override
    public void commit() {
      legacyCommitCount++;
    }

    @Override
    public void commit(CommitMode mode) {
      commitMode = mode;
      commitCount++;
    }
  }
}
