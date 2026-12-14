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
import org.apache.amoro.ServerTableIdentifier;
import org.apache.amoro.TableFormat;
import org.apache.amoro.TableTestHelper;
import org.apache.amoro.UnifiedCatalog;
import org.apache.amoro.api.CatalogMeta;
import org.apache.amoro.api.OptimizingTask;
import org.apache.amoro.catalog.BasicCatalogTestHelper;
import org.apache.amoro.config.Configurations;
import org.apache.amoro.controlplane.spi.ActionPlanContext;
import org.apache.amoro.controlplane.spi.CapabilityTag;
import org.apache.amoro.controlplane.spi.FormatLifecyclePlugin;
import org.apache.amoro.formats.iceberg.controlplane.IcebergFormatLifecyclePlugin;
import org.apache.amoro.formats.iceberg.utils.IcebergTableUtil;
import org.apache.amoro.io.MixedDataTestHelpers;
import org.apache.amoro.metrics.MetricKey;
import org.apache.amoro.metrics.MetricRegistry;
import org.apache.amoro.optimizing.plan.AbstractOptimizingPlanner;
import org.apache.amoro.process.ProcessStatus;
import org.apache.amoro.resource.ResourceGroup;
import org.apache.amoro.server.AMSServiceTestBase;
import org.apache.amoro.server.catalog.ExternalCatalog;
import org.apache.amoro.server.controlplane.dispatch.TaskTimeoutReaper;
import org.apache.amoro.server.controlplane.optimizing.OptimizingControlPlaneRuntime;
import org.apache.amoro.server.controlplane.optimizing.OptimizingGroupCoordinator;
import org.apache.amoro.server.controlplane.optimizing.PlanningMemoryBudget;
import org.apache.amoro.server.manager.MetricManager;
import org.apache.amoro.server.persistence.PersistentBase;
import org.apache.amoro.server.persistence.mapper.TableProcessMapper;
import org.apache.amoro.server.process.TableProcessMeta;
import org.apache.amoro.server.resource.OptimizerThread;
import org.apache.amoro.server.table.DefaultTableRuntime;
import org.apache.amoro.server.table.DefaultTableRuntimeStore;
import org.apache.amoro.shade.guava32.com.google.common.collect.Lists;
import org.apache.amoro.table.MixedTable;
import org.apache.amoro.table.TableProperties;
import org.apache.amoro.table.UnkeyedTable;
import org.apache.iceberg.AppendFiles;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.Record;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.io.IOException;
import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import java.util.function.Function;

public class TestOptimizingPlanningEligibilityFence extends IcebergEligibilityFixture {

  private static final String GROUP_NAME = "planning-eligibility-fence";
  private static final long TIMEOUT_SECONDS = 5L;
  private static final long POLL_WAIT_MILLIS = 500L;
  private static final Set<CapabilityTag> CAPABILITIES =
      Collections.singleton(CapabilityTag.CPU_GENERAL);

  private final ExecutorService pollExecutor = Executors.newSingleThreadExecutor();
  private final Persistency persistency = new Persistency();
  private final OptimizerThread optimizerThread =
      new OptimizerThread(31, null) {
        @Override
        public String getToken() {
          return "planning-fence";
        }
      };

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

  @After
  public void shutdownExecutors() {
    pollExecutor.shutdownNow();
  }

  @Test
  public void ineligibleCandidateNeverStartsPlanning() throws Exception {
    DefaultTableRuntime runtime = pendingRuntime();
    disableOptimizing(runtime);
    PlanningProbe probe = new PlanningProbe();
    try (OptimizingControlPlaneRuntime controlPlane =
        controlPlane(probe.plugin, ignored -> OptimizingOwnership.OWNED)) {
      OptimizingGroupCoordinator group = group(controlPlane);
      controlPlane.attachAndRecover(runtime, group);

      Assert.assertNull(poll(group, 200L));
      await(() -> runtime.getOptimizingStatus() == OptimizingStatus.IDLE);
      Assert.assertEquals(OptimizingStatus.IDLE, runtime.getOptimizingStatus());
      Assert.assertEquals(0L, runtime.getProcessId());
      Assert.assertEquals(0, probe.getPlannerCreationCount());
      assertPlanningResourcesReleased(controlPlane);
    }
  }

  @Test
  public void revocationAfterRefreshStopsBeforePlannerCreation() throws Exception {
    DefaultTableRuntime runtime = pendingRuntime();
    Gate refreshGate = new Gate();
    Mockito.doAnswer(
            invocation -> {
              Object result = invocation.callRealMethod();
              refreshGate.entered.countDown();
              await(refreshGate.release);
              return result;
            })
        .when(runtime)
        .loadTable();
    PlanningProbe probe = new PlanningProbe();
    try (OptimizingControlPlaneRuntime controlPlane =
        controlPlane(probe.plugin, ignored -> OptimizingOwnership.OWNED)) {
      OptimizingGroupCoordinator group = group(controlPlane);
      controlPlane.attachAndRecover(runtime, group);

      Future<OptimizingTask> poll = pollExecutor.submit(() -> poll(group, POLL_WAIT_MILLIS));
      Assert.assertTrue(refreshGate.entered.await(TIMEOUT_SECONDS, TimeUnit.SECONDS));
      disableOptimizing(runtime);
      controlPlane.refreshConfiguration(runtime);
      refreshGate.release.countDown();

      Assert.assertNull(poll.get(TIMEOUT_SECONDS, TimeUnit.SECONDS));
      await(
          () ->
              runtime.getOptimizingStatus() == OptimizingStatus.IDLE
                  && runtime.getProcessId() == 0L);
      Assert.assertEquals(0, probe.getPlannerCreationCount());
      assertClosedBeforePersistence(runtime, controlPlane, group);
    }
  }

  @Test
  public void revocationDuringPlanningStopsBeforeProcessPersistence() throws Exception {
    DefaultTableRuntime runtime = pendingRuntime();
    Gate planGate = new Gate();
    PlanningProbe probe = new PlanningProbe();
    probe.blockNextPlan(planGate);
    try (OptimizingControlPlaneRuntime controlPlane =
        controlPlane(probe.plugin, ignored -> OptimizingOwnership.OWNED)) {
      OptimizingGroupCoordinator group = group(controlPlane);
      controlPlane.attachAndRecover(runtime, group);

      Future<OptimizingTask> poll = pollExecutor.submit(() -> poll(group, POLL_WAIT_MILLIS));
      Assert.assertTrue(planGate.entered.await(TIMEOUT_SECONDS, TimeUnit.SECONDS));
      Assert.assertEquals(OptimizingStatus.PLANNING, runtime.getOptimizingStatus());
      Assert.assertEquals(0L, runtime.getProcessId());
      disableOptimizing(runtime);
      controlPlane.refreshConfiguration(runtime);
      planGate.release.countDown();

      Assert.assertNull(poll.get(TIMEOUT_SECONDS, TimeUnit.SECONDS));
      await(
          () ->
              runtime.getOptimizingStatus() == OptimizingStatus.IDLE
                  && runtime.getProcessId() == 0L);
      assertClosedBeforePersistence(runtime, controlPlane, group);
    }
  }

  @Test
  public void revocationAfterPersistenceStrictlyClosesBeforeOffer() throws Exception {
    DefaultTableRuntime runtime = pendingRuntime();
    Gate preOfferGate = new Gate();
    Mockito.doAnswer(
            invocation -> {
              long persistedId = invocation.getArgument(0);
              Object result = invocation.callRealMethod();
              if (persistedId > 0L) {
                preOfferGate.entered.countDown();
                await(preOfferGate.release);
              }
              return result;
            })
        .when(runtime)
        .publishManagedProcessId(Mockito.anyLong());
    try (OptimizingControlPlaneRuntime controlPlane =
        controlPlane(optimizingPlugin(), ignored -> OptimizingOwnership.OWNED)) {
      OptimizingGroupCoordinator group = group(controlPlane);
      controlPlane.attachAndRecover(runtime, group);

      Future<OptimizingTask> poll = pollExecutor.submit(() -> poll(group, POLL_WAIT_MILLIS));
      Assert.assertTrue(preOfferGate.entered.await(TIMEOUT_SECONDS, TimeUnit.SECONDS));
      long processId = runtime.getProcessId();
      Assert.assertTrue(processId > 0L);
      Assert.assertEquals(ProcessStatus.RUNNING, persistency.process(processId).getStatus());
      // Revoke after the row commits but before admission reads the configuration. Notify
      // the controller once the group owns the process so this is a config revocation, not
      // an operator cancellation of an unregistered process.
      disableOptimizing(runtime);
      preOfferGate.release.countDown();
      await(
          () ->
              group.process(processId) != null
                  || persistency.process(processId).getStatus() == ProcessStatus.CLOSED);
      controlPlane.refreshConfiguration(runtime);

      Assert.assertNull(poll.get(TIMEOUT_SECONDS, TimeUnit.SECONDS));
      await(
          () ->
              runtime.getOptimizingStatus() == OptimizingStatus.IDLE
                  && runtime.getProcessId() == 0L
                  && persistency.process(processId).getStatus() == ProcessStatus.CLOSED);
      Assert.assertEquals(ProcessStatus.CLOSED, persistency.process(processId).getStatus());
      Assert.assertEquals(OptimizingStatus.IDLE, runtime.getOptimizingStatus());
      Assert.assertEquals(0L, runtime.getProcessId());
      Assert.assertNull(runtime.getOptimizingProcess());
      Assert.assertTrue(group.tasks().isEmpty());
      assertPlanningResourcesReleased(controlPlane);
    }
  }

  @Test
  public void ownershipLossAfterPersistenceDetachesWithoutClosing() throws Exception {
    assertOwnershipChangeAfterPersistenceDoesNotClose(OptimizingOwnership.NOT_OWNED);
  }

  @Test
  public void ownershipUnknownAfterPersistenceDetachesWithoutClosing() throws Exception {
    assertOwnershipChangeAfterPersistenceDoesNotClose(OptimizingOwnership.UNKNOWN);
  }

  @Test
  public void transientOwnershipUnknownAfterPersistenceRecoversWhenPlanningCompletes()
      throws Exception {
    DefaultTableRuntime runtime = pendingRuntime();
    AtomicInteger finalFenceAttempts = new AtomicInteger();
    try (OptimizingControlPlaneRuntime controlPlane =
        controlPlane(
            optimizingPlugin(),
            ignored -> {
              if (runtime.getProcessId() != 0L && finalFenceAttempts.getAndIncrement() == 0) {
                return OptimizingOwnership.UNKNOWN;
              }
              return OptimizingOwnership.OWNED;
            })) {
      OptimizingGroupCoordinator group = group(controlPlane);
      controlPlane.attachAndRecover(runtime, group);
      Assert.assertTrue(
          runtime.requestManagedEvaluationAndAwait(TimeUnit.SECONDS.toMillis(TIMEOUT_SECONDS)));
      Assert.assertNull(poll(group, POLL_WAIT_MILLIS));
      await(() -> finalFenceAttempts.get() >= 1 && runtime.getOptimizingProcess() == null);

      long persistedId = persistency.latestProcessId(runtime.getTableIdentifier().getId());
      Assert.assertTrue(persistedId > 0L);
      Assert.assertEquals(ProcessStatus.RUNNING, persistency.process(persistedId).getStatus());

      controlPlane.attachAndRecover(runtime, group);
      OptimizingTask recoveredTask = poll(group, TimeUnit.SECONDS.toMillis(TIMEOUT_SECONDS));

      Assert.assertNotNull(recoveredTask);
      Assert.assertTrue(finalFenceAttempts.get() >= 2);
      Assert.assertEquals(runtime.getProcessId(), recoveredTask.getTaskId().getProcessId());
      Assert.assertEquals(
          ProcessStatus.RUNNING, persistency.process(runtime.getProcessId()).getStatus());
    }
  }

  @Test
  public void ownershipRecoveryReoffersPersistedProcessOnConfigReconciliation() throws Exception {
    DefaultTableRuntime runtime = pendingRuntime();
    Gate preOfferGate = new Gate();
    AtomicReference<OptimizingOwnership> ownership =
        new AtomicReference<>(OptimizingOwnership.OWNED);
    Mockito.doAnswer(
            invocation -> {
              Object view = invocation.getArgument(0);
              Object result = invocation.callRealMethod();
              if (view != null && preOfferGate.entered.getCount() > 0) {
                preOfferGate.entered.countDown();
                await(preOfferGate.release);
              }
              return result;
            })
        .when(runtime)
        .publishManagedProcess(Mockito.any());
    try (OptimizingControlPlaneRuntime controlPlane =
        controlPlane(optimizingPlugin(), ignored -> ownership.get())) {
      OptimizingGroupCoordinator group = group(controlPlane);
      controlPlane.attachAndRecover(runtime, group);

      Future<OptimizingTask> firstPoll = pollExecutor.submit(() -> poll(group, POLL_WAIT_MILLIS));
      Assert.assertTrue(preOfferGate.entered.await(TIMEOUT_SECONDS, TimeUnit.SECONDS));
      long processId = runtime.getProcessId();
      Assert.assertTrue(processId > 0L);
      ownership.set(OptimizingOwnership.UNKNOWN);
      preOfferGate.release.countDown();

      Assert.assertNull(firstPoll.get(TIMEOUT_SECONDS, TimeUnit.SECONDS));
      await(() -> runtime.getOptimizingProcess() == null);
      Assert.assertEquals(ProcessStatus.RUNNING, persistency.process(processId).getStatus());
      Assert.assertNull(runtime.getOptimizingProcess());
      Assert.assertTrue(group.tasks().isEmpty());

      ownership.set(OptimizingOwnership.OWNED);
      controlPlane.attachAndRecover(runtime, group);
      controlPlane.refreshConfiguration(runtime);

      Assert.assertEquals(1, group.tasks().size());
      OptimizingTask recoveredTask = poll(group, POLL_WAIT_MILLIS);
      Assert.assertNotNull(recoveredTask);
      Assert.assertEquals(processId, recoveredTask.getTaskId().getProcessId());
      Assert.assertEquals(processId, runtime.getProcessId());
      Assert.assertEquals(ProcessStatus.RUNNING, persistency.process(processId).getStatus());
    }
  }

  @Test
  public void ownershipRecoveryNormalizesPlanningWithoutProcessOnOwnershipReconciliation()
      throws Exception {
    DefaultTableRuntime runtime = pendingRuntime();
    Gate planGate = new Gate();
    AtomicReference<OptimizingOwnership> ownership =
        new AtomicReference<>(OptimizingOwnership.OWNED);
    PlanningProbe probe = new PlanningProbe();
    probe.blockNextPlan(planGate);
    try (OptimizingControlPlaneRuntime controlPlane =
        controlPlane(probe.plugin, ignored -> ownership.get())) {
      OptimizingGroupCoordinator group = group(controlPlane);
      controlPlane.attachAndRecover(runtime, group);

      Future<OptimizingTask> poll = pollExecutor.submit(() -> poll(group, POLL_WAIT_MILLIS));
      Assert.assertTrue(planGate.entered.await(TIMEOUT_SECONDS, TimeUnit.SECONDS));
      Assert.assertEquals(OptimizingStatus.PLANNING, runtime.getOptimizingStatus());
      ownership.set(OptimizingOwnership.UNKNOWN);
      planGate.release.countDown();

      Assert.assertNull(poll.get(TIMEOUT_SECONDS, TimeUnit.SECONDS));
      Assert.assertEquals(OptimizingStatus.PLANNING, runtime.getOptimizingStatus());
      Assert.assertEquals(0L, runtime.getProcessId());

      ownership.set(OptimizingOwnership.OWNED);
      controlPlane.attachAndRecover(runtime, group);

      await(
          () ->
              runtime.getOptimizingStatus() == OptimizingStatus.PENDING
                  && group.tableCount(OptimizingStatus.PENDING) == 1L);
      Assert.assertEquals(OptimizingStatus.PENDING, runtime.getOptimizingStatus());
      Assert.assertEquals(0L, runtime.getProcessId());
      Assert.assertEquals(1L, group.tableCount(OptimizingStatus.PENDING));
    }
  }

  @Test
  public void duplicateAttachAndRecoverPreservesActivePlanning() throws Exception {
    DefaultTableRuntime planRuntime = pendingRuntime();
    Gate planGate = new Gate();
    PlanningProbe probe = new PlanningProbe();
    probe.blockNextPlan(planGate);
    try (OptimizingControlPlaneRuntime controlPlane =
        controlPlane(probe.plugin, ignored -> OptimizingOwnership.OWNED)) {
      OptimizingGroupCoordinator group = group(controlPlane);
      controlPlane.attachAndRecover(planRuntime, group);

      Future<OptimizingTask> poll = pollExecutor.submit(() -> poll(group, POLL_WAIT_MILLIS));
      Assert.assertTrue(planGate.entered.await(TIMEOUT_SECONDS, TimeUnit.SECONDS));
      Assert.assertTrue(
          controlPlane.planning().isPlanning(planRuntime.getTableIdentifier().getId()));
      Assert.assertEquals(OptimizingStatus.PLANNING, planRuntime.getOptimizingStatus());

      controlPlane.attachAndRecover(planRuntime, group);

      Assert.assertTrue(
          controlPlane.planning().isPlanning(planRuntime.getTableIdentifier().getId()));
      Assert.assertEquals(OptimizingStatus.PLANNING, planRuntime.getOptimizingStatus());
      Assert.assertEquals(1, probe.getPlannerCreationCount());

      planGate.release.countDown();
      OptimizingTask plannedTask = poll.get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
      Assert.assertNotNull(plannedTask);
      Assert.assertEquals(planRuntime.getProcessId(), plannedTask.getTaskId().getProcessId());
      Assert.assertEquals(
          ProcessStatus.RUNNING, persistency.process(planRuntime.getProcessId()).getStatus());
    }
  }

  @Test
  public void duplicateAttachAndRecoverPreservesInFlightAdmission() throws Exception {
    DefaultTableRuntime admitRuntime = pendingRuntime();
    Gate preOfferGate = new Gate();
    Mockito.doAnswer(
            invocation -> {
              Object view = invocation.getArgument(0);
              Object result = invocation.callRealMethod();
              if (view != null && preOfferGate.entered.getCount() > 0) {
                preOfferGate.entered.countDown();
                await(preOfferGate.release);
              }
              return result;
            })
        .when(admitRuntime)
        .publishManagedProcess(Mockito.any());
    try (OptimizingControlPlaneRuntime controlPlane =
        controlPlane(optimizingPlugin(), ignored -> OptimizingOwnership.OWNED)) {
      OptimizingGroupCoordinator group = group(controlPlane);
      controlPlane.attachAndRecover(admitRuntime, group);
      Assert.assertTrue(
          admitRuntime.requestManagedEvaluationAndAwait(
              TimeUnit.SECONDS.toMillis(TIMEOUT_SECONDS)));

      Future<OptimizingTask> poll = pollExecutor.submit(() -> poll(group, POLL_WAIT_MILLIS));
      Assert.assertTrue(preOfferGate.entered.await(TIMEOUT_SECONDS, TimeUnit.SECONDS));
      long pid = admitRuntime.getProcessId();
      Assert.assertTrue(pid > 0L);

      controlPlane.attachAndRecover(admitRuntime, group);

      preOfferGate.release.countDown();
      OptimizingTask admittedTask = poll.get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
      Assert.assertNotNull(admittedTask);
      Assert.assertEquals(pid, admittedTask.getTaskId().getProcessId());
    }
  }

  private void assertOwnershipChangeAfterPersistenceDoesNotClose(
      OptimizingOwnership deniedOwnership) throws Exception {
    DefaultTableRuntime runtime = pendingRuntime();
    Gate preOfferGate = new Gate();
    AtomicReference<OptimizingOwnership> ownership =
        new AtomicReference<>(OptimizingOwnership.OWNED);
    Mockito.doAnswer(
            invocation -> {
              Object view = invocation.getArgument(0);
              Object result = invocation.callRealMethod();
              if (view != null) {
                preOfferGate.entered.countDown();
                await(preOfferGate.release);
              }
              return result;
            })
        .when(runtime)
        .publishManagedProcess(Mockito.any());
    try (OptimizingControlPlaneRuntime controlPlane =
        controlPlane(optimizingPlugin(), ignored -> ownership.get())) {
      OptimizingGroupCoordinator group = group(controlPlane);
      controlPlane.attachAndRecover(runtime, group);

      Future<OptimizingTask> poll = pollExecutor.submit(() -> poll(group, POLL_WAIT_MILLIS));
      Assert.assertTrue(preOfferGate.entered.await(TIMEOUT_SECONDS, TimeUnit.SECONDS));
      long processId = runtime.getProcessId();
      Assert.assertTrue(processId > 0L);
      ownership.set(deniedOwnership);
      preOfferGate.release.countDown();

      Assert.assertNull(poll.get(TIMEOUT_SECONDS, TimeUnit.SECONDS));
      await(() -> runtime.getOptimizingProcess() == null);
      Assert.assertEquals(ProcessStatus.RUNNING, persistency.process(processId).getStatus());
      Assert.assertNull(runtime.getOptimizingProcess());
      Assert.assertTrue(group.tasks().isEmpty());
      assertPlanningResourcesReleased(controlPlane);
    }
  }

  private DefaultTableRuntime pendingRuntime() {
    MixedTable mixedTable = (MixedTable) tableService().loadTable(tableId).originalTable();
    mixedTable
        .updateProperties()
        .set(TableProperties.SELF_OPTIMIZING_GROUP, GROUP_NAME)
        .set(TableProperties.SELF_OPTIMIZING_MIN_PLAN_INTERVAL, "10")
        .set(TableProperties.SELF_OPTIMIZING_MINOR_TRIGGER_INTERVAL, "10")
        .commit();
    appendData(mixedTable.asUnkeyedTable(), 1);
    appendData(mixedTable.asUnkeyedTable(), 2);
    DefaultTableRuntime runtime = Mockito.spy(getDefaultTableRuntime(tableId.getId()));
    ((DefaultTableRuntimeStore) runtime.store()).setTableRuntime(runtime);
    runtime.refresh(tableService().loadTable(tableId));
    runtime
        .store()
        .begin()
        .updateStatusCode(ignored -> OptimizingStatus.PENDING.getCode())
        .updateGroup(ignored -> GROUP_NAME)
        .commit();
    return runtime;
  }

  private void disableOptimizing(DefaultTableRuntime runtime) {
    runtime
        .store()
        .begin()
        .updateTableConfig(config -> config.put(TableProperties.ENABLE_SELF_OPTIMIZING, "false"))
        .commit();
  }

  private OptimizingControlPlaneRuntime controlPlane(
      FormatLifecyclePlugin plugin,
      Function<DefaultTableRuntime, OptimizingOwnership> ownershipGuard) {
    return new OptimizingControlPlaneRuntime(
        new Configurations(),
        Collections.singletonMap(TableFormat.ICEBERG, plugin),
        name -> null,
        null,
        null,
        new TaskTimeoutReaper(60_000L, 60_000L),
        ownershipGuard,
        ignored -> true);
  }

  private OptimizingGroupCoordinator group(OptimizingControlPlaneRuntime controlPlane) {
    ResourceGroup resourceGroup = new ResourceGroup.Builder(GROUP_NAME, "local").build();
    return controlPlane.createGroup(
        GROUP_NAME,
        new OptimizingGroupCoordinator.Config(
            1, 1, 3, 0, true, SchedulingPolicy.sorterFor(resourceGroup), () -> 1));
  }

  private OptimizingTask poll(OptimizingGroupCoordinator group, long waitMillis)
      throws InterruptedException {
    return group.pollTask(
        CAPABILITIES,
        optimizerThread.getToken(),
        optimizerThread.getThreadId(),
        TimeUnit.MILLISECONDS.toNanos(waitMillis));
  }

  private void assertClosedBeforePersistence(
      DefaultTableRuntime runtime,
      OptimizingControlPlaneRuntime controlPlane,
      OptimizingGroupCoordinator group)
      throws Exception {
    Assert.assertEquals(OptimizingStatus.IDLE, runtime.getOptimizingStatus());
    Assert.assertEquals(0L, runtime.getProcessId());
    Assert.assertNull(runtime.getOptimizingProcess());
    Assert.assertTrue(group.tasks().isEmpty());
    assertPlanningResourcesReleased(controlPlane);
  }

  private void assertPlanningResourcesReleased(OptimizingControlPlaneRuntime controlPlane)
      throws Exception {
    Assert.assertEquals(1, controlPlane.planning().availableSlots(GROUP_NAME));
    Method budgetAccessor = controlPlane.planning().getClass().getDeclaredMethod("budget");
    budgetAccessor.setAccessible(true);
    PlanningMemoryBudget budget =
        (PlanningMemoryBudget) budgetAccessor.invoke(controlPlane.planning());
    Assert.assertEquals(0L, budget.getUsedBytes());
  }

  private static void await(CountDownLatch latch) {
    try {
      if (!latch.await(TIMEOUT_SECONDS, TimeUnit.SECONDS)) {
        throw new IllegalStateException("Timed out waiting for test latch");
      }
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new IllegalStateException("Interrupted while waiting for test latch", e);
    }
  }

  private static void await(BooleanSupplier condition) throws InterruptedException {
    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(TIMEOUT_SECONDS);
    while (!condition.getAsBoolean() && System.nanoTime() < deadline) {
      Thread.sleep(10L);
    }
    Assert.assertTrue("Timed out waiting for control-plane state", condition.getAsBoolean());
  }

  private static class Gate {
    private final CountDownLatch entered = new CountDownLatch(1);
    private final CountDownLatch release = new CountDownLatch(1);
  }

  private static class PlanningProbe {
    private final IcebergFormatLifecyclePlugin plugin = Mockito.spy(optimizingPlugin());
    private final AtomicInteger plannerCreationCount = new AtomicInteger();
    private volatile Gate nextPlanGate;

    private PlanningProbe() {
      // Static mocks are thread-local. Observe planner creation on the actual planning worker.
      Mockito.doAnswer(
              invocation -> {
                try (MockedStatic<IcebergTableUtil> ignored =
                    Mockito.mockStatic(
                        IcebergTableUtil.class,
                        call -> {
                          Object result = call.callRealMethod();
                          return result instanceof AbstractOptimizingPlanner
                              ? observePlanner((AbstractOptimizingPlanner) result)
                              : result;
                        })) {
                  return invocation.callRealMethod();
                }
              })
          .when(plugin)
          .plan(Mockito.any(ActionPlanContext.class));
    }

    private void blockNextPlan(Gate gate) {
      nextPlanGate = gate;
    }

    private int getPlannerCreationCount() {
      return plannerCreationCount.get();
    }

    private AbstractOptimizingPlanner observePlanner(AbstractOptimizingPlanner planner) {
      plannerCreationCount.incrementAndGet();
      Gate gate = nextPlanGate;
      if (gate == null) {
        return planner;
      }
      nextPlanGate = null;
      AbstractOptimizingPlanner observed = Mockito.spy(planner);
      Mockito.doAnswer(
              invocation -> {
                gate.entered.countDown();
                await(gate.release);
                return invocation.callRealMethod();
              })
          .when(observed)
          .plan();
      return observed;
    }
  }

  private static class Persistency extends PersistentBase {
    private TableProcessMeta process(long processId) {
      return getAs(TableProcessMapper.class, mapper -> mapper.getProcessMeta(processId));
    }

    private long latestProcessId(long tableId) {
      List<TableProcessMeta> processes =
          getAs(TableProcessMapper.class, mapper -> mapper.listProcessMeta(tableId, null, null));
      return processes.stream().mapToLong(TableProcessMeta::getProcessId).max().orElse(0L);
    }
  }
}

/** Shared Hadoop catalog fixture for the planning and commit fences. */
abstract class IcebergEligibilityFixture extends AMSServiceTestBase {
  @Rule public TemporaryFolder warehouse = new TemporaryFolder();

  protected ServerTableIdentifier tableId;
  private UnifiedCatalog catalog;
  private ExternalCatalog external;

  @Before
  public void createIcebergTable() throws IOException {
    BasicCatalogTestHelper helper = new BasicCatalogTestHelper(TableFormat.ICEBERG);
    BasicTableTestHelper table = new BasicTableTestHelper(false, true);
    CatalogMeta meta = helper.buildCatalogMeta(warehouse.newFolder().getPath());
    catalog = helper.buildUnifiedCatalog(meta);
    catalogManager().createCatalog(meta);
    external = (ExternalCatalog) catalogManager().getServerCatalog(meta.getCatalogName());
    catalog.createDatabase(TableTestHelper.TEST_DB_NAME);
    helper
        .buildIcebergCatalog(meta)
        .createTable(
            TableIdentifier.of(TableTestHelper.TEST_DB_NAME, TableTestHelper.TEST_TABLE_NAME),
            table.tableSchema(),
            table.partitionSpec(),
            table.tableProperties());
    tableService().exploreExternalCatalog(external);
    tableId =
        external.getServerTableIdentifier(
            TableTestHelper.TEST_DB_NAME, TableTestHelper.TEST_TABLE_NAME);
    Assert.assertNotNull(tableId);
    // Detach the exact registered instance before creating the planning spy or changing the table.
    DefaultTableRuntime runtime = getDefaultTableRuntime(tableId.getId());
    optimizingService().controlPlane().detach(runtime);
    runtime.publishManagedProcess(null);
    runtime.bindManagedRefresh(() -> {});
    ((DefaultTableRuntimeStore) runtime.store()).setRuntimeHandler(null);
  }

  @After
  public void dropIcebergTable() {
    if (external != null) {
      try {
        if (tableId != null) {
          optimizingService().controlPlane().detach(getDefaultTableRuntime(tableId.getId()));
        }
        catalog.dropTable(TableTestHelper.TEST_DB_NAME, TableTestHelper.TEST_TABLE_NAME, true);
        tableService().exploreExternalCatalog(external);
        catalog.dropDatabase(TableTestHelper.TEST_DB_NAME);
      } finally {
        catalogManager().dropCatalog(external.name());
      }
    }
  }

  protected static IcebergFormatLifecyclePlugin optimizingPlugin() {
    IcebergFormatLifecyclePlugin plugin = new IcebergFormatLifecyclePlugin();
    Map<String, String> properties = new HashMap<>();
    properties.put(IcebergFormatLifecyclePlugin.EXPIRE_SNAPSHOTS_ENABLED_KEY, "false");
    properties.put(IcebergFormatLifecyclePlugin.CLEAN_ORPHAN_FILES_ENABLED_KEY, "false");
    properties.put(IcebergFormatLifecyclePlugin.CLEAN_DANGLING_DELETE_FILES_ENABLED_KEY, "false");
    properties.put(IcebergFormatLifecyclePlugin.EXPIRE_DATA_ENABLED_KEY, "false");
    properties.put(IcebergFormatLifecyclePlugin.AUTO_CREATE_TAGS_ENABLED_KEY, "false");
    properties.put(IcebergFormatLifecyclePlugin.SYNC_HIVE_TABLES_ENABLED_KEY, "false");
    plugin.open(properties);
    return plugin;
  }

  protected void appendData(UnkeyedTable table, int id) {
    ArrayList<Record> records =
        Lists.newArrayList(
            MixedDataTestHelpers.createRecord(
                table.schema(), id, "111", 0L, "2022-01-01T12:00:00"));
    List<DataFile> dataFiles = MixedDataTestHelpers.writeBaseStore(table, 0L, records, false);
    AppendFiles appendFiles = table.newAppend();
    dataFiles.forEach(appendFiles::appendFile);
    appendFiles.commit();
  }
}
