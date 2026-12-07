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

import org.apache.amoro.AmoroTable;
import org.apache.amoro.BasicTableTestHelper;
import org.apache.amoro.TableFormat;
import org.apache.amoro.TableRuntime;
import org.apache.amoro.api.OptimizingTask;
import org.apache.amoro.api.OptimizingTaskResult;
import org.apache.amoro.catalog.BasicCatalogTestHelper;
import org.apache.amoro.config.Configurations;
import org.apache.amoro.controlplane.spi.CapabilityTag;
import org.apache.amoro.exception.OptimizingCommitException;
import org.apache.amoro.formats.iceberg.process.IcebergProcessFactory;
import org.apache.amoro.io.MixedDataTestHelpers;
import org.apache.amoro.metrics.MetricKey;
import org.apache.amoro.metrics.MetricRegistry;
import org.apache.amoro.optimizing.RewriteFilesOutput;
import org.apache.amoro.optimizing.TableOptimizingCommitter;
import org.apache.amoro.process.ProcessStatus;
import org.apache.amoro.process.StagedTaskDescriptor;
import org.apache.amoro.resource.ResourceGroup;
import org.apache.amoro.server.controlplane.dispatch.TaskTimeoutReaper;
import org.apache.amoro.server.controlplane.optimizing.OptimizingControlPlaneRuntime;
import org.apache.amoro.server.controlplane.optimizing.OptimizingGroupCoordinator;
import org.apache.amoro.server.manager.MetricManager;
import org.apache.amoro.server.persistence.PersistentBase;
import org.apache.amoro.server.persistence.mapper.OptimizingProcessMapper;
import org.apache.amoro.server.persistence.mapper.TableProcessMapper;
import org.apache.amoro.server.process.ProcessFactoryRouter;
import org.apache.amoro.server.process.TableProcessMeta;
import org.apache.amoro.server.resource.OptimizerThread;
import org.apache.amoro.server.table.AMSTableTestBase;
import org.apache.amoro.server.table.DefaultTableRuntime;
import org.apache.amoro.server.table.DefaultTableRuntimeStore;
import org.apache.amoro.shade.guava32.com.google.common.collect.Lists;
import org.apache.amoro.table.MixedTable;
import org.apache.amoro.table.TableProperties;
import org.apache.amoro.table.UnkeyedTable;
import org.apache.amoro.utils.SerializationUtil;
import org.apache.iceberg.AppendFiles;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.data.Record;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import java.util.function.Function;

public class TestOptimizingCommitEligibilityFence extends AMSTableTestBase {

  private static final String GROUP_NAME = "commit-eligibility-fence";
  private static final long TIMEOUT_SECONDS = 5L;

  private final ExecutorService raceExecutor = Executors.newFixedThreadPool(2);
  private final Persistency persistency = new Persistency();
  private final FencedIcebergProcessFactory processFactory = new FencedIcebergProcessFactory();
  private final OptimizerThread optimizerThread =
      new OptimizerThread(7, null) {
        @Override
        public String getToken() {
          return "commit-fence";
        }
      };

  public TestOptimizingCommitEligibilityFence() {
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

  @After
  public void shutdownExecutors() {
    processFactory.releaseCommitGate();
    raceExecutor.shutdownNow();
  }

  @Test
  public void configPersistedFirstClosesInsteadOfEnteringCommitting() throws Exception {
    Fixture fixture = runningFixture(false);
    CountDownLatch configAppliedUnderLock = new CountDownLatch(1);
    CountDownLatch releaseConfigCommit = new CountDownLatch(1);
    try {
      Future<?> configUpdate =
          raceExecutor.submit(
              () ->
                  fixture
                      .runtime
                      .store()
                      .begin()
                      .updateTableConfig(
                          config -> {
                            config.put(TableProperties.ENABLE_SELF_OPTIMIZING, "false");
                            configAppliedUnderLock.countDown();
                            await(releaseConfigCommit);
                          })
                      .commit());
      Assert.assertTrue(configAppliedUnderLock.await(TIMEOUT_SECONDS, TimeUnit.SECONDS));

      Future<?> completion =
          raceExecutor.submit(
              () -> {
                Assert.assertTrue(
                    fixture.group.ackTask(
                        optimizerThread.getToken(),
                        optimizerThread.getThreadId(),
                        fixture.task.getTaskId()));
                Assert.assertTrue(
                    fixture.group.completeTask(
                        optimizerThread.getToken(), successfulResult(fixture.task)));
              });
      releaseConfigCommit.countDown();

      configUpdate.get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
      completion.get(TIMEOUT_SECONDS, TimeUnit.SECONDS);

      await(
          () ->
              fixture.runtime.getProcessId() == 0L
                  && fixture.runtime.getOptimizingStatus() == OptimizingStatus.IDLE
                  && persistency.process(fixture.processId).getStatus() == ProcessStatus.CLOSED);
      Assert.assertEquals(ProcessStatus.CLOSED, persistency.process(fixture.processId).getStatus());
      Assert.assertEquals(
          TaskRuntime.Status.SUCCESS, persistency.tasks(fixture.processId).get(0).getStatus());
      Assert.assertEquals(OptimizingStatus.IDLE, fixture.runtime.getOptimizingStatus());
      Assert.assertEquals(0L, fixture.runtime.getProcessId());
    } finally {
      fixture.close();
    }
  }

  @Test
  public void committingPersistedFirstWinsOverLaterConfigDisable() throws Exception {
    Fixture fixture = runningFixture(false);
    EligibilityGate gate = new EligibilityGate();
    EligibilityGate commitGate = new EligibilityGate();
    processFactory.blockNextEligibility(gate);
    processFactory.blockNextCommit(commitGate);
    try {
      Future<?> completion =
          raceExecutor.submit(
              () -> {
                Assert.assertTrue(
                    fixture.group.ackTask(
                        optimizerThread.getToken(),
                        optimizerThread.getThreadId(),
                        fixture.task.getTaskId()));
                Assert.assertTrue(
                    fixture.group.completeTask(
                        optimizerThread.getToken(), successfulResult(fixture.task)));
              });
      Assert.assertTrue(gate.entered.await(TIMEOUT_SECONDS, TimeUnit.SECONDS));

      CountDownLatch configApplied = new CountDownLatch(1);
      Future<?> configUpdate =
          raceExecutor.submit(
              () ->
                  fixture
                      .runtime
                      .store()
                      .begin()
                      .updateTableConfig(
                          config -> {
                            config.put(TableProperties.ENABLE_SELF_OPTIMIZING, "false");
                            configApplied.countDown();
                          })
                      .commit());
      Assert.assertFalse(configApplied.await(200L, TimeUnit.MILLISECONDS));
      gate.release.countDown();

      completion.get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
      configUpdate.get(TIMEOUT_SECONDS, TimeUnit.SECONDS);

      Assert.assertEquals(OptimizingStatus.COMMITTING, fixture.runtime.getOptimizingStatus());
      Assert.assertEquals(fixture.processId, fixture.runtime.getProcessId());
      Assert.assertEquals(
          ProcessStatus.RUNNING, persistency.process(fixture.processId).getStatus());
      Assert.assertFalse(fixture.runtime.getOptimizingConfig().isEnabled());
    } finally {
      commitGate.release.countDown();
      fixture.close();
    }
  }

  @Test
  public void partialCommitUsesTheSameEligibilityFence() throws Exception {
    Fixture fixture = runningFixture(true);
    try {
      fixture
          .runtime
          .store()
          .begin()
          .updateTableConfig(config -> config.put(TableProperties.ENABLE_SELF_OPTIMIZING, "false"))
          .commit();

      fixture.runtime.getOptimizingProcess().close(true);
      await(
          () ->
              fixture.runtime.getProcessId() == 0L
                  && fixture.runtime.getOptimizingStatus() == OptimizingStatus.IDLE
                  && persistency.process(fixture.processId).getStatus() == ProcessStatus.CLOSED);

      Assert.assertEquals(ProcessStatus.CLOSED, persistency.process(fixture.processId).getStatus());
      Assert.assertEquals(
          TaskRuntime.Status.CANCELED, persistency.tasks(fixture.processId).get(0).getStatus());
      Assert.assertEquals(OptimizingStatus.IDLE, fixture.runtime.getOptimizingStatus());
      Assert.assertEquals(0L, fixture.runtime.getProcessId());
    } finally {
      fixture.close();
    }
  }

  @Test
  public void ownershipLostCannotEnterCommitting() throws Exception {
    assertOwnershipCannotEnterCommitting(OptimizingOwnership.NOT_OWNED);
  }

  @Test
  public void ownershipUnknownCannotEnterCommitting() throws Exception {
    assertOwnershipCannotEnterCommitting(OptimizingOwnership.UNKNOWN);
  }

  @Test
  public void ownershipRecoveryRetriesEnteringCommittingOnConfigReconciliation() throws Exception {
    AtomicReference<OptimizingOwnership> ownership =
        new AtomicReference<>(OptimizingOwnership.OWNED);
    Fixture fixture = runningFixture(false, ignored -> ownership.get());
    EligibilityGate commitGate = new EligibilityGate();
    processFactory.blockNextCommit(commitGate);
    try {
      ownership.set(OptimizingOwnership.UNKNOWN);

      Assert.assertTrue(
          fixture.group.ackTask(
              optimizerThread.getToken(), optimizerThread.getThreadId(), fixture.task.getTaskId()));
      Assert.assertTrue(
          fixture.group.completeTask(optimizerThread.getToken(), successfulResult(fixture.task)));

      Assert.assertEquals(
          ProcessStatus.RUNNING, persistency.process(fixture.processId).getStatus());
      Assert.assertEquals(
          TaskRuntime.Status.SUCCESS, persistency.tasks(fixture.processId).get(0).getStatus());
      Assert.assertNotEquals(OptimizingStatus.COMMITTING, fixture.runtime.getOptimizingStatus());

      ownership.set(OptimizingOwnership.OWNED);
      fixture.controlPlane.attachAndRecover(fixture.runtime, fixture.group);
      fixture.controlPlane.refreshConfiguration(fixture.runtime);
      await(() -> fixture.runtime.getOptimizingStatus() == OptimizingStatus.COMMITTING);

      Assert.assertEquals(OptimizingStatus.COMMITTING, fixture.runtime.getOptimizingStatus());
      Assert.assertEquals(fixture.processId, fixture.runtime.getProcessId());
      Assert.assertEquals(
          ProcessStatus.RUNNING, persistency.process(fixture.processId).getStatus());
    } finally {
      commitGate.release.countDown();
      fixture.close();
    }
  }

  private void assertOwnershipCannotEnterCommitting(OptimizingOwnership deniedOwnership)
      throws Exception {
    AtomicReference<OptimizingOwnership> ownership =
        new AtomicReference<>(OptimizingOwnership.OWNED);
    Fixture fixture = runningFixture(false, ignored -> ownership.get());
    try {
      ownership.set(deniedOwnership);

      Assert.assertTrue(
          fixture.group.ackTask(
              optimizerThread.getToken(), optimizerThread.getThreadId(), fixture.task.getTaskId()));
      Assert.assertTrue(
          fixture.group.completeTask(optimizerThread.getToken(), successfulResult(fixture.task)));

      Assert.assertEquals(
          ProcessStatus.RUNNING, persistency.process(fixture.processId).getStatus());
      Assert.assertEquals(
          TaskRuntime.Status.SUCCESS, persistency.tasks(fixture.processId).get(0).getStatus());
      Assert.assertNotEquals(OptimizingStatus.COMMITTING, fixture.runtime.getOptimizingStatus());
      Assert.assertEquals(fixture.processId, fixture.runtime.getProcessId());
    } finally {
      fixture.close();
    }
  }

  private Fixture runningFixture(boolean allowPartialCommit) throws Exception {
    return runningFixture(allowPartialCommit, ignored -> OptimizingOwnership.OWNED);
  }

  private Fixture runningFixture(
      boolean allowPartialCommit, Function<DefaultTableRuntime, OptimizingOwnership> ownershipGuard)
      throws Exception {
    DefaultTableRuntime runtime = runtimeWithProcessInput(allowPartialCommit);
    OptimizingControlPlaneRuntime controlPlane =
        new OptimizingControlPlaneRuntime(
            new Configurations(),
            new ProcessFactoryRouter(Collections.singletonList(processFactory)),
            r -> ownershipGuard.apply(r) == OptimizingOwnership.OWNED,
            new TaskTimeoutReaper(60_000L, 60_000L));
    ResourceGroup resourceGroup = new ResourceGroup.Builder(GROUP_NAME, "local").build();
    OptimizingGroupCoordinator group =
        controlPlane.createGroup(
            GROUP_NAME,
            new OptimizingGroupCoordinator.Config(
                1, 1, 3, 0, true, SchedulingPolicy.sorterFor(resourceGroup), () -> 1));
    controlPlane.attachAndRecover(runtime, group);
    OptimizingTask task =
        group.pollTask(
            Collections.singleton(CapabilityTag.CPU_GENERAL),
            optimizerThread.getToken(),
            optimizerThread.getThreadId(),
            TimeUnit.SECONDS.toNanos(TIMEOUT_SECONDS));
    Assert.assertNotNull(task);
    long processId = runtime.getProcessId();
    Assert.assertTrue(processId > 0L);
    return new Fixture(runtime, controlPlane, group, task, processId);
  }

  private DefaultTableRuntime runtimeWithProcessInput(boolean allowPartialCommit) {
    MixedTable mixedTable =
        (MixedTable) tableService().loadTable(serverTableIdentifier()).originalTable();
    mixedTable
        .updateProperties()
        .set(TableProperties.SELF_OPTIMIZING_GROUP, GROUP_NAME)
        .set(TableProperties.SELF_OPTIMIZING_MIN_PLAN_INTERVAL, "10")
        .set(TableProperties.SELF_OPTIMIZING_MINOR_TRIGGER_INTERVAL, "10")
        .set(
            TableProperties.SELF_OPTIMIZING_ALLOW_PARTIAL_COMMIT,
            Boolean.toString(allowPartialCommit))
        .commit();
    appendData(mixedTable.asUnkeyedTable(), 1);
    appendData(mixedTable.asUnkeyedTable(), 2);
    DefaultTableRuntime runtime = getDefaultTableRuntime(serverTableIdentifier().getId());
    optimizingService().controlPlane().detach(runtime);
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

  private OptimizingTaskResult successfulResult(OptimizingTask task) {
    return new OptimizingTaskResult(task.getTaskId(), optimizerThread.getThreadId())
        .setSummary(task.getProperties())
        .setTaskOutput(SerializationUtil.simpleSerialize(new RewriteFilesOutput(null, null, null)));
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
    Assert.assertTrue("Timed out waiting for control-plane condition", condition.getAsBoolean());
  }

  private static class EligibilityGate {
    private final CountDownLatch entered = new CountDownLatch(1);
    private final CountDownLatch release = new CountDownLatch(1);
  }

  private static class FencedIcebergProcessFactory extends IcebergProcessFactory {
    private volatile EligibilityGate nextGate;
    private volatile EligibilityGate nextCommitGate;

    private void blockNextEligibility(EligibilityGate gate) {
      this.nextGate = gate;
    }

    private void blockNextCommit(EligibilityGate gate) {
      this.nextCommitGate = gate;
    }

    private void releaseCommitGate() {
      EligibilityGate gate = nextCommitGate;
      nextCommitGate = null;
      if (gate != null) {
        gate.release.countDown();
      }
    }

    @Override
    public boolean isOptimizingEligible(TableRuntime tableRuntime) {
      EligibilityGate gate = nextGate;
      if (gate != null) {
        nextGate = null;
        gate.entered.countDown();
        await(gate.release);
      }
      return true;
    }

    @Override
    public TableOptimizingCommitter createCommitter(
        AmoroTable<?> table,
        long targetSnapshotId,
        long targetChangeSnapshotId,
        Collection<? extends StagedTaskDescriptor<?, ?, ?>> tasks,
        Map<String, Long> fromSequence,
        Map<String, Long> toSequence) {
      return createCommitter(
          table,
          targetSnapshotId,
          targetChangeSnapshotId,
          tasks,
          fromSequence,
          toSequence,
          0L,
          null);
    }

    @Override
    public TableOptimizingCommitter createCommitter(
        AmoroTable<?> table,
        long targetSnapshotId,
        long targetChangeSnapshotId,
        Collection<? extends StagedTaskDescriptor<?, ?, ?>> tasks,
        Map<String, Long> fromSequence,
        Map<String, Long> toSequence,
        long processId,
        String commitToken) {
      TableOptimizingCommitter delegate =
          super.createCommitter(
              table,
              targetSnapshotId,
              targetChangeSnapshotId,
              tasks,
              fromSequence,
              toSequence,
              processId,
              commitToken);
      EligibilityGate gate = nextCommitGate;
      if (gate == null) {
        return delegate;
      }
      nextCommitGate = null;
      return new TableOptimizingCommitter() {
        @Override
        public void commit() throws OptimizingCommitException {
          commit(CommitMode.NORMAL);
        }

        @Override
        public void commit(CommitMode mode) throws OptimizingCommitException {
          gate.entered.countDown();
          await(gate.release);
          delegate.commit(mode);
        }
      };
    }
  }

  private static class Fixture implements AutoCloseable {
    private final DefaultTableRuntime runtime;
    private final OptimizingControlPlaneRuntime controlPlane;
    private final OptimizingGroupCoordinator group;
    private final OptimizingTask task;
    private final long processId;

    private Fixture(
        DefaultTableRuntime runtime,
        OptimizingControlPlaneRuntime controlPlane,
        OptimizingGroupCoordinator group,
        OptimizingTask task,
        long processId) {
      this.runtime = runtime;
      this.controlPlane = controlPlane;
      this.group = group;
      this.task = task;
      this.processId = processId;
    }

    @Override
    public void close() {
      controlPlane.close();
      group.close();
    }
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
  }
}
