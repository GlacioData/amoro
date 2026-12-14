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
import org.apache.amoro.ServerTableIdentifier;
import org.apache.amoro.TableFormat;
import org.apache.amoro.TableRuntime;
import org.apache.amoro.TableSnapshot;
import org.apache.amoro.api.OptimizingTask;
import org.apache.amoro.api.OptimizingTaskResult;
import org.apache.amoro.config.Configurations;
import org.apache.amoro.controlplane.spi.ActionCommitContext;
import org.apache.amoro.controlplane.spi.ActionConflictPolicy;
import org.apache.amoro.controlplane.spi.ActionDescriptor;
import org.apache.amoro.controlplane.spi.ActionEvalContext;
import org.apache.amoro.controlplane.spi.ActionPlanContext;
import org.apache.amoro.controlplane.spi.ActionUrgency;
import org.apache.amoro.controlplane.spi.CapabilityTag;
import org.apache.amoro.controlplane.spi.CommitPublicationProbe;
import org.apache.amoro.controlplane.spi.FormatLifecyclePlugin;
import org.apache.amoro.controlplane.spi.TableActionClass;
import org.apache.amoro.controlplane.spi.TableActionEvaluation;
import org.apache.amoro.controlplane.spi.TableActionPlan;
import org.apache.amoro.controlplane.spi.TableVersionStamp;
import org.apache.amoro.formats.paimon.controlplane.PaimonFormatLifecyclePlugin;
import org.apache.amoro.formats.paimon.optimizing.PaimonCompactionExecutorFactory;
import org.apache.amoro.formats.paimon.optimizing.PaimonCompactionInput;
import org.apache.amoro.formats.paimon.optimizing.PaimonCompactionOutput;
import org.apache.amoro.formats.paimon.optimizing.PaimonCompactionTask;
import org.apache.amoro.formats.paimon.optimizing.PaimonOptimizingEligibility;
import org.apache.amoro.metrics.MetricKey;
import org.apache.amoro.metrics.MetricRegistry;
import org.apache.amoro.optimizing.OptimizingPlanResult;
import org.apache.amoro.optimizing.OptimizingType;
import org.apache.amoro.optimizing.TableOptimizingCommitter;
import org.apache.amoro.optimizing.TaskProperties;
import org.apache.amoro.process.ProcessStatus;
import org.apache.amoro.process.StagedTaskDescriptor;
import org.apache.amoro.resource.ResourceGroup;
import org.apache.amoro.server.controlplane.ControlPlaneDerbyFixture;
import org.apache.amoro.server.controlplane.dispatch.TaskTimeoutReaper;
import org.apache.amoro.server.controlplane.optimizing.OptimizingControlPlaneRuntime;
import org.apache.amoro.server.controlplane.optimizing.OptimizingGroupCoordinator;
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
import org.apache.amoro.server.table.DefaultTableRuntime;
import org.apache.amoro.server.table.DefaultTableRuntimeFactory;
import org.apache.amoro.server.table.DefaultTableRuntimeStore;
import org.apache.amoro.table.StateKey;
import org.apache.amoro.table.TableRuntimeFactory.TableRuntimeCreator;
import org.apache.amoro.utils.SerializationUtil;
import org.apache.amoro.utils.SnowflakeIdGenerator;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;
import org.mockito.Mockito;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Supplier;

public class TestPaimonIneligibleProcessRecovery {

  private static final String GROUP_NAME = "paimon-ineligible-recovery";
  private static final long MAX_POLLING_TIME = 5000L;
  private static final long TIMEOUT_SECONDS = 5L;
  private static final Set<CapabilityTag> CAPABILITIES =
      Collections.singleton(CapabilityTag.CPU_GENERAL);

  private final Persistency persistency = new Persistency();
  private final OptimizerThread optimizerThread =
      new OptimizerThread(19, null) {
        @Override
        public String getToken() {
          return "orphan-token";
        }
      };

  private DefaultTableRuntime paimonRuntime;

  @Before
  public void createPaimonRuntime() {
    ControlPlaneDerbyFixture derby = new ControlPlaneDerbyFixture();
    ServerTableIdentifier id =
        derby.createTable(
            "paimon-" + SnowflakeIdGenerator.INSTANCE.generateId(), TableFormat.PAIMON, 0L);
    TableRuntimeMeta meta =
        derby.read(TableRuntimeMapper.class, mapper -> mapper.selectRuntime(id.getId()));
    AmoroTable<?> table = derby.table(id);
    Mockito.when(table.format()).thenReturn(TableFormat.PAIMON);
    TableSnapshot snapshot = Mockito.mock(TableSnapshot.class);
    Mockito.when(snapshot.id()).thenReturn("1");
    Mockito.when(snapshot.commitTime()).thenReturn(1L);
    Mockito.when(table.currentSnapshot()).thenReturn(snapshot);
    Mockito.when(table.refreshOptimizingState(Mockito.any())).thenCallRealMethod();
    DefaultTableRuntimeFactory factory = new DefaultTableRuntimeFactory();
    factory.initializeLifecyclePlugins(Collections.singletonList(newPaimonPlugin()));
    factory.withTableLoader(ignored -> table);
    TableRuntimeCreator creator = factory.accept(id, meta.getTableConfig()).get();
    DefaultTableRuntimeStore store =
        new DefaultTableRuntimeStore(
            id, meta, creator.requiredStateKeys(), Collections.emptyList());
    paimonRuntime = (DefaultTableRuntime) creator.create(store);
    store.setTableRuntime(paimonRuntime);
    paimonRuntime.refresh(table);
  }

  @AfterClass
  public static void clearDatabase() {
    ControlPlaneDerbyFixture.clearAll();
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
  public void releaseGates() {
    GatedPaimonPlugin.releaseAll();
  }

  @Test
  public void startupClosesOwnedIneligibleProcessAndPreservesSuccessfulTask() {
    Incident incident = createIncidentWithSuccessAndPlannedTasks();
    makePaimonIneligible(incident.runtime);

    try (OptimizingControlPlaneRuntime controlPlane = controlPlane(paimonPluginRegistry())) {
      OptimizingGroupCoordinator group = group(controlPlane);
      controlPlane.attachAndRecover(incident.runtime, group);

      TableProcessMeta process = persistency.process(incident.processId);
      List<OptimizingTaskMeta> tasks = persistency.tasks(incident.processId);
      Assert.assertEquals(ProcessStatus.CLOSED, process.getStatus());
      Assert.assertEquals(1, countTasks(tasks, TaskRuntime.Status.SUCCESS));
      Assert.assertTrue(countTasks(tasks, TaskRuntime.Status.CANCELED) >= 1);
      OptimizingTaskMeta successful =
          tasks.stream()
              .filter(task -> task.getStatus() == TaskRuntime.Status.SUCCESS)
              .findFirst()
              .orElseThrow(AssertionError::new);
      Assert.assertNull(successful.getOptimizerToken());
      Assert.assertEquals(-1, successful.getThreadId());
      Assert.assertEquals(0L, incident.runtime.getProcessId());
      Assert.assertEquals(OptimizingStatus.IDLE, incident.runtime.getOptimizingStatus());
      Assert.assertNull(incident.runtime.getOptimizingProcess());
      Assert.assertTrue(group.tasks().isEmpty());
    }

    try (OptimizingControlPlaneRuntime repeated = controlPlane(paimonPluginRegistry())) {
      OptimizingGroupCoordinator group = group(repeated);
      repeated.attachAndRecover(incident.runtime, group);
      Assert.assertEquals(
          ProcessStatus.CLOSED, persistency.process(incident.processId).getStatus());
      Assert.assertEquals(0L, incident.runtime.getProcessId());
      Assert.assertTrue(group.tasks().isEmpty());
    }
  }

  @Test
  public void startupKeepsIneligiblePaimonProcessAlreadyCommitting() throws Exception {
    DefaultTableRuntime runtime = createCommittingProcess();
    long processId = persistency.lifecycleProcessId(runtime.getTableIdentifier().getId());
    Assert.assertTrue(processId > 0L);
    makePaimonIneligible(runtime);

    CountDownLatch commitBlocked = new CountDownLatch(1);
    CountDownLatch releaseCommit = new CountDownLatch(1);
    AtomicReference<OptimizingOwnership> ownership =
        new AtomicReference<>(OptimizingOwnership.OWNED);
    GatedPaimonPlugin plugin = new GatedPaimonPlugin(commitBlocked, releaseCommit);
    try (OptimizingControlPlaneRuntime controlPlane =
        controlPlane(
            Collections.singletonMap(TableFormat.PAIMON, plugin), ignored -> ownership.get())) {
      try {
        OptimizingGroupCoordinator group = group(controlPlane);
        controlPlane.attachAndRecover(runtime, group);
        Assert.assertTrue(commitBlocked.await(TIMEOUT_SECONDS, TimeUnit.SECONDS));

        Assert.assertEquals(ProcessStatus.RUNNING, persistency.process(processId).getStatus());
        Assert.assertEquals(OptimizingStatus.COMMITTING, runtime.getOptimizingStatus());
        Assert.assertEquals(processId, runtime.getProcessId());
        Assert.assertNotNull(runtime.getOptimizingProcess());
        Assert.assertEquals(ProcessStatus.RUNNING, runtime.getOptimizingProcess().getStatus());
        ownership.set(OptimizingOwnership.NOT_OWNED);
      } finally {
        releaseCommit.countDown();
      }
    }
  }

  @Test
  public void startupDoesNotCloseWhenOwnershipIsUnknown() {
    Incident incident = createIncidentWithSuccessAndPlannedTasks();
    makePaimonIneligible(incident.runtime);

    try (OptimizingControlPlaneRuntime controlPlane =
        controlPlane(paimonPluginRegistry(), ignored -> OptimizingOwnership.UNKNOWN)) {
      OptimizingGroupCoordinator group = group(controlPlane);
      controlPlane.attachAndRecover(incident.runtime, group);

      Assert.assertEquals(
          ProcessStatus.RUNNING, persistency.process(incident.processId).getStatus());
      Assert.assertEquals(
          incident.processId,
          persistency.lifecycleProcessId(incident.runtime.getTableIdentifier().getId()));
      Assert.assertFalse(
          persistency.tasks(incident.processId).stream()
              .anyMatch(task -> task.getStatus() == TaskRuntime.Status.CANCELED));
    }
  }

  @Test
  public void startupDoesNotCloseWhenEligibilityCannotBeEvaluated() {
    Incident incident = createIncidentWithSuccessAndPlannedTasks();
    FormatLifecyclePlugin failingPlugin = Mockito.spy(newPaimonPlugin());
    Mockito.doThrow(new IllegalStateException("eligibility unavailable"))
        .when(failingPlugin)
        .isOptimizingEligible(incident.runtime);

    try (OptimizingControlPlaneRuntime controlPlane =
        controlPlane(
            Collections.singletonMap(TableFormat.PAIMON, failingPlugin),
            ignored -> OptimizingOwnership.OWNED)) {
      OptimizingGroupCoordinator group = group(controlPlane);
      controlPlane.attachAndRecover(incident.runtime, group);

      Assert.assertEquals(
          ProcessStatus.RUNNING, persistency.process(incident.processId).getStatus());
      Assert.assertEquals(incident.processId, incident.runtime.getProcessId());
      Assert.assertFalse(
          persistency.tasks(incident.processId).stream()
              .anyMatch(task -> task.getStatus() == TaskRuntime.Status.CANCELED));
    }
  }

  @Test
  public void startupNormalizesIneligiblePlanningTableWithoutProcess() {
    DefaultTableRuntime runtime = paimonRuntime;
    runtime
        .store()
        .begin()
        .updateStatusCode(ignored -> OptimizingStatus.PLANNING.getCode())
        .updateGroup(ignored -> GROUP_NAME)
        .updateTableConfig(
            config -> {
              config.put("write-only", "true");
              config.remove(PaimonOptimizingEligibility.SELF_OPTIMIZING_ENABLED);
            })
        .commit();
    Assert.assertEquals(0L, runtime.getProcessId());

    try (OptimizingControlPlaneRuntime controlPlane = controlPlane(paimonPluginRegistry())) {
      OptimizingGroupCoordinator group = group(controlPlane);
      controlPlane.attachAndRecover(runtime, group);

      Assert.assertEquals(OptimizingStatus.IDLE, runtime.getOptimizingStatus());
      Assert.assertEquals(0L, runtime.getProcessId());
    }
  }

  @Test
  public void liveConfigReconciliationClosesForEveryPaimonEligibilityRevocation() throws Exception {
    assertLiveConfigRevocationCloses(
        config -> config.remove(PaimonOptimizingEligibility.SELF_OPTIMIZING_ENABLED));
    assertLiveConfigRevocationCloses(config -> config.remove("write-only"));
    assertLiveConfigRevocationCloses(config -> config.put("write-only", "false"));
    assertLiveConfigRevocationCloses(
        config -> config.put(PaimonOptimizingEligibility.SELF_OPTIMIZING_ENABLED, "false"));
  }

  @Test
  public void liveConfigReconciliationKeepsProcessAlreadyCommitting() throws Exception {
    CountDownLatch commitBlocked = new CountDownLatch(1);
    CountDownLatch releaseCommit = new CountDownLatch(1);
    AtomicReference<OptimizingOwnership> ownership =
        new AtomicReference<>(OptimizingOwnership.OWNED);
    LiveIncident incident =
        createLiveCommittingProcess(commitBlocked, releaseCommit, ignored -> ownership.get());
    try {
      Assert.assertTrue(commitBlocked.await(TIMEOUT_SECONDS, TimeUnit.SECONDS));
      updateConfig(
          incident.runtime,
          config -> config.remove(PaimonOptimizingEligibility.SELF_OPTIMIZING_ENABLED));

      incident.controlPlane.refreshConfiguration(incident.runtime);
      incident.controlPlane.settlePreviousConfiguration(incident.runtime, incident.group);

      Assert.assertEquals(
          ProcessStatus.RUNNING, persistency.process(incident.processId).getStatus());
      Assert.assertEquals(OptimizingStatus.COMMITTING, incident.runtime.getOptimizingStatus());
      Assert.assertEquals(incident.processId, incident.runtime.getProcessId());
    } finally {
      ownership.set(OptimizingOwnership.NOT_OWNED);
      releaseCommit.countDown();
      incident.close();
    }
  }

  @Test
  public void liveConfigReconciliationDoesNotCloseWhenOwnershipIsUnknown() throws Exception {
    AtomicReference<OptimizingOwnership> ownership =
        new AtomicReference<>(OptimizingOwnership.OWNED);
    LiveIncident incident = createLiveIncident(ignored -> ownership.get());
    try {
      updateConfig(
          incident.runtime,
          config -> config.remove(PaimonOptimizingEligibility.SELF_OPTIMIZING_ENABLED));
      ownership.set(OptimizingOwnership.UNKNOWN);

      incident.controlPlane.refreshConfiguration(incident.runtime);
      incident.controlPlane.settlePreviousConfiguration(incident.runtime, incident.group);

      Assert.assertEquals(
          ProcessStatus.RUNNING, persistency.process(incident.processId).getStatus());
      Assert.assertEquals(
          incident.processId,
          persistency.lifecycleProcessId(incident.runtime.getTableIdentifier().getId()));
    } finally {
      incident.close();
    }
  }

  @Test
  public void liveConfigReconciliationDoesNotCloseWhenEligibilityIsUnknown() throws Exception {
    PlannedPaimonProcess planned = plannedPaimonProcess();
    FormatLifecyclePlugin plugin = sourcePlugin(planned);
    try (OptimizingControlPlaneRuntime controlPlane =
        controlPlane(
            Collections.singletonMap(TableFormat.PAIMON, plugin),
            ignored -> OptimizingOwnership.OWNED)) {
      OptimizingGroupCoordinator group = group(controlPlane);
      controlPlane.attachAndRecover(planned.runtime, group);
      planned.runtime.requestManagedEvaluation();
      OptimizingTask task = poll(group, MAX_POLLING_TIME);
      Assert.assertNotNull(task);
      long processId = planned.runtime.getProcessId();
      Mockito.doThrow(new IllegalStateException("eligibility unavailable"))
          .when(plugin)
          .isOptimizingEligible(planned.runtime);

      controlPlane.refreshConfiguration(planned.runtime);
      controlPlane.settlePreviousConfiguration(planned.runtime, group);

      Assert.assertEquals(ProcessStatus.RUNNING, persistency.process(processId).getStatus());
      Assert.assertEquals(processId, planned.runtime.getProcessId());
    }
  }

  @Test
  public void repeatedRecoveryReconcilesAlreadyAttachedProcess() throws Exception {
    LiveIncident incident = createLiveIncident(ignored -> OptimizingOwnership.OWNED);
    try {
      makePaimonIneligible(incident.runtime);

      incident.controlPlane.attachAndRecover(incident.runtime, incident.group);
      await(
          () ->
              incident.runtime.getProcessId() == 0L
                  && incident.runtime.getOptimizingStatus() == OptimizingStatus.IDLE
                  && persistency.process(incident.processId).getStatus() == ProcessStatus.CLOSED);

      Assert.assertEquals(
          ProcessStatus.CLOSED, persistency.process(incident.processId).getStatus());
      Assert.assertEquals(0L, incident.runtime.getProcessId());
      Assert.assertEquals(OptimizingStatus.IDLE, incident.runtime.getOptimizingStatus());
      Assert.assertNull(incident.runtime.getOptimizingProcess());
    } finally {
      incident.close();
    }
  }

  @Test
  public void ownershipHandoffDetachesOldOwnerAndNewOwnerClosesSameProcess() {
    AtomicReference<OptimizingOwnership> ownership =
        new AtomicReference<>(OptimizingOwnership.OWNED);
    LiveIncident incident = createLiveIncident(ignored -> ownership.get());
    try {
      makePaimonIneligible(incident.runtime);

      ownership.set(OptimizingOwnership.NOT_OWNED);
      incident.controlPlane.detach(incident.runtime);

      Assert.assertEquals(
          ProcessStatus.RUNNING, persistency.process(incident.processId).getStatus());
      Assert.assertEquals(
          incident.processId,
          persistency.lifecycleProcessId(incident.runtime.getTableIdentifier().getId()));
      Assert.assertNull(incident.runtime.getOptimizingProcess());
      Assert.assertTrue(incident.group.tasks().isEmpty());
    } finally {
      incident.close();
    }

    ownership.set(OptimizingOwnership.OWNED);
    try (OptimizingControlPlaneRuntime newOwner = controlPlane(paimonPluginRegistry())) {
      OptimizingGroupCoordinator newGroup = group(newOwner);
      newOwner.attachAndRecover(incident.runtime, newGroup);

      Assert.assertEquals(
          ProcessStatus.CLOSED, persistency.process(incident.processId).getStatus());
      Assert.assertEquals(0L, incident.runtime.getProcessId());
      Assert.assertEquals(OptimizingStatus.IDLE, incident.runtime.getOptimizingStatus());
      Assert.assertNull(incident.runtime.getOptimizingProcess());
    }
  }

  private void assertLiveConfigRevocationCloses(Consumer<Map<String, String>> revocation)
      throws Exception {
    LiveIncident incident = createLiveIncident(ignored -> OptimizingOwnership.OWNED);
    try {
      updateConfig(incident.runtime, revocation);

      incident.controlPlane.refreshConfiguration(incident.runtime);
      incident.controlPlane.settlePreviousConfiguration(incident.runtime, incident.group);
      await(
          () ->
              incident.runtime.getProcessId() == 0L
                  && incident.runtime.getOptimizingStatus() == OptimizingStatus.IDLE
                  && persistency.process(incident.processId).getStatus() == ProcessStatus.CLOSED);

      Assert.assertEquals(
          ProcessStatus.CLOSED, persistency.process(incident.processId).getStatus());
      Assert.assertTrue(
          persistency.tasks(incident.processId).stream()
              .allMatch(task -> task.getStatus() == TaskRuntime.Status.CANCELED));
      Assert.assertEquals(OptimizingStatus.IDLE, incident.runtime.getOptimizingStatus());
      Assert.assertEquals(0L, incident.runtime.getProcessId());
      Assert.assertTrue(incident.group.tasks().isEmpty());
    } finally {
      incident.close();
    }
  }

  private LiveIncident createLiveIncident(
      Function<DefaultTableRuntime, OptimizingOwnership> ownershipGuard) {
    PlannedPaimonProcess planned = plannedPaimonProcess();
    OptimizingControlPlaneRuntime controlPlane =
        controlPlane(
            Collections.singletonMap(TableFormat.PAIMON, sourcePlugin(planned)), ownershipGuard);
    OptimizingGroupCoordinator group = group(controlPlane);
    controlPlane.attachAndRecover(planned.runtime, group);
    planned.runtime.requestManagedEvaluation();
    OptimizingTask task = poll(group, MAX_POLLING_TIME);
    Assert.assertNotNull(task);
    long processId = planned.runtime.getProcessId();
    Assert.assertTrue(processId > 0L);
    return new LiveIncident(planned.runtime, controlPlane, group, processId);
  }

  private LiveIncident createLiveCommittingProcess(
      CountDownLatch commitBlocked,
      CountDownLatch releaseCommit,
      Function<DefaultTableRuntime, OptimizingOwnership> ownershipGuard)
      throws Exception {
    PlannedPaimonProcess planned = plannedPaimonProcess();
    FormatLifecyclePlugin plugin = sourcePlugin(planned, commitBlocked, releaseCommit);
    OptimizingControlPlaneRuntime controlPlane =
        controlPlane(Collections.singletonMap(TableFormat.PAIMON, plugin), ownershipGuard);
    OptimizingGroupCoordinator group = group(controlPlane);
    controlPlane.attachAndRecover(planned.runtime, group);
    planned.runtime.requestManagedEvaluation();
    for (int i = 0; i < planned.tasks.size(); i++) {
      OptimizingTask task = poll(group, MAX_POLLING_TIME);
      Assert.assertNotNull(task);
      Assert.assertTrue(
          group.ackTask(
              optimizerThread.getToken(), optimizerThread.getThreadId(), task.getTaskId()));
      Assert.assertTrue(group.completeTask(optimizerThread.getToken(), successfulResult(task)));
    }
    await(() -> planned.runtime.getOptimizingStatus() == OptimizingStatus.COMMITTING);
    Assert.assertEquals(OptimizingStatus.COMMITTING, planned.runtime.getOptimizingStatus());
    return new LiveIncident(planned.runtime, controlPlane, group, planned.runtime.getProcessId());
  }

  private void updateConfig(
      DefaultTableRuntime runtime, Consumer<Map<String, String>> configUpdater) {
    runtime.store().begin().updateTableConfig(configUpdater).commit();
  }

  private Incident createIncidentWithSuccessAndPlannedTasks() {
    PlannedPaimonProcess planned = plannedPaimonProcess();
    DefaultTableRuntime runtime = planned.runtime;
    try (OptimizingControlPlaneRuntime controlPlane =
        controlPlane(
            Collections.singletonMap(TableFormat.PAIMON, sourcePlugin(planned)),
            ignored -> OptimizingOwnership.OWNED)) {
      OptimizingGroupCoordinator group = group(controlPlane);
      controlPlane.attachAndRecover(runtime, group);
      runtime.requestManagedEvaluation();
      OptimizingTask successfulTask = poll(group, MAX_POLLING_TIME);
      Assert.assertNotNull(successfulTask);
      Assert.assertTrue(
          group.ackTask(
              optimizerThread.getToken(),
              optimizerThread.getThreadId(),
              successfulTask.getTaskId()));
      Assert.assertTrue(
          group.completeTask(optimizerThread.getToken(), successfulResult(successfulTask)));
      long processId = runtime.getProcessId();
      Assert.assertTrue(processId > 0L);
      List<OptimizingTaskMeta> tasks = persistency.tasks(processId);
      Assert.assertEquals(1, countTasks(tasks, TaskRuntime.Status.SUCCESS));
      Assert.assertTrue(
          "Fixture must retain at least one PLANNED task",
          countTasks(tasks, TaskRuntime.Status.PLANNED) >= 1);
      Assert.assertEquals(ProcessStatus.RUNNING, persistency.process(processId).getStatus());
      return new Incident(runtime, processId);
    }
  }

  private DefaultTableRuntime createCommittingProcess() throws Exception {
    CountDownLatch commitBlocked = new CountDownLatch(1);
    CountDownLatch releaseCommit = new CountDownLatch(1);
    AtomicReference<OptimizingOwnership> ownership =
        new AtomicReference<>(OptimizingOwnership.OWNED);
    LiveIncident live =
        createLiveCommittingProcess(commitBlocked, releaseCommit, ignored -> ownership.get());
    try {
      Assert.assertTrue(commitBlocked.await(TIMEOUT_SECONDS, TimeUnit.SECONDS));
      DefaultTableRuntime runtime = live.runtime;
      long processId = runtime.getProcessId();
      // Lose ownership before releasing pre-commit creation so COMMITTING + RUNNING stay persisted.
      ownership.set(OptimizingOwnership.NOT_OWNED);
      releaseCommit.countDown();
      live.controlPlane.close();
      live.group.close();
      Assert.assertEquals(ProcessStatus.RUNNING, persistency.process(processId).getStatus());
      return runtime;
    } finally {
      releaseCommit.countDown();
    }
  }

  private PlannedPaimonProcess plannedPaimonProcess() {
    long processId = SnowflakeIdGenerator.INSTANCE.generateId();
    DefaultTableRuntime runtime = paimonRuntime;
    Assert.assertNull(runtime.getOptimizingProcess());
    runtime
        .store()
        .begin()
        .updateStatusCode(ignored -> OptimizingStatus.PENDING.getCode())
        .updateGroup(ignored -> GROUP_NAME)
        .updateTableConfig(
            config -> {
              config.put("write-only", "true");
              config.put(PaimonOptimizingEligibility.SELF_OPTIMIZING_ENABLED, "true");
              config.put("self-optimizing.group", GROUP_NAME);
              config.put("self-optimizing.min-plan-interval", "0");
            })
        .commit();
    Map<String, String> properties = new HashMap<>();
    properties.put(
        TaskProperties.TASK_EXECUTOR_FACTORY_IMPL, PaimonCompactionExecutorFactory.class.getName());
    List<PaimonCompactionTask> tasks = new ArrayList<>();
    tasks.add(paimonTask(runtime, processId, 1, properties));
    tasks.add(paimonTask(runtime, processId, 2, properties));
    OptimizingPlanResult<PaimonCompactionTask> planResult =
        new OptimizingPlanResult<>(
            processId,
            OptimizingType.MAJOR,
            System.currentTimeMillis(),
            1L,
            -1L,
            tasks,
            Collections.emptyMap(),
            Collections.emptyMap());
    return new PlannedPaimonProcess(runtime, tasks, planResult);
  }

  private PaimonCompactionTask paimonTask(
      DefaultTableRuntime runtime, long processId, int taskId, Map<String, String> properties) {
    String partition = "p=" + taskId;
    PaimonCompactionInput input =
        new PaimonCompactionInput(
            null, new byte[] {(byte) taskId}, 2, "commit-user", partition, 1L, processId);
    return new PaimonCompactionTask(
        runtime.getTableIdentifier().getId(), partition, input, new HashMap<>(properties));
  }

  private OptimizingTaskResult successfulResult(OptimizingTask task) {
    PaimonCompactionOutput output =
        new PaimonCompactionOutput(new byte[] {1}, 2, 2L, 200L, 1L, 100L);
    return new OptimizingTaskResult(task.getTaskId(), optimizerThread.getThreadId())
        .setSummary(task.getProperties())
        .setTaskOutput(SerializationUtil.simpleSerialize(output));
  }

  private void makePaimonIneligible(DefaultTableRuntime runtime) {
    long tableId = runtime.getTableIdentifier().getId();
    long processId = persistency.lifecycleProcessId(tableId);
    ProcessStatus processStatus = persistency.process(processId).getStatus();
    OptimizingStatus optimizingStatus = runtime.getOptimizingStatus();
    runtime
        .store()
        .begin()
        .updateTableConfig(
            config -> {
              config.put("write-only", "true");
              config.remove(PaimonOptimizingEligibility.SELF_OPTIMIZING_ENABLED);
            })
        .commit();
    Assert.assertEquals("true", runtime.getTableConfig().get("write-only"));
    Assert.assertFalse(
        runtime.getTableConfig().containsKey(PaimonOptimizingEligibility.SELF_OPTIMIZING_ENABLED));
    Assert.assertTrue(runtime.getOptimizingConfig().isEnabled());
    Assert.assertEquals(processStatus, persistency.process(processId).getStatus());
    Assert.assertEquals(optimizingStatus, runtime.getOptimizingStatus());
  }

  private FormatLifecyclePlugin sourcePlugin(PlannedPaimonProcess planned) {
    return sourcePlugin(planned, null, null);
  }

  private FormatLifecyclePlugin sourcePlugin(
      PlannedPaimonProcess planned, CountDownLatch commitBlocked, CountDownLatch releaseCommit) {
    return Mockito.spy(
        new StubbedPaimonPlugin(newPaimonPlugin(), planned, commitBlocked, releaseCommit));
  }

  private static Map<String, String> paimonOptimizingProperties() {
    Map<String, String> props = new HashMap<>();
    props.put("optimizing.enabled", "true");
    props.put("sync-table-meta.enabled", "false");
    props.put("expire-snapshots.enabled", "false");
    props.put("clean-orphans.enabled", "false");
    return props;
  }

  private static PaimonFormatLifecyclePlugin newPaimonPlugin() {
    PaimonFormatLifecyclePlugin plugin = new PaimonFormatLifecyclePlugin();
    plugin.open(paimonOptimizingProperties());
    return plugin;
  }

  private Map<TableFormat, FormatLifecyclePlugin> paimonPluginRegistry() {
    return Collections.singletonMap(TableFormat.PAIMON, newPaimonPlugin());
  }

  private OptimizingControlPlaneRuntime controlPlane(
      Map<TableFormat, FormatLifecyclePlugin> plugins) {
    return controlPlane(plugins, ignored -> OptimizingOwnership.OWNED);
  }

  private OptimizingControlPlaneRuntime controlPlane(
      Map<TableFormat, FormatLifecyclePlugin> plugins,
      Function<DefaultTableRuntime, OptimizingOwnership> ownershipGuard) {
    return new OptimizingControlPlaneRuntime(
        new Configurations(),
        plugins,
        name -> null,
        null,
        null,
        new TaskTimeoutReaper(60_000L, 60_000L),
        ownershipGuard,
        r -> ownershipGuard.apply(r) == OptimizingOwnership.OWNED);
  }

  private OptimizingGroupCoordinator group(OptimizingControlPlaneRuntime controlPlane) {
    ResourceGroup resourceGroup = new ResourceGroup.Builder(GROUP_NAME, "local").build();
    return controlPlane.createGroup(
        GROUP_NAME,
        new OptimizingGroupCoordinator.Config(
            1, 1, 3, 0, true, SchedulingPolicy.sorterFor(resourceGroup), () -> 1));
  }

  private OptimizingTask poll(OptimizingGroupCoordinator group, long waitMillis) {
    try {
      return group.pollTask(
          CAPABILITIES,
          optimizerThread.getToken(),
          optimizerThread.getThreadId(),
          TimeUnit.MILLISECONDS.toNanos(waitMillis));
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new AssertionError(e);
    }
  }

  private static long countTasks(List<OptimizingTaskMeta> tasks, TaskRuntime.Status status) {
    return tasks.stream().filter(task -> task.getStatus() == status).count();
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

  private static class StubbedPaimonPlugin implements FormatLifecyclePlugin {
    private final PaimonFormatLifecyclePlugin delegate;
    private final PlannedPaimonProcess planned;
    private final CountDownLatch commitBlocked;
    private final CountDownLatch releaseCommit;

    private StubbedPaimonPlugin(
        PaimonFormatLifecyclePlugin delegate,
        PlannedPaimonProcess planned,
        CountDownLatch commitBlocked,
        CountDownLatch releaseCommit) {
      this.delegate = delegate;
      this.planned = planned;
      this.commitBlocked = commitBlocked;
      this.releaseCommit = releaseCommit;
    }

    @Override
    public String name() {
      return delegate.name();
    }

    @Override
    public void open(Map<String, String> properties) {
      delegate.open(properties);
    }

    @Override
    public void close() {
      delegate.close();
    }

    @Override
    public Set<TableFormat> supportedFormats() {
      return delegate.supportedFormats();
    }

    @Override
    public boolean isOptimizingEnabled(TableFormat format) {
      return delegate.isOptimizingEnabled(format);
    }

    @Override
    public boolean isOptimizingEligible(TableRuntime runtime) {
      return delegate.isOptimizingEligible(runtime);
    }

    @Override
    public Set<TableActionClass> supportedActionClasses(TableFormat format) {
      return delegate.supportedActionClasses(format);
    }

    @Override
    public List<String> supportedActionNames(TableFormat format, TableActionClass actionClass) {
      return delegate.supportedActionNames(format, actionClass);
    }

    @Override
    public List<StateKey<?>> requiredStates(TableFormat format) {
      return delegate.requiredStates(format);
    }

    @Override
    public Optional<Duration> initialDelay(TableFormat format, String actionName) {
      return delegate.initialDelay(format, actionName);
    }

    @Override
    public Optional<Duration> scheduleInterval(
        TableFormat format, TableRuntime runtime, String actionName) {
      return delegate.scheduleInterval(format, runtime, actionName);
    }

    @Override
    public ActionConflictPolicy conflictPolicy(TableFormat format) {
      return delegate.conflictPolicy(format);
    }

    @Override
    public TableActionEvaluation evaluate(ActionEvalContext context) {
      if (context.getActionClass() != TableActionClass.REWRITE_DATA) {
        return TableActionEvaluation.notNecessary(context.getObservedVersion());
      }
      TableVersionStamp observed = TableVersionStamp.singleDomain(1L, 1L);
      ActionDescriptor descriptor =
          ActionDescriptor.builder(
                  TableActionClass.REWRITE_DATA,
                  TableActionClass.REWRITE_DATA.defaultActionName(),
                  ActionUrgency.REWRITE)
              .createdAtMillis(context.getEvaluateTimeMillis())
              .build();
      return TableActionEvaluation.necessary(descriptor, observed, observed);
    }

    @Override
    public TableActionPlan plan(ActionPlanContext context) {
      int retries = Math.max(0, planned.runtime.getOptimizingConfig().getMaxExecuteRetryCount());
      return TableActionPlan.optimizerTasks(
          context.getDescriptor(),
          context.getExpectedPinnedVersion(),
          planned.planResult.getProcessId(),
          true,
          planned.planResult.getTasks(),
          planned.planResult.getFromSequence(),
          planned.planResult.getToSequence(),
          retries,
          planned.planResult.getOptimizingType());
    }

    @Override
    public Optional<String> recoveryCommitToken(List<StagedTaskDescriptor<?, ?, ?>> tasks) {
      return delegate.recoveryCommitToken(tasks);
    }

    @Override
    public Optional<String> extractCommitToken(TableActionPlan plan) {
      return delegate.extractCommitToken(plan);
    }

    @Override
    public Optional<TableOptimizingCommitter> createCommitter(ActionCommitContext context) {
      if (commitBlocked != null) {
        commitBlocked.countDown();
        await(releaseCommit);
      }
      return Optional.of(
          new TableOptimizingCommitter() {
            @Override
            public void commit() {
              commit(CommitMode.NORMAL);
            }

            @Override
            public void commit(CommitMode mode) {
              throw new IllegalStateException("Test commit without PaimonFileStore");
            }
          });
    }

    @Override
    public boolean supportsManagedCommitRecovery(TableFormat format) {
      return delegate.supportsManagedCommitRecovery(format);
    }

    @Override
    public CommitPublicationProbe publicationProbe(TableFormat format) {
      return delegate.publicationProbe(format);
    }

    @Override
    public boolean supportsRecoveryCommitReplay() {
      return delegate.supportsRecoveryCommitReplay();
    }

    @Override
    public boolean supportsReplanOnRecovery(Supplier<AmoroTable<?>> table, OptimizingType type) {
      return delegate.supportsReplanOnRecovery(table, type);
    }

    @Override
    public boolean supportsReplanOnRecovery(OptimizingType type) {
      return delegate.supportsReplanOnRecovery(type);
    }

    @Override
    public boolean supportsReadOnlyFullReconciliation() {
      return delegate.supportsReadOnlyFullReconciliation();
    }
  }

  private static class GatedPaimonPlugin implements FormatLifecyclePlugin {
    private static final List<CountDownLatch> ACTIVE_RELEASES = new ArrayList<>();
    private final PaimonFormatLifecyclePlugin delegate = newPaimonPlugin();
    private final CountDownLatch commitBlocked;
    private final CountDownLatch releaseCommit;

    private GatedPaimonPlugin(CountDownLatch commitBlocked, CountDownLatch releaseCommit) {
      this.commitBlocked = commitBlocked;
      this.releaseCommit = releaseCommit;
      ACTIVE_RELEASES.add(releaseCommit);
    }

    private static void releaseAll() {
      ACTIVE_RELEASES.forEach(CountDownLatch::countDown);
      ACTIVE_RELEASES.clear();
    }

    @Override
    public String name() {
      return delegate.name();
    }

    @Override
    public void open(Map<String, String> properties) {
      delegate.open(properties);
    }

    @Override
    public void close() {
      delegate.close();
    }

    @Override
    public Set<TableFormat> supportedFormats() {
      return delegate.supportedFormats();
    }

    @Override
    public boolean isOptimizingEnabled(TableFormat format) {
      return delegate.isOptimizingEnabled(format);
    }

    @Override
    public boolean isOptimizingEligible(TableRuntime runtime) {
      return delegate.isOptimizingEligible(runtime);
    }

    @Override
    public Set<TableActionClass> supportedActionClasses(TableFormat format) {
      return delegate.supportedActionClasses(format);
    }

    @Override
    public List<String> supportedActionNames(TableFormat format, TableActionClass actionClass) {
      return delegate.supportedActionNames(format, actionClass);
    }

    @Override
    public ActionConflictPolicy conflictPolicy(TableFormat format) {
      return delegate.conflictPolicy(format);
    }

    @Override
    public TableActionEvaluation evaluate(ActionEvalContext context) {
      return delegate.evaluate(context);
    }

    @Override
    public TableActionPlan plan(ActionPlanContext context) {
      return delegate.plan(context);
    }

    @Override
    public Optional<String> recoveryCommitToken(List<StagedTaskDescriptor<?, ?, ?>> tasks) {
      return delegate.recoveryCommitToken(tasks);
    }

    @Override
    public Optional<String> extractCommitToken(TableActionPlan plan) {
      return delegate.extractCommitToken(plan);
    }

    @Override
    public Optional<TableOptimizingCommitter> createCommitter(ActionCommitContext context) {
      commitBlocked.countDown();
      await(releaseCommit);
      return Optional.of(
          new TableOptimizingCommitter() {
            @Override
            public void commit() {
              commit(CommitMode.NORMAL);
            }

            @Override
            public void commit(CommitMode mode) {
              throw new IllegalStateException("Test commit gated without PaimonFileStore");
            }
          });
    }

    @Override
    public boolean supportsManagedCommitRecovery(TableFormat format) {
      return delegate.supportsManagedCommitRecovery(format);
    }

    @Override
    public CommitPublicationProbe publicationProbe(TableFormat format) {
      return delegate.publicationProbe(format);
    }

    @Override
    public boolean supportsRecoveryCommitReplay() {
      return delegate.supportsRecoveryCommitReplay();
    }

    @Override
    public boolean supportsReplanOnRecovery(Supplier<AmoroTable<?>> table, OptimizingType type) {
      return delegate.supportsReplanOnRecovery(table, type);
    }

    @Override
    public boolean supportsReplanOnRecovery(OptimizingType type) {
      return delegate.supportsReplanOnRecovery(type);
    }

    @Override
    public boolean supportsReadOnlyFullReconciliation() {
      return delegate.supportsReadOnlyFullReconciliation();
    }
  }

  private static class PlannedPaimonProcess {
    private final DefaultTableRuntime runtime;
    private final List<PaimonCompactionTask> tasks;
    private final OptimizingPlanResult<PaimonCompactionTask> planResult;

    private PlannedPaimonProcess(
        DefaultTableRuntime runtime,
        List<PaimonCompactionTask> tasks,
        OptimizingPlanResult<PaimonCompactionTask> planResult) {
      this.runtime = runtime;
      this.tasks = tasks;
      this.planResult = planResult;
    }
  }

  private static class Incident {
    private final DefaultTableRuntime runtime;
    private final long processId;

    private Incident(DefaultTableRuntime runtime, long processId) {
      this.runtime = runtime;
      this.processId = processId;
    }
  }

  private static class LiveIncident implements AutoCloseable {
    private final DefaultTableRuntime runtime;
    private final OptimizingControlPlaneRuntime controlPlane;
    private final OptimizingGroupCoordinator group;
    private final long processId;

    private LiveIncident(
        DefaultTableRuntime runtime,
        OptimizingControlPlaneRuntime controlPlane,
        OptimizingGroupCoordinator group,
        long processId) {
      this.runtime = runtime;
      this.controlPlane = controlPlane;
      this.group = group;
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

    private long lifecycleProcessId(long tableId) {
      TableRuntimeState state =
          getAs(
              TableRuntimeMapper.class,
              mapper -> mapper.getState(tableId, TableTransitions.STATE_KEY));
      return state == null ? 0L : TableTransitions.persistedProcessId(state);
    }
  }
}
