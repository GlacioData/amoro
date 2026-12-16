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

package org.apache.amoro.server.controlplane.reconcile;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import org.apache.amoro.AmoroTable;
import org.apache.amoro.ServerTableIdentifier;
import org.apache.amoro.TableFormat;
import org.apache.amoro.api.OptimizingTaskId;
import org.apache.amoro.config.Configurations;
import org.apache.amoro.controlplane.spi.ActionDescriptor;
import org.apache.amoro.controlplane.spi.ActionUrgency;
import org.apache.amoro.controlplane.spi.CommitPublicationProbe;
import org.apache.amoro.controlplane.spi.CommitPublicationProbe.ProbeOutcome;
import org.apache.amoro.controlplane.spi.CommitReceipt;
import org.apache.amoro.controlplane.spi.ExecutionMode;
import org.apache.amoro.controlplane.spi.FormatLifecyclePlugin;
import org.apache.amoro.controlplane.spi.TableActionClass;
import org.apache.amoro.controlplane.spi.TableVersionStamp;
import org.apache.amoro.controlplane.spi.VersionPin;
import org.apache.amoro.formats.paimon.controlplane.PaimonCommitPublicationProbe;
import org.apache.amoro.formats.paimon.controlplane.PaimonFormatLifecyclePlugin;
import org.apache.amoro.formats.paimon.optimizing.PaimonCompactionExecutorFactory;
import org.apache.amoro.formats.paimon.optimizing.PaimonCompactionInput;
import org.apache.amoro.formats.paimon.optimizing.PaimonCompactionOutput;
import org.apache.amoro.formats.paimon.optimizing.PaimonCompactionTask;
import org.apache.amoro.optimizing.OptimizingType;
import org.apache.amoro.optimizing.TableOptimizingCommitter;
import org.apache.amoro.optimizing.TableOptimizingCommitter.CommitMode;
import org.apache.amoro.optimizing.TaskProperties;
import org.apache.amoro.process.ProcessStatus;
import org.apache.amoro.server.AmoroManagementConf;
import org.apache.amoro.server.controlplane.ControlPlaneDerbyFixture;
import org.apache.amoro.server.controlplane.dispatch.TaskTimeoutReaper;
import org.apache.amoro.server.controlplane.envelope.ControlPhase;
import org.apache.amoro.server.controlplane.envelope.TableControlEnvelope;
import org.apache.amoro.server.controlplane.optimizing.ManagedOptimizingProcess;
import org.apache.amoro.server.controlplane.optimizing.OptimizingControlPlaneRuntime;
import org.apache.amoro.server.controlplane.optimizing.OptimizingGroupCoordinator;
import org.apache.amoro.server.controlplane.persistence.CommitReceiptStore;
import org.apache.amoro.server.controlplane.persistence.VersionPinStore;
import org.apache.amoro.server.optimizing.TaskRuntime;
import org.apache.amoro.server.persistence.TableRuntimeMeta;
import org.apache.amoro.server.persistence.TableRuntimeState;
import org.apache.amoro.server.persistence.TaskFilesPersistence;
import org.apache.amoro.server.persistence.mapper.OptimizingProcessMapper;
import org.apache.amoro.server.persistence.mapper.TableRuntimeMapper;
import org.apache.amoro.server.table.DefaultTableRuntime;
import org.apache.amoro.server.table.DefaultTableRuntimeStore;
import org.apache.amoro.table.StateKey;
import org.apache.amoro.table.TableProperties;
import org.apache.amoro.utils.SerializationUtil;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.lang.reflect.Field;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BooleanSupplier;

class TestOptimizingCommitCancellation {
  private static final long EPOCH = 31L;
  private static final String GROUP = "group";
  private static final String COMMIT_USER = "native-commit-user";
  private static final AtomicLong IDS = new AtomicLong(711_000);
  private static final ActionDescriptor ACTION =
      ActionDescriptor.builder(TableActionClass.REWRITE_DATA, "MAJOR", ActionUrgency.REWRITE)
          .build();

  @ParameterizedTest
  @CsvSource({
    "COMMITTING, INDETERMINATE, NOT_PUBLISHED, CLOSED",
    "COMMITTING, INDETERMINATE, PUBLISHED, SUCCESS",
    "COMMITTING, PUBLISHED, , SUCCESS",
    "RECONCILING_COMMIT, INDETERMINATE, NOT_PUBLISHED, CLOSED",
    "RECONCILING_COMMIT, PUBLISHED, , SUCCESS",
    ", INDETERMINATE, NOT_PUBLISHED, CLOSED"
  })
  void productionCancelAfterRestartResolvesTheInFlightReceipt(
      ControlPhase savedPhase,
      ProbeOutcome publication,
      ProbeOutcome confirmation,
      ProcessStatus expected)
      throws Exception {
    try (Fixture fixture = new Fixture(false)) {
      fixture.seed(savedPhase, false, ProcessStatus.SUCCESS, true);
      fixture.persistTasks(false);
      when(fixture.plugin.supportsRecoveryCommitReplay()).thenReturn(true);
      CountDownLatch entered = new CountDownLatch(1);
      AtomicInteger probes = new AtomicInteger();
      when(fixture.plugin.publicationProbe(TableFormat.PAIMON))
          .thenReturn(
              (target, receipt) -> {
                if (probes.incrementAndGet() > 1) {
                  return fixture.confirmPublication(confirmation);
                }
                entered.countDown();
                await(fixture.releaseProbe);
                return publication;
              });

      fixture.attach();
      await(entered);
      assertNull(
          fixture.group.process(fixture.pid), "IN_FLIGHT recovery should only register the table");
      assertTrue(fixture.runtime.cancelProcess(fixture.pid));
      assertTrue(TableTransitions.persistedCancellation(fixture.checkpoint()));
      assertFalse(TableTransitions.persistedCommitOnCancel(fixture.checkpoint()));
      fixture.releaseProbe.countDown();

      if (publication == ProbeOutcome.INDETERMINATE) {
        fixture.assertHeldUntilConfirmation();
      }
      fixture.assertSettled(expected);
      assertEquals(publication == ProbeOutcome.INDETERMINATE ? 2 : 1, probes.get());
      assertEquals(0, fixture.controller().casConflictCount());
      verify(fixture.plugin, never()).createCommitter(any());
    }
  }

  @ParameterizedTest
  @CsvSource({"false, false", "false, true", "true, false", "true, true"})
  void productionCancelBeforeRestartHonorsManagedDiscardWhileProbing(
      boolean partial, boolean initialProbe) throws Exception {
    assertManagedDiscardWhileProbing(partial, partial, initialProbe);
  }

  @Test
  void firstCancelDuringInitialProbeDiscardsWhenPartialCommitIsEnabled() throws Exception {
    assertManagedDiscardWhileProbing(true, false, true);
  }

  @Test
  void firstCancelDuringCommitPreparationPreventsPublicationWhenPartialCommitIsEnabled()
      throws Exception {
    try (Fixture fixture = new Fixture(true)) {
      fixture.seed(ControlPhase.COMMITTING, false, ProcessStatus.SUCCESS, false);
      fixture.persistTasks(false);
      CountDownLatch preparing = new CountDownLatch(1);
      CountDownLatch releasePreparation = new CountDownLatch(1);
      CommitPublicationProbe probe = mock(CommitPublicationProbe.class);
      when(fixture.plugin.publicationProbe(TableFormat.PAIMON)).thenReturn(probe);
      when(fixture.plugin.createCommitter(any()))
          .thenAnswer(
              invocation -> {
                preparing.countDown();
                await(releasePreparation);
                return Optional.of(fixture.committer);
              });
      try {
        fixture.attach();
        await(preparing);
        ManagedOptimizingProcess process = fixture.group.process(fixture.pid);
        assertNotNull(process);
        assertEquals(ControlPhase.COMMITTING, process.getPhase());
        assertFalse(process.isCancelRequested());
        assertTrue(process.canCommitCanceled());
        assertEquals(
            CommitReceipt.State.EMPTY,
            new CommitReceiptStore().loadOrGetReceipt(fixture.id.getId()).getState());

        fixture.assertDiscardRequested(process);
        releasePreparation.countDown();

        fixture.assertSettled(ProcessStatus.CLOSED);
        assertEquals(0, fixture.controller().casConflictCount());
        verifyNoInteractions(fixture.committer, probe);
      } finally {
        releasePreparation.countDown();
      }
    }
  }

  private void assertManagedDiscardWhileProbing(
      boolean allowPartial, boolean partial, boolean initialProbe) throws Exception {
    try (Fixture fixture = new Fixture(allowPartial)) {
      fixture.seed(
          partial ? ControlPhase.EXECUTING : ControlPhase.COMMITTING,
          false,
          ProcessStatus.SUCCESS,
          false);
      fixture.persistTasks(partial);
      doThrow(new IllegalStateException("publication is unknown"))
          .when(fixture.committer)
          .commit(CommitMode.NORMAL);
      CountDownLatch reconciling = new CountDownLatch(1);
      AtomicInteger probes = new AtomicInteger();
      when(fixture.plugin.publicationProbe(TableFormat.PAIMON))
          .thenReturn(
              (target, receipt) -> {
                int attempt = probes.incrementAndGet();
                int cancelAt = initialProbe ? 1 : 2;
                if (attempt > cancelAt) {
                  return fixture.confirmPublication(ProbeOutcome.NOT_PUBLISHED);
                }
                if (attempt == cancelAt) {
                  reconciling.countDown();
                  await(fixture.releaseProbe);
                }
                return ProbeOutcome.INDETERMINATE;
              });

      fixture.attach();
      ManagedOptimizingProcess process = fixture.group.process(fixture.pid);
      assertNotNull(process);
      if (partial) {
        assertEquals(ControlPhase.EXECUTING, process.getPhase());
        assertTrue(fixture.runtime.cancelProcess(fixture.pid));
      }
      await(reconciling);
      assertEquals(
          initialProbe ? ControlPhase.COMMITTING : ControlPhase.RECONCILING_COMMIT,
          process.getPhase());
      assertEquals(ProcessStatus.RUNNING, fixture.derby.process(fixture.pid).getStatus());
      assertEquals(partial, process.isCancelRequested());
      assertEquals(allowPartial, process.canCommitCanceled());
      if (partial) {
        assertTrue(TableTransitions.persistedCommitOnCancel(fixture.checkpoint()));
        assertEquals(ProcessStatus.CLOSED, TableTransitions.persistedOutcome(fixture.checkpoint()));
      }

      fixture.assertDiscardRequested(process);
      fixture.releaseProbe.countDown();

      fixture.assertHeldUntilConfirmation();
      fixture.assertSettled(ProcessStatus.CLOSED);
      assertEquals(initialProbe ? 2 : 3, probes.get());
      verify(fixture.committer, never()).commit(CommitMode.RECOVERY_REPLAY);
      assertEquals(0, fixture.controller().casConflictCount());
      verify(fixture.committer).commit(CommitMode.NORMAL);
    }
  }

  @ParameterizedTest
  @CsvSource({
    "CLOSED, PUBLISHED",
    "FAILED, PUBLISHED",
    "CLOSED, INDETERMINATE",
    "FAILED, INDETERMINATE"
  })
  void partialCommitKeepsItsOutcomeWhenProbeOrRecoveryReplayConfirmsPublication(
      ProcessStatus outcome, ProbeOutcome publication) throws Exception {
    try (Fixture fixture = new Fixture(true)) {
      fixture.seed(ControlPhase.RECONCILING_COMMIT, true, outcome, true);
      fixture.persistTasks(false);
      when(fixture.plugin.supportsRecoveryCommitReplay()).thenReturn(true);
      PaimonFormatLifecyclePlugin paimon = new PaimonFormatLifecyclePlugin();
      when(fixture.plugin.recoveryCommitToken(any()))
          .thenAnswer(invocation -> paimon.recoveryCommitToken(invocation.getArgument(0)));
      when(fixture.plugin.publicationProbe(TableFormat.PAIMON))
          .thenReturn((target, receipt) -> publication);

      fixture.attach();
      fixture.assertSettled(outcome);
      if (publication == ProbeOutcome.INDETERMINATE) {
        verify(fixture.committer).commit(CommitMode.RECOVERY_REPLAY);
      } else {
        verify(fixture.plugin, never()).createCommitter(any());
      }
      verify(fixture.committer, never()).commit(CommitMode.NORMAL);
    }
  }

  private static void await(CountDownLatch latch) {
    try {
      assertTrue(latch.await(10, TimeUnit.SECONDS), "Timed out waiting for the probe");
    } catch (InterruptedException interrupted) {
      Thread.currentThread().interrupt();
      throw new AssertionError(interrupted);
    }
  }

  private static void await(BooleanSupplier condition) throws InterruptedException {
    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
    while (!condition.getAsBoolean() && System.nanoTime() < deadline) {
      Thread.sleep(5L);
    }
    assertTrue(condition.getAsBoolean(), "Timed out waiting for terminal state");
  }

  private static final class Fixture implements AutoCloseable {
    private final long pid = IDS.incrementAndGet();
    private final String token = PaimonCommitPublicationProbe.encodeCommitToken(COMMIT_USER, pid);
    private final ControlPlaneDerbyFixture derby = new ControlPlaneDerbyFixture();
    private final ServerTableIdentifier id =
        derby.createTable("commit-cancel-" + pid, TableFormat.PAIMON, EPOCH);
    private final CommitReceiptStore receipts = new CommitReceiptStore();
    private final FormatLifecyclePlugin plugin = mock(FormatLifecyclePlugin.class);
    private final TableOptimizingCommitter committer = mock(TableOptimizingCommitter.class);
    private final CountDownLatch releaseProbe = new CountDownLatch(1);
    private final CountDownLatch confirming = new CountDownLatch(1);
    private final CountDownLatch evidence = new CountDownLatch(1);
    private final OptimizingControlPlaneRuntime runtime;
    private final OptimizingGroupCoordinator group;
    private final DefaultTableRuntime table;

    Fixture(boolean allowPartial) throws Exception {
      TableRuntimeMeta meta =
          derby.read(TableRuntimeMapper.class, mapper -> mapper.selectRuntime(id.getId()));
      meta.setTableConfig(
          Collections.singletonMap(
              TableProperties.SELF_OPTIMIZING_ALLOW_PARTIAL_COMMIT,
              Boolean.toString(allowPartial)));
      derby.write(TableRuntimeMapper.class, mapper -> mapper.updateRuntime(meta));
      List<StateKey<?>> states = new ArrayList<>(DefaultTableRuntime.REQUIRED_STATES);
      states.add(DefaultTableRuntime.DEFAULT_PENDING_INPUT_KEY);
      DefaultTableRuntimeStore store =
          new DefaultTableRuntimeStore(id, meta, states, Collections.emptyList());
      AmoroTable<?> target = derby.table(id);
      when(target.format()).thenReturn(TableFormat.PAIMON);
      table = new DefaultTableRuntime(store, () -> target);
      store.setTableRuntime(table);

      Configurations config = new Configurations();
      config.set(AmoroManagementConf.OPTIMIZING_COMMIT_RECONCILE_TIMEOUT, Duration.ofMinutes(1));
      when(plugin.isOptimizingEligible(any())).thenReturn(true);
      when(plugin.createCommitter(any())).thenReturn(Optional.of(committer));
      runtime =
          new OptimizingControlPlaneRuntime(
              config,
              Collections.singletonMap(TableFormat.PAIMON, plugin),
              unused -> true,
              new TaskTimeoutReaper(60000L, 60000L));
      group =
          runtime.createGroup(
              GROUP, new OptimizingGroupCoordinator.Config(1, 1, 1, 1, false, null));
    }

    void seed(ControlPhase phase, boolean partial, ProcessStatus outcome, boolean inFlight) {
      derby.createRunningProcess(id.getId(), pid);
      if (phase != null) {
        LifecycleCheckpoint checkpoint =
            LifecycleCheckpoint.initial(new TableControlEnvelope(id.getId(), (byte) 1))
                .recovered(
                    phase, pid, ACTION, TableVersionStamp.empty(), ExecutionMode.OPTIMIZER_TASKS);
        checkpoint.optimizingType = OptimizingType.MAJOR;
        checkpoint.cancelRequested = partial;
        checkpoint.commitOnCancel = partial;
        checkpoint.commitStatus = outcome;
        derby.write(
            TableRuntimeMapper.class,
            mapper ->
                mapper.saveState(id.getId(), TableTransitions.STATE_KEY, checkpoint.encode()));
      }
      derby.write(
          OptimizingProcessMapper.class,
          mapper -> mapper.insertInternalProcessState(id.getId(), pid, 41L, -1L, null, null));
      long now = System.currentTimeMillis();
      new VersionPinStore()
          .addPin(
              id.getId(), VersionPin.of(pid, TableActionClass.REWRITE_DATA, 41L, now, now), EPOCH);
      receipts.bindEmpty(id.getId(), CommitReceipt.empty(pid, EPOCH, token, now), EPOCH);
      if (inFlight) {
        receipts.markInFlight(id.getId(), pid, EPOCH, token, now, EPOCH);
      }
    }

    void persistTasks(boolean withUnfinished) {
      List<TaskRuntime<PaimonCompactionTask>> tasks = new ArrayList<>();
      tasks.add(task(1, TaskRuntime.Status.SUCCESS));
      if (withUnfinished) {
        tasks.add(task(2, TaskRuntime.Status.PLANNED));
      }
      derby.write(
          OptimizingProcessMapper.class,
          mapper -> mapper.insertTaskRuntimes(new ArrayList<>(tasks)));
      TaskFilesPersistence.persistTaskInputs(pid, tasks);
    }

    private TaskRuntime<PaimonCompactionTask> task(int taskId, TaskRuntime.Status status) {
      PaimonCompactionInput input =
          new PaimonCompactionInput(null, new byte[] {1}, 1, COMMIT_USER, "", 41L, pid);
      Map<String, String> properties = new HashMap<>();
      properties.put(
          TaskProperties.TASK_EXECUTOR_FACTORY_IMPL,
          PaimonCompactionExecutorFactory.class.getName());
      PaimonCompactionTask descriptor = new PaimonCompactionTask(id.getId(), "", input, properties);
      if (status == TaskRuntime.Status.SUCCESS) {
        PaimonCompactionOutput output =
            new PaimonCompactionOutput(new byte[] {2}, 1, 1L, 10L, 1L, 10L);
        descriptor.setOutputBytes(SerializationUtil.simpleSerialize(output).array());
      }
      TaskRuntime<PaimonCompactionTask> task =
          new TaskRuntime<>(new OptimizingTaskId(pid, taskId), descriptor);
      task.setStatus(status);
      return task;
    }

    void attach() {
      runtime.attachAndRecover(table, group);
    }

    TableLifecycleController controller() throws ReflectiveOperationException {
      Field tables = OptimizingControlPlaneRuntime.class.getDeclaredField("tables");
      tables.setAccessible(true);
      Object registration = ((Map<?, ?>) tables.get(runtime)).get(id.getId());
      Field field = registration.getClass().getDeclaredField("controller");
      field.setAccessible(true);
      return (TableLifecycleController) field.get(registration);
    }

    TableRuntimeState checkpoint() {
      return derby.read(
          TableRuntimeMapper.class,
          mapper -> mapper.getState(id.getId(), TableTransitions.STATE_KEY));
    }

    void assertDiscardRequested(ManagedOptimizingProcess process) {
      assertTrue(runtime.cancelProcess(pid));
      assertTrue(process.isCancelRequested());
      assertFalse(process.canCommitCanceled());
      TableRuntimeState canceled = checkpoint();
      assertTrue(TableTransitions.persistedCancellation(canceled));
      assertFalse(TableTransitions.persistedCommitOnCancel(canceled));
    }

    ProbeOutcome confirmPublication(ProbeOutcome outcome) {
      confirming.countDown();
      await(evidence);
      return outcome;
    }

    void assertHeldUntilConfirmation() throws Exception {
      // Drive another mailbox turn without sleeping through the production retry backoff.
      TableLifecycleController binding = controller();
      await(
          () -> {
            if (confirming.getCount() == 0) {
              return true;
            }
            binding.wakeUp();
            return false;
          });
      assertTrue(new CommitReceiptStore().loadOrGetReceipt(id.getId()).isInFlight());
      assertEquals(
          pid, new VersionPinStore().loadOrGetActivePins(id.getId()).get(0).getProcessId());
      assertEquals(ProcessStatus.RUNNING, derby.process(pid).getStatus());
      verify(committer, never()).commit(CommitMode.RECOVERY_REPLAY);
      evidence.countDown();
    }

    void assertSettled(ProcessStatus expected) throws InterruptedException {
      await(() -> derby.process(pid).getStatus() != ProcessStatus.RUNNING);
      assertEquals(expected, derby.process(pid).getStatus());
      assertEquals(ControlPhase.IDLE, TableTransitions.persistedPhase(checkpoint()));
      receipts.evictCache(id.getId());
      assertFalse(receipts.loadOrGetReceipt(id.getId()).isBound());
      assertTrue(new VersionPinStore().loadOrGetActivePins(id.getId()).isEmpty());
    }

    @Override
    public void close() {
      releaseProbe.countDown();
      evidence.countDown();
      runtime.close();
      group.close();
    }
  }
}
