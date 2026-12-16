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

package org.apache.amoro.server.controlplane.optimizing;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import org.apache.amoro.AmoroTable;
import org.apache.amoro.ServerTableIdentifier;
import org.apache.amoro.TableFormat;
import org.apache.amoro.api.BlockableOperation;
import org.apache.amoro.api.OptimizingTask;
import org.apache.amoro.config.Configurations;
import org.apache.amoro.controlplane.spi.ActionDescriptor;
import org.apache.amoro.controlplane.spi.ActionPlanContext;
import org.apache.amoro.controlplane.spi.ActionUrgency;
import org.apache.amoro.controlplane.spi.ExecutionRequirement;
import org.apache.amoro.controlplane.spi.FormatLifecyclePlugin;
import org.apache.amoro.controlplane.spi.TableActionClass;
import org.apache.amoro.controlplane.spi.TableActionEvaluation;
import org.apache.amoro.controlplane.spi.TableActionPlan;
import org.apache.amoro.controlplane.spi.TableVersionStamp;
import org.apache.amoro.server.controlplane.ControlPlaneDerbyFixture;
import org.apache.amoro.server.controlplane.dispatch.TaskTimeoutReaper;
import org.apache.amoro.server.controlplane.envelope.ControlPhase;
import org.apache.amoro.server.controlplane.reconcile.LifecycleCheckpoint;
import org.apache.amoro.server.controlplane.reconcile.TableTransitions;
import org.apache.amoro.server.optimizing.OptimizingOwnership;
import org.apache.amoro.server.optimizing.OptimizingStatus;
import org.apache.amoro.server.persistence.TableRuntimeMeta;
import org.apache.amoro.server.persistence.mapper.TableBlockerMapper;
import org.apache.amoro.server.persistence.mapper.TableRuntimeMapper;
import org.apache.amoro.server.table.DefaultTableRuntime;
import org.apache.amoro.server.table.DefaultTableRuntimeStore;
import org.apache.amoro.server.table.blocker.TableBlocker;
import org.apache.amoro.table.StateKey;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Field;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Function;

class TestRuntimeAndControllerHardening {
  private static final long EPOCH = 8L;
  private static final TableVersionStamp VERSION = TableVersionStamp.singleDomain(41, 100);
  private static final OptimizingGroupCoordinator.Config GROUP_CONFIG =
      new OptimizingGroupCoordinator.Config(1, 1, 0, 0, false, null);
  private final ControlPlaneDerbyFixture derby = new ControlPlaneDerbyFixture();
  private final FormatLifecyclePlugin plugin = mock(FormatLifecyclePlugin.class);

  @Test
  void delayedStartupTakesOverDetachedRunningMailbox() throws Exception {
    ServerTableIdentifier id = derby.createTable("delayed-takeover", EPOCH);
    CountDownLatch entered = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    Thread caller = Thread.currentThread();
    DefaultTableRuntimeStore firstStore = store(id);
    DefaultTableRuntime first =
        new DefaultTableRuntime(firstStore, () -> derby.table(id)) {
          @Override
          public long shardEpoch() {
            if (Thread.currentThread() != caller) {
              entered.countDown();
              try {
                assertTrue(release.await(10, TimeUnit.SECONDS));
              } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                throw new AssertionError(interrupted);
              }
            }
            return super.shardEpoch();
          }
        };
    firstStore.setTableRuntime(first);
    DefaultTableRuntime replacement = runtime(id);
    CountDownLatch recovered = new CountDownLatch(1);
    AtomicLong retriedAt = new AtomicLong();
    try (OptimizingControlPlaneRuntime plane =
        plane(
            table -> {
              if (table == replacement) {
                if (Thread.currentThread() == caller) {
                  return OptimizingOwnership.UNKNOWN;
                }
                retriedAt.compareAndSet(0, System.nanoTime());
                recovered.countDown();
              }
              return OptimizingOwnership.OWNED;
            })) {
      long start;
      try {
        plane.attach(first, null);
        assertTrue(entered.await(5, TimeUnit.SECONDS));
        plane.detach(first);
        start = System.nanoTime();
        plane.attachAndRecover(replacement, null);
      } finally {
        release.countDown();
      }
      assertTrue(recovered.await(10, TimeUnit.SECONDS));
      assertTrue(retriedAt.get() - start >= TimeUnit.SECONDS.toNanos(1));
    }
  }

  @Test
  void expiredBlockerTriggersEvaluationWithoutExternalNotification() throws Exception {
    ServerTableIdentifier id = derby.createTable("blocker-expiry", EPOCH);
    DefaultTableRuntime runtime = runtime(id);
    CountDownLatch reevaluated = new CountDownLatch(1);
    TableBlocker blocker =
        TableBlocker.buildTableBlocker(
            id.getIdentifier().buildTableIdentifier(),
            Collections.singletonList(BlockableOperation.OPTIMIZE),
            Collections.emptyMap(),
            System.currentTimeMillis(),
            TimeUnit.MINUTES.toMillis(1),
            -1);
    derby.write(TableBlockerMapper.class, mapper -> mapper.insert(blocker));
    configurePlugin(TableActionClass.REWRITE_DATA);
    try (OptimizingControlPlaneRuntime plane = plane(unused -> OptimizingOwnership.OWNED)) {
      OptimizingGroupCoordinator group = plane.createGroup("group", GROUP_CONFIG);
      try {
        when(plugin.evaluateAll(any()))
            .thenAnswer(
                invocation -> {
                  if (!plane
                      .blockers()
                      .isBlocked(id.getIdentifier(), BlockableOperation.OPTIMIZE)) {
                    reevaluated.countDown();
                  }
                  return Collections.emptyList();
                });
        plane.attachAndRecover(runtime, group);
        assertTrue(runtime.requestManagedEvaluationAndAwait(5000));
        assertTrue(plane.blockers().isBlocked(id.getIdentifier(), BlockableOperation.OPTIMIZE));
        long now = System.currentTimeMillis();
        derby.write(
            TableBlockerMapper.class,
            mapper -> assertEquals(1, mapper.renewBlocker(blocker.getBlockerId(), now, now - 1)));
        assertTrue(reevaluated.await(12, TimeUnit.SECONDS));
      } finally {
        plane.detach(runtime);
        group.close();
      }
    }
  }

  @Test
  void unblockingDuringEvaluationSchedulesAnotherPass() throws Exception {
    ServerTableIdentifier id = derby.createTable("unblock-in-flight", EPOCH);
    DefaultTableRuntime runtime = runtime(id);
    TableBlocker blocker =
        TableBlocker.buildTableBlocker(
            id.getIdentifier().buildTableIdentifier(),
            Collections.singletonList(BlockableOperation.OPTIMIZE),
            Collections.emptyMap(),
            System.currentTimeMillis(),
            TimeUnit.MINUTES.toMillis(1),
            -1);
    derby.write(TableBlockerMapper.class, mapper -> mapper.insert(blocker));
    configurePlugin(TableActionClass.REWRITE_DATA);
    CountDownLatch entered = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    CountDownLatch reevaluated = new CountDownLatch(1);
    try (OptimizingControlPlaneRuntime plane = plane(unused -> OptimizingOwnership.OWNED)) {
      OptimizingGroupCoordinator group = plane.createGroup("group", GROUP_CONFIG);
      try {
        plane.attachAndRecover(runtime, group);
        assertTrue(runtime.requestManagedEvaluationAndAwait(5000));
        when(plugin.evaluateAll(any()))
            .thenAnswer(
                invocation -> {
                  if (plane.blockers().isBlocked(id.getIdentifier(), BlockableOperation.OPTIMIZE)) {
                    entered.countDown();
                    assertTrue(release.await(10, TimeUnit.SECONDS));
                  } else {
                    reevaluated.countDown();
                  }
                  return Collections.emptyList();
                });
        runtime.requestManagedEvaluation();
        assertTrue(entered.await(5, TimeUnit.SECONDS));
        long now = System.currentTimeMillis();
        derby.write(
            TableBlockerMapper.class,
            mapper -> assertEquals(1, mapper.renewBlocker(blocker.getBlockerId(), now, now - 1)));
        plane.blockerChanged(id.getIdentifier());
        release.countDown();
        assertTrue(reevaluated.await(5, TimeUnit.SECONDS));
      } finally {
        release.countDown();
        plane.detach(runtime);
        group.close();
      }
    }
  }

  @Test
  void groupChangeDuringMaintenancePlanningFencesPublicationAndRebinds() throws Exception {
    ServerTableIdentifier id = derby.createTable("maintenance-planning-group-change", EPOCH);
    DefaultTableRuntime runtime = runtime(id);
    configureMaintenanceEvaluation();
    CompletableFuture<Long> entered = new CompletableFuture<>();
    CountDownLatch release = new CountDownLatch(1);
    when(plugin.plan(any()))
        .thenAnswer(
            invocation -> {
              ActionPlanContext context = invocation.getArgument(0);
              entered.complete(context.getProcessId());
              assertTrue(release.await(10, TimeUnit.SECONDS));
              return maintenancePlan(id, context);
            });
    try (OptimizingControlPlaneRuntime plane = plane(unused -> OptimizingOwnership.OWNED)) {
      OptimizingGroupCoordinator oldGroup = plane.createGroup("group", GROUP_CONFIG);
      OptimizingGroupCoordinator next = plane.createGroup("next", GROUP_CONFIG);
      try {
        plane.attachAndRecover(runtime, oldGroup);
        assertTrue(runtime.requestManagedEvaluationAndAwait(5000));
        assertNull(oldGroup.pollTask(null, "worker", 1, 0));
        long pid = entered.get(10, TimeUnit.SECONDS);
        assertTrue(plane.ownsPlanningProcess(id.getId(), pid));
        assertTrue(plane.planning().isPlanning(id.getId()));
        LifecycleCheckpoint checkpoint =
            derby.read(
                TableRuntimeMapper.class,
                mapper ->
                    LifecycleCheckpoint.decode(
                        mapper.getState(id.getId(), TableTransitions.STATE_KEY)));
        assertEquals(pid, checkpoint.getProcessId());
        assertEquals(ControlPhase.PLANNING, checkpoint.getPhase());
        assertNull(checkpoint.getMode());
        assertEquals(TableActionClass.RECLAIM_STORAGE, checkpoint.getAction().getActionClass());

        CountDownLatch rebound = changeGroup(plane, runtime, next);
        assertEquals(0, plane.planning().availableSlots("group"));
        assertEquals(0, next.tableCount(OptimizingStatus.IDLE));
        release.countDown();
        assertTrue(rebound.await(10, TimeUnit.SECONDS));
        assertFalse(plane.planning().isPlanning(id.getId()));
        assertEquals(1, plane.planning().availableSlots("group"));
        assertNull(derby.process(pid));
        assertNull(oldGroup.pollTask(null, "worker", 1, 0));
        assertEquals(0, oldGroup.tableCount(OptimizingStatus.IDLE));
        assertEquals(1, next.tableCount(OptimizingStatus.IDLE));
      } finally {
        release.countDown();
        plane.detach(runtime);
        oldGroup.close();
        next.close();
      }
    }
  }

  private void configureMaintenanceEvaluation() {
    configurePlugin(TableActionClass.RECLAIM_STORAGE);
    ActionDescriptor action =
        ActionDescriptor.builder(
                TableActionClass.RECLAIM_STORAGE, "clean-orphans", ActionUrgency.NORMAL_MAINTENANCE)
            .build();
    when(plugin.evaluateAll(any()))
        .thenReturn(
            Collections.singletonList(
                TableActionEvaluation.necessaryWithRequirement(
                    action,
                    VERSION,
                    VERSION,
                    ExecutionRequirement.optimizerTasks(action.getRequiredCapability()))));
  }

  private static TableActionPlan maintenancePlan(
      ServerTableIdentifier id, ActionPlanContext context) {
    return TableActionPlan.optimizerTasks(
        context.getDescriptor(),
        VERSION,
        context.getProcessId(),
        false,
        Collections.singletonList(new OptimizingDerbyFixture.Descriptor(id.getId())),
        Collections.emptyMap(),
        Collections.emptyMap(),
        0);
  }

  @Test
  void groupChangeRetiresMaintenanceTasksAndRefreshesTheBinding() throws Exception {
    ServerTableIdentifier id = derby.createTable("maintenance-group-change", EPOCH);
    DefaultTableRuntime runtime = runtime(id);
    configureMaintenanceEvaluation();
    when(plugin.plan(any()))
        .thenAnswer(invocation -> maintenancePlan(id, invocation.getArgument(0)));
    try (OptimizingControlPlaneRuntime plane = plane(unused -> OptimizingOwnership.OWNED)) {
      OptimizingGroupCoordinator oldGroup = plane.createGroup("group", GROUP_CONFIG);
      OptimizingGroupCoordinator next = plane.createGroup("next", GROUP_CONFIG);
      try {
        plane.attachAndRecover(runtime, oldGroup);
        runtime.requestManagedEvaluation();
        OptimizingTask task = oldGroup.pollTask(null, "worker", 1, TimeUnit.SECONDS.toNanos(10));
        assertNotNull(task);
        long pid = task.getTaskId().getProcessId();
        assertEquals(TableActionClass.RECLAIM_STORAGE, oldGroup.process(pid).getActionClass());
        CountDownLatch rebound = changeGroup(plane, runtime, next);
        assertTrue(rebound.await(10, TimeUnit.SECONDS));
        assertNull(oldGroup.process(pid));
        assertTrue(OptimizingRecoveryCoordinator.isTerminal(derby.process(pid).getStatus()));
        assertEquals(0, oldGroup.tableCount(OptimizingStatus.IDLE));
        assertEquals(1, next.tableCount(OptimizingStatus.IDLE));
      } finally {
        plane.detach(runtime);
        oldGroup.close();
        next.close();
      }
    }
  }

  @Test
  void detachForgetsAdmittedProcessForDetachedTable() throws Exception {
    ServerTableIdentifier id = derby.createTable("detach-forgets-admitted", EPOCH);
    DefaultTableRuntime runtime = runtime(id);
    configureMaintenanceEvaluation();
    when(plugin.plan(any()))
        .thenAnswer(invocation -> maintenancePlan(id, invocation.getArgument(0)));
    try (OptimizingControlPlaneRuntime plane = plane(unused -> OptimizingOwnership.OWNED)) {
      OptimizingGroupCoordinator group = plane.createGroup("group", GROUP_CONFIG);
      try {
        plane.attachAndRecover(runtime, group);
        runtime.requestManagedEvaluation();
        OptimizingTask task = group.pollTask(null, "worker", 1, TimeUnit.SECONDS.toNanos(10));
        assertNotNull(task);
        long pid = task.getTaskId().getProcessId();
        Field transitionsField =
            OptimizingControlPlaneRuntime.class.getDeclaredField("transitions");
        transitionsField.setAccessible(true);
        TableTransitions transitions = (TableTransitions) transitionsField.get(plane);
        Field admittedIdsField = TableTransitions.class.getDeclaredField("admittedProcessIds");
        admittedIdsField.setAccessible(true);
        Set<?> admittedIds = (Set<?>) admittedIdsField.get(transitions);
        Field admittedByTableField =
            TableTransitions.class.getDeclaredField("admittedProcessesByTable");
        admittedByTableField.setAccessible(true);
        Map<?, ?> admittedByTable = (Map<?, ?>) admittedByTableField.get(transitions);
        assertTrue(admittedIds.contains(pid));
        assertTrue(admittedByTable.containsKey(id.getId()));

        plane.detach(runtime);
        assertFalse(admittedIds.contains(pid));
        assertFalse(admittedByTable.containsKey(id.getId()));
      } finally {
        plane.detach(runtime);
        group.close();
      }
    }
  }

  private static CountDownLatch changeGroup(
      OptimizingControlPlaneRuntime plane,
      DefaultTableRuntime runtime,
      OptimizingGroupCoordinator next) {
    CountDownLatch rebound = new CountDownLatch(1);
    runtime.bindManagedRefresh(
        () -> {
          plane.refreshGroupBinding(runtime, () -> next);
          rebound.countDown();
        });
    runtime.store().begin().updateGroup(previous -> next.groupName()).commit();
    plane.refreshGroupBinding(runtime, () -> next);
    return rebound;
  }

  private void configurePlugin(TableActionClass action) {
    when(plugin.supportedActionClasses(TableFormat.ICEBERG))
        .thenReturn(Collections.singleton(action));
    when(plugin.conflictPolicy(TableFormat.ICEBERG)).thenCallRealMethod();
    when(plugin.isActionEnabled(any(), any())).thenReturn(true);
    when(plugin.isOptimizingEligible(any())).thenReturn(true);
  }

  private OptimizingControlPlaneRuntime plane(
      Function<DefaultTableRuntime, OptimizingOwnership> ownership) {
    return new OptimizingControlPlaneRuntime(
        new Configurations(),
        Collections.singletonMap(TableFormat.ICEBERG, plugin),
        name -> null,
        null,
        null,
        new TaskTimeoutReaper(60_000, 60_000),
        ownership,
        unused -> true);
  }

  private DefaultTableRuntimeStore store(ServerTableIdentifier id) {
    TableRuntimeMeta meta =
        derby.read(TableRuntimeMapper.class, mapper -> mapper.selectRuntime(id.getId()));
    List<StateKey<?>> keys = new ArrayList<>(DefaultTableRuntime.REQUIRED_STATES);
    keys.add(DefaultTableRuntime.DEFAULT_PENDING_INPUT_KEY);
    return new DefaultTableRuntimeStore(
        id,
        meta,
        keys,
        derby.read(
            TableRuntimeMapper.class,
            mapper -> mapper.selectStatesByTableIds(Collections.singletonList(id.getId()))));
  }

  private DefaultTableRuntime runtime(ServerTableIdentifier id) {
    DefaultTableRuntimeStore store = store(id);
    AmoroTable<?> target = derby.table(id);
    when(target.format()).thenReturn(id.getFormat());
    DefaultTableRuntime runtime = new DefaultTableRuntime(store, () -> target);
    store.setTableRuntime(runtime);
    return runtime;
  }
}
