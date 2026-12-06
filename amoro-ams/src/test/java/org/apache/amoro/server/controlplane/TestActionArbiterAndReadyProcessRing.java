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

package org.apache.amoro.server.controlplane;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.apache.amoro.api.BlockableOperation;
import org.apache.amoro.api.OptimizingTaskId;
import org.apache.amoro.controlplane.spi.ActionConflictPolicy;
import org.apache.amoro.controlplane.spi.ActionDescriptor;
import org.apache.amoro.controlplane.spi.ActionUrgency;
import org.apache.amoro.controlplane.spi.CapabilityTag;
import org.apache.amoro.controlplane.spi.TableActionClass;
import org.apache.amoro.controlplane.spi.VersionPin;
import org.apache.amoro.server.controlplane.dispatch.ReadyProcessRing;
import org.apache.amoro.server.controlplane.persistence.ActionLaneEntry;
import org.apache.amoro.server.controlplane.reconcile.ActionArbiter;
import org.apache.amoro.server.optimizing.TaskRuntime;
import org.apache.amoro.server.table.blocker.TableBlocker;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

class TestActionArbiterAndReadyProcessRing {
  @Test
  void checksConflictsLeasesPinsAndPriority() {
    ActionArbiter arbiter = new ActionArbiter(ActionConflictPolicy.lanceVectorIndexSafe());
    ActionDescriptor rewrite = action(TableActionClass.REWRITE_DATA, ActionUrgency.REWRITE, "dt=1");
    ActionDescriptor index = action(TableActionClass.BUILD_INDEX, ActionUrgency.INDEX, "dt=2");
    ActionDescriptor expire =
        action(TableActionClass.EXPIRE_VERSIONS, ActionUrgency.NORMAL_MAINTENANCE, null);
    ActionDescriptor reclaim =
        action(TableActionClass.RECLAIM_STORAGE, ActionUrgency.EMERGENCY, null);
    assertEquals(
        ActionArbiter.RejectionReason.ACTIVE_CONFLICT,
        arbiter.rejectionReason(
            index, singletonLane(rewrite), Collections.emptyList(), Collections.emptyList(), 10));
    assertEquals(
        ActionArbiter.RejectionReason.ACTIVE_CONFLICT,
        arbiter.rejectionReason(
            rewrite, singletonLane(index), Collections.emptyList(), Collections.emptyList(), 10));
    assertEquals(
        ActionArbiter.RejectionReason.ACTIVE_CONFLICT,
        arbiter.rejectionReason(
            rewrite,
            singletonLane(
                action(TableActionClass.REWRITE_DATA, ActionUrgency.REWRITE, "dt=1/bucket=2")),
            Collections.emptyList(),
            Collections.emptyList(),
            10));
    assertEquals(
        ActionArbiter.RejectionReason.ACTIVE_CONFLICT,
        arbiter.rejectionReason(
            expire, singletonLane(reclaim), Collections.emptyList(), Collections.emptyList(), 10));
    TableBlocker lease = new TableBlocker();
    lease.setOperations(Collections.singletonList(BlockableOperation.OPTIMIZE.name()));
    lease.setExpirationTime(20);
    assertEquals(
        ActionArbiter.RejectionReason.BLOCKED_BY_LEASE,
        arbiter.rejectionReason(
            rewrite,
            Collections.emptyList(),
            Collections.singletonList(lease),
            Collections.emptyList(),
            10));
    assertEquals(
        ActionArbiter.RejectionReason.NONE,
        arbiter.rejectionReason(
            rewrite,
            Collections.emptyList(),
            Collections.singletonList(lease),
            Collections.emptyList(),
            20));
    VersionPin pin = VersionPin.of(1, rewrite.getActionClass(), "base", 7, 6, 5);
    assertTrue(arbiter.isBlockedByPins(expire, Collections.singletonList(pin)));
    assertTrue(arbiter.isBlockedByPins(reclaim, Collections.singletonList(pin)));
    assertSame(
        reclaim,
        arbiter
            .selectNextRunnable(
                Arrays.asList(index, rewrite, reclaim, expire),
                Collections.emptyList(),
                Collections.emptyList(),
                Collections.emptyList(),
                10)
            .get());
  }

  @Test
  void dispatchesByCapabilityAndKeepsTasksOnDatabaseFailure() {
    ReadyProcessRing ring = new ReadyProcessRing();
    TaskRuntime<?> cpu = task(1, 1);
    TaskRuntime<?> stale = task(1, 2);
    TaskRuntime<?> gpu = task(1, 3);
    ring.registerProcess(
        5,
        1,
        7,
        "group",
        ActionUrgency.REWRITE,
        1,
        Collections.singletonMap(CapabilityTag.CPU_GENERAL, Arrays.asList(cpu, stale)));
    ring.requeueTask(1, CapabilityTag.GPU_VECTOR, gpu);
    assertNull(ring.pollTask("other", null, "worker", 0, (e, t, k, n) -> true));
    assertThrows(
        IllegalStateException.class,
        () ->
            ring.pollTask(
                "group",
                Collections.emptySet(),
                "worker",
                0,
                (e, t, k, n) -> {
                  assertSame(cpu, t);
                  throw new IllegalStateException("injected DB failure");
                }));
    assertEquals(3, ring.readyTaskCount());
    assertEquals(1, ring.readyProcessCount());
    assertSame(cpu, ring.pollTask("group", null, "worker", 0, (e, t, k, n) -> true));
    assertSame(
        gpu,
        ring.pollTask(
            "group",
            new HashSet<>(Arrays.asList(CapabilityTag.CPU_GENERAL, CapabilityTag.GPU_VECTOR)),
            "worker",
            0,
            (e, t, k, n) -> t != stale));
    assertNull(
        ring.pollTask(
            "group",
            null,
            "worker",
            0,
            (e, t, k, n) -> {
              assertSame(stale, t);
              return false;
            }));
    assertEquals(0, ring.readyProcessCount());
    assertEquals(0, ring.readyTaskCount());
  }

  @Test
  void virtualFinishTimeBalancesQuotaAndUrgency() {
    ReadyProcessRing ring = new ReadyProcessRing();
    register(ring, 1, ActionUrgency.NORMAL_MAINTENANCE, 1, task(1, 1), task(1, 2));
    register(ring, 2, ActionUrgency.EMERGENCY, 1, task(2, 1), task(2, 2), task(2, 3));
    assertEquals(2, poll(ring).getProcessId());
    assertEquals(2, poll(ring).getProcessId());
    assertEquals(1, poll(ring).getProcessId());
    ring.updateQuota(1, 10);
    assertEquals(1, poll(ring).getProcessId());
    assertEquals(2, poll(ring).getProcessId());
  }

  @Test
  void concurrentPollersCanDispatchWhileAnotherDatabaseCommitIsPending() throws Exception {
    ReadyProcessRing ring = new ReadyProcessRing();
    TaskRuntime<?> first = task(1, 1);
    TaskRuntime<?> second = task(2, 1);
    register(ring, 1, ActionUrgency.REWRITE, 1, first);
    register(ring, 2, ActionUrgency.REWRITE, 1, second);
    CountDownLatch pending = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    ExecutorService executor = Executors.newFixedThreadPool(2);
    try {
      Future<TaskRuntime<?>> slow =
          executor.submit(
              () ->
                  ring.pollTask(
                      "group",
                      null,
                      "worker",
                      0,
                      (entry, task, token, thread) -> {
                        assertSame(first, task);
                        pending.countDown();
                        try {
                          assertTrue(release.await(10, TimeUnit.SECONDS));
                        } catch (InterruptedException interrupted) {
                          Thread.currentThread().interrupt();
                          throw new AssertionError(interrupted);
                        }
                        return true;
                      }));
      assertTrue(pending.await(10, TimeUnit.SECONDS));
      assertEquals(2, ring.readyTaskCount());
      assertSame(second, executor.submit(() -> poll(ring)).get(3, TimeUnit.SECONDS));
      assertNull(poll(ring));
      assertEquals(1, ring.readyTaskCount());
      release.countDown();
      assertSame(first, slow.get(10, TimeUnit.SECONDS));
      assertEquals(0, ring.readyTaskCount());
    } finally {
      release.countDown();
      executor.shutdownNow();
    }
  }

  @Test
  void drainsOneHundredSingleCapabilityProcessesAcrossSixteenConcurrentPollers() throws Exception {
    ReadyProcessRing ring = new ReadyProcessRing();
    int processCount = 100;
    int workers = 16;
    for (int i = 1; i <= processCount; i++) {
      register(ring, i, ActionUrgency.REWRITE, 1, task(i, 1));
    }
    ExecutorService executor = Executors.newFixedThreadPool(workers);
    CyclicBarrier start = new CyclicBarrier(workers);
    AtomicInteger polls = new AtomicInteger();
    Set<Long> claimed = ConcurrentHashMap.newKeySet();
    try {
      List<Future<?>> results = new ArrayList<>();
      for (int worker = 0; worker < workers; worker++) {
        results.add(
            executor.submit(
                () -> {
                  start.await(5, TimeUnit.SECONDS);
                  int attempt;
                  // Issue exactly one call per task. Every call has at least one unclaimed task
                  // available.
                  while ((attempt = polls.getAndIncrement()) < processCount) {
                    TaskRuntime<?> result = poll(ring);
                    assertNotNull(result, "poll returned null on request " + attempt);
                    assertTrue(
                        claimed.add(result.getProcessId()),
                        "duplicate claim " + result.getProcessId());
                  }
                  return null;
                }));
      }
      for (Future<?> result : results) {
        result.get(10, TimeUnit.SECONDS);
      }
      assertEquals(processCount, claimed.size());
      assertEquals(0, ring.readyTaskCount());
      assertNull(poll(ring));
    } finally {
      executor.shutdownNow();
    }
  }

  @Test
  void measuresPollP99WithOneThousandReadyProcesses() {
    ReadyProcessRing ring = new ReadyProcessRing();
    for (int i = 1; i <= 1000; i++) {
      register(ring, i, ActionUrgency.REWRITE, 1, task(i, 1), task(i, 2));
    }
    long[] samples = new long[1000];
    for (int i = 0; i < samples.length; i++) {
      long start = System.nanoTime();
      assertNotNull(poll(ring));
      samples[i] = System.nanoTime() - start;
    }
    Arrays.sort(samples);
    System.out.println("ReadyProcessRing poll P99 (ns): " + samples[989]);
    assertTrue(samples[989] < TimeUnit.MILLISECONDS.toNanos(10), "poll P99: " + samples[989]);
    assertEquals(1000, ring.readyProcessCount());
  }

  private static List<ActionLaneEntry> singletonLane(ActionDescriptor action) {
    return Collections.singletonList(
        new ActionLaneEntry(
            1,
            action.getActionClass(),
            action.getActionName(),
            action.getUrgency(),
            "test",
            action.getScopeKey(),
            action.getCreatedAtMillis()));
  }

  private static ActionDescriptor action(
      TableActionClass cls, ActionUrgency urgency, String scope) {
    return ActionDescriptor.builder(cls, cls.name(), urgency).scopeKey(scope).build();
  }

  private static TaskRuntime<?> task(long processId, int taskId) {
    return new TaskRuntime<>(new OptimizingTaskId(processId, taskId), null);
  }

  private static void register(
      ReadyProcessRing ring,
      long processId,
      ActionUrgency urgency,
      double quota,
      TaskRuntime<?>... tasks) {
    ring.registerProcess(
        processId,
        processId,
        7,
        "group",
        urgency,
        quota,
        Collections.singletonMap(CapabilityTag.CPU_GENERAL, Arrays.asList(tasks)));
  }

  private static TaskRuntime<?> poll(ReadyProcessRing ring) {
    return ring.pollTask("group", null, "worker", 0, (e, t, k, n) -> true);
  }
}
