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
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.nullable;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.sun.management.ThreadMXBean;
import org.apache.amoro.ServerTableIdentifier;
import org.apache.amoro.TableFormat;
import org.apache.amoro.api.OptimizingTaskId;
import org.apache.amoro.controlplane.Either;
import org.apache.amoro.controlplane.TransitionResult;
import org.apache.amoro.controlplane.spi.ActionUrgency;
import org.apache.amoro.controlplane.spi.CapabilityTag;
import org.apache.amoro.controlplane.spi.FormatLifecyclePlugin;
import org.apache.amoro.process.ExecuteEngine;
import org.apache.amoro.process.ProcessStatus;
import org.apache.amoro.process.ProcessStatusInfo;
import org.apache.amoro.process.TableProcess;
import org.apache.amoro.process.TableProcessStore;
import org.apache.amoro.server.controlplane.commit.FencedCommitCoordinator;
import org.apache.amoro.server.controlplane.dispatch.ReadyProcessRing;
import org.apache.amoro.server.controlplane.dispatch.TaskTimeoutReaper;
import org.apache.amoro.server.controlplane.envelope.ConfigProfilePool;
import org.apache.amoro.server.controlplane.envelope.FormatCodeRegistry;
import org.apache.amoro.server.controlplane.envelope.TableControlEnvelope;
import org.apache.amoro.server.controlplane.optimizing.ManagedProcessFinalizer;
import org.apache.amoro.server.controlplane.optimizing.ManagedReadyProcessRing;
import org.apache.amoro.server.controlplane.optimizing.OptimizingGroupCoordinator;
import org.apache.amoro.server.controlplane.optimizing.OptimizingRecoveryCoordinator;
import org.apache.amoro.server.controlplane.optimizing.OwnerReconciler;
import org.apache.amoro.server.controlplane.optimizing.PlanningAdmissionCoordinator;
import org.apache.amoro.server.controlplane.optimizing.PlanningMemoryBudget;
import org.apache.amoro.server.controlplane.persistence.ActionLaneStore;
import org.apache.amoro.server.controlplane.persistence.CommitReceiptStore;
import org.apache.amoro.server.controlplane.persistence.VersionPinStore;
import org.apache.amoro.server.controlplane.reconcile.TableLifecycleController;
import org.apache.amoro.server.controlplane.reconcile.TableTransitions;
import org.apache.amoro.server.controlplane.scheduler.AsyncExternalActionTracker;
import org.apache.amoro.server.controlplane.scheduler.BoundedAsyncStagePools;
import org.apache.amoro.server.controlplane.scheduler.SingleFlightMailBoxScheduler;
import org.apache.amoro.server.controlplane.scheduler.SingleFlightMailBoxScheduler.ReconcileResult;
import org.apache.amoro.server.optimizing.OptimizingStatus;
import org.apache.amoro.server.optimizing.TaskRuntime;
import org.apache.amoro.server.persistence.SqlSessionFactoryProvider;
import org.apache.amoro.server.persistence.TableRuntimeMeta;
import org.apache.amoro.server.table.DefaultTableRuntime;
import org.apache.ibatis.executor.Executor;
import org.apache.ibatis.mapping.MappedStatement;
import org.apache.ibatis.plugin.Interceptor;
import org.apache.ibatis.plugin.Intercepts;
import org.apache.ibatis.plugin.Invocation;
import org.apache.ibatis.plugin.Signature;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.lang.management.ManagementFactory;
import java.lang.management.MemoryMXBean;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.LockSupport;

class TestControlPlaneHundredThousandTableScale {
  private static final int TABLES = 100_000;
  private static final int PROFILES = 20;
  private static final String GROUP = "scale-group";

  @BeforeAll
  static void setUpSuite() {
    ControlPlaneDerbyFixture.clearAll();
    System.out.printf("PR07 | %-29s | %12s | %s%n", "metric", "value", "unit");
  }

  @AfterAll
  static void cleanUpDerby() {
    ControlPlaneDerbyFixture.clearAll();
  }

  @Test
  void measuresAllocatedAndResidentUpperBoundWithStartupScatter() throws Exception {
    ThreadMXBean heap = (ThreadMXBean) ManagementFactory.getThreadMXBean();
    assertTrue(heap.isThreadAllocatedMemorySupported());
    heap.setThreadAllocatedMemoryEnabled(true);
    long threadId = Thread.currentThread().getId();
    // Warm up classes and pre-allocate per-table runtime projection sinks before measuring envelope
    // delta.
    ConfigProfilePool warmupPool = new ConfigProfilePool();
    warmupPool.intern(Collections.singletonMap("warmup", "1"));
    RuntimeProjectionSink warmupSink = new RuntimeProjectionSink();
    TableControlEnvelope warmupEnvelope = new TableControlEnvelope(0L, (byte) 0);
    warmupEnvelope.setGroupName(GROUP);
    warmupEnvelope.bindRuntimeProjection(warmupSink::publishControlProjection);
    RuntimeProjectionSink[] projectionSinks = new RuntimeProjectionSink[TABLES];
    for (int i = 0; i < TABLES; i++) {
      projectionSinks[i] = new RuntimeProjectionSink();
    }
    long retainedBefore = settledUsedHeapBytes();
    try (SingleFlightMailBoxScheduler scheduler = offlineClockScheduler()) {
      long start = heap.getThreadAllocatedBytes(threadId);
      ConfigProfilePool pool = new ConfigProfilePool();
      List<Map<String, String>> profiles = new ArrayList<>();
      for (int i = 0; i < PROFILES; i++) {
        profiles.add(
            Collections.singletonMap(
                "self-optimizing.target-size", Long.toString(1024L * (i + 1))));
      }
      List<TableControlEnvelope> envelopes = buildEnvelopes(pool, profiles, projectionSinks);
      long envelopeBytes = heap.getThreadAllocatedBytes(threadId) - start;
      scheduler.registerAndScatter(envelopes, TimeUnit.MINUTES.toNanos(1));
      long bytes = heap.getThreadAllocatedBytes(threadId) - start;
      long retainedAfter = settledUsedHeapBytes();
      long retainedBytes = Math.max(0L, retainedAfter - retainedBefore);
      assertEquals(PROFILES, pool.uniqueProfileCount());
      assertEquals(TABLES, scheduler.envelopeCount());
      assertTrue(scheduler.queuedCount() > 0 && scheduler.queuedCount() <= TABLES);
      long distinctDeadlines =
          envelopes.stream()
              .mapToLong(TableControlEnvelope::getNextDesiredNanos)
              .distinct()
              .limit(2)
              .count();
      assertEquals(2, distinctDeadlines);
      metric("registered_tables", TABLES, "tables");
      metric("profiles", pool.uniqueProfileCount(), "profiles");
      metric("startup_queue", scheduler.queuedCount(), "slots");
      metric("envelope_allocation", envelopeBytes, "bytes");
      metric("envelope_alloc_per_table", (double) envelopeBytes / TABLES, "B/table");
      metric("cohort_allocation", bytes, "bytes");
      metric("cohort_allocation_per_table", (double) bytes / TABLES, "B/table");
      metric("retained_heap_delta", retainedBytes, "bytes");
      metric("retained_heap_per_table", (double) retainedBytes / TABLES, "B/table");
      long sixtyFourMiB = 64L * 1024L * 1024L;
      assertTrue(
          envelopeBytes <= sixtyFourMiB && envelopeBytes <= 384L * TABLES,
          "Envelope allocated bytes: " + envelopeBytes);
      assertTrue(
          bytes <= sixtyFourMiB && bytes <= 384L * TABLES, "Cohort allocated bytes: " + bytes);
      assertTrue(
          retainedBytes <= sixtyFourMiB && retainedBytes <= 384L * TABLES,
          "Retained heap bytes: " + retainedBytes);
    }
  }

  @Test
  void coldPatrolExecutesZeroDatabaseWrites() throws Exception {
    ControlPlaneDerbyFixture derby = new ControlPlaneDerbyFixture();
    WriteCounter counter = new WriteCounter();
    SqlSessionFactoryProvider.getInstance().get().getConfiguration().addInterceptor(counter);
    long coldPatrolNanos = TimeUnit.MINUTES.toNanos(1);
    AtomicLong virtualNanos = new AtomicLong(0L);
    Map<Long, TableLifecycleController> controllersById = new ConcurrentHashMap<>();
    try (BoundedAsyncStagePools pools = new BoundedAsyncStagePools(1, 1, 1, 16, 1, 16);
        AsyncExternalActionTracker tracker = tracker(pools);
        SingleFlightMailBoxScheduler scheduler =
            new SingleFlightMailBoxScheduler(
                4,
                envelope -> {
                  TableLifecycleController controller = controllersById.get(envelope.getTableId());
                  return controller == null
                      ? Either.right(ReconcileResult.of(TransitionResult.COMPLETED))
                      : controller.reconcile(envelope);
                },
                virtualNanos::get,
                new long[] {TimeUnit.MILLISECONDS.toNanos(10)})) {
      VersionPinStore pins = new VersionPinStore();
      ActionLaneStore lanes = new ActionLaneStore();
      CommitReceiptStore receipts = new CommitReceiptStore();
      FencedCommitCoordinator commits = new FencedCommitCoordinator(receipts, pins, lanes);
      ManagedReadyProcessRing ready = new ManagedReadyProcessRing();
      PlanningMemoryBudget budget = new PlanningMemoryBudget(16L * 1024L * 1024L);
      PlanningAdmissionCoordinator planning = new PlanningAdmissionCoordinator(budget, ready);
      OwnerReconciler owners = new OwnerReconciler(receipts, System::currentTimeMillis);
      ManagedProcessFinalizer finalizer =
          new ManagedProcessFinalizer(commits, receipts, pins, lanes);
      OptimizingRecoveryCoordinator recovery =
          new OptimizingRecoveryCoordinator(
              ready, budget, receipts, finalizer, System::currentTimeMillis);
      OptimizingGroupCoordinator group =
          new OptimizingGroupCoordinator(
              GROUP,
              new OptimizingGroupCoordinator.Config(4, 1, 3, 0, false, null),
              planning,
              ready,
              owners,
              recovery,
              new TaskTimeoutReaper(60_000L, 60_000L),
              commits,
              finalizer);
      TableTransitions transitions =
          new TableTransitions(
              pins, lanes, receipts, commits, tracker, pools, engine -> null, coldPatrolNanos);
      DefaultTableRuntime runtime = mock(DefaultTableRuntime.class);
      when(runtime.getFormat()).thenReturn(TableFormat.ICEBERG);
      when(runtime.getOptimizingStatus()).thenReturn(OptimizingStatus.IDLE);
      FormatLifecyclePlugin plugin = mock(FormatLifecyclePlugin.class);
      List<TableLifecycleController> controllers = new ArrayList<>();
      List<TableControlEnvelope> envelopes = new ArrayList<>();
      for (int i = 0; i < 100; i++) {
        final int tableIndex = i;
        ServerTableIdentifier id = derby.createTable("scale-cold-patrol-" + i, 1);
        TableControlEnvelope envelope = new TableControlEnvelope(id.getId(), (byte) 1);
        envelope.setShardEpoch(1);
        envelope.setGroupName(GROUP);
        envelope.observeVersions(42, -1);
        envelope.reconcileVersions(42, -1);
        TableLifecycleController controller =
            new TableLifecycleController(
                envelope,
                runtime,
                plugin,
                () -> {
                  throw new AssertionError("Cold patrol loaded a lake table");
                },
                () -> 1L,
                () -> false,
                e -> scheduler.wakeUp(e, 0L),
                transitions);
        controller.bindOptimizingGroup(
            group,
            null,
            // Exercise both disabled (TableTransitions:447) and enabled idle patrol branches.
            () -> tableIndex % 2 != 0);
        controllers.add(controller);
        controllersById.put(id.getId(), controller);
        envelopes.add(envelope);
      }
      controllers.forEach(controller -> assertEquals(0L, controller.recoverAtStartup()));
      counter.writes = new AtomicInteger();
      try {
        int patrolCycles = 50;
        scheduler.registerAndScatter(envelopes, 0L);
        awaitIdleChecks(scheduler, controllers, controllers.size());
        for (int cycle = 1; cycle <= patrolCycles; cycle++) {
          virtualNanos.addAndGet(coldPatrolNanos);
          scheduler.signalTimeAdvanced();
          awaitIdleChecks(scheduler, controllers, (cycle + 1L) * controllers.size());
        }
        long expectedChecks = (patrolCycles + 1L) * controllers.size();
        long checks =
            controllers.stream().mapToLong(TableLifecycleController::zeroWriteIdleChecks).sum();
        assertEquals(expectedChecks, checks);
        assertEquals(expectedChecks, scheduler.totalReconcileCount());
        metric("cold_tables_patrolled", controllers.size(), "tables");
        metric("idle_reconciles", checks, "reconciles");
        metric("idle_db_writes", counter.writes.get(), "writes");
        assertEquals(0, counter.writes.get());
      } finally {
        counter.writes = null;
        group.close();
      }
    }
  }

  @Test
  void measuresConcurrentSuccessfulPollsWithCapabilityIsolation() throws Exception {
    try (SingleFlightMailBoxScheduler scheduler = offlineClockScheduler()) {
      List<TableControlEnvelope> envelopes =
          registerTables(
              scheduler,
              new ConfigProfilePool(),
              Collections.singletonList(Collections.emptyMap()));
      assertEquals(TABLES, scheduler.envelopeCount());
      ReadyProcessRing ring = new ReadyProcessRing();
      for (int i = 0; i < 1000; i++) {
        long id = envelopes.get(i).getTableId();
        CapabilityTag capability = capability(id);
        List<TaskRuntime<?>> tasks = new ArrayList<>();
        for (int j = 1; j <= 8; j++) {
          tasks.add(new TaskRuntime<>(new OptimizingTaskId(id, j), null));
        }
        ring.registerProcess(
            id,
            id,
            1,
            GROUP,
            ActionUrgency.REWRITE,
            1,
            Collections.singletonMap(capability, tasks));
      }
      assertEquals(1000, ring.readyProcessCount());
      CountDownLatch start = new CountDownLatch(1);
      int optimizerThreads = 100;
      int pollsPerOptimizer = 60;
      ExecutorService workers = Executors.newFixedThreadPool(optimizerThreads);
      java.util.Set<OptimizingTaskId> dispatched = ConcurrentHashMap.newKeySet();
      List<Future<List<Long>>> futures = new ArrayList<>();
      try {
        for (int i = 0; i < optimizerThreads; i++) {
          final int worker = i;
          CapabilityTag expected =
              i % 2 == 0 ? CapabilityTag.CPU_GENERAL : CapabilityTag.GPU_VECTOR;
          futures.add(
              workers.submit(
                  () -> {
                    assertTrue(start.await(5, TimeUnit.SECONDS));
                    List<Long> timings = new ArrayList<>();
                    int successful = 0;
                    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
                    while (successful < pollsPerOptimizer && System.nanoTime() < deadline) {
                      long before = System.nanoTime();
                      TaskRuntime<?> task =
                          ring.pollTask(
                              GROUP,
                              Collections.singleton(expected),
                              "bench-" + worker,
                              worker,
                              (entry, ready, token, thread) -> true);
                      timings.add(System.nanoTime() - before);
                      if (task != null) {
                        assertEquals(expected, capability(task.getProcessId()));
                        assertTrue(dispatched.add(task.getTaskId()));
                        successful++;
                      }
                    }
                    assertEquals(pollsPerOptimizer, successful);
                    return timings;
                  }));
        }
        start.countDown();
        List<Long> timings = new ArrayList<>();
        for (Future<List<Long>> future : futures) {
          timings.addAll(future.get(15, TimeUnit.SECONDS));
        }
        Collections.sort(timings);
        long p99 = timings.get((int) Math.ceil(timings.size() * 0.99) - 1);
        assertEquals(6000, ring.ringMetrics().scheduled);
        assertEquals(6000, dispatched.size());
        assertEquals(2000, ring.readyTaskCount());
        metric("non_ready_tables", TABLES - 1000, "tables");
        metric("ready_processes_at_start", 1000, "processes");
        metric("optimizer_threads", optimizerThreads, "threads");
        metric("poll_attempts", timings.size(), "polls");
        metric("successful_polls", dispatched.size(), "polls");
        metric("poll_p99", p99 / 1_000_000.0, "ms");
        assertTrue(p99 < TimeUnit.MILLISECONDS.toNanos(50), "pollTask P99 ns: " + p99);
      } finally {
        workers.shutdownNow();
      }
    }
  }

  @Test
  void completesFiveHundredConcurrentExternalJobsOnFourPollerThreads() throws Exception {
    int jobs = 500;
    CountDownLatch polled = new CountDownLatch(jobs);
    CountDownLatch completed = new CountDownLatch(jobs);
    AtomicBoolean release = new AtomicBoolean();
    AtomicInteger jobIds = new AtomicInteger();
    AtomicInteger successes = new AtomicInteger();
    java.util.Set<String> seenJobs = ConcurrentHashMap.newKeySet();
    ExecuteEngine engine = mock(ExecuteEngine.class);
    TableProcess process = mock(TableProcess.class);
    java.util.Set<String> intents = ConcurrentHashMap.newKeySet();
    when(engine.submitTableProcess(eq(process), anyString()))
        .thenAnswer(
            call -> {
              intents.add(call.getArgument(1));
              int id = jobIds.getAndIncrement();
              return (id % 2 == 0 ? "spark-" : "flink-") + id;
            });
    when(engine.getStatusInfo(anyString()))
        .thenAnswer(
            call -> {
              if (seenJobs.add(call.getArgument(0))) {
                polled.countDown();
              }
              return ProcessStatusInfo.of(
                  release.get() ? ProcessStatus.SUCCESS : ProcessStatus.RUNNING, "");
            });
    try (BoundedAsyncStagePools pools = new BoundedAsyncStagePools(1, 1, 4, 1024, 1, 1024);
        AsyncExternalActionTracker tracker = tracker(pools)) {
      long start = System.nanoTime();
      for (long id = 1; id <= jobs; id++) {
        assertTrue(
            tracker.trackAndSubmit(
                id,
                id,
                process,
                transientStore(),
                engine,
                (tableId, processId, result) -> {
                  if (result == ProcessStatus.SUCCESS) {
                    successes.incrementAndGet();
                  }
                  completed.countDown();
                }));
      }
      assertTrue(polled.await(15, TimeUnit.SECONDS));
      assertEquals(jobs, tracker.trackedCount());
      int pollers = 0;
      int timers = 0;
      int sleeping = 0;
      for (Map.Entry<Thread, StackTraceElement[]> thread : Thread.getAllStackTraces().entrySet()) {
        String name = thread.getKey().getName();
        if (name.startsWith("ams-external-poller-")) {
          pollers++;
        } else if (name.startsWith("ams-stage-timer-")) {
          timers++;
        } else {
          continue;
        }
        for (StackTraceElement frame : thread.getValue()) {
          if (frame.getClassName().equals("java.lang.Thread")
              && frame.getMethodName().equals("sleep")) {
            sleeping++;
            break;
          }
        }
      }
      assertEquals(4, pollers);
      assertEquals(1, timers);
      assertEquals(0, sleeping);
      release.set(true);
      assertTrue(completed.await(15, TimeUnit.SECONDS));
      assertEquals(jobs, successes.get());
      assertEquals(jobs, jobIds.get());
      verify(engine, times(jobs)).submitTableProcess(eq(process), anyString());
      for (long id = 1; id <= jobs; id++) {
        assertTrue(intents.contains("amoro-" + id + "-" + id + "-r0"));
      }
      assertEquals(0, tracker.trackedCount());
      metric("external_jobs_completed", successes.get(), "jobs");
      metric("external_job_wall_time", (System.nanoTime() - start) / 1_000_000.0, "ms");
      metric("external_poller_threads", pollers, "threads");
      metric("external_timer_threads", timers, "threads");
      metric("external_sleeping_threads", sleeping, "threads");
    }
  }

  private static List<TableControlEnvelope> registerTables(
      SingleFlightMailBoxScheduler scheduler,
      ConfigProfilePool pool,
      List<Map<String, String>> profiles) {
    List<TableControlEnvelope> envelopes = buildEnvelopes(pool, profiles, null);
    scheduler.registerAndScatter(envelopes, TimeUnit.MINUTES.toNanos(1));
    return envelopes;
  }

  private static List<TableControlEnvelope> buildEnvelopes(
      ConfigProfilePool pool,
      List<Map<String, String>> profiles,
      RuntimeProjectionSink[] projectionSinks) {
    FormatCodeRegistry formats = new FormatCodeRegistry();
    byte[] codes = {
      formats.register("ICEBERG"),
      formats.register("MIXED_ICEBERG"),
      formats.register("PAIMON"),
      formats.register(FormatLifecyclePlugin.LANCE_FORMAT_NAME)
    };
    assertEquals(FormatLifecyclePlugin.LANCE_FORMAT_NAME, formats.resolve(codes[3]));
    List<TableControlEnvelope> envelopes = new ArrayList<>(TABLES);
    for (int i = 0; i < TABLES; i++) {
      TableControlEnvelope envelope = new TableControlEnvelope(i + 1, codes[i % codes.length]);
      envelope.setConfigProfileId(pool.intern(profiles.get(i % profiles.size())));
      envelope.setGroupName(GROUP);
      if (projectionSinks != null) {
        envelope.bindRuntimeProjection(projectionSinks[i]::publishControlProjection);
      }
      envelopes.add(envelope);
    }
    return envelopes;
  }

  private static final class RuntimeProjectionSink {
    private TableRuntimeMeta latest;

    void publishControlProjection(TableRuntimeMeta meta) {
      this.latest = meta;
    }
  }

  private static void awaitIdleChecks(
      SingleFlightMailBoxScheduler scheduler,
      List<TableLifecycleController> controllers,
      long expectedChecks) {
    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(15);
    while (System.nanoTime() < deadline) {
      long checks =
          controllers.stream().mapToLong(TableLifecycleController::zeroWriteIdleChecks).sum();
      if (checks >= expectedChecks
          && scheduler.activeWorkerCount() == 0
          && scheduler.queuedCount() == controllers.size()) {
        return;
      }
      LockSupport.parkNanos(TimeUnit.MICROSECONDS.toNanos(200));
    }
    long checks =
        controllers.stream().mapToLong(TableLifecycleController::zeroWriteIdleChecks).sum();
    assertEquals(expectedChecks, checks);
    assertEquals(controllers.size(), scheduler.queuedCount());
  }

  private static long settledUsedHeapBytes() throws InterruptedException {
    MemoryMXBean memory = ManagementFactory.getMemoryMXBean();
    long previous = Long.MAX_VALUE;
    for (int i = 0; i < 4; i++) {
      memory.gc();
      Thread.sleep(25);
      long used = memory.getHeapMemoryUsage().getUsed();
      if (i > 0 && Math.abs(used - previous) < 256 * 1024L) {
        return used;
      }
      previous = used;
    }
    return memory.getHeapMemoryUsage().getUsed();
  }

  private static SingleFlightMailBoxScheduler offlineClockScheduler() {
    return new SingleFlightMailBoxScheduler(
        1,
        ignored -> Either.right(ReconcileResult.of(TransitionResult.COMPLETED)),
        () -> 0L,
        new long[] {TimeUnit.SECONDS.toNanos(1)});
  }

  private static CapabilityTag capability(long processId) {
    return processId % 2 == 0 ? CapabilityTag.GPU_VECTOR : CapabilityTag.CPU_GENERAL;
  }

  private static AsyncExternalActionTracker tracker(BoundedAsyncStagePools pools) {
    return new AsyncExternalActionTracker(
        pools, 10, 60_000, System::nanoTime, new long[] {5, 10, 20});
  }

  private static TableProcessStore transientStore() {
    TableProcessStore store = mock(TableProcessStore.class);
    AtomicReference<ProcessStatus> status = new AtomicReference<>(ProcessStatus.PENDING);
    AtomicReference<String> external = new AtomicReference<>();
    when(store.getStatus()).thenAnswer(call -> status.get());
    when(store.getExternalProcessIdentifier()).thenAnswer(call -> external.get());
    when(store.tryTransitState(
            any(), any(), nullable(String.class), nullable(String.class), any(), any()))
        .thenAnswer(
            call -> {
              status.set(call.getArgument(0));
              external.set(call.getArgument(2));
              return true;
            });
    return store;
  }

  private static void metric(String metric, long value, String unit) {
    System.out.printf(Locale.ROOT, "PR07 | %-29s | %12d | %s%n", metric, value, unit);
  }

  private static void metric(String metric, double value, String unit) {
    System.out.printf(Locale.ROOT, "PR07 | %-29s | %12.6f | %s%n", metric, value, unit);
  }

  @Intercepts(
      @Signature(
          type = Executor.class,
          method = "update",
          args = {MappedStatement.class, Object.class}))
  private static final class WriteCounter implements Interceptor {
    private volatile AtomicInteger writes;

    @Override
    public Object intercept(Invocation invocation) throws Throwable {
      AtomicInteger active = writes;
      if (active != null) {
        active.incrementAndGet();
      }
      return invocation.proceed();
    }
  }
}
