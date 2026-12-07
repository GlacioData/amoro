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
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.sun.management.ThreadMXBean;
import org.apache.amoro.AmoroTable;
import org.apache.amoro.ServerTableIdentifier;
import org.apache.amoro.TableFormat;
import org.apache.amoro.api.OptimizingTask;
import org.apache.amoro.api.OptimizingTaskId;
import org.apache.amoro.api.OptimizingTaskResult;
import org.apache.amoro.controlplane.Either;
import org.apache.amoro.controlplane.TransitionResult;
import org.apache.amoro.controlplane.spi.ActionUrgency;
import org.apache.amoro.controlplane.spi.CapabilityTag;
import org.apache.amoro.controlplane.spi.CommitPublicationProbe;
import org.apache.amoro.controlplane.spi.CommitReceipt;
import org.apache.amoro.controlplane.spi.FormatLifecyclePlugin;
import org.apache.amoro.controlplane.spi.TableActionClass;
import org.apache.amoro.controlplane.spi.VersionPin;
import org.apache.amoro.optimizing.BaseOptimizingInput;
import org.apache.amoro.optimizing.OptimizingType;
import org.apache.amoro.optimizing.TaskMetricsSummary;
import org.apache.amoro.process.ProcessStatus;
import org.apache.amoro.process.StagedTaskDescriptor;
import org.apache.amoro.server.controlplane.commit.FencedCommitCoordinator;
import org.apache.amoro.server.controlplane.commit.FencedCommitCoordinator.CommitOutcome;
import org.apache.amoro.server.controlplane.dispatch.TaskTimeoutReaper;
import org.apache.amoro.server.controlplane.envelope.ConfigProfilePool;
import org.apache.amoro.server.controlplane.envelope.FormatCodeRegistry;
import org.apache.amoro.server.controlplane.envelope.TableControlEnvelope;
import org.apache.amoro.server.controlplane.optimizing.ManagedOptimizingProcess;
import org.apache.amoro.server.controlplane.optimizing.ManagedProcessFinalizer;
import org.apache.amoro.server.controlplane.optimizing.ManagedReadyProcessRing;
import org.apache.amoro.server.controlplane.optimizing.ManagedTask;
import org.apache.amoro.server.controlplane.optimizing.OptimizingGroupCoordinator;
import org.apache.amoro.server.controlplane.optimizing.OptimizingRecoveryCoordinator;
import org.apache.amoro.server.controlplane.optimizing.OwnerReconciler;
import org.apache.amoro.server.controlplane.optimizing.PlanningAdmissionCoordinator;
import org.apache.amoro.server.controlplane.optimizing.PlanningAdmissionCoordinator.PlannedWork;
import org.apache.amoro.server.controlplane.optimizing.PlanningMemoryBudget;
import org.apache.amoro.server.controlplane.persistence.ActionLaneEntry;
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
import org.apache.amoro.server.optimizing.OptimizingTaskMeta;
import org.apache.amoro.server.optimizing.TaskRuntime;
import org.apache.amoro.server.optimizing.TaskRuntime.Status;
import org.apache.amoro.server.persistence.NestedSqlSession;
import org.apache.amoro.server.persistence.OptimizingPayloadCodec;
import org.apache.amoro.server.persistence.PersistentBase;
import org.apache.amoro.server.persistence.SqlSessionFactoryProvider;
import org.apache.amoro.server.persistence.TableRuntimeMeta;
import org.apache.amoro.server.persistence.mapper.OptimizingProcessMapper;
import org.apache.amoro.server.persistence.mapper.TableMetaMapper;
import org.apache.amoro.server.persistence.mapper.TableProcessMapper;
import org.apache.amoro.server.persistence.mapper.TableRuntimeMapper;
import org.apache.amoro.server.table.DefaultTableRuntime;
import org.apache.amoro.utils.SerializationUtil;
import org.apache.commons.dbcp2.BasicDataSource;
import org.apache.ibatis.executor.Executor;
import org.apache.ibatis.executor.statement.StatementHandler;
import org.apache.ibatis.mapping.MappedStatement;
import org.apache.ibatis.plugin.Interceptor;
import org.apache.ibatis.plugin.Intercepts;
import org.apache.ibatis.plugin.Invocation;
import org.apache.ibatis.plugin.Signature;
import org.apache.ibatis.session.Configuration;
import org.apache.ibatis.session.ResultHandler;
import org.apache.ibatis.session.RowBounds;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestMethodOrder;

import javax.sql.DataSource;

import java.io.BufferedReader;
import java.io.Externalizable;
import java.io.File;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.ObjectInput;
import java.io.ObjectOutput;
import java.lang.management.ManagementFactory;
import java.lang.management.MemoryMXBean;
import java.nio.charset.StandardCharsets;
import java.nio.file.Paths;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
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
import java.util.stream.Collectors;

/**
 * Quantitative JDK 11 gate benchmark verifying SC-004 through SC-006 thresholds from {@code
 * specs/009-optimizing-control-plane-unification/quickstart.md} §5.
 */
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class TestOptimizingThroughputAndMemoryBudgetBenchmark {
  private static final int SCALE_TABLES = 100_000;
  private static final int READY_PROCESSES = 1_000;
  private static final long MIB = 1024L * 1024L;
  private static final SqlSpy SQL_SPY = new SqlSpy();
  private static final SessionAccessor SESSION_ACCESSOR = new SessionAccessor();
  private static volatile Object retentionSink;

  @BeforeAll
  static void setUpSuite() {
    ControlPlaneDerbyFixture.clearAll();
    Configuration configuration = SqlSessionFactoryProvider.getInstance().get().getConfiguration();
    configuration.addInterceptor(SQL_SPY);
    System.out.printf("PR14 | %-34s | %14s | %s%n", "metric", "value", "unit");
  }

  @AfterEach
  void resetBetweenBenchmarks() {
    SQL_SPY.stop();
    retentionSink = null;
    ControlPlaneDerbyFixture.clearAll();
  }

  @AfterAll
  static void tearDownSuite() {
    SQL_SPY.stop();
    retentionSink = null;
    ControlPlaneDerbyFixture.clearAll();
  }

  @Test
  @Order(1)
  void metric1IdleTablesRetainedHeapBudget() throws Exception {
    ThreadMXBean threadHeap = (ThreadMXBean) ManagementFactory.getThreadMXBean();
    assertTrue(threadHeap.isThreadAllocatedMemorySupported());
    threadHeap.setThreadAllocatedMemoryEnabled(true);
    long currentThreadId = Thread.currentThread().getId();

    // Warm up classes and pre-allocate per-table runtime projection sinks matching
    // OptimizingControlPlaneRuntime#attachInternal without counting store objects themselves.
    ConfigProfilePool warmupPool = new ConfigProfilePool();
    warmupPool.intern(Collections.singletonMap("self-optimizing.enabled", "true"));
    RuntimeProjectionSink warmupSink = new RuntimeProjectionSink();
    TableControlEnvelope warmupEnvelope = new TableControlEnvelope(0L, (byte) 0);
    warmupEnvelope.setGroupName("warmup-group");
    warmupEnvelope.bindRuntimeProjection(warmupSink::publishControlProjection);

    RuntimeProjectionSink[] projectionSinks = new RuntimeProjectionSink[SCALE_TABLES];
    for (int i = 0; i < SCALE_TABLES; i++) {
      projectionSinks[i] = new RuntimeProjectionSink();
    }

    int groupCount = 10;
    int profileCount = 50;
    String[] groups = new String[groupCount];
    for (int g = 0; g < groupCount; g++) {
      groups[g] = "bench-group-" + g;
    }
    List<Map<String, String>> sharedProfiles = new ArrayList<>(profileCount);
    for (int p = 0; p < profileCount; p++) {
      Map<String, String> props = new HashMap<>();
      props.put("self-optimizing.enabled", "true");
      props.put("self-optimizing.group", groups[p % groupCount]);
      props.put("self-optimizing.target-size", Long.toString(134_217_728L + (p * 1_048_576L)));
      props.put("self-optimizing.minor.trigger.file-count", Integer.toString(8 + (p % 8)));
      sharedProfiles.add(props);
    }

    long heapBefore = settledUsedHeapBytes();
    long allocBefore = threadHeap.getThreadAllocatedBytes(currentThreadId);

    ConfigProfilePool pool = new ConfigProfilePool();
    FormatCodeRegistry formatCodes = new FormatCodeRegistry();
    byte[] codes = {
      formatCodes.register("ICEBERG"),
      formatCodes.register("MIXED_ICEBERG"),
      formatCodes.register("PAIMON"),
      formatCodes.register(FormatLifecyclePlugin.LANCE_FORMAT_NAME)
    };
    TableControlEnvelope[] envelopes = new TableControlEnvelope[SCALE_TABLES];
    for (int i = 0; i < SCALE_TABLES; i++) {
      TableControlEnvelope envelope = new TableControlEnvelope(i + 1L, codes[i % codes.length]);
      envelope.setShardEpoch(1L);
      envelope.setBucketId((short) (i % 100));
      envelope.setGroupName(groups[i % groupCount]);
      envelope.setConfigProfileId(pool.intern(sharedProfiles.get(i % profileCount)));
      envelope.observeVersions(1000L + i, -1L);
      envelope.reconcileVersions(1000L + i, -1L);
      envelope.bindRuntimeProjection(projectionSinks[i]::publishControlProjection);
      envelopes[i] = envelope;
    }
    retentionSink = Arrays.asList(pool, envelopes, projectionSinks);

    long allocatedBytes = threadHeap.getThreadAllocatedBytes(currentThreadId) - allocBefore;
    long retainedBytes = Math.max(0L, settledUsedHeapBytes() - heapBefore);
    // Keep envelopes strongly reachable until after settledUsedHeapBytes() completes.
    assertEquals(SCALE_TABLES, envelopes[SCALE_TABLES - 1].getTableId());
    assertEquals(profileCount, pool.uniqueProfileCount());

    double retainedPerTable = (double) retainedBytes / SCALE_TABLES;
    double allocatedPerTable = (double) allocatedBytes / SCALE_TABLES;
    metric("m1_idle_tables", SCALE_TABLES, "tables");
    metric("m1_retained_heap_total", retainedBytes, "bytes");
    metric("m1_retained_heap_per_table", retainedPerTable, "B/table");
    metric("m1_allocated_heap_total", allocatedBytes, "bytes");
    metric("m1_allocated_heap_per_table", allocatedPerTable, "B/table");

    long maxTotalBytes = 64L * MIB;
    assertTrue(
        retainedBytes <= maxTotalBytes && retainedPerTable <= 384.0,
        "Retained heap exceeded budget: total=" + retainedBytes + " perTable=" + retainedPerTable);
    assertTrue(
        allocatedBytes <= maxTotalBytes && allocatedPerTable <= 384.0,
        "Allocated heap exceeded budget: total="
            + allocatedBytes
            + " perTable="
            + allocatedPerTable);
  }

  @Test
  @Order(2)
  void metric2IdlePatrolExecutesZeroDatabaseWrites() throws Exception {
    ControlPlaneDerbyFixture derby = new ControlPlaneDerbyFixture();
    long coldPatrolNanos = TimeUnit.MINUTES.toNanos(1);
    AtomicLong virtualNanos = new AtomicLong(0L);
    Map<Long, TableLifecycleController> controllersById = new ConcurrentHashMap<>();
    int tableCount = 100;
    String groupName = "bench-idle-group";

    try (BoundedAsyncStagePools pools = new BoundedAsyncStagePools(1, 1, 1, 16, 1, 16);
        AsyncExternalActionTracker tracker =
            new AsyncExternalActionTracker(
                pools, 10, 60_000, System::nanoTime, new long[] {5, 10, 20});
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
      CoordinatorBundle stack = new CoordinatorBundle(groupName, 4, 16L * MIB);
      TableTransitions transitions =
          new TableTransitions(
              stack.pins,
              stack.lanes,
              stack.receipts,
              stack.commits,
              tracker,
              pools,
              engine -> null,
              coldPatrolNanos);
      DefaultTableRuntime runtime = mock(DefaultTableRuntime.class);
      when(runtime.getFormat()).thenReturn(TableFormat.ICEBERG);
      when(runtime.getOptimizingStatus()).thenReturn(OptimizingStatus.IDLE);
      FormatLifecyclePlugin plugin = mock(FormatLifecyclePlugin.class);
      List<TableLifecycleController> controllers = new ArrayList<>(tableCount);
      List<TableControlEnvelope> envelopes = new ArrayList<>(tableCount);
      for (int i = 0; i < tableCount; i++) {
        final int tableIndex = i;
        ServerTableIdentifier id = derby.createTable("bench-idle-patrol-" + i, 1L);
        TableControlEnvelope envelope = new TableControlEnvelope(id.getId(), (byte) 1);
        envelope.setShardEpoch(1L);
        envelope.setGroupName(groupName);
        envelope.observeVersions(100L, -1L);
        envelope.reconcileVersions(100L, -1L);
        TableLifecycleController controller =
            new TableLifecycleController(
                envelope,
                runtime,
                plugin,
                () -> {
                  throw new AssertionError("Idle patrol must not load lakehouse tables");
                },
                () -> 1L,
                () -> false,
                e -> scheduler.wakeUp(e, 0L),
                transitions);
        controller.bindOptimizingGroup(
            stack.group,
            null,
            // Exercise both optimizing-disabled (TableTransitions:447) and enabled idle paths.
            () -> tableIndex % 2 != 0);
        controllers.add(controller);
        controllersById.put(id.getId(), controller);
        envelopes.add(envelope);
      }

      SQL_SPY.start();
      try {
        int sustainedCycles = 50;
        scheduler.registerAndScatter(envelopes, 0L);
        awaitIdleChecks(scheduler, controllers, tableCount);
        int queriesAfterRestore = SQL_SPY.queryCount();
        for (int cycle = 1; cycle <= sustainedCycles; cycle++) {
          virtualNanos.addAndGet(coldPatrolNanos);
          scheduler.signalTimeAdvanced();
          awaitIdleChecks(scheduler, controllers, (cycle + 1L) * tableCount);
        }
        long idleChecks =
            controllers.stream().mapToLong(TableLifecycleController::zeroWriteIdleChecks).sum();
        int dbWrites = SQL_SPY.executorUpdateCount();
        int jdbcWrites = SQL_SPY.statementUpdateCount();
        int steadyStateReads = SQL_SPY.queryCount() - queriesAfterRestore;

        metric("m2_patrolled_tables", tableCount, "tables");
        metric("m2_idle_reconciles", idleChecks, "reconciles");
        metric("m2_idle_db_writes", dbWrites, "writes");
        metric("m2_idle_jdbc_writes", jdbcWrites, "statements");
        metric("m2_steady_state_db_reads", steadyStateReads, "reads");

        assertEquals((sustainedCycles + 1L) * tableCount, idleChecks);
        assertEquals(0, dbWrites);
        assertEquals(0, jdbcWrites);
        assertEquals(0, steadyStateReads);
      } finally {
        SQL_SPY.stop();
        stack.group.close();
      }
    }
  }

  @Test
  @Order(3)
  void metric3ConcurrentPollLatencyAndThroughputAt100kScale() throws Exception {
    ControlPlaneDerbyFixture derby = new ControlPlaneDerbyFixture();
    String groupName = "bench-ready-group";
    int tasksPerProcess = 3;
    long epoch = 1L;

    List<Long> readyTableIds = new ArrayList<>(READY_PROCESSES);
    List<Long> readyProcessIds = new ArrayList<>(READY_PROCESSES);
    List<TaskRuntime<?>> allTasks = new ArrayList<>(READY_PROCESSES * tasksPerProcess);

    // Seed 1,000 ready tables/processes/tasks into Derby in batched transactions.
    for (int batchStart = 0; batchStart < READY_PROCESSES; batchStart += 100) {
      final int start = batchStart;
      final int end = Math.min(READY_PROCESSES, batchStart + 100);
      derby.transaction(
          () -> {
            List<TaskRuntime<? extends StagedTaskDescriptor<? extends BaseOptimizingInput, ?, ?>>>
                batchTasks = new ArrayList<>((end - start) * tasksPerProcess);
            for (int i = start; i < end; i++) {
              ServerTableIdentifier id =
                  ServerTableIdentifier.of(
                      "bench_cat", "bench_db", "ready_tbl_" + i, TableFormat.ICEBERG);
              derby.write(TableMetaMapper.class, m -> m.insertTable(id));
              TableRuntimeMeta meta = new TableRuntimeMeta();
              meta.setTableId(id.getId());
              meta.setGroupName(groupName);
              meta.setStatusCode(300);
              meta.setShardEpoch(epoch);
              derby.write(TableRuntimeMapper.class, m -> m.insertRuntime(meta));

              long pid = 500_000L + i;
              derby.createRunningProcess(id.getId(), pid);
              readyTableIds.add(id.getId());
              readyProcessIds.add(pid);
              for (int tid = 1; tid <= tasksPerProcess; tid++) {
                TaskRuntime<BenchDescriptor> task =
                    new TaskRuntime<>(
                        new OptimizingTaskId(pid, tid), new BenchDescriptor(id.getId()));
                batchTasks.add(task);
                allTasks.add(task);
              }
            }
            derby.write(OptimizingProcessMapper.class, m -> m.insertTaskRuntimes(batchTasks));
          });
    }

    CoordinatorBundle stack = new CoordinatorBundle(groupName, 4, 128L * MIB);
    byte[] encodedSuccessOutput = OptimizingPayloadCodec.encode("bench-ok");

    try (SingleFlightMailBoxScheduler scheduler =
        new SingleFlightMailBoxScheduler(
            1,
            ignored -> Either.right(ReconcileResult.of(TransitionResult.COMPLETED)),
            () -> 0L,
            new long[] {TimeUnit.SECONDS.toNanos(1)})) {
      List<TableControlEnvelope> allEnvelopes = new ArrayList<>(SCALE_TABLES);
      for (int i = 0; i < READY_PROCESSES; i++) {
        long tableId = readyTableIds.get(i);
        long pid = readyProcessIds.get(i);
        TableControlEnvelope envelope = new TableControlEnvelope(tableId, (byte) 0);
        envelope.setShardEpoch(epoch);
        envelope.setGroupName(groupName);
        long gen = envelope.useManagedSpecGeneration();
        List<ManagedTask> managedTasks = new ArrayList<>(tasksPerProcess);
        long totalInputBytes = 0L;
        int baseIdx = i * tasksPerProcess;
        for (int t = 0; t < tasksPerProcess; t++) {
          ManagedTask prepared = ManagedTask.planned(allTasks.get(baseIdx + t));
          managedTasks.add(prepared);
          totalInputBytes += prepared.inputBytes();
        }
        assertTrue(stack.budget.reservePayload(tableId, gen, totalInputBytes));
        ManagedOptimizingProcess process =
            stack.group.createProcess(
                envelope,
                pid,
                TableActionClass.REWRITE_DATA,
                OptimizingType.MAJOR,
                CapabilityTag.CPU_GENERAL,
                false,
                false,
                managedTasks);
        assertTrue(stack.group.admit(process, null, () -> {}));
        allEnvelopes.add(envelope);
      }
      // Register remaining 99,000 idle tables in the scheduler cohort (total = 100,000 tables).
      long nextSyntheticId = 1_000_000L;
      for (int i = READY_PROCESSES; i < SCALE_TABLES; i++) {
        TableControlEnvelope idle = new TableControlEnvelope(nextSyntheticId + i, (byte) 0);
        idle.setGroupName(groupName);
        allEnvelopes.add(idle);
      }
      scheduler.registerAndScatter(allEnvelopes, TimeUnit.HOURS.toNanos(1));
      assertEquals(SCALE_TABLES, scheduler.envelopeCount());

      // Warm up Derby SQL plan caches, TaskAssignments, and JIT before recording latencies.
      int warmupTarget = 40;
      for (int w = 0; w < warmupTarget; w++) {
        OptimizingTask warmTask =
            stack.group.pollTask(
                Collections.singleton(CapabilityTag.CPU_GENERAL), "warmup-opt", w, 0L);
        assertNotNull(warmTask);
        assertTrue(stack.group.ackTask("warmup-opt", w, warmTask.getTaskId()));
        assertTrue(
            stack.group.completeTask(
                "warmup-opt",
                new OptimizingTaskResult(warmTask.getTaskId(), w)
                    .setSummary(warmTask.getProperties())
                    .setTaskOutput(encodedSuccessOutput)));
      }

      int optimizerThreads = 16;
      int measuredTasks = 1_600;
      AtomicInteger remaining = new AtomicInteger(measuredTasks);
      CountDownLatch startLatch = new CountDownLatch(1);
      ExecutorService pool = Executors.newFixedThreadPool(optimizerThreads);
      List<Future<List<Long>>> futures = new ArrayList<>(optimizerThreads);
      try {
        for (int t = 0; t < optimizerThreads; t++) {
          final String token = "bench-opt-" + t;
          final int threadIdx = t;
          futures.add(
              pool.submit(
                  () -> {
                    assertTrue(startLatch.await(5, TimeUnit.SECONDS));
                    List<Long> pollNanos = new ArrayList<>();
                    while (true) {
                      int ticket = remaining.getAndDecrement();
                      if (ticket <= 0) {
                        break;
                      }
                      long t0 = System.nanoTime();
                      OptimizingTask task =
                          stack.group.pollTask(
                              Collections.singleton(CapabilityTag.CPU_GENERAL),
                              token,
                              threadIdx,
                              0L);
                      long elapsed = System.nanoTime() - t0;
                      if (task == null) {
                        continue;
                      }
                      pollNanos.add(elapsed);
                      assertTrue(stack.group.ackTask(token, threadIdx, task.getTaskId()));
                      assertTrue(
                          stack.group.completeTask(
                              token,
                              new OptimizingTaskResult(task.getTaskId(), threadIdx)
                                  .setSummary(task.getProperties())
                                  .setTaskOutput(encodedSuccessOutput)));
                    }
                    return pollNanos;
                  }));
        }
        long benchStart = System.nanoTime();
        startLatch.countDown();
        List<Long> allPollNanos = new ArrayList<>(measuredTasks);
        for (Future<List<Long>> future : futures) {
          allPollNanos.addAll(future.get(15, TimeUnit.SECONDS));
        }
        long totalElapsedNanos = System.nanoTime() - benchStart;
        assertEquals(measuredTasks, allPollNanos.size());

        Collections.sort(allPollNanos);
        double p50Ms = percentileMs(allPollNanos, 0.50);
        double p95Ms = percentileMs(allPollNanos, 0.95);
        double p99Ms = percentileMs(allPollNanos, 0.99);
        double elapsedSec = totalElapsedNanos / 1_000_000_000.0;
        double pollOpsPerSec = allPollNanos.size() / elapsedSec;
        double fullLifecycleOpsPerSec = (allPollNanos.size() * 3.0) / elapsedSec;

        metric("m3_registered_tables", scheduler.envelopeCount(), "tables");
        metric("m3_ready_processes", READY_PROCESSES, "processes");
        metric("m3_optimizer_threads", optimizerThreads, "threads");
        metric("m3_polled_acked_completed", allPollNanos.size(), "tasks");
        metric("m3_poll_p50", p50Ms, "ms");
        metric("m3_poll_p95", p95Ms, "ms");
        metric("m3_poll_p99", p99Ms, "ms");
        metric("m3_poll_throughput", pollOpsPerSec, "polls/s");
        metric("m3_total_lifecycle_qps", fullLifecycleOpsPerSec, "ops/s");

        assertTrue(p99Ms < 10.0, "Concurrent pollTask P99 latency >= 10 ms: " + p99Ms);
      } finally {
        pool.shutdownNow();
        stack.group.close();
      }
    }
  }

  @Test
  @Order(4)
  void metric4BatchCancelExecutesSingleUpdateSql() throws Exception {
    ControlPlaneDerbyFixture derby = new ControlPlaneDerbyFixture();
    String groupName = "bench-cancel-group";
    int taskCount = 500;
    long epoch = 3L;
    long pid = 900_001L;
    ServerTableIdentifier id = derby.createTable("bench-batch-cancel", epoch);
    derby.transaction(
        () -> {
          TableRuntimeMeta runtimeMeta =
              derby.read(TableRuntimeMapper.class, mapper -> mapper.selectRuntime(id.getId()));
          runtimeMeta.setGroupName(groupName);
          runtimeMeta.setStatusCode(300);
          derby.write(TableRuntimeMapper.class, mapper -> mapper.updateRuntime(runtimeMeta));
        });
    derby.createRunningProcess(id.getId(), pid);

    List<TaskRuntime<? extends StagedTaskDescriptor<? extends BaseOptimizingInput, ?, ?>>>
        seededTasks = new ArrayList<>(taskCount);
    for (int i = 1; i <= taskCount; i++) {
      seededTasks.add(
          new TaskRuntime<>(new OptimizingTaskId(pid, i), new BenchDescriptor(id.getId())));
    }
    derby.write(OptimizingProcessMapper.class, mapper -> mapper.insertTaskRuntimes(seededTasks));

    CoordinatorBundle stack = new CoordinatorBundle(groupName, 2, 16L * MIB);
    try {
      TableControlEnvelope envelope = new TableControlEnvelope(id.getId(), (byte) 0);
      envelope.setShardEpoch(epoch);
      envelope.setGroupName(groupName);
      envelope.setTargetQuota(200.0);
      long gen = envelope.useManagedSpecGeneration();
      List<ManagedTask> managedTasks = new ArrayList<>(taskCount);
      long totalInputBytes = 0L;
      for (TaskRuntime<?> task : seededTasks) {
        ManagedTask prepared = ManagedTask.planned(task);
        managedTasks.add(prepared);
        totalInputBytes += prepared.inputBytes();
      }
      assertTrue(stack.budget.reservePayload(id.getId(), gen, totalInputBytes));
      ManagedOptimizingProcess process =
          stack.group.createProcess(
              envelope,
              pid,
              TableActionClass.REWRITE_DATA,
              OptimizingType.MAJOR,
              CapabilityTag.CPU_GENERAL,
              false,
              false,
              managedTasks);
      assertTrue(stack.group.admit(process, null, () -> {}));

      // Move 50 tasks to ACKED and 50 tasks to SCHEDULED alongside 400 PLANNED tasks.
      for (int i = 0; i < 100; i++) {
        String worker = i < 50 ? "cancel-worker-acked" : "cancel-worker-sched";
        int threadId = i;
        OptimizingTask polled =
            stack.group.pollTask(
                Collections.singleton(CapabilityTag.CPU_GENERAL), worker, threadId, 0L);
        assertNotNull(polled);
        if (i < 50) {
          assertTrue(stack.group.ackTask(worker, threadId, polled.getTaskId()));
        }
      }

      assertTrue(process.requestCancel());
      SQL_SPY.start();
      boolean reconciled;
      try {
        reconciled = stack.group.reconcileCancellation(pid);
      } finally {
        SQL_SPY.stop();
      }
      assertTrue(reconciled);

      int taskRuntimeUpdates = SQL_SPY.taskRuntimeUpdateCount();
      int taskRuntimeJdbcUpdates = SQL_SPY.taskRuntimeJdbcUpdateCount();
      int totalUpdates = SQL_SPY.executorUpdateCount();
      int jdbcUpdates = SQL_SPY.statementUpdateCount();
      List<OptimizingTaskMeta> metas =
          derby.read(
              OptimizingProcessMapper.class,
              mapper -> mapper.selectOptimizeTaskMetasWithoutFailReasonByProcess(id.getId(), pid));
      long canceledCount =
          metas.stream().filter(task -> task.getStatus() == Status.CANCELED).count();

      metric("m4_canceled_tasks", canceledCount, "tasks");
      metric("m4_batch_cancel_sql_count", taskRuntimeUpdates, "SQLs");
      metric("m4_batch_cancel_jdbc_count", taskRuntimeJdbcUpdates, "SQLs");
      metric("m4_total_executor_updates", totalUpdates, "SQLs");
      metric("m4_total_jdbc_updates", jdbcUpdates, "SQLs");

      assertEquals(taskCount, canceledCount);
      assertEquals(1, taskRuntimeUpdates);
      assertEquals(1, taskRuntimeJdbcUpdates);
      int remainingUnfinished =
          derby.read(
              OptimizingProcessMapper.class,
              mapper -> mapper.countUnfinishedTasks(id.getId(), pid));
      assertEquals(0, remainingUnfinished);
    } finally {
      stack.group.close();
    }
  }

  @Test
  @Order(5)
  void metric5RemoteCommitHoldsZeroDbConnectionsAndZeroLockTime() throws Exception {
    ControlPlaneDerbyFixture derby = new ControlPlaneDerbyFixture();
    long epoch = 7L;
    long basePid = 910_001L;

    DataSource rawDataSource =
        SqlSessionFactoryProvider.getInstance()
            .get()
            .getConfiguration()
            .getEnvironment()
            .getDataSource();
    assertTrue(rawDataSource instanceof BasicDataSource);
    BasicDataSource pool = (BasicDataSource) rawDataSource;

    double remoteCommitMs = 0.0;
    double dbHoldMs = 0.0;
    int maxCommitThreadConns = 0;
    int maxActiveDuringRemoteCommit = 0;

    for (int attempt = 0; attempt < 3; attempt++) {
      long pid = basePid + attempt;
      ServerTableIdentifier id = derby.createTable("bench-zero-lock-commit-" + attempt, epoch);
      AmoroTable<?> table = derby.table(id);
      derby.createRunningProcess(id.getId(), pid);

      CommitReceiptStore receipts = new CommitReceiptStore();
      VersionPinStore pins = new VersionPinStore();
      ActionLaneStore lanes = new ActionLaneStore();
      receipts.bindEmpty(id.getId(), CommitReceipt.empty(pid, epoch, 1L), epoch);
      pins.addPin(
          id.getId(), VersionPin.of(pid, TableActionClass.REWRITE_DATA, 11L, 100L, 1L), epoch);
      lanes.registerLane(
          id.getId(),
          new ActionLaneEntry(
              pid,
              TableActionClass.REWRITE_DATA,
              "MAJOR",
              ActionUrgency.REWRITE,
              "AMORO",
              null,
              1L),
          epoch);
      FencedCommitCoordinator coordinator = new FencedCommitCoordinator(receipts, pins, lanes);

      long settleDeadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(500);
      while (pool.getNumActive() > 0 && System.nanoTime() < settleDeadline) {
        LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(2));
      }

      AtomicInteger attemptActivePool = new AtomicInteger();
      AtomicInteger attemptCommitThreadConns = new AtomicInteger();
      AtomicInteger attemptRemoteSqlOps = new AtomicInteger();
      AtomicBoolean sessionActive = new AtomicBoolean();
      AtomicLong remoteCommitDurationNanos = new AtomicLong();
      AtomicLong dbHoldDuringCommitNanos = new AtomicLong();

      SQL_SPY.startCommitThreadTracking(Thread.currentThread());
      int externalOpsBeforeRemote = 0;
      int externalOpsAfterRemote = 0;
      final AtomicInteger capturedExternalBefore = new AtomicInteger();
      final AtomicInteger capturedExternalAfter = new AtomicInteger();
      CommitOutcome outcome;
      try {
        outcome =
            coordinator.commit(
                id.getId(),
                pid,
                epoch,
                CommitReceipt.defaultCommitToken(pid),
                table,
                () -> false,
                () -> {
                  SQL_SPY.resetCommitThreadSqlOps();
                  capturedExternalBefore.set(SQL_SPY.nonCommitThreadSqlOps());
                  long commitStart = System.nanoTime();
                  for (int sample = 0; sample < 10; sample++) {
                    boolean activeSession = NestedSqlSession.hasActiveSession();
                    boolean activeTx = SQL_SPY.isCommitThreadTxOpen();
                    int sqlOps = SQL_SPY.commitThreadSqlOpCount();
                    if (activeSession) {
                      sessionActive.set(true);
                    }
                    if (activeSession || activeTx || sqlOps > 0) {
                      attemptCommitThreadConns.accumulateAndGet(1, Math::max);
                      dbHoldDuringCommitNanos.addAndGet(TimeUnit.MILLISECONDS.toNanos(20));
                    }
                    attemptRemoteSqlOps.accumulateAndGet(sqlOps, Math::max);
                    attemptActivePool.accumulateAndGet(pool.getNumActive(), Math::max);
                    LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(20));
                  }
                  boolean activeSession = NestedSqlSession.hasActiveSession();
                  boolean activeTx = SQL_SPY.isCommitThreadTxOpen();
                  int sqlOps = SQL_SPY.commitThreadSqlOpCount();
                  if (activeSession) {
                    sessionActive.set(true);
                  }
                  if (activeSession || activeTx || sqlOps > 0) {
                    attemptCommitThreadConns.accumulateAndGet(1, Math::max);
                  }
                  attemptRemoteSqlOps.accumulateAndGet(sqlOps, Math::max);
                  attemptActivePool.accumulateAndGet(pool.getNumActive(), Math::max);
                  remoteCommitDurationNanos.set(System.nanoTime() - commitStart);
                  capturedExternalAfter.set(SQL_SPY.nonCommitThreadSqlOps());
                },
                CommitPublicationProbe.unsupported());
      } finally {
        SQL_SPY.stop();
      }
      externalOpsBeforeRemote = capturedExternalBefore.get();
      externalOpsAfterRemote = capturedExternalAfter.get();

      assertEquals(CommitOutcome.COMMITTED, outcome);
      assertEquals(ProcessStatus.SUCCESS, derby.process(pid).getStatus());
      remoteCommitMs = remoteCommitDurationNanos.get() / 1_000_000.0;
      dbHoldMs = dbHoldDuringCommitNanos.get() / 1_000_000.0;
      maxCommitThreadConns = attemptCommitThreadConns.get();
      maxActiveDuringRemoteCommit = attemptActivePool.get();

      assertTrue(remoteCommitMs >= 195.0, "Simulated remote commit too short: " + remoteCommitMs);
      assertEquals(0, maxCommitThreadConns);
      assertEquals(0, attemptRemoteSqlOps.get());
      assertEquals(0L, dbHoldDuringCommitNanos.get());
      assertFalse(sessionActive.get());

      boolean backgroundDaemonRanDuringWindow = externalOpsAfterRemote > externalOpsBeforeRemote;
      if (maxActiveDuringRemoteCommit == 0 || !backgroundDaemonRanDuringWindow) {
        break;
      }
    }

    metric("m5_remote_commit_duration", remoteCommitMs, "ms");
    metric("m5_db_lock_hold_during_commit", dbHoldMs, "ms");
    metric("m5_active_jdbc_conns_during", maxCommitThreadConns, "conns");
    metric("m5_pool_active_observed", maxActiveDuringRemoteCommit, "conns");

    assertEquals(0, maxActiveDuringRemoteCommit);
  }

  @Test
  @Order(6)
  void metric6BoundedPlanningMemoryBudgetZeroLeakAndStreamingCodec() throws Exception {
    ControlPlaneDerbyFixture derby = new ControlPlaneDerbyFixture();
    long maxBudgetBytes = 2L * MIB;
    PlanningMemoryBudget budget = new PlanningMemoryBudget(maxBudgetBytes);
    ManagedReadyProcessRing ring = new ManagedReadyProcessRing();
    PlanningAdmissionCoordinator planning = new PlanningAdmissionCoordinator(budget, ring);
    CommitReceiptStore receipts = new CommitReceiptStore();
    VersionPinStore pins = new VersionPinStore();
    ActionLaneStore lanes = new ActionLaneStore();
    OwnerReconciler owners = new OwnerReconciler(receipts, System::currentTimeMillis);
    FencedCommitCoordinator commits = new FencedCommitCoordinator(receipts, pins, lanes);
    ManagedProcessFinalizer finalizer = new ManagedProcessFinalizer(commits, receipts, pins, lanes);
    OptimizingRecoveryCoordinator recovery =
        new OptimizingRecoveryCoordinator(
            ring, budget, receipts, finalizer, System::currentTimeMillis);
    TaskTimeoutReaper timeouts = new TaskTimeoutReaper(60_000L, 60_000L);

    int workerThreads = 8;
    int waves = 48;
    OptimizingGroupCoordinator[] groups = new OptimizingGroupCoordinator[workerThreads];
    for (int w = 0; w < workerThreads; w++) {
      groups[w] =
          new OptimizingGroupCoordinator(
              "budget-group-" + w,
              new OptimizingGroupCoordinator.Config(8, 2, 3, 0, false, null),
              planning,
              ring,
              owners,
              recovery,
              timeouts,
              commits,
              finalizer);
    }

    ServerTableIdentifier[] waveTables = new ServerTableIdentifier[waves];
    for (int i = 0; i < waves; i++) {
      int workerIdx = i % workerThreads;
      ServerTableIdentifier tableId =
          ServerTableIdentifier.of(
              "budget_cat", "budget_db", "budget_tbl_" + i, TableFormat.ICEBERG);
      derby.write(TableMetaMapper.class, m -> m.insertTable(tableId));
      TableRuntimeMeta meta = new TableRuntimeMeta();
      meta.setTableId(tableId.getId());
      meta.setGroupName(groups[workerIdx].groupName());
      meta.setStatusCode(300);
      meta.setShardEpoch(1L);
      derby.write(TableRuntimeMapper.class, m -> m.insertRuntime(meta));
      waveTables[i] = tableId;
    }

    byte[] encodedSuccessOutput = OptimizingPayloadCodec.encode("bench-ok");
    AtomicLong peakBudgetBytes = new AtomicLong();
    AtomicInteger completedProcesses = new AtomicInteger();
    AtomicInteger canceledProcesses = new AtomicInteger();
    AtomicInteger detachedProcesses = new AtomicInteger();
    AtomicInteger rejectedPlans = new AtomicInteger();

    ExecutorService workers = Executors.newFixedThreadPool(workerThreads);
    CountDownLatch startLatch = new CountDownLatch(1);
    List<Future<?>> futures = new ArrayList<>(workerThreads);
    try {
      for (int w = 0; w < workerThreads; w++) {
        final int workerIdx = w;
        final OptimizingGroupCoordinator group = groups[workerIdx];
        final String workerToken = "budget-worker-" + workerIdx;
        futures.add(
            workers.submit(
                () -> {
                  assertTrue(startLatch.await(5, TimeUnit.SECONDS));
                  for (int wave = workerIdx; wave < waves; wave += workerThreads) {
                    ServerTableIdentifier tableId = waveTables[wave];
                    long pid = 950_000L + wave;
                    TableControlEnvelope envelope =
                        new TableControlEnvelope(tableId.getId(), (byte) 0);
                    envelope.setShardEpoch(1L);
                    envelope.setGroupName(group.groupName());
                    envelope.useManagedSpecGeneration();

                    long analysisBytes = 32_768L + ((wave % 4) * 16_384L);
                    assertTrue(group.reserveAnalysis(envelope, analysisBytes));
                    recordPeak(budget, peakBudgetBytes, maxBudgetBytes);

                    int mode = wave % 4;
                    if (mode == 0) {
                      // Budget saturation/reject path followed by automatic detach release.
                      boolean planned =
                          group.plan(
                              envelope,
                              () -> true,
                              () -> true,
                              () -> new PlannedWork(maxBudgetBytes + 1L, (session, fence) -> true));
                      assertFalse(planned);
                      rejectedPlans.incrementAndGet();
                      recordPeak(budget, peakBudgetBytes, maxBudgetBytes);
                      continue;
                    }

                    int tasksInWave = mode == 1 ? 2 : 3;
                    List<
                            TaskRuntime<
                                ? extends
                                    StagedTaskDescriptor<? extends BaseOptimizingInput, ?, ?>>>
                        taskRuntimes = new ArrayList<>(tasksInWave);
                    List<ManagedTask> managedTasks = new ArrayList<>(tasksInWave);
                    long totalPayloadBytes = 0L;
                    for (int tid = 1; tid <= tasksInWave; tid++) {
                      TaskRuntime<BenchDescriptor> runtimeTask =
                          new TaskRuntime<>(
                              new OptimizingTaskId(pid, tid), new BenchDescriptor(tableId.getId()));
                      taskRuntimes.add(runtimeTask);
                      ManagedTask managed = ManagedTask.planned(runtimeTask);
                      managedTasks.add(managed);
                      totalPayloadBytes += managed.inputBytes();
                    }

                    final AtomicReference<ManagedOptimizingProcess> admitted =
                        new AtomicReference<>();
                    long payloadReserveBytes = totalPayloadBytes + 65_536L;
                    boolean planned =
                        group.plan(
                            envelope,
                            () -> true,
                            () -> true,
                            () ->
                                new PlannedWork(
                                    payloadReserveBytes,
                                    (session, fence) -> {
                                      SESSION_ACCESSOR.insertProcessAndTasks(
                                          session, tableId.getId(), pid, taskRuntimes);
                                      ManagedOptimizingProcess process =
                                          group.createProcess(
                                              envelope,
                                              pid,
                                              TableActionClass.REWRITE_DATA,
                                              OptimizingType.MAJOR,
                                              CapabilityTag.CPU_GENERAL,
                                              false,
                                              false,
                                              managedTasks);
                                      admitted.set(process);
                                      NestedSqlSession.registerAfterCommit(
                                          () -> assertTrue(group.admit(process, null, () -> {})));
                                      return true;
                                    }));
                    if (!planned) {
                      // Contentious peak budget rejected another concurrent plan cleanly.
                      rejectedPlans.incrementAndGet();
                      recordPeak(budget, peakBudgetBytes, maxBudgetBytes);
                      continue;
                    }
                    recordPeak(budget, peakBudgetBytes, maxBudgetBytes);
                    assertNotNull(admitted.get());

                    if (mode == 1) {
                      // Complete all tasks through OptimizingGroupCoordinator (input->output trade)
                      // then retire at end of commit via group.finished(...).
                      for (int t = 0; t < tasksInWave; t++) {
                        OptimizingTask polled =
                            group.pollTask(
                                Collections.singleton(CapabilityTag.CPU_GENERAL),
                                workerToken,
                                0,
                                0L);
                        assertNotNull(polled);
                        assertTrue(group.ackTask(workerToken, 0, polled.getTaskId()));
                        assertTrue(
                            group.completeTask(
                                workerToken,
                                new OptimizingTaskResult(polled.getTaskId(), 0)
                                    .setSummary(polled.getProperties())
                                    .setTaskOutput(encodedSuccessOutput)));
                        recordPeak(budget, peakBudgetBytes, maxBudgetBytes);
                      }
                      group.finished(envelope, pid);
                      completedProcesses.incrementAndGet();
                    } else if (mode == 2) {
                      // Poll one task then cancel & drain remaining tasks via production cancel.
                      OptimizingTask polled =
                          group.pollTask(
                              Collections.singleton(CapabilityTag.CPU_GENERAL), workerToken, 0, 0L);
                      assertNotNull(polled);
                      assertTrue(group.ackTask(workerToken, 0, polled.getTaskId()));
                      assertTrue(group.cancelProcess(pid));
                      assertTrue(group.reconcileCancellation(pid));
                      group.finished(envelope, pid);
                      canceledProcesses.incrementAndGet();
                    } else {
                      // Mid-execution detach path releasing all retained generation memory.
                      OptimizingTask polled =
                          group.pollTask(
                              Collections.singleton(CapabilityTag.CPU_GENERAL), workerToken, 0, 0L);
                      assertNotNull(polled);
                      group.detach(envelope);
                      detachedProcesses.incrementAndGet();
                    }
                    recordPeak(budget, peakBudgetBytes, maxBudgetBytes);
                  }
                  return null;
                }));
      }
      startLatch.countDown();
      for (Future<?> future : futures) {
        future.get(15, TimeUnit.SECONDS);
      }
    } finally {
      workers.shutdownNow();
      for (OptimizingGroupCoordinator group : groups) {
        group.close();
      }
    }

    long totalAnalysisUsed = 0L;
    long totalPayloadUsed = 0L;
    for (ServerTableIdentifier tableId : waveTables) {
      totalAnalysisUsed += budget.getAnalysisBytes(tableId.getId());
      totalPayloadUsed += budget.getPayloadBytes(tableId.getId());
    }
    assertEquals(0L, totalAnalysisUsed);
    assertEquals(0L, totalPayloadUsed);
    assertEquals(0L, budget.getUsedBytes());
    assertTrue(peakBudgetBytes.get() > 0L && peakBudgetBytes.get() <= maxBudgetBytes);
    assertTrue(
        completedProcesses.get() > 0
            && canceledProcesses.get() > 0
            && detachedProcesses.get() > 0
            && rejectedPlans.get() > 0);

    // Part B: Verify streaming decode of a 48 MiB uncompressed GZIP payload without 3x byte[]
    // expansion both in-process (ThreadMXBean allocation) and in a constrained -Xmx32m subprocess.
    ThreadMXBean threadHeap = (ThreadMXBean) ManagementFactory.getThreadMXBean();
    threadHeap.setThreadAllocatedMemoryEnabled(true);
    long threadId = Thread.currentThread().getId();
    byte[] compressed = OptimizingPayloadCodec.encode(new StreamingBenchmarkPayload());
    long allocBefore = threadHeap.getThreadAllocatedBytes(threadId);
    StreamingBenchmarkPayload decoded =
        OptimizingPayloadCodec.decode(
            compressed, 64L * MIB, StreamingBenchmarkPayload.class.getName()::equals);
    long decodeAllocBytes = threadHeap.getThreadAllocatedBytes(threadId) - allocBefore;
    assertEquals(StreamingBenchmarkPayload.PAYLOAD_BYTES, decoded.bytesRead);
    assertTrue(
        decodeAllocBytes < 4L * MIB,
        "Streaming decode allocated too much memory (expected < 4 MiB): " + decodeAllocBytes);

    long subprocessPeakHeapBytes = runStreamingSubprocess();
    assertTrue(subprocessPeakHeapBytes > 0L && subprocessPeakHeapBytes < 32L * MIB);

    metric("m6_budget_limit", maxBudgetBytes, "bytes");
    metric("m6_budget_peak", peakBudgetBytes.get(), "bytes");
    metric("m6_budget_leaked_analysis", totalAnalysisUsed, "bytes");
    metric("m6_budget_leaked_payload", totalPayloadUsed, "bytes");
    metric("m6_budget_leaked_total", budget.getUsedBytes(), "bytes");
    metric("m6_stream_uncompressed", StreamingBenchmarkPayload.PAYLOAD_BYTES, "bytes");
    metric("m6_stream_compressed", compressed.length, "bytes");
    metric("m6_stream_decode_alloc", decodeAllocBytes, "bytes");
    metric("m6_stream_xmx32m_heap_used", subprocessPeakHeapBytes, "bytes");
  }

  private static void recordPeak(
      PlanningMemoryBudget budget, AtomicLong peakBudgetBytes, long maxBudgetBytes) {
    long used = budget.getUsedBytes();
    assertTrue(used <= maxBudgetBytes, "PlanningMemoryBudget exceeded cap: " + used);
    peakBudgetBytes.accumulateAndGet(used, Math::max);
  }

  private static long runStreamingSubprocess() throws Exception {
    String javaBin = Paths.get(System.getProperty("java.home"), "bin", "java").toString();
    String classPath =
        String.join(
            File.pathSeparator,
            codeSourcePath(TestOptimizingThroughputAndMemoryBudgetBenchmark.class),
            codeSourcePath(OptimizingPayloadCodec.class),
            codeSourcePath(SerializationUtil.class));
    ProcessBuilder command =
        new ProcessBuilder(
                javaBin, "-Xmx32m", "-cp", classPath, StreamingBenchmarkPayload.class.getName())
            .redirectErrorStream(true);
    command.environment().remove("JAVA_TOOL_OPTIONS");
    Process child = command.start();
    try (BufferedReader output =
        new BufferedReader(new InputStreamReader(child.getInputStream(), StandardCharsets.UTF_8))) {
      assertTrue(child.waitFor(30, TimeUnit.SECONDS), "Streaming benchmark subprocess timed out");
      String stdout = output.lines().collect(Collectors.joining("\n"));
      assertEquals(0, child.exitValue(), "Subprocess failed: " + stdout);
      return Long.parseLong(stdout.trim());
    } finally {
      child.destroyForcibly();
    }
  }

  private static String codeSourcePath(Class<?> clazz) throws Exception {
    return Paths.get(clazz.getProtectionDomain().getCodeSource().getLocation().toURI()).toString();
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
      if (i > 0 && Math.abs(used - previous) < 256L * 1024L) {
        return used;
      }
      previous = used;
    }
    return memory.getHeapMemoryUsage().getUsed();
  }

  private static double percentileMs(List<Long> sortedNanos, double fraction) {
    int index =
        Math.min(sortedNanos.size() - 1, (int) Math.ceil(sortedNanos.size() * fraction) - 1);
    return sortedNanos.get(Math.max(0, index)) / 1_000_000.0;
  }

  private static void metric(String metric, long value, String unit) {
    System.out.printf(Locale.ROOT, "PR14 | %-34s | %14d | %s%n", metric, value, unit);
  }

  private static void metric(String metric, double value, String unit) {
    System.out.printf(Locale.ROOT, "PR14 | %-34s | %14.4f | %s%n", metric, value, unit);
  }

  private static final class CoordinatorBundle {
    final VersionPinStore pins = new VersionPinStore();
    final ActionLaneStore lanes = new ActionLaneStore();
    final CommitReceiptStore receipts = new CommitReceiptStore();
    final OwnerReconciler owners = new OwnerReconciler(receipts, System::currentTimeMillis);
    final FencedCommitCoordinator commits = new FencedCommitCoordinator(receipts, pins, lanes);
    final ManagedProcessFinalizer finalizer =
        new ManagedProcessFinalizer(commits, receipts, pins, lanes);
    final ManagedReadyProcessRing ring = new ManagedReadyProcessRing();
    final PlanningMemoryBudget budget;
    final PlanningAdmissionCoordinator planning;
    final OptimizingRecoveryCoordinator recovery;
    final OptimizingGroupCoordinator group;

    CoordinatorBundle(String groupName, int planningSlots, long budgetBytes) {
      this.budget = new PlanningMemoryBudget(budgetBytes);
      this.planning = new PlanningAdmissionCoordinator(budget, ring);
      this.recovery =
          new OptimizingRecoveryCoordinator(
              ring, budget, receipts, finalizer, System::currentTimeMillis);
      this.group =
          new OptimizingGroupCoordinator(
              groupName,
              new OptimizingGroupCoordinator.Config(planningSlots, 1, 3, 0, false, null),
              planning,
              ring,
              owners,
              recovery,
              new TaskTimeoutReaper(60_000L, 60_000L),
              commits,
              finalizer);
    }
  }

  private static final class RuntimeProjectionSink {
    private TableRuntimeMeta latest;

    void publishControlProjection(TableRuntimeMeta meta) {
      this.latest = meta;
    }
  }

  private static final class SessionAccessor extends PersistentBase {
    void insertProcessAndTasks(
        NestedSqlSession session,
        long tableId,
        long processId,
        List<TaskRuntime<? extends StagedTaskDescriptor<? extends BaseOptimizingInput, ?, ?>>>
            tasks) {
      getMapper(session, TableProcessMapper.class)
          .insertProcessWithActionClass(
              tableId,
              processId,
              "",
              ProcessStatus.RUNNING,
              "MAJOR",
              "executing",
              "AMORO",
              0,
              System.currentTimeMillis(),
              Collections.emptyMap(),
              Collections.emptyMap(),
              "REWRITE_DATA");
      getMapper(session, OptimizingProcessMapper.class).insertTaskRuntimes(tasks);
    }
  }

  /** Large streaming payload used to verify bounded heap decoding under -Xmx32m. */
  public static final class StreamingBenchmarkPayload implements Externalizable {
    public static final int PAYLOAD_BYTES = 48 * 1024 * 1024;
    private int bytesRead;

    public StreamingBenchmarkPayload() {}

    public static void main(String[] args) throws Exception {
      byte[] encoded = OptimizingPayloadCodec.encode(new StreamingBenchmarkPayload());
      StreamingBenchmarkPayload decoded =
          OptimizingPayloadCodec.decode(
              encoded, 64L * MIB, StreamingBenchmarkPayload.class.getName()::equals);
      if (decoded.bytesRead != PAYLOAD_BYTES) {
        throw new AssertionError("Incomplete streaming decode: " + decoded.bytesRead);
      }
      long used = ManagementFactory.getMemoryMXBean().getHeapMemoryUsage().getUsed();
      System.out.println(used);
    }

    @Override
    public void writeExternal(ObjectOutput out) throws IOException {
      byte[] block = new byte[8192];
      for (int i = 0; i < PAYLOAD_BYTES; i += block.length) {
        out.write(block);
      }
    }

    @Override
    public void readExternal(ObjectInput in) throws IOException {
      byte[] block = new byte[8192];
      for (; bytesRead < PAYLOAD_BYTES; bytesRead += block.length) {
        in.readFully(block);
      }
    }
  }

  static final class BenchInput extends BaseOptimizingInput {
    private static final long serialVersionUID = 1L;
  }

  static final class BenchDescriptor
      extends StagedTaskDescriptor<BenchInput, String, TaskMetricsSummary> {
    BenchDescriptor(long tableId) {
      super(tableId, new BenchInput(), Collections.singletonMap("bench", "true"));
    }

    public String getPartition() {
      return "all";
    }

    @Override
    protected void calculateSummary() {}

    @Override
    protected String deserializeOutput(byte[] bytes) {
      return "bench-ok";
    }

    @Override
    public TaskMetricsSummary toMetricsSummary() {
      return TaskMetricsSummary.empty();
    }
  }

  @Intercepts({
    @Signature(
        type = Executor.class,
        method = "update",
        args = {MappedStatement.class, Object.class}),
    @Signature(
        type = Executor.class,
        method = "query",
        args = {MappedStatement.class, Object.class, RowBounds.class, ResultHandler.class}),
    @Signature(
        type = Executor.class,
        method = "close",
        args = {boolean.class}),
    @Signature(
        type = StatementHandler.class,
        method = "update",
        args = {Statement.class})
  })
  private static final class SqlSpy implements Interceptor {
    private final AtomicBoolean active = new AtomicBoolean();
    private final AtomicInteger executorUpdates = new AtomicInteger();
    private final AtomicInteger statementUpdates = new AtomicInteger();
    private final AtomicInteger queries = new AtomicInteger();
    private final AtomicInteger taskRuntimeUpdates = new AtomicInteger();
    private final AtomicInteger taskRuntimeJdbcUpdates = new AtomicInteger();
    private volatile Thread trackedCommitThread;
    private final AtomicBoolean commitThreadTxOpen = new AtomicBoolean();
    private final AtomicInteger commitThreadSqlOps = new AtomicInteger();
    private final AtomicInteger otherThreadSqlOps = new AtomicInteger();

    void start() {
      executorUpdates.set(0);
      statementUpdates.set(0);
      queries.set(0);
      taskRuntimeUpdates.set(0);
      taskRuntimeJdbcUpdates.set(0);
      trackedCommitThread = null;
      commitThreadTxOpen.set(false);
      commitThreadSqlOps.set(0);
      otherThreadSqlOps.set(0);
      active.set(true);
    }

    void startCommitThreadTracking(Thread commitThread) {
      start();
      trackedCommitThread = commitThread;
    }

    void resetCommitThreadSqlOps() {
      commitThreadSqlOps.set(0);
    }

    boolean isCommitThreadTxOpen() {
      return commitThreadTxOpen.get();
    }

    int commitThreadSqlOpCount() {
      return commitThreadSqlOps.get();
    }

    int nonCommitThreadSqlOps() {
      return otherThreadSqlOps.get();
    }

    void stop() {
      active.set(false);
      trackedCommitThread = null;
      commitThreadTxOpen.set(false);
    }

    int executorUpdateCount() {
      return executorUpdates.get();
    }

    int statementUpdateCount() {
      return statementUpdates.get();
    }

    int queryCount() {
      return queries.get();
    }

    int taskRuntimeUpdateCount() {
      return taskRuntimeUpdates.get();
    }

    int taskRuntimeJdbcUpdateCount() {
      return taskRuntimeJdbcUpdates.get();
    }

    @Override
    public Object intercept(Invocation invocation) throws Throwable {
      if (active.get()) {
        Object target = invocation.getTarget();
        String method = invocation.getMethod().getName();
        boolean hasTrackedThread = trackedCommitThread != null;
        boolean isTrackedCommitThread =
            hasTrackedThread && Thread.currentThread() == trackedCommitThread;
        if (target instanceof Executor) {
          if ("update".equals(method)) {
            if (isTrackedCommitThread) {
              commitThreadTxOpen.set(true);
              commitThreadSqlOps.incrementAndGet();
            } else if (hasTrackedThread) {
              otherThreadSqlOps.incrementAndGet();
            }
            executorUpdates.incrementAndGet();
            MappedStatement ms = (MappedStatement) invocation.getArgs()[0];
            if (ms.getSqlCommandType() != null
                && ms.getBoundSql(invocation.getArgs()[1])
                    .getSql()
                    .toLowerCase(Locale.ROOT)
                    .contains("task_runtime")) {
              taskRuntimeUpdates.incrementAndGet();
            }
          } else if ("query".equals(method)) {
            if (isTrackedCommitThread) {
              commitThreadTxOpen.set(true);
              commitThreadSqlOps.incrementAndGet();
            } else if (hasTrackedThread) {
              otherThreadSqlOps.incrementAndGet();
            }
            queries.incrementAndGet();
          } else if ("close".equals(method) && isTrackedCommitThread) {
            commitThreadTxOpen.set(false);
          }
        } else if (target instanceof StatementHandler && "update".equals(method)) {
          statementUpdates.incrementAndGet();
          String sql = ((StatementHandler) target).getBoundSql().getSql();
          if (sql != null && sql.toLowerCase(Locale.ROOT).contains("task_runtime")) {
            taskRuntimeJdbcUpdates.incrementAndGet();
          }
        }
      }
      return invocation.proceed();
    }
  }
}
