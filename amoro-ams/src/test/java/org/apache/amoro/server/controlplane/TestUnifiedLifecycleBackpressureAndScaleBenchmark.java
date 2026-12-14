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
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.mockito.Mockito.withSettings;

import com.sun.management.ThreadMXBean;
import org.apache.amoro.Action;
import org.apache.amoro.AmoroTable;
import org.apache.amoro.ServerTableIdentifier;
import org.apache.amoro.TableFormat;
import org.apache.amoro.api.BlockableOperation;
import org.apache.amoro.api.OptimizingTask;
import org.apache.amoro.api.OptimizingTaskId;
import org.apache.amoro.api.OptimizingTaskResult;
import org.apache.amoro.config.Configurations;
import org.apache.amoro.controlplane.ControlFailure;
import org.apache.amoro.controlplane.Either;
import org.apache.amoro.controlplane.spi.ActionDescriptor;
import org.apache.amoro.controlplane.spi.ActionEvalContext;
import org.apache.amoro.controlplane.spi.ActionPlanContext;
import org.apache.amoro.controlplane.spi.ActionUrgency;
import org.apache.amoro.controlplane.spi.CapabilityTag;
import org.apache.amoro.controlplane.spi.ExecutionMode;
import org.apache.amoro.controlplane.spi.ExecutionRequirement;
import org.apache.amoro.controlplane.spi.ExternalAsyncJobSpec;
import org.apache.amoro.controlplane.spi.FormatLifecyclePlugin;
import org.apache.amoro.controlplane.spi.LocalMaintenanceSpec;
import org.apache.amoro.controlplane.spi.TableActionClass;
import org.apache.amoro.controlplane.spi.TableActionEvaluation;
import org.apache.amoro.controlplane.spi.TableActionPlan;
import org.apache.amoro.controlplane.spi.TableVersionStamp;
import org.apache.amoro.metrics.Counter;
import org.apache.amoro.metrics.Gauge;
import org.apache.amoro.metrics.MetricKey;
import org.apache.amoro.metrics.MetricRegistry;
import org.apache.amoro.optimizing.OptimizingType;
import org.apache.amoro.process.ExecuteEngine;
import org.apache.amoro.process.ProcessStatus;
import org.apache.amoro.process.ProcessStatusInfo;
import org.apache.amoro.process.TableProcess;
import org.apache.amoro.server.controlplane.TestOptimizingThroughputAndMemoryBudgetBenchmark.BenchDescriptor;
import org.apache.amoro.server.controlplane.commit.FencedCommitCoordinator;
import org.apache.amoro.server.controlplane.dispatch.TaskTimeoutReaper;
import org.apache.amoro.server.controlplane.envelope.ControlPhase;
import org.apache.amoro.server.controlplane.envelope.TableControlEnvelope;
import org.apache.amoro.server.controlplane.optimizing.ManagedProcessFinalizer;
import org.apache.amoro.server.controlplane.optimizing.ManagedReadyProcessRing;
import org.apache.amoro.server.controlplane.optimizing.ManagedTask;
import org.apache.amoro.server.controlplane.optimizing.OptimizingGroupCoordinator;
import org.apache.amoro.server.controlplane.optimizing.OptimizingRecoveryCoordinator;
import org.apache.amoro.server.controlplane.optimizing.OwnerReconciler;
import org.apache.amoro.server.controlplane.optimizing.PlanningAdmissionCoordinator;
import org.apache.amoro.server.controlplane.optimizing.PlanningAdmissionCoordinator.PlannedWork;
import org.apache.amoro.server.controlplane.optimizing.PlanningMemoryBudget;
import org.apache.amoro.server.controlplane.persistence.ActionLaneStore;
import org.apache.amoro.server.controlplane.persistence.CommitReceiptStore;
import org.apache.amoro.server.controlplane.persistence.VersionPinStore;
import org.apache.amoro.server.controlplane.reconcile.ActionArbiter;
import org.apache.amoro.server.controlplane.reconcile.ActionArbiter.ActionCandidate;
import org.apache.amoro.server.controlplane.reconcile.LifecycleCheckpoint;
import org.apache.amoro.server.controlplane.reconcile.LifecycleCheckpoint.ActionScheduleState;
import org.apache.amoro.server.controlplane.reconcile.LifecycleMetrics;
import org.apache.amoro.server.controlplane.reconcile.TableLifecycleController;
import org.apache.amoro.server.controlplane.reconcile.TableTransitions;
import org.apache.amoro.server.controlplane.scheduler.AsyncExternalActionTracker;
import org.apache.amoro.server.controlplane.scheduler.BoundedAsyncStagePools;
import org.apache.amoro.server.controlplane.scheduler.LocalMaintenanceExecutor;
import org.apache.amoro.server.controlplane.scheduler.SingleFlightMailBoxScheduler;
import org.apache.amoro.server.controlplane.scheduler.SingleFlightMailBoxScheduler.ReconcileResult;
import org.apache.amoro.server.controlplane.sharding.OwnerLivenessProbe;
import org.apache.amoro.server.optimizing.OptimizingOwnership;
import org.apache.amoro.server.optimizing.TaskRuntime;
import org.apache.amoro.server.persistence.OptimizingPayloadCodec;
import org.apache.amoro.server.persistence.SqlSessionFactoryProvider;
import org.apache.amoro.server.persistence.TableRuntimeMeta;
import org.apache.amoro.server.persistence.TableRuntimeState;
import org.apache.amoro.server.persistence.mapper.OptimizingProcessMapper;
import org.apache.amoro.server.persistence.mapper.TableBlockerMapper;
import org.apache.amoro.server.persistence.mapper.TableRuntimeMapper;
import org.apache.amoro.server.table.DefaultTableRuntime;
import org.apache.amoro.server.table.DefaultTableRuntimeStore;
import org.apache.amoro.server.table.DefaultTableService;
import org.apache.amoro.server.table.blocker.ActiveBlockerCache;
import org.apache.amoro.server.table.blocker.ActiveBlockerCache.BlockerLookupResult;
import org.apache.amoro.table.StateKey;
import org.apache.ibatis.executor.statement.StatementHandler;
import org.apache.ibatis.plugin.Interceptor;
import org.apache.ibatis.plugin.Intercepts;
import org.apache.ibatis.plugin.Invocation;
import org.apache.ibatis.plugin.Signature;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.lang.management.ManagementFactory;
import java.lang.management.MemoryMXBean;
import java.lang.ref.Reference;
import java.lang.reflect.Field;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.SQLTransientException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.LockSupport;
import java.util.function.BooleanSupplier;
import java.util.function.Supplier;

/**
 * S010 T050. Embedded Derby, real mailbox and stage workers, in-process lake and engine callbacks.
 */
class TestUnifiedLifecycleBackpressureAndScaleBenchmark {
  private static final int LOCAL = 128;
  private static final int REMOTE = 16;
  private static final int OPTIMIZING = 880;
  private static final int TABLES = LOCAL + REMOTE + OPTIMIZING;
  private static final int LOCAL_THREADS = 4;
  private static final int LOCAL_QUEUE = 28;
  private static final int EVAL_THREADS = 2;
  private static final int QUEUE = 64;
  private static final int MAILBOX_THREADS = 4;
  private static final int WARMUP = 160;
  private static final String GROUP = "group";
  private static final String MAILBOX = "ams-mailbox-";
  private static final TableVersionStamp VERSION = TableVersionStamp.singleDomain(41L, 100L);
  private static final ActionDescriptor SYNC =
      ActionDescriptor.builder(
              TableActionClass.SYNC_METADATA, "sync-table-meta", ActionUrgency.NORMAL_MAINTENANCE)
          .build();
  private static final ActionDescriptor EXPIRE =
      ActionDescriptor.builder(
              TableActionClass.EXPIRE_VERSIONS, "expire-snapshots", ActionUrgency.LOW_GC)
          .build();
  private static final ControlPlaneDerbyFixture DERBY = new ControlPlaneDerbyFixture();
  private static final SqlProbe SQL = new SqlProbe();

  @BeforeAll
  static void setup() {
    ControlPlaneDerbyFixture.clearAll();
    Action.register(SYNC.getActionName());
    Action.register(EXPIRE.getActionName());
    SqlSessionFactoryProvider.getInstance().get().getConfiguration().addInterceptor(SQL);
  }

  @AfterAll
  static void cleanup() {
    ControlPlaneDerbyFixture.clearAll();
  }

  private static void evidence(String format, Object... values) {
    System.out.printf(Locale.ROOT, "T050 | " + format + "%n", values);
  }

  private static boolean mailboxThread() {
    return Thread.currentThread().getName().startsWith(MAILBOX);
  }

  private static final class Calls {
    final AtomicLong total = new AtomicLong();
    final AtomicLong direct = new AtomicLong();

    void record() {
      total.incrementAndGet();
      if (mailboxThread()) {
        direct.incrementAndGet();
      }
    }
  }

  // Count once per JDBC statement, including reads performed internally by recovery and
  // transitions.
  @Intercepts(
      @Signature(
          type = StatementHandler.class,
          method = "prepare",
          args = {Connection.class, Integer.class}))
  public static final class SqlProbe implements Interceptor {
    private volatile Calls active;
    private final AtomicReference<Thread> failNext = new AtomicReference<>();

    @Override
    public Object plugin(Object target) {
      return active == null ? target : Interceptor.super.plugin(target);
    }

    @Override
    public Object intercept(Invocation invocation) throws Throwable {
      Calls calls = active;
      if (calls != null) {
        calls.record();
        if (failNext.compareAndSet(Thread.currentThread(), null)) {
          throw new SQLTransientException("Injected startup read failure");
        }
      }
      return invocation.proceed();
    }
  }

  @Test
  void mixedBackpressureAndMailboxIsolation() throws Exception {
    Calls jdbc = new Calls();
    SQL.active = jdbc;
    Calls http = new Calls();
    Calls storage = new Calls();
    try (Load load = new Load(http, storage)) {
      load.exerciseRecoveryAndBlockers();
      load.saturateMaintenance();
      load.planAndMeasure();
      load.drain();
    } finally {
      SQL.active = null;
      SQL.failNext.set(null);
    }
    evidence(
        "io | jdbc=%d http=%d storage=%d mailbox_jdbc=%d mailbox_http=%d mailbox_storage=%d",
        jdbc.total.get(),
        http.total.get(),
        storage.total.get(),
        jdbc.direct.get(),
        http.direct.get(),
        storage.direct.get());
    for (Calls calls : Arrays.asList(jdbc, http, storage)) {
      assertTrue(calls.total.get() > 0);
      assertEquals(0, calls.direct.get());
    }
  }

  private static TableControlEnvelope envelope(long id) {
    TableControlEnvelope e = new TableControlEnvelope(id, (byte) 1);
    e.setShardEpoch(1);
    e.setGroupName(GROUP);
    return e;
  }

  private static final class Stack {
    final VersionPinStore pins = new VersionPinStore();
    final ActionLaneStore lanes = new ActionLaneStore();
    final CommitReceiptStore receipts = new CommitReceiptStore();
    final FencedCommitCoordinator commits = new FencedCommitCoordinator(receipts, pins, lanes);

    TableTransitions transitions(
        AsyncExternalActionTracker tracker, BoundedAsyncStagePools pools, ExecuteEngine engine) {
      return new TableTransitions(
          pins,
          lanes,
          receipts,
          commits,
          tracker,
          pools,
          name -> engine,
          TimeUnit.MINUTES.toNanos(1));
    }

    OptimizingGroupCoordinator group() {
      ManagedReadyProcessRing ring = new ManagedReadyProcessRing();
      PlanningMemoryBudget budget = new PlanningMemoryBudget(64L << 20);
      ManagedProcessFinalizer finalizer =
          new ManagedProcessFinalizer(commits, receipts, pins, lanes);
      return new OptimizingGroupCoordinator(
          GROUP,
          new OptimizingGroupCoordinator.Config(2, 1, 3, 0, false, null),
          new PlanningAdmissionCoordinator(budget, ring),
          ring,
          new OwnerReconciler(receipts, System::currentTimeMillis),
          new OptimizingRecoveryCoordinator(
              ring, budget, receipts, finalizer, System::currentTimeMillis),
          new TaskTimeoutReaper(60_000L, 60_000L),
          commits,
          finalizer);
    }
  }

  private static final class Load implements AutoCloseable {
    final Stack stack = new Stack();
    final OptimizingGroupCoordinator group = stack.group();
    final MetricRegistry registry = new MetricRegistry();
    final LifecycleMetrics metrics = new LifecycleMetrics(registry);
    final BoundedAsyncStagePools pools =
        new BoundedAsyncStagePools(
            2, 2, 2, QUEUE, 1, 128, LOCAL_THREADS, LOCAL_QUEUE, EVAL_THREADS);
    final AsyncExternalActionTracker tracker =
        new AsyncExternalActionTracker(pools, 50, 60_000, System::nanoTime, new long[] {5, 10, 20});
    final AtomicLong clock = new AtomicLong();
    final SingleFlightMailBoxScheduler mailbox =
        new SingleFlightMailBoxScheduler(
            MAILBOX_THREADS,
            this::reconcile,
            clock::get,
            new long[] {TimeUnit.MILLISECONDS.toNanos(100)});
    final Map<Long, TableLifecycleController> controllers = new ConcurrentHashMap<>();
    final Map<Long, TableControlEnvelope> maintenance = new ConcurrentHashMap<>();
    final Set<Long> saturated = ConcurrentHashMap.newKeySet();
    final Set<Long> backoff = ConcurrentHashMap.newKeySet();
    final Map<Long, Long> planned = new ConcurrentHashMap<>();
    final Set<Long> executed = ConcurrentHashMap.newKeySet();
    final Set<String> polled = ConcurrentHashMap.newKeySet();
    final AtomicReference<Throwable> failure = new AtomicReference<>();
    final AtomicReference<TableControlEnvelope> hot = new AtomicReference<>();
    final AtomicReference<CompletableFuture<Long>> sample = new AtomicReference<>();
    final AtomicReference<Runnable> blockerLookup = new AtomicReference<>();
    final CountDownLatch release = new CountDownLatch(1);
    final AtomicBoolean stallEvaluation = new AtomicBoolean();
    final CountDownLatch evaluating = new CountDownLatch(EVAL_THREADS);
    final Calls storage;
    final TableTransitions transitions;
    int peakWorkers;

    Load(Calls http, Calls storage) {
      this.storage = storage;
      metrics.register();
      ExecuteEngine engine = mock(ExecuteEngine.class);
      when(engine.submitTableProcess(any(TableProcess.class), anyString()))
          .thenAnswer(
              call -> {
                http.record();
                return "job-" + call.getArgument(1);
              });
      when(engine.getStatusInfo(anyString()))
          .thenAnswer(
              call -> {
                http.record();
                polled.add(call.getArgument(0));
                return ProcessStatusInfo.of(
                    release.getCount() == 0 ? ProcessStatus.SUCCESS : ProcessStatus.RUNNING);
              });
      DefaultTableService tables = mock(DefaultTableService.class);
      when(tables.localOwnerNodeKey()).thenReturn("node-1");
      when(tables.localOwnerIncarnationId()).thenReturn("incarnation-1");
      when(tables.ownerLivenessProbe())
          .thenReturn((node, expiry, now) -> OwnerLivenessProbe.Observation.unknown("test"));
      DefaultTableService.LocalWorker worker = mock(DefaultTableService.LocalWorker.class);
      when(worker.canStart()).thenReturn(true);
      when(tables.registerLocalWorker(any(), anyLong(), anyLong(), anyLong(), any()))
          .thenReturn(worker);
      LocalMaintenanceExecutor local =
          new LocalMaintenanceExecutor(
              pools,
              metrics,
              stack.lanes,
              stack.pins,
              TableTransitions.localCheckpointTransitions(),
              tables);
      transitions =
          stack
              .transitions(tracker, pools, engine)
              .enableUnifiedMaintenance(local, metrics, new Configurations());
    }

    private Either<ControlFailure, ReconcileResult> reconcile(TableControlEnvelope e) {
      try {
        assertTrue(mailboxThread());
        Runnable lookup = blockerLookup.getAndSet(null);
        if (lookup != null) {
          lookup.run();
        }
        Either<ControlFailure, ReconcileResult> result =
            controllers.get(e.getTableId()).reconcile(e);
        if (result.isLeft()) {
          ControlFailure problem = result.getLeft();
          assertEquals(
              "async-stage-saturated",
              problem.getCode(),
              () -> "Unexpected failure " + problem + " " + problem.getCause());
          saturated.add(e.getTableId());
        } else if (result.getRight().nextDelayNanos() > 0) {
          if (e.getPhase() == ControlPhase.EVALUATING && e.getActiveProcessId() == 0) {
            backoff.add(e.getTableId());
          }
          if (e == hot.get() && e.getPhase() == ControlPhase.EXECUTING) {
            CompletableFuture<Long> current = sample.getAndSet(null);
            if (current != null) {
              current.complete(System.nanoTime());
            }
          }
        }
        return result;
      } catch (RuntimeException | Error problem) {
        failure.compareAndSet(null, problem);
        throw problem;
      }
    }

    void await(String description, BooleanSupplier done) {
      long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
      while (!done.getAsBoolean()) {
        if (failure.get() != null || System.nanoTime() >= deadline) {
          throw new AssertionError(
              description
                  + " planned="
                  + planned.size()
                  + " executed="
                  + executed.size()
                  + " backoff="
                  + backoff.size()
                  + " saturated="
                  + saturated.size()
                  + " polled="
                  + polled.size(),
              failure.get());
        }
        LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(1));
      }
    }

    private TableLifecycleController controller(
        TableControlEnvelope e,
        DefaultTableRuntime runtime,
        FormatLifecyclePlugin plugin,
        AmoroTable<?> target) {
      Supplier<OptimizingOwnership> ownership =
          () ->
              DERBY.read(
                  TableRuntimeMapper.class,
                  mapper ->
                      mapper.selectRuntime(e.getTableId()).getShardEpoch() == e.getShardEpoch()
                          ? OptimizingOwnership.OWNED
                          : OptimizingOwnership.NOT_OWNED);
      TableLifecycleController controller =
          new TableLifecycleController(
              e,
              runtime,
              plugin,
              () -> {
                storage.record();
                return target;
              },
              () -> 1L,
              ownership,
              () -> false,
              table -> mailbox.wakeUp(table, 0),
              transitions);
      controller.bindMailboxThreadPredicate(mailbox::isCurrentWorkerThread);
      controller.bindAsyncOffloadExecutors(pools.evalPlanExecutor(), pools.commitProbeExecutor());
      controllers.put(e.getTableId(), controller);
      return controller;
    }

    void exerciseRecoveryAndBlockers() throws Exception {
      ServerTableIdentifier id = DERBY.createTable("retry", 1);
      TableControlEnvelope e = envelope(id.getId());
      DefaultTableRuntime runtime = mock(DefaultTableRuntime.class);
      when(runtime.getFormat()).thenReturn(TableFormat.ICEBERG);
      when(runtime.getTableIdentifier()).thenReturn(id);
      FormatLifecyclePlugin plugin = mock(FormatLifecyclePlugin.class);
      TableLifecycleController controller = controller(e, runtime, plugin, DERBY.table(id));
      List<String> attempts = new ArrayList<>();
      controller.bindOptimizingGroup(
          group,
          () -> {
            if (attempts.isEmpty()) {
              SQL.failNext.set(Thread.currentThread());
            }
            attempts.add(Thread.currentThread().getName());
            return group.recover(
                e, plugin, false, CapabilityTag.CPU_GENERAL, runtime, null, null, mailbox);
          },
          () -> true);

      // Match attachAndRecover: run startup synchronously, register with the returned delay,
      // then let the mailbox drive the missing-checkpoint retry on the bounded recovery pool.
      long retry = controller.recoverAtStartup();
      assertNull(SQL.failNext.get());
      assertTrue(retry > 0);
      assertTrue(mailbox.register(e));
      assertTrue(mailbox.wakeUp(e, retry));
      assertEquals(retry, e.getNextDesiredNanos());
      clock.addAndGet(retry);
      mailbox.signalTimeAdvanced();
      await(
          "retry recovery",
          () -> controller.zeroWriteIdleChecks() > 0 && controller.isIdleAndSettled());
      assertEquals(2, attempts.size());
      assertTrue(attempts.get(1).startsWith("ams-eval-plan-"));
      AtomicInteger loads = new AtomicInteger();
      ActiveBlockerCache cache =
          new ActiveBlockerCache(
              100,
              System::currentTimeMillis,
              clock::get,
              now -> {
                loads.incrementAndGet();
                return DERBY.read(
                    TableBlockerMapper.class, mapper -> mapper.selectAllBlockers(now));
              },
              pools.commitProbeExecutor());
      for (int pass = 0; pass < 3; pass++) {
        if (pass == 1) {
          clock.addAndGet(TimeUnit.MILLISECONDS.toNanos(cache.getTtlMillis()));
        } else if (pass == 2) {
          cache.invalidate(id.getIdentifier());
        }
        assertFalse(cache.hasFreshSnapshot());
        CompletableFuture<BlockerLookupResult> result = new CompletableFuture<>();
        blockerLookup.set(() -> result.complete(cache.lookupNonBlocking(id.getIdentifier(), null)));
        assertTrue(mailbox.wakeUp(e, 0));
        BlockerLookupResult miss = result.get(5, TimeUnit.SECONDS);
        assertTrue(miss.isRefreshScheduled());
        assertTrue(miss.isUnknownRefreshing());
        assertTrue(miss.isBlockedConservative(BlockableOperation.OPTIMIZE));
        await("blocker refresh", () -> cache.hasFreshSnapshot() && !cache.isRefreshInFlight());
        assertEquals(pass + 1, loads.get());
      }
      evidence(
          "recovery | attempts=%d retry_delay_ms=%d blocker_loads=%d (cold,expired,invalidated)",
          attempts.size(), TimeUnit.NANOSECONDS.toMillis(retry), loads.get());
      await(
          "idle after refresh", () -> controller.isIdleAndSettled() && mailbox.queuedCount() == 1);
      assertTrue(mailbox.detach(id.getId()));
      group.detach(e);
    }

    private FormatLifecyclePlugin plugin(boolean local) {
      ActionDescriptor action = local ? SYNC : EXPIRE;
      FormatLifecyclePlugin plugin = mock(FormatLifecyclePlugin.class);
      when(plugin.conflictPolicy(TableFormat.ICEBERG)).thenCallRealMethod();
      when(plugin.isActionEnabled(any(), any())).thenCallRealMethod();
      when(plugin.supportedActionClasses(TableFormat.ICEBERG))
          .thenReturn(Collections.singleton(action.getActionClass()));
      when(plugin.supportedActionNames(any(), any()))
          .thenReturn(Collections.singletonList(action.getActionName()));
      when(plugin.evaluateAll(any()))
          .thenAnswer(
              call -> {
                storage.record();
                assertTrue(Thread.currentThread().getName().startsWith("ams-maint-eval-"));
                ActionEvalContext ctx = call.getArgument(0);
                long id = ctx.getTableRuntime().getTableIdentifier().getId();
                if (planned.containsKey(id)) {
                  return Collections.singletonList(
                      TableActionEvaluation.notNecessary(VERSION, 60_000L));
                }
                if (local && stallEvaluation.get()) {
                  evaluating.countDown();
                  assertTrue(release.await(90, TimeUnit.SECONDS));
                }
                return Collections.singletonList(
                    TableActionEvaluation.necessaryWithRequirement(
                        action,
                        VERSION,
                        VERSION,
                        local
                            ? ExecutionRequirement.localMaintenance(0)
                            : ExecutionRequirement.externalAsyncEngine("spark")));
              });
      doAnswer(
              call -> {
                storage.record();
                ActionPlanContext ctx = call.getArgument(0);
                long id = ctx.getTableRuntime().getTableIdentifier().getId();
                long pid = ctx.getProcessId();
                assertNull(planned.putIfAbsent(id, pid));
                if (!local) {
                  return TableActionPlan.externalAsyncEngine(
                      action,
                      VERSION,
                      pid,
                      ExternalAsyncJobSpec.of(
                          action.getActionName(), "spark", Collections.emptyMap(), 0));
                }
                return TableActionPlan.localMaintenance(
                    action,
                    VERSION,
                    pid,
                    LocalMaintenanceSpec.custom(
                        task -> {
                          storage.record();
                          assertTrue(
                              Thread.currentThread().getName().startsWith("ams-local-maint-"));
                          hot.compareAndSet(null, maintenance.get(id));
                          assertTrue(executed.add(id));
                          assertTrue(release.await(90, TimeUnit.SECONDS));
                          return Collections.emptyMap();
                        }));
              })
          .when(plugin)
          .plan(any());
      return plugin;
    }

    private List<TableControlEnvelope> prepareMaintenance() {
      FormatLifecyclePlugin remote = plugin(false);
      FormatLifecyclePlugin local = plugin(true);
      List<TableControlEnvelope> tables = new ArrayList<>();
      List<StateKey<?>> keys = new ArrayList<>(DefaultTableRuntime.REQUIRED_STATES);
      keys.add(DefaultTableRuntime.DEFAULT_PENDING_INPUT_KEY);
      for (int i = 0; i < REMOTE + LOCAL; i++) {
        ServerTableIdentifier id = DERBY.createTable("maintenance_" + i, 1);
        TableRuntimeMeta meta =
            DERBY.read(TableRuntimeMapper.class, m -> m.selectRuntime(id.getId()));
        DefaultTableRuntimeStore store =
            new DefaultTableRuntimeStore(id, meta, keys, Collections.emptyList());
        AmoroTable<?> target = DERBY.table(id);
        DefaultTableRuntime runtime = new DefaultTableRuntime(store, () -> target);
        store.setTableRuntime(runtime);
        runtime.enableManagedLifecycle();
        TableControlEnvelope e = envelope(id.getId());
        e.setGroupName(null);
        e.bindRuntimeProjection(store::publishControlProjection);
        e.bindRuntimeProcessProjection(runtime::publishManagedProcessId);
        // Seed the cursor, lane and pin rows before dispatch. Concurrent first inserts in
        // Derby can compete for index locks unrelated to the stage limits under test.
        DERBY.write(
            TableRuntimeMapper.class,
            mapper -> {
              mapper.saveState(
                  id.getId(), TableTransitions.STATE_KEY, LifecycleCheckpoint.initial(e).encode());
              mapper.saveState(id.getId(), ActionLaneStore.STATE_KEY, "{\"active\":[]}");
              mapper.saveState(id.getId(), VersionPinStore.STATE_KEY, "{\"pins\":[]}");
            });
        e.observeVersions(41, -1);
        maintenance.put(id.getId(), e);
        controller(e, runtime, i < REMOTE ? remote : local, target);
        tables.add(e);
      }
      return tables;
    }

    private void attach(List<TableControlEnvelope> batch) {
      for (TableControlEnvelope e : batch) {
        // Deliberately skip synchronous startup here. Every initial restore starts on a mailbox.
        assertTrue(mailbox.registerAndWake(e));
      }
    }

    void saturateMaintenance() throws Exception {
      assertEquals(LOCAL_THREADS + LOCAL_QUEUE, pools.localMaintenanceCapacity());
      assertEquals(EVAL_THREADS + QUEUE, pools.maintenanceEvalCapacity());
      try (BoundedAsyncStagePools.LocalMaintenanceSlot local =
              pools.tryReserveLocalMaintenanceSlot();
          BoundedAsyncStagePools.MaintenanceEvalSlot eval = pools.tryReserveMaintenanceEvalSlot()) {
        assertTrue(local.isReserved() && eval.isReserved());
        assertEquals(pools.localMaintenanceCapacity() - 1, pools.localMaintenanceAvailableSlots());
        assertEquals(pools.maintenanceEvalCapacity() - 1, pools.maintenanceEvalAvailableSlots());
      }
      assertReleased();
      List<TableControlEnvelope> tables = prepareMaintenance();
      attach(tables.subList(0, REMOTE));
      await("remote actions running", () -> polled.size() == REMOTE);
      int first = pools.localMaintenanceCapacity() + 16;
      attach(tables.subList(REMOTE, REMOTE + first));
      await(
          "local saturation and deferred admission",
          () ->
              executed.size() == LOCAL_THREADS
                  && backoff.size() == first - pools.localMaintenanceCapacity()
                  && pools.localMaintenanceQueueDepth() == LOCAL_QUEUE);
      assertEquals(backoff.size(), pools.localMaintenanceRejectionCount());
      assertEquals(0, pools.localMaintenanceAvailableSlots());
      assertNull(pools.tryReserveLocalMaintenanceSlot());
      assertEquals(LOCAL_QUEUE, queueGauge());
      assertEquals(pools.localMaintenanceRejectionCount(), rejectionCounter());

      // Hold real plugin evaluations. Submit in waves so that the rejected stage is EVALUATING,
      // not initial recovery, which uses the same queue capacity but a separate executor.
      stallEvaluation.set(true);
      int start = REMOTE + first;
      int full = start + pools.maintenanceEvalCapacity();
      attach(tables.subList(start, start + EVAL_THREADS));
      assertTrue(evaluating.await(10, TimeUnit.SECONDS));
      attach(tables.subList(start + EVAL_THREADS, full));
      await("maintenance evaluation queue full", () -> pools.maintenanceEvalQueueDepth() == QUEUE);
      int remaining = tables.size() - full;
      assertTrue(remaining > 0);
      attach(tables.subList(full, tables.size()));
      await(
          "evaluation rejection",
          () -> saturated.size() == remaining && mailbox.totalTransientFailures() == remaining);
      assertEquals(0, pools.maintenanceEvalAvailableSlots());
      assertNull(pools.tryReserveMaintenanceEvalSlot());
      assertEquals(remaining + 1, pools.maintenanceEvalRejectionCount());
      assertEquals(0, pools.evalPlanRejectionCount());
      assertEquals(0, pools.commitProbeRejectionCount());
      for (long id : saturated) {
        assertEquals(ControlPhase.EVALUATING, maintenance.get(id).getPhase());
      }
      evidence(
          "saturation | ams_lifecycle_local_maintenance_queue_depth=%d ams_lifecycle_local_maintenance_rejected_total=%d local_reserved=%d eval_queue=%d eval_reserved=%d eval_rejected=%d",
          queueGauge(),
          rejectionCounter(),
          pools.localMaintenanceCapacity(),
          pools.maintenanceEvalQueueDepth(),
          pools.maintenanceEvalCapacity(),
          pools.maintenanceEvalRejectionCount());
      sampleWorkers();
    }

    private long queueGauge() {
      MetricKey key =
          new MetricKey(
              LifecycleMetrics.AMS_LIFECYCLE_LOCAL_MAINTENANCE_QUEUE_DEPTH, Collections.emptyMap());
      assertEquals("ams_lifecycle_local_maintenance_queue_depth", key.getDefine().getName());
      return ((Gauge<?>) registry.getMetrics().get(key)).getValue().longValue();
    }

    private long rejectionCounter() {
      MetricKey key =
          new MetricKey(
              LifecycleMetrics.AMS_LIFECYCLE_LOCAL_MAINTENANCE_REJECTED_TOTAL,
              Collections.emptyMap());
      assertEquals("ams_lifecycle_local_maintenance_rejected_total", key.getDefine().getName());
      return ((Counter) registry.getMetrics().get(key)).getCount();
    }

    private void assertReleased() {
      assertEquals(0, queueGauge());
      assertEquals(0, pools.maintenanceEvalQueueDepth());
      assertEquals(pools.localMaintenanceCapacity(), pools.localMaintenanceAvailableSlots());
      assertEquals(pools.maintenanceEvalCapacity(), pools.maintenanceEvalAvailableSlots());
    }

    private void sampleWorkers() {
      String[] prefixes = {
        MAILBOX,
        "ams-local-maint-",
        "ams-maint-eval-",
        "ams-eval-plan-",
        "ams-commit-probe-",
        "ams-external-poller-",
        "ams-stage-timer-"
      };
      int[] limits = {MAILBOX_THREADS, LOCAL_THREADS, EVAL_THREADS, 2, 2, 2, 1};
      Set<Thread> threads = Thread.getAllStackTraces().keySet();
      int total = 0;
      for (int i = 0; i < prefixes.length; i++) {
        String prefix = prefixes[i];
        long count = threads.stream().filter(t -> t.getName().startsWith(prefix)).count();
        assertTrue(count > 0 && count <= limits[i], prefix + count);
        total += count;
      }
      peakWorkers = Math.max(peakWorkers, total);
      assertTrue(peakWorkers <= Arrays.stream(limits).sum());
      assertTrue(pools.localMaintenanceQueueDepth() <= pools.localMaintenanceCapacity());
      assertTrue(pools.maintenanceEvalQueueDepth() <= pools.maintenanceEvalCapacity());
    }

    private void plan(TableControlEnvelope e) {
      long id = e.getTableId();
      long pid = 500_000L + id;
      List<TaskRuntime<BenchDescriptor>> tasks = new ArrayList<>();
      List<ManagedTask> inputs = new ArrayList<>();
      for (int task = 1; task <= 2; task++) {
        TaskRuntime<BenchDescriptor> runtime =
            new TaskRuntime<>(new OptimizingTaskId(pid, task), new BenchDescriptor(id));
        tasks.add(runtime);
        inputs.add(ManagedTask.planned(runtime));
      }
      assertTrue(
          group.plan(
              e,
              () -> true,
              () -> true,
              () -> {
                assertTrue(Thread.currentThread().getName().startsWith("ams-eval-plan-"));
                return new PlannedWork(
                    inputs.stream().mapToLong(ManagedTask::inputBytes).sum(),
                    (session, fence) -> {
                      assertTrue(fence.getAsBoolean());
                      DERBY.createRunningProcess(id, pid);
                      DERBY.write(
                          OptimizingProcessMapper.class,
                          mapper -> mapper.insertTaskRuntimes(new ArrayList<>(tasks)));
                      return true;
                    });
              }));
      assertTrue(
          group.admit(
              group.createProcess(
                  e,
                  pid,
                  TableActionClass.REWRITE_DATA,
                  OptimizingType.MAJOR,
                  CapabilityTag.CPU_GENERAL,
                  false,
                  false,
                  inputs),
              null,
              () -> {}));
    }

    void planAndMeasure() throws Exception {
      List<TableControlEnvelope> optimizing = new ArrayList<>();
      for (int i = 0; i < OPTIMIZING; i++) {
        TableControlEnvelope e = envelope(DERBY.createTable("optimizing_" + i, 1).getId());
        assertTrue(mailbox.register(e));
        optimizing.add(e);
      }
      assertEquals(TABLES, mailbox.envelopeCount());
      assertTrue(TABLES >= 1000);
      long planningStart = System.nanoTime();
      pools
          .evalPlanExecutor()
          .submit(() -> optimizing.forEach(this::plan))
          .get(30, TimeUnit.SECONDS);
      assertEquals(2 * OPTIMIZING, group.pendingTaskCount());
      assertEquals(0, pools.maintenanceEvalAvailableSlots());
      assertEquals(LOCAL_QUEUE, queueGauge());
      evidence(
          "mixed | tables=%d local=%d remote=%d optimizing_plans=%d planning_ms=%.3f maintenance_eval_free=%d",
          TABLES,
          LOCAL,
          tracker.trackedCount(),
          OPTIMIZING,
          (System.nanoTime() - planningStart) / 1e6,
          pools.maintenanceEvalAvailableSlots());

      // One in-flight hot wake per poll. Stop its clock only on the post-I/O active patrol
      // result, not on the first asyncPending response. No virtual time advances in this window.
      TableControlEnvelope e = hot.get();
      await(
          "hot table parked",
          () ->
              e.getNextDesiredNanos() > clock.get()
                  && (e.mailboxState() & TableControlEnvelope.STATE_MASK)
                      == TableControlEnvelope.QUEUED);
      TableLifecycleController hotController = controllers.get(e.getTableId());
      long previous = hotController.reconcileCount();
      int count = 2 * OPTIMIZING - WARMUP;
      long[] poll = new long[count];
      long[] reconcile = new long[count];
      Set<CapabilityTag> cpu = Collections.singleton(CapabilityTag.CPU_GENERAL);
      byte[] output = OptimizingPayloadCodec.encode("bench-ok");
      Set<OptimizingTaskId> dispatched = new HashSet<>();
      for (int i = -WARMUP; i < count; i++) {
        CompletableFuture<Long> end = new CompletableFuture<>();
        sample.set(end);
        long wake = System.nanoTime();
        assertTrue(mailbox.wakeUp(e, 0));
        long start = System.nanoTime();
        OptimizingTask task = group.pollTask(cpu, "optimizer", 0, 0);
        long elapsed = System.nanoTime() - start;
        assertNotNull(task);
        long latency = end.get(5, TimeUnit.SECONDS) - wake;
        if (i >= 0) {
          poll[i] = elapsed;
          reconcile[i] = latency;
        }
        assertTrue(dispatched.add(task.getTaskId()));
        assertTrue(group.ackTask("optimizer", 0, task.getTaskId()));
        assertTrue(
            group.completeTask(
                "optimizer",
                new OptimizingTaskResult(task.getTaskId(), 0)
                    .setSummary(task.getProperties())
                    .setTaskOutput(output)));
        if (i % 200 == 0) {
          assertEquals(REMOTE, tracker.trackedCount());
          assertEquals(LOCAL_QUEUE, queueGauge());
          assertEquals(QUEUE, pools.maintenanceEvalQueueDepth());
          sampleWorkers();
        }
      }
      assertEquals(2 * OPTIMIZING, dispatched.size());
      assertEquals(dispatched.size(), hotController.reconcileCount() - previous);
      assertEquals(0, group.pendingTaskCount());
      assertEquals(0, group.executingTaskCount());
      latency("hot_reconcile", reconcile);
      latency("pollTask", poll);
    }

    void drain() {
      Set<Long> deferred = new HashSet<>(backoff);
      deferred.addAll(saturated);
      assertEquals(
          LOCAL - pools.localMaintenanceCapacity() - pools.maintenanceEvalCapacity(),
          deferred.size());
      assertTrue(Collections.disjoint(deferred, planned.keySet()));
      assertTrue(Collections.disjoint(deferred, executed));
      release.countDown();
      // Only advance the mailbox clock. No manual wakeup, re-registration or direct retries.
      AtomicLong nextTick = new AtomicLong(System.nanoTime());
      await(
          "post-saturation convergence",
          () -> {
            if (System.nanoTime() >= nextTick.get()) {
              sampleWorkers();
              clock.addAndGet(TimeUnit.MILLISECONDS.toNanos(250));
              mailbox.signalTimeAdvanced();
              nextTick.set(System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(100));
            }
            return executed.size() == LOCAL
                && tracker.trackedCount() == 0
                && pools.localMaintenanceAvailableSlots() == pools.localMaintenanceCapacity()
                && pools.maintenanceEvalAvailableSlots() == pools.maintenanceEvalCapacity()
                && maintenance.keySet().stream()
                    .allMatch(id -> controllers.get(id).isIdleAndSettled());
          });
      assertEquals(maintenance.keySet(), planned.keySet());
      for (long pid : planned.values()) {
        assertEquals(ProcessStatus.SUCCESS, DERBY.process(pid).getStatus(), "process " + pid);
      }
      int initiallyDeferred = deferred.size();
      // Some queued evaluations can still encounter a full local pool during the drain.
      deferred.addAll(backoff);
      deferred.addAll(saturated);
      long resumed = deferred.stream().filter(executed::contains).count();
      assertEquals(deferred.size(), resumed);
      assertEquals(LOCAL, executed.size());
      assertEquals(REMOTE, polled.size());
      assertReleased();
      assertEquals(pools.localMaintenanceRejectionCount(), rejectionCounter());
      assertNull(failure.get());
      evidence(
          "drain | local_success=%d remote_success=%d initial_deferred=%d all_deferred=%d resumed=%d wakeup_pct=%.2f peak_workers=%d mailbox_workers=%d local_free=%d eval_free=%d queue_depth=%d rejections=%d",
          executed.size(),
          polled.size(),
          initiallyDeferred,
          deferred.size(),
          resumed,
          100.0 * resumed / deferred.size(),
          peakWorkers,
          mailbox.liveWorkerCount(),
          pools.localMaintenanceAvailableSlots(),
          pools.maintenanceEvalAvailableSlots(),
          queueGauge(),
          rejectionCounter());
    }

    @Override
    public void close() {
      release.countDown();
      mailbox.close();
      tracker.close();
      pools.close();
      group.close();
      metrics.close();
    }
  }

  private static void latency(String operation, long[] nanos) {
    Arrays.sort(nanos);
    assertTrue(nanos[0] > 0);
    long p99 = nanos[(int) Math.ceil(nanos.length * 0.99) - 1];
    evidence(
        "latency | op=%s warmup=%d samples=%d p50_ms=%.6f p95_ms=%.6f p99_ms=%.6f",
        operation,
        WARMUP,
        nanos.length,
        nanos[(int) Math.ceil(nanos.length * 0.5) - 1] / 1e6,
        nanos[(int) Math.ceil(nanos.length * 0.95) - 1] / 1e6,
        p99 / 1e6);
    assertTrue(p99 < TimeUnit.MILLISECONDS.toNanos(10), operation + " P99 ns=" + p99);
  }

  private static LifecycleCheckpoint scheduled(boolean failures) {
    long now = 1_800_000_000_000L;
    String[] actions = {
      LifecycleCheckpoint.actionKey(EXPIRE),
      LifecycleCheckpoint.actionKey(SYNC),
      "EXPIRE_VERSIONS:expire-tags",
      "RECLAIM_STORAGE:clean-orphans",
      "RECLAIM_STORAGE:clean-dangling-delete-files",
      "SYNC_METADATA:sync-hive-schema"
    };
    LifecycleCheckpoint cp = LifecycleCheckpoint.initial(envelope(17));
    for (int i = 0; i < actions.length; i++) {
      long due = now - (i + 1) * 60_000L;
      cp =
          cp.withActionSchedule(
              actions[i],
              ActionScheduleState.of(
                  due, due, failures ? now + 30_000L : 0, failures ? i + 1 : 0, due - 60_000L));
    }
    return cp;
  }

  private static LifecycleCheckpoint worstCase() {
    return TableTransitions.recoveredCursor(
            scheduled(true),
            ControlPhase.DRAINING,
            999_123_456_789L,
            EXPIRE,
            VERSION,
            ExecutionMode.EXTERNAL_ASYNC_ENGINE)
        .withRemoteSubmission("amoro-17-999123456789-r3", "CANCELING", 1_800_000_100_000L)
        .withLocalExecution(
            "ams-worker-01",
            "a9ed4eb7-138d-4fac-95fa-7dafa7e53f67",
            1_800_000_000_000L,
            1_800_000_060_000L,
            true)
        .withLegacyRecoveryBarrierActive(true)
        .withCancelRequested(true);
  }

  @Test
  void checkpointUtf8Budgets() {
    checkJson("idle", LifecycleCheckpoint.initial(envelope(17)), 0, 512);
    LifecycleCheckpoint remote =
        TableTransitions.recoveredCursor(
                scheduled(false),
                ControlPhase.EXECUTING,
                999_123_456_789L,
                EXPIRE,
                VERSION,
                ExecutionMode.EXTERNAL_ASYNC_ENGINE)
            .withRemoteSubmission("amoro-17-999123456789-r0", "TRACKING", 1_800_000_001_000L);
    checkJson("active_remote", remote, 6, 1536);
    LifecycleCheckpoint local =
        TableTransitions.recoveredCursor(
                scheduled(false),
                ControlPhase.EXECUTING,
                999_123_456_789L,
                SYNC,
                VERSION,
                ExecutionMode.LOCAL_AMS_MAINTENANCE)
            .withLocalExecution(
                "ams-worker-01",
                "a9ed4eb7-138d-4fac-95fa-7dafa7e53f67",
                1_800_000_000_000L,
                1_800_000_060_000L,
                false);
    checkJson("active_local", local, 6, 1536);
    LifecycleCheckpoint handoff =
        TableTransitions.recoveryPhase(local, ControlPhase.DRAINING)
            .withActionSchedules(scheduled(true).getActionSchedules())
            .withCancelRequested(true);
    checkJson("handoff", handoff, 6, 2048);
    // Combine both local and remote evidence to charge every bounded recovery field at once.
    checkJson("recovery_cancel", worstCase(), 6, 2048);
  }

  private static void checkJson(
      String scenario, LifecycleCheckpoint checkpoint, int schedules, int limit) {
    String json = checkpoint.encode();
    int bytes = json.getBytes(StandardCharsets.UTF_8).length;
    evidence(
        "checkpoint | scenario=%s schedules=%d bytes=%d limit=%d",
        scenario, schedules, bytes, limit);
    assertTrue(bytes > 0 && bytes <= limit, scenario + " bytes=" + bytes);
    TableRuntimeState state = new TableRuntimeState();
    state.setStateValue(json);
    LifecycleCheckpoint decoded = LifecycleCheckpoint.decode(state);
    assertEquals(schedules, decoded.getActionSchedules().size());
    assertEquals(checkpoint.getActionSchedules(), decoded.getActionSchedules());
    assertEquals(checkpoint.getMode(), decoded.getMode());
    assertEquals(checkpoint.getPhase(), decoded.getPhase());
    assertEquals(checkpoint.getProcessId(), decoded.getProcessId());
    assertEquals(checkpoint.getRemoteSubmitState(), decoded.getRemoteSubmitState());
    assertEquals(checkpoint.getNextRetryAtMs(), decoded.getNextRetryAtMs());
    assertEquals(checkpoint.getLocalOwnerNodeKey(), decoded.getLocalOwnerNodeKey());
    assertEquals(checkpoint.getLocalStartedAtMs(), decoded.getLocalStartedAtMs());
    assertEquals(
        checkpoint.getLocalLeaseObservedExpiryMs(), decoded.getLocalLeaseObservedExpiryMs());
    assertEquals(checkpoint.isLocalGracefulReleased(), decoded.isLocalGracefulReleased());
    assertEquals(checkpoint.getSubmitIntentKey(), decoded.getSubmitIntentKey());
    assertEquals(checkpoint.getLocalOwnerIncarnationId(), decoded.getLocalOwnerIncarnationId());
    assertEquals(checkpoint.isCancelRequested(), decoded.isCancelRequested());
    assertEquals(
        checkpoint.isLegacyRecoveryBarrierActive(), decoded.isLegacyRecoveryBarrierActive());
    assertEquals(json, decoded.encode());
  }

  private static long settledHeap() throws InterruptedException {
    MemoryMXBean heap = ManagementFactory.getMemoryMXBean();
    long last = Long.MAX_VALUE;
    for (int i = 0; i < 4; i++) {
      heap.gc();
      Thread.sleep(25);
      long used = heap.getHeapMemoryUsage().getUsed();
      if (Math.abs(last - used) < 256 * 1024L) {
        return used;
      }
      last = used;
    }
    return last;
  }

  private static ThreadMXBean allocationBean() {
    ThreadMXBean bean = (ThreadMXBean) ManagementFactory.getThreadMXBean();
    assertTrue(bean.isThreadAllocatedMemorySupported());
    if (!bean.isThreadAllocatedMemoryEnabled()) {
      bean.setThreadAllocatedMemoryEnabled(true);
    }
    return bean;
  }

  @Test
  void retainedIdleControlPlane() throws Exception {
    int tables = 100_000;
    ThreadMXBean bean = allocationBean();
    long thread = Thread.currentThread().getId();
    DefaultTableRuntime runtime = mock(DefaultTableRuntime.class);
    FormatLifecyclePlugin plugin = mock(FormatLifecyclePlugin.class);
    // Install independent initial cursors without retaining a database, table runtime or plugin
    // per row. Only the resident measurement uses this shortcut, never the executed paths.
    DefaultTableRuntimeStore store = mock(DefaultTableRuntimeStore.class);
    Field cursor = TableLifecycleController.class.getDeclaredField("checkpoint");
    cursor.setAccessible(true);
    try (BoundedAsyncStagePools pools = new BoundedAsyncStagePools(1, 1, 1, 16, 1, 16);
        AsyncExternalActionTracker tracker = new AsyncExternalActionTracker(pools);
        SingleFlightMailBoxScheduler scheduler =
            new SingleFlightMailBoxScheduler(
                1,
                e -> {
                  throw new AssertionError("Unexpected idle invocation");
                })) {
      TableTransitions transitions = new Stack().transitions(tracker, pools, null);
      LifecycleCheckpoint.initial(envelope(0));
      long baseline = settledHeap();
      long start = bean.getThreadAllocatedBytes(thread);
      TableControlEnvelope[] cohort = new TableControlEnvelope[tables];
      for (int i = 0; i < tables; i++) {
        TableControlEnvelope e = envelope(i + 1);
        e.bindRuntimeProjection(store::publishControlProjection);
        e.bindRuntimeProcessProjection(runtime::publishManagedProcessId);
        cohort[i] = e;
      }
      long allocated = bean.getThreadAllocatedBytes(thread) - start;
      long retained = settledHeap() - baseline;
      TableLifecycleController[] controllers = new TableLifecycleController[tables];
      for (int i = 0; i < tables; i++) {
        TableControlEnvelope e = cohort[i];
        TableLifecycleController c =
            new TableLifecycleController(
                e,
                runtime,
                plugin,
                runtime::loadTable,
                runtime::shardEpoch,
                () -> OptimizingOwnership.OWNED,
                () -> false,
                entry -> scheduler.wakeUp(entry, 0),
                transitions);
        c.bindAsyncOffloadExecutors(pools.evalPlanExecutor(), pools.commitProbeExecutor());
        c.bindMailboxThreadPredicate(scheduler::isCurrentWorkerThread);
        cursor.set(c, LifecycleCheckpoint.initial(e));
        controllers[i] = c;
        assertTrue(scheduler.register(e));
      }
      long complete = settledHeap() - baseline;
      Reference.reachabilityFence(controllers);
      Reference.reachabilityFence(cohort);
      assertEquals(tables, scheduler.envelopeCount());
      evidence(
          "resident | tables=%d envelope_alloc_B_per_table=%.2f envelope_retained_B_per_table=%.2f envelope_controller_checkpoint_registry_B_per_table=%.2f",
          tables,
          (double) allocated / tables,
          (double) retained / tables,
          (double) complete / tables);
      assertTrue(allocated > 0 && allocated <= 384L * tables);
      assertTrue(retained > 0 && retained <= 384L * tables);
      assertTrue(complete > retained);
    }
  }

  @Test
  void transientAllocations() throws Exception {
    try (BoundedAsyncStagePools pools = new BoundedAsyncStagePools(1, 1, 1, 16, 1, 16);
        AsyncExternalActionTracker tracker = new AsyncExternalActionTracker(pools);
        LifecycleMetrics metrics = new LifecycleMetrics()) {
      TableTransitions transitions =
          new Stack()
              .transitions(tracker, pools, null)
              .enableUnifiedMaintenance(null, metrics, new Configurations());
      ServerTableIdentifier id = DERBY.createTable("allocations", 1);
      DefaultTableRuntime runtime = mock(DefaultTableRuntime.class, withSettings().stubOnly());
      when(runtime.getFormat()).thenReturn(TableFormat.ICEBERG);
      when(runtime.getTableIdentifier()).thenReturn(id);
      FormatLifecyclePlugin plugin = mock(FormatLifecyclePlugin.class, withSettings().stubOnly());
      Semaphore wakeups = new Semaphore(0);
      Supplier<TableLifecycleController> create =
          () ->
              new TableLifecycleController(
                  envelope(id.getId()),
                  runtime,
                  plugin,
                  () -> {
                    throw new AssertionError("Idle lake read");
                  },
                  () -> 1L,
                  () -> false,
                  e -> wakeups.release(),
                  transitions);
      TableLifecycleController idle = create.get();
      assertEquals(0L, idle.recoverAtStartup());
      long worker =
          pools
              .evalPlanExecutor()
              .submit(() -> Thread.currentThread().getId())
              .get(5, TimeUnit.SECONDS);
      // Include the dedicated IDLE stage worker as well as the caller dispatching and joining it.
      allocations(
          "idle_reconcile",
          1024,
          16 * 1024,
          () -> {
            long before = idle.zeroWriteIdleChecks();
            assertTrue(idle.reconcile().isRight());
            assertTrue(wakeups.tryAcquire(5, TimeUnit.SECONDS));
            ReconcileResult result = idle.reconcile().getRight();
            assertTrue(result.nextDelayNanos() > 0);
            assertEquals(before + 1, idle.zeroWriteIdleChecks());
            return result;
          },
          Thread.currentThread().getId(),
          worker);

      long thread = Thread.currentThread().getId();
      ActionArbiter arbiter = new ActionArbiter();
      LifecycleCheckpoint cp = scheduled(false);
      List<ActionCandidate> choices =
          Arrays.asList(
              ActionCandidate.of(SYNC, ExecutionRequirement.localMaintenance(1), 0),
              ActionCandidate.of(EXPIRE, ExecutionRequirement.externalAsyncEngine("spark"), 0),
              ActionCandidate.of(
                  ActionDescriptor.builder(
                          TableActionClass.REWRITE_DATA, "MAJOR", ActionUrgency.REWRITE)
                      .build(),
                  ExecutionRequirement.optimizerTasks(CapabilityTag.CPU_GENERAL),
                  0));
      allocations(
          "arbitration",
          4096,
          16 * 1024,
          () -> {
            ActionArbiter.AdmissionDecision decision =
                arbiter.admitNewAction(
                    cp,
                    choices,
                    Collections.emptyList(),
                    Collections.emptyList(),
                    Collections.emptyList(),
                    1_800_000_000_000L);
            assertTrue(decision.isAdmitted());
            return decision;
          },
          thread);
      LifecycleCheckpoint worst = worstCase();
      allocations("serialization", 2048, 64 * 1024, worst::encode, thread);
      DERBY.write(
          TableRuntimeMapper.class,
          mapper -> mapper.saveState(id.getId(), TableTransitions.STATE_KEY, cp.encode()));
      allocations(
          "recovery",
          512,
          1024 * 1024,
          () -> {
            TableLifecycleController fresh = create.get();
            assertEquals(0L, fresh.recoverAtStartup());
            assertTrue(fresh.isIdleAndSettled());
            return fresh;
          },
          thread);
    }
  }

  private static long allocated(ThreadMXBean bean, long[] threads) {
    long bytes = 0;
    for (long thread : threads) {
      long counter = bean.getThreadAllocatedBytes(thread);
      assertTrue(counter >= 0);
      bytes += counter;
    }
    return bytes;
  }

  // T050 specifies measurement, not per-operation limits. Guard the absolute cost, growth
  // across two equal windows, and post-GC retention separately. Keep only the last result alive.
  private static void allocations(
      String name, int count, int limit, Callable<?> operation, long... threads) throws Exception {
    ThreadMXBean bean = allocationBean();
    for (int i = 0; i < 256; i++) {
      operation.call();
    }
    long before = settledHeap();
    double[] rates = new double[2];
    for (int window = 0; window < rates.length; window++) {
      long start = allocated(bean, threads);
      Object result = null;
      for (int i = 0; i < count; i++) {
        result = operation.call();
      }
      rates[window] = (allocated(bean, threads) - start) / (double) count;
      Reference.reachabilityFence(result);
    }
    long retained = settledHeap() - before;
    evidence(
        "transient | op=%s operations=%d first_B_per_op=%.2f second_B_per_op=%.2f limit_B_per_op=%d retained_delta_B=%d",
        name, count * 2, rates[0], rates[1], limit, retained);
    for (double rate : rates) {
      assertTrue(rate > 0 && rate <= limit, name + " B/op=" + rate);
    }
    assertTrue(rates[1] <= rates[0] * 1.5 + 512, name + " allocation growth");
    assertTrue(retained <= 2L * 1024 * 1024, name + " retained bytes=" + retained);
  }
}
