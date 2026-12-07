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

package org.apache.amoro.server.process;

import org.apache.amoro.Action;
import org.apache.amoro.AmoroTable;
import org.apache.amoro.PaimonActions;
import org.apache.amoro.ServerTableIdentifier;
import org.apache.amoro.TableFormat;
import org.apache.amoro.TableRuntime;
import org.apache.amoro.config.TableConfiguration;
import org.apache.amoro.metrics.MetricRegistry;
import org.apache.amoro.process.ActionCoordinator;
import org.apache.amoro.process.EngineType;
import org.apache.amoro.process.ExecuteEngine;
import org.apache.amoro.process.ProcessEvent;
import org.apache.amoro.process.ProcessStatus;
import org.apache.amoro.process.TableProcess;
import org.apache.amoro.process.TableProcessStore;
import org.apache.amoro.server.AMSManagerTestBase;
import org.apache.amoro.server.persistence.PersistentBase;
import org.apache.amoro.server.persistence.mapper.TableProcessMapper;
import org.apache.amoro.table.StateKey;
import org.junit.Assert;
import org.junit.Test;
import org.mockito.Mockito;

import java.lang.reflect.Field;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import java.util.function.Function;

public class TestProcessServiceRetryScheduling extends AMSManagerTestBase {
  private static final long RETRY_ASSERT_TIMEOUT_SECONDS = 8L;
  private static final Action RECOVER_FAIL_ACTION = Action.register("recover_fail");
  private static final Action RECOVER_OK_ACTION = Action.register("recover_ok");

  @Test(timeout = 20_000)
  public void testRetryDelayShouldNotBlockProcessExecutionThreads() throws Exception {
    Field retrySchedulingPool = ProcessService.class.getDeclaredField("retrySchedulingPool");
    Assert.assertTrue(
        ScheduledExecutorService.class.isAssignableFrom(retrySchedulingPool.getType()));

    ProcessService processService = new ProcessService(null);
    BlockingAwareFailingExecuteEngine executeEngine = new BlockingAwareFailingExecuteEngine(11);
    processService.installExecuteEngine(executeEngine);
    processService.installActionCoordinator(new MockActionCoordinator(executeEngine));

    try {
      for (int i = 0; i < 11; i++) {
        TableRuntime runtime = new TestingTableRuntime(10_000L + i);
        processService.register(
            runtime,
            new TestingTableProcess(runtime, executeEngine, MockActionCoordinator.DEFAULT_ACTION));
      }

      Assert.assertTrue(
          "失败重试应异步调度，不能因为等待重试而阻塞第 11 个 process 的提交",
          executeEngine.awaitSubmissions(RETRY_ASSERT_TIMEOUT_SECONDS, TimeUnit.SECONDS));
    } finally {
      shutdownExecutor(processService, "processExecutionPool");
      shutdownExecutor(processService, "retrySchedulingPool");
      processService.dispose();
    }
  }

  @Test(timeout = 20_000)
  public void testTimerRejectionRetriesTheSamePersistedProcess() throws Exception {
    TableRuntime runtime = new TestingTableRuntime(10_101L);
    RetryOnceExecuteEngine engine = new RetryOnceExecuteEngine();
    AtomicReference<ProcessStatus> status = new AtomicReference<>(ProcessStatus.PENDING);
    AtomicInteger retries = new AtomicInteger();
    DefaultTableProcessStore store =
        retryStore(
            runtime,
            engine,
            status,
            new AtomicReference<>(""),
            retries,
            new CopyOnWriteArrayList<>(),
            new CopyOnWriteArrayList<>());
    AtomicInteger persisted = new AtomicInteger();
    ProcessService service =
        new ProcessService(null) {
          @Override
          protected DefaultTableProcessStore persistTableProcess(TableProcess process) {
            persisted.incrementAndGet();
            return store;
          }
        };
    org.apache.amoro.server.controlplane.scheduler.AsyncExternalActionTracker tracker =
        Mockito.mock(
            org.apache.amoro.server.controlplane.scheduler.AsyncExternalActionTracker.class);
    AtomicInteger submissions = new AtomicInteger();
    Mockito.when(
            tracker.trackAndSubmit(
                Mockito.anyLong(),
                Mockito.anyLong(),
                Mockito.any(),
                Mockito.same(store),
                Mockito.same(engine),
                Mockito.any()))
        .thenAnswer(
            invocation -> {
              if (submissions.incrementAndGet() == 1) {
                throw new java.util.concurrent.RejectedExecutionException("timer slots exhausted");
              }
              return true;
            });
    ScheduledExecutorService scheduler = Mockito.mock(ScheduledExecutorService.class);
    AtomicReference<Runnable> retry = new AtomicReference<>();
    Mockito.when(
            scheduler.schedule(
                Mockito.any(Runnable.class), Mockito.anyLong(), Mockito.eq(TimeUnit.SECONDS)))
        .thenAnswer(
            invocation -> {
              retry.set(invocation.getArgument(0));
              return Mockito.mock(ScheduledFuture.class);
            });
    replaceRetryScheduler(service, scheduler);
    service.installExecuteEngine(engine);
    service.bindExternalActionTracker(tracker);
    try {
      service.register(
          runtime, new TestingTableProcess(runtime, engine, PaimonActions.EXPIRE_SNAPSHOTS));
      Assert.assertNotNull(retry.get());
      Assert.assertEquals(ProcessStatus.PENDING, status.get());
      retry.get().run();
      Assert.assertEquals(2, submissions.get());
      Assert.assertEquals(1, persisted.get());
      Assert.assertEquals(0, retries.get());
      Assert.assertEquals(ProcessStatus.PENDING, status.get());
    } finally {
      service.dispose();
    }
  }

  @Test(timeout = 20_000)
  public void
      testSameNodeReattachWhenOldTrackerHandleFinishingSchedulesRetryAndRefreshesExternalId()
          throws Exception {
    ProcessService processService = new ProcessService(null);
    AlwaysRunningExecuteEngine engine = new AlwaysRunningExecuteEngine();
    processService.installExecuteEngine(engine);

    TableRuntime runtime = new TestingTableRuntime(10_102L);
    TestingTableProcess process =
        new TestingTableProcess(runtime, engine, PaimonActions.EXPIRE_SNAPSHOTS);
    processService.installActionCoordinator(
        new RecoveringCoordinator(PaimonActions.EXPIRE_SNAPSHOTS, engine));

    TableProcessMeta initial = TableProcessMeta.createProcessMeta(process);
    initial.setStatus(ProcessStatus.SUBMITTED);
    initial.setExternalProcessIdentifier("");
    initial.setStateVersion(0L);
    new PersistentBase() {
      void insert() {
        doAs(
            TableProcessMapper.class,
            mapper ->
                mapper.insertProcess(
                    initial.getTableId(),
                    initial.getProcessId(),
                    initial.getExternalProcessIdentifier(),
                    initial.getStatus(),
                    initial.getProcessType(),
                    initial.getProcessStage(),
                    initial.getExecutionEngine(),
                    initial.getRetryNumber(),
                    initial.getCreateTime(),
                    initial.getProcessParameters(),
                    initial.getSummary()));
      }
    }.insert();

    org.apache.amoro.server.controlplane.scheduler.AsyncExternalActionTracker tracker =
        Mockito.mock(
            org.apache.amoro.server.controlplane.scheduler.AsyncExternalActionTracker.class);
    AtomicInteger attempts = new AtomicInteger();
    AtomicReference<String> observedExternalIdOnRetry = new AtomicReference<>();
    Mockito.when(tracker.isClosed()).thenReturn(false);
    Mockito.when(
            tracker.trackAndSubmit(
                Mockito.anyLong(),
                Mockito.eq(initial.getProcessId()),
                Mockito.any(),
                Mockito.any(),
                Mockito.same(engine),
                Mockito.any()))
        .thenAnswer(
            invocation -> {
              TableProcessStore invokedStore = invocation.getArgument(3);
              if (attempts.incrementAndGet() == 1) {
                return false;
              }
              observedExternalIdOnRetry.set(invokedStore.getExternalProcessIdentifier());
              return true;
            });

    ScheduledExecutorService scheduler = Mockito.mock(ScheduledExecutorService.class);
    AtomicReference<Runnable> retry = new AtomicReference<>();
    Mockito.when(
            scheduler.schedule(
                Mockito.any(Runnable.class), Mockito.anyLong(), Mockito.eq(TimeUnit.SECONDS)))
        .thenAnswer(
            invocation -> {
              retry.set(invocation.getArgument(0));
              return Mockito.mock(ScheduledFuture.class);
            });
    replaceRetryScheduler(processService, scheduler);
    processService.bindExternalActionTracker(tracker);

    try {
      processService.recoverProcesses(Collections.singletonList(runtime));
      Assert.assertNotNull(retry.get());
      Assert.assertEquals(1, attempts.get());

      // Simulate the old detached handle persisting its external identifier before retiring.
      new PersistentBase() {
        void commitExternalId() {
          doAs(
              TableProcessMapper.class,
              mapper ->
                  mapper.updateProcessIfVersion(
                      initial.getTableId(),
                      initial.getProcessId(),
                      "ext-reattached-99",
                      ProcessStatus.RUNNING,
                      initial.getProcessStage(),
                      0,
                      0L,
                      null,
                      initial.getProcessParameters(),
                      initial.getSummary(),
                      0L));
        }
      }.commitExternalId();

      retry.get().run();
      Assert.assertEquals(2, attempts.get());
      Assert.assertEquals("ext-reattached-99", observedExternalIdOnRetry.get());
    } finally {
      shutdownExecutor(processService, "processExecutionPool");
      shutdownExecutor(processService, "retrySchedulingPool");
      processService.dispose();
    }
  }

  @Test(timeout = 20_000)
  public void testIneligiblePaimonMaintenanceProcessRetriesThroughFinishedCallback()
      throws Exception {
    TableRuntime runtime = new TestingTableRuntime(10_100L);
    Assert.assertTrue(runtime.getTableConfig().isEmpty());
    RetryOnceExecuteEngine executeEngine = new RetryOnceExecuteEngine();
    AtomicReference<ProcessStatus> status = new AtomicReference<>(ProcessStatus.PENDING);
    AtomicReference<String> externalIdentifier = new AtomicReference<>("");
    AtomicInteger retryNumber = new AtomicInteger(0);
    List<ProcessEvent> transitions = new CopyOnWriteArrayList<>();
    List<ProcessStatus> statusTransitions = new CopyOnWriteArrayList<>();
    DefaultTableProcessStore store =
        retryStore(
            runtime,
            executeEngine,
            status,
            externalIdentifier,
            retryNumber,
            transitions,
            statusTransitions);
    ProcessService processService =
        new ProcessService(null) {
          @Override
          protected DefaultTableProcessStore persistTableProcess(TableProcess process) {
            return store;
          }
        };
    ScheduledExecutorService immediateRetryScheduler = Mockito.mock(ScheduledExecutorService.class);
    ScheduledFuture<?> scheduledFuture = Mockito.mock(ScheduledFuture.class);
    Mockito.when(
            immediateRetryScheduler.schedule(
                Mockito.any(Runnable.class), Mockito.anyLong(), Mockito.eq(TimeUnit.SECONDS)))
        .thenAnswer(
            invocation -> {
              invocation.<Runnable>getArgument(0).run();
              return scheduledFuture;
            });
    replaceRetryScheduler(processService, immediateRetryScheduler);
    processService.installExecuteEngine(executeEngine);
    processService.installActionCoordinator(
        new RecoveringCoordinator(PaimonActions.EXPIRE_SNAPSHOTS, executeEngine));

    try {
      TableProcess process =
          new TestingTableProcess(runtime, executeEngine, PaimonActions.EXPIRE_SNAPSHOTS);
      processService.register(runtime, process);

      Assert.assertTrue(
          "Paimon 维护 Process 应在失败后通过既有回调完成第二次提交",
          executeEngine.awaitSubmissions(RETRY_ASSERT_TIMEOUT_SECONDS, TimeUnit.SECONDS));
      awaitCondition(
          () ->
              status.get() == ProcessStatus.SUCCESS
                  && processService.getActiveTableProcess().isEmpty(),
          RETRY_ASSERT_TIMEOUT_SECONDS * 1000L,
          50L);

      Assert.assertEquals(1, retryNumber.get());
      Assert.assertEquals(2, executeEngine.getSubmissionCount());
      Assert.assertEquals(
          Arrays.asList(
              ProcessEvent.SUBMIT_REQUESTED,
              ProcessEvent.COMPLETE_FAILED,
              ProcessEvent.RETRY_REQUESTED,
              ProcessEvent.SUBMIT_REQUESTED,
              ProcessEvent.COMPLETE_SUCCESS),
          transitions);
      Assert.assertEquals(
          Arrays.asList(
              ProcessStatus.SUBMITTED,
              ProcessStatus.FAILED,
              ProcessStatus.PENDING,
              ProcessStatus.SUBMITTED,
              ProcessStatus.SUCCESS),
          statusTransitions);
      Mockito.verify(immediateRetryScheduler)
          .schedule(Mockito.any(Runnable.class), Mockito.eq(30L), Mockito.eq(TimeUnit.SECONDS));
    } finally {
      shutdownExecutor(processService, "processExecutionPool");
      shutdownExecutor(processService, "retrySchedulingPool");
      processService.dispose();
    }
  }

  @Test(timeout = 20_000)
  public void testRecoverProcessesShouldSkipFailedRecovery() throws Exception {
    ProcessService processService = new ProcessService(null);
    AlwaysRunningExecuteEngine executeEngine = new AlwaysRunningExecuteEngine();
    processService.installExecuteEngine(executeEngine);

    try {
      TableRuntime runtime = new TestingTableRuntime(20_001L);
      processService.register(
          runtime, new TestingTableProcess(runtime, executeEngine, RECOVER_FAIL_ACTION));
      ProcessService.TableProcessHolder holder = awaitSingleActiveProcess(processService);
      processService.untrackTableProcessInstance(
          runtime.getTableIdentifier(), holder.getStore().getProcessId());

      processService.installActionCoordinator(new ThrowingRecoverCoordinator(RECOVER_FAIL_ACTION));

      processService.recoverProcesses(Collections.singletonList(runtime));

      Assert.assertTrue(processService.getActiveTableProcess().isEmpty());
      TableProcessMeta recoveredMeta = getProcessMeta(holder.getStore().getProcessId());
      Assert.assertEquals(ProcessStatus.FAILED, recoveredMeta.getStatus());
      Assert.assertTrue(recoveredMeta.getFinishTime() > 0);
      Assert.assertTrue(recoveredMeta.getFailMessage().contains("recover failed for test"));
      Assert.assertTrue(
          recoveredMeta
              .getFailMessage()
              .contains(String.valueOf(holder.getStore().getProcessId())));
      Assert.assertTrue(
          recoveredMeta
              .getFailMessage()
              .contains(String.valueOf(runtime.getTableIdentifier().getId())));
      Assert.assertTrue(recoveredMeta.getFailMessage().contains(RECOVER_FAIL_ACTION.getName()));
      Assert.assertTrue(recoveredMeta.getFailMessage().contains(executeEngine.name()));
      Assert.assertTrue(
          recoveredMeta
              .getFailMessage()
              .contains(holder.getStore().getExternalProcessIdentifier()));
    } finally {
      shutdownExecutor(processService, "processExecutionPool");
      shutdownExecutor(processService, "retrySchedulingPool");
      processService.dispose();
    }
  }

  @Test(timeout = 20_000)
  public void testRecoverProcessesContinuesAfterSingleFailure() throws Exception {
    ProcessService processService = new ProcessService(null);
    AlwaysRunningExecuteEngine executeEngine = new AlwaysRunningExecuteEngine();
    processService.installExecuteEngine(executeEngine);

    try {
      TableRuntime failedRuntime = new TestingTableRuntime(20_002L);
      TableRuntime recoveredRuntime = new TestingTableRuntime(20_003L);
      processService.register(
          failedRuntime,
          new TestingTableProcess(failedRuntime, executeEngine, RECOVER_FAIL_ACTION));
      ProcessService.TableProcessHolder failedHolder = awaitSingleActiveProcess(processService);
      processService.register(
          recoveredRuntime,
          new TestingTableProcess(recoveredRuntime, executeEngine, RECOVER_OK_ACTION));
      awaitActiveProcessCount(processService, 2);

      processService.untrackTableProcessInstance(
          failedRuntime.getTableIdentifier(), failedHolder.getStore().getProcessId());
      ProcessService.TableProcessHolder recoveredHolder =
          processService
              .getTableProcessInstances(recoveredRuntime.getTableIdentifier())
              .values()
              .iterator()
              .next();
      processService.untrackTableProcessInstance(
          recoveredRuntime.getTableIdentifier(), recoveredHolder.getStore().getProcessId());

      processService.installActionCoordinator(new ThrowingRecoverCoordinator(RECOVER_FAIL_ACTION));
      processService.installActionCoordinator(
          new RecoveringCoordinator(RECOVER_OK_ACTION, executeEngine));

      processService.recoverProcesses(Arrays.asList(failedRuntime, recoveredRuntime));

      Assert.assertTrue(
          processService.getTableProcessInstances(failedRuntime.getTableIdentifier()).isEmpty());
      Assert.assertEquals(
          ProcessStatus.FAILED, getProcessMeta(failedHolder.getStore().getProcessId()).getStatus());
      Assert.assertEquals(
          1, processService.getTableProcessInstances(recoveredRuntime.getTableIdentifier()).size());
    } finally {
      shutdownExecutor(processService, "processExecutionPool");
      shutdownExecutor(processService, "retrySchedulingPool");
      processService.dispose();
    }
  }

  private ProcessService.TableProcessHolder awaitSingleActiveProcess(ProcessService processService)
      throws InterruptedException {
    awaitActiveProcessCount(processService, 1);
    return processService.getActiveTableProcess().values().stream()
        .flatMap(processes -> processes.values().stream())
        .findFirst()
        .orElseThrow(() -> new AssertionError("No active process found"));
  }

  private void awaitActiveProcessCount(ProcessService processService, int expectedCount)
      throws InterruptedException {
    awaitCondition(
        () -> {
          List<ProcessService.TableProcessHolder> activeHolders =
              processService.getActiveTableProcess().values().stream()
                  .flatMap(processes -> processes.values().stream())
                  .collect(java.util.stream.Collectors.toList());
          long recoverableProcessCount =
              activeHolders.stream()
                  .filter(
                      holder ->
                          holder.getStore().getStatus() == ProcessStatus.SUBMITTED
                              || holder.getStore().getStatus() == ProcessStatus.RUNNING)
                  .count();
          return activeHolders.size() >= expectedCount && recoverableProcessCount >= expectedCount;
        },
        RETRY_ASSERT_TIMEOUT_SECONDS * 1000L,
        100L);
  }

  private void awaitCondition(BooleanSupplier condition, long maxWaitMs, long intervalMs)
      throws InterruptedException {
    long start = System.currentTimeMillis();
    while (!condition.getAsBoolean()) {
      if (System.currentTimeMillis() - start >= maxWaitMs) {
        throw new AssertionError("Condition not met within " + maxWaitMs + " ms");
      }
      Thread.sleep(intervalMs);
    }
  }

  private void shutdownExecutor(ProcessService processService, String fieldName) {
    try {
      Field field = ProcessService.class.getDeclaredField(fieldName);
      field.setAccessible(true);
      Object executor = field.get(processService);
      if (executor instanceof ExecutorService) {
        ExecutorService executorService = (ExecutorService) executor;
        executorService.shutdown();
        if (!executorService.awaitTermination(2, TimeUnit.SECONDS)) {
          executorService.shutdownNow();
        }
      }
    } catch (NoSuchFieldException ignored) {
      // Some fields only exist after the production change is applied.
    } catch (Exception e) {
      throw new RuntimeException(e);
    }
  }

  private void replaceRetryScheduler(
      ProcessService processService, ScheduledExecutorService retryScheduler) throws Exception {
    Field field = ProcessService.class.getDeclaredField("retrySchedulingPool");
    field.setAccessible(true);
    ScheduledExecutorService original = (ScheduledExecutorService) field.get(processService);
    original.shutdownNow();
    field.set(processService, retryScheduler);
  }

  private DefaultTableProcessStore retryStore(
      TableRuntime runtime,
      ExecuteEngine executeEngine,
      AtomicReference<ProcessStatus> status,
      AtomicReference<String> externalIdentifier,
      AtomicInteger retryNumber,
      List<ProcessEvent> transitions,
      List<ProcessStatus> statusTransitions) {
    DefaultTableProcessStore store = Mockito.mock(DefaultTableProcessStore.class);
    Mockito.when(store.getProcessId()).thenReturn(10_100L);
    Mockito.when(store.getTableId()).thenReturn(runtime.getTableIdentifier().getId());
    Mockito.when(store.getAction()).thenReturn(PaimonActions.EXPIRE_SNAPSHOTS);
    Mockito.when(store.getExecutionEngine()).thenReturn(executeEngine.name());
    Mockito.when(store.getProcessParameters()).thenReturn(Collections.emptyMap());
    Mockito.when(store.getSummary()).thenReturn(Collections.emptyMap());
    Mockito.when(store.getStatus()).thenAnswer(invocation -> status.get());
    Mockito.when(store.getExternalProcessIdentifier())
        .thenAnswer(invocation -> externalIdentifier.get());
    Mockito.when(store.getRetryNumber()).thenAnswer(invocation -> retryNumber.get());
    Mockito.when(
            store.tryTransitState(
                Mockito.any(ProcessStatus.class),
                Mockito.any(ProcessEvent.class),
                Mockito.anyString(),
                Mockito.anyString(),
                Mockito.anyMap(),
                Mockito.anyMap()))
        .thenAnswer(
            invocation -> {
              ProcessStatus targetStatus = invocation.getArgument(0);
              ProcessEvent event = invocation.getArgument(1);
              String targetIdentifier = invocation.getArgument(2);
              transitions.add(event);
              statusTransitions.add(targetStatus);
              if (event == ProcessEvent.RETRY_REQUESTED) {
                if (status.get() != ProcessStatus.FAILED) {
                  return false;
                }
                retryNumber.incrementAndGet();
                externalIdentifier.set("");
              } else if (event == ProcessEvent.SUBMIT_REQUESTED) {
                externalIdentifier.set(targetIdentifier);
              }
              status.set(targetStatus);
              return true;
            });
    return store;
  }

  private TableProcessMeta getProcessMeta(long processId) {
    return new TableProcessMetaReader().getProcessMeta(processId);
  }

  private static class TableProcessMetaReader extends PersistentBase {
    private TableProcessMeta getProcessMeta(long processId) {
      return getAs(TableProcessMapper.class, mapper -> mapper.getProcessMeta(processId));
    }
  }

  private static class BlockingAwareFailingExecuteEngine implements ExecuteEngine {
    private final CountDownLatch submissionLatch;
    private final Map<String, AtomicInteger> statusChecks = new ConcurrentHashMap<>();
    private final AtomicLong identifierGenerator = new AtomicLong(0L);

    private BlockingAwareFailingExecuteEngine(int expectedSubmissions) {
      this.submissionLatch = new CountDownLatch(expectedSubmissions);
    }

    @Override
    public EngineType engineType() {
      return EngineType.of(name());
    }

    @Override
    public ProcessStatus getStatus(String processIdentifier) {
      AtomicInteger checks =
          statusChecks.computeIfAbsent(processIdentifier, ignored -> new AtomicInteger(0));
      return checks.incrementAndGet() == 1 ? ProcessStatus.RUNNING : ProcessStatus.FAILED;
    }

    @Override
    public String submitTableProcess(TableProcess tableProcess) {
      submissionLatch.countDown();
      return "failed-process-" + identifierGenerator.incrementAndGet();
    }

    @Override
    public ProcessStatus tryCancelTableProcess(
        TableProcess tableProcess, String processIdentifier) {
      return ProcessStatus.CANCELED;
    }

    @Override
    public void open(Map<String, String> properties) {}

    @Override
    public void close() {}

    @Override
    public String name() {
      return "retry-fail";
    }

    private boolean awaitSubmissions(long timeout, TimeUnit unit) throws InterruptedException {
      return submissionLatch.await(timeout, unit);
    }
  }

  private static class AlwaysRunningExecuteEngine implements ExecuteEngine {
    private final AtomicLong identifierGenerator = new AtomicLong(0L);

    @Override
    public EngineType engineType() {
      return EngineType.of(name());
    }

    @Override
    public ProcessStatus getStatus(String processIdentifier) {
      return ProcessStatus.RUNNING;
    }

    @Override
    public String submitTableProcess(TableProcess tableProcess) {
      return "running-process-" + identifierGenerator.incrementAndGet();
    }

    @Override
    public ProcessStatus tryCancelTableProcess(
        TableProcess tableProcess, String processIdentifier) {
      return ProcessStatus.CANCELING;
    }

    @Override
    public void open(Map<String, String> properties) {}

    @Override
    public void close() {}

    @Override
    public String name() {
      return "recover-running";
    }
  }

  private static class RetryOnceExecuteEngine implements ExecuteEngine {
    private final CountDownLatch submissionLatch = new CountDownLatch(2);
    private final AtomicInteger submissions = new AtomicInteger(0);

    @Override
    public EngineType engineType() {
      return EngineType.of(name());
    }

    @Override
    public ProcessStatus getStatus(String processIdentifier) {
      return processIdentifier.endsWith("-1") ? ProcessStatus.FAILED : ProcessStatus.SUCCESS;
    }

    @Override
    public String submitTableProcess(TableProcess tableProcess) {
      int attempt = submissions.incrementAndGet();
      submissionLatch.countDown();
      return "paimon-retry-" + attempt;
    }

    @Override
    public ProcessStatus tryCancelTableProcess(
        TableProcess tableProcess, String processIdentifier) {
      return ProcessStatus.CANCELED;
    }

    @Override
    public void open(Map<String, String> properties) {}

    @Override
    public void close() {}

    @Override
    public String name() {
      return "retry-once";
    }

    private boolean awaitSubmissions(long timeout, TimeUnit unit) throws InterruptedException {
      return submissionLatch.await(timeout, unit);
    }

    private int getSubmissionCount() {
      return submissions.get();
    }
  }

  private static class RecoveringCoordinator implements ActionCoordinator {
    private final Action action;
    private final ExecuteEngine executeEngine;

    private RecoveringCoordinator(Action action, ExecuteEngine executeEngine) {
      this.action = action;
      this.executeEngine = executeEngine;
    }

    @Override
    public boolean formatSupported(TableFormat format) {
      return true;
    }

    @Override
    public int parallelism() {
      return 1;
    }

    @Override
    public Action action() {
      return action;
    }

    @Override
    public long getNextExecutingTime(TableRuntime tableRuntime) {
      return 24 * 60 * 60 * 1000L;
    }

    @Override
    public boolean enabled(TableRuntime tableRuntime) {
      return true;
    }

    @Override
    public long getExecutorDelay() {
      return 0L;
    }

    @Override
    public Optional<TableProcess> trigger(TableRuntime tableRuntime) {
      return Optional.empty();
    }

    @Override
    public TableProcess recoverTableProcess(
        TableRuntime tableRuntime, TableProcessStore processStore) {
      return new TestingTableProcess(tableRuntime, executeEngine, action);
    }

    @Override
    public void open(Map<String, String> properties) {}

    @Override
    public void close() {}

    @Override
    public String name() {
      return "recovering-" + action.getName();
    }
  }

  private static class ThrowingRecoverCoordinator extends RecoveringCoordinator {
    private ThrowingRecoverCoordinator(Action action) {
      super(action, new AlwaysRunningExecuteEngine());
    }

    @Override
    public TableProcess recoverTableProcess(
        TableRuntime tableRuntime, TableProcessStore processStore) {
      throw new IllegalStateException("recover failed for test");
    }
  }

  private static class TestingTableProcess extends TableProcess {
    private final Action action;

    private TestingTableProcess(TableRuntime tableRuntime, ExecuteEngine engine, Action action) {
      super(tableRuntime, engine);
      this.action = action;
    }

    @Override
    public Action getAction() {
      return action;
    }

    @Override
    public Map<String, String> getProcessParameters() {
      return Collections.emptyMap();
    }

    @Override
    public Map<String, String> getSummary() {
      return Collections.emptyMap();
    }
  }

  private static class TestingTableRuntime implements TableRuntime {
    private final ServerTableIdentifier tableIdentifier;

    private TestingTableRuntime(long tableId) {
      this.tableIdentifier =
          ServerTableIdentifier.of(
              tableId, "catalog", "db", "table_" + tableId, TableFormat.PAIMON);
    }

    @Override
    public List<? extends TableProcessStore> getProcessStates() {
      return Collections.emptyList();
    }

    @Override
    public List<? extends TableProcessStore> getProcessStates(Action action) {
      return Collections.emptyList();
    }

    @Override
    public String getGroupName() {
      return "default";
    }

    @Override
    public ServerTableIdentifier getTableIdentifier() {
      return tableIdentifier;
    }

    @Override
    public AmoroTable<?> loadTable() {
      throw new UnsupportedOperationException();
    }

    @Override
    public TableConfiguration getTableConfiguration() {
      return new TableConfiguration();
    }

    @Override
    public Map<String, String> getTableConfig() {
      return Collections.emptyMap();
    }

    @Override
    public <T> T getState(StateKey<T> key) {
      return null;
    }

    @Override
    public <T> void updateState(StateKey<T> key, Function<T, T> updater) {}

    @Override
    public void registerMetric(MetricRegistry metricRegistry) {}

    @Override
    public void unregisterMetric() {}
  }
}
