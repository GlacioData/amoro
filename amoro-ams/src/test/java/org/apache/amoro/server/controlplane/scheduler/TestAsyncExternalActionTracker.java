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

package org.apache.amoro.server.controlplane.scheduler;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.nullable;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import org.apache.amoro.process.ExecuteEngine;
import org.apache.amoro.process.ProcessEvent;
import org.apache.amoro.process.ProcessStatus;
import org.apache.amoro.process.ProcessStatusInfo;
import org.apache.amoro.process.TableProcess;
import org.apache.amoro.process.TableProcessStore;
import org.junit.jupiter.api.Test;

import java.util.Map;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Delayed;
import java.util.concurrent.FutureTask;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

class TestAsyncExternalActionTracker {
  private static final long POLL_MS = 100;
  private static final long[] BACKOFF_MS = {
    3_000, 3_000, 5_000, 8_000, 13_000, 21_000, 34_000, 55_000
  };

  @Test
  void retainsUnknownAndRpcFlakesThenResetsBackoffAndCompletesOnce() {
    ManualTimer timer = new ManualTimer();
    AtomicLong now = new AtomicLong();
    TableProcess process = mock(TableProcess.class);
    ExecuteEngine engine = mock(ExecuteEngine.class);
    when(engine.submitTableProcess(process)).thenReturn("job-1");
    when(engine.getStatusInfo("job-1"))
        .thenReturn(
            status(ProcessStatus.SUBMITTED),
            status(ProcessStatus.UNKNOWN),
            status(ProcessStatus.UNKNOWN))
        .thenThrow(new IllegalStateException("temporary RPC failure"))
        .thenReturn(
            status(ProcessStatus.RUNNING),
            status(ProcessStatus.UNKNOWN),
            ProcessStatusInfo.of(ProcessStatus.SUCCESS, "Done", "job-tracking-url"));
    StoreFixture store = new StoreFixture(ProcessStatus.PENDING, null);
    BlockingQueue<ProcessStatus> terminal = new LinkedBlockingQueue<>();
    try (BoundedAsyncStagePools pools = pools(timer);
        AsyncExternalActionTracker tracker = tracker(pools, now, 600_000)) {
      assertTrue(
          tracker.trackAndSubmit(
              1,
              2,
              process,
              store.api,
              engine,
              (tableId, processId, result) -> terminal.add(result)));
      assertFalse(
          tracker.trackAndSubmit(
              1,
              2,
              process,
              store.api,
              engine,
              (tableId, processId, result) -> terminal.add(result)));
      timer.fireNext(0, now);
      for (long nextDelay : new long[] {POLL_MS, POLL_MS, 3_000, 3_000, 5_000, POLL_MS, 3_000}) {
        assertTrue(tracker.isTracked(1, 2));
        assertTrue(terminal.isEmpty());
        timer.fireNext(nextDelay, now);
      }
      assertEquals(ProcessStatus.SUCCESS, take(terminal));
      assertFalse(tracker.isTracked(1, 2));
      assertEquals(ProcessStatus.SUCCESS, store.status.get());
      assertEquals("job-tracking-url", store.summary.get().get("trackUri"));
      verify(engine, times(1)).submitTableProcess(process);
      verify(engine, never()).tryCancelTableProcess(any(), any());
      verify(process, times(1)).afterComplete(any());
      verify(process).afterComplete(ProcessStatus.SUCCESS);
    }
  }

  @Test
  void tracksFiveHundredExternalJobsWithFourPollersAndOneDispatchTimer() {
    int jobCount = 500;
    CountDownLatch submitted = new CountDownLatch(jobCount);
    CountDownLatch completed = new CountDownLatch(jobCount);
    AtomicInteger identifiers = new AtomicInteger();
    AtomicBoolean finish = new AtomicBoolean();
    ExecuteEngine engine = mock(ExecuteEngine.class);
    TableProcess process = mock(TableProcess.class);
    when(engine.submitTableProcess(process))
        .thenAnswer(
            invocation -> {
              submitted.countDown();
              return String.valueOf(identifiers.incrementAndGet());
            });
    when(engine.getStatusInfo(anyString()))
        .thenAnswer(
            invocation -> status(finish.get() ? ProcessStatus.SUCCESS : ProcessStatus.RUNNING));

    try (BoundedAsyncStagePools pools = new BoundedAsyncStagePools(1, 1, 4, 1_024, 1, 1_024);
        AsyncExternalActionTracker tracker =
            new AsyncExternalActionTracker(pools, 10, 600_000, System::nanoTime, BACKOFF_MS)) {
      for (int i = 0; i < jobCount; i++) {
        StoreFixture store = new StoreFixture(ProcessStatus.PENDING, null);
        assertTrue(
            tracker.trackAndSubmit(
                i,
                i,
                process,
                store.api,
                engine,
                (tableId, processId, status) -> {
                  if (status == ProcessStatus.SUCCESS) {
                    completed.countDown();
                  }
                }));
      }
      await(submitted);
      assertEquals(jobCount, tracker.trackedCount());
      Map<Thread, StackTraceElement[]> stacks = Thread.getAllStackTraces();
      int pollerThreads = 0;
      int timerThreads = 0;
      for (Map.Entry<Thread, StackTraceElement[]> thread : stacks.entrySet()) {
        String name = thread.getKey().getName();
        if (name.startsWith(BoundedAsyncStagePools.EXTERNAL_POLLER_PREFIX)) {
          pollerThreads++;
        } else if (name.startsWith(BoundedAsyncStagePools.TIMER_PREFIX)) {
          timerThreads++;
        } else {
          continue;
        }
        assertTrue(thread.getKey().isDaemon());
        for (StackTraceElement frame : thread.getValue()) {
          assertFalse(
              frame.getClassName().equals("java.lang.Thread")
                  && frame.getMethodName().equals("sleep"));
        }
      }
      assertEquals(4, pollerThreads);
      assertEquals(1, timerThreads);
      assertTrue(pollerThreads + timerThreads <= 8);

      finish.set(true);
      await(completed);
      assertEquals(0, tracker.trackedCount());
      verify(engine, times(jobCount)).submitTableProcess(process);
      verify(process, times(jobCount)).afterComplete(ProcessStatus.SUCCESS);
    }
  }

  @Test
  void detachesRecoveredJobWithoutResubmitCancelOrStatusWrite() {
    ManualTimer timer = new ManualTimer();
    AtomicLong now = new AtomicLong();
    TableProcess process = mock(TableProcess.class);
    ExecuteEngine engine = mock(ExecuteEngine.class);
    when(engine.getStatusInfo("recovered")).thenReturn(status(ProcessStatus.RUNNING));
    StoreFixture store = new StoreFixture(ProcessStatus.RUNNING, "recovered");
    BlockingQueue<ProcessStatus> terminal = new LinkedBlockingQueue<>();
    try (BoundedAsyncStagePools pools = pools(timer);
        AsyncExternalActionTracker tracker = tracker(pools, now, 600_000)) {
      assertTrue(
          tracker.adoptRecovered(
              1,
              2,
              process,
              store.api,
              engine,
              (tableId, processId, result) -> terminal.add(result)));
      timer.fireNext(POLL_MS, now);
      Dispatch pendingPoll = take(timer.dispatches);
      tracker.detachTableWithoutCancel(1);
      assertTrue(pendingPoll.isCancelled());
      pendingPoll.run();
      assertEquals(0, tracker.trackedCount());
      assertFalse(tracker.nudge(1, 2));
      assertEquals(ProcessStatus.RUNNING, store.status.get());
      assertTrue(terminal.isEmpty());
      verify(engine).getStatusInfo("recovered");
      verify(engine, never()).submitTableProcess(process);
      verify(engine, never()).tryCancelTableProcess(any(), any());
      verify(process, never()).afterComplete(any());
    }
  }

  @Test
  void ignoresTerminalResponseFromProbeAlreadyInFlightWhenTableDetaches() throws Exception {
    ManualTimer timer = new ManualTimer();
    AtomicLong now = new AtomicLong();
    CountDownLatch probing = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    TableProcess process = mock(TableProcess.class);
    ExecuteEngine engine = mock(ExecuteEngine.class);
    when(engine.getStatusInfo("in-flight"))
        .thenAnswer(
            invocation -> {
              probing.countDown();
              await(release);
              return status(ProcessStatus.SUCCESS);
            });
    StoreFixture store = new StoreFixture(ProcessStatus.RUNNING, "in-flight");
    BlockingQueue<ProcessStatus> terminal = new LinkedBlockingQueue<>();
    try (BoundedAsyncStagePools pools = pools(timer);
        AsyncExternalActionTracker tracker = tracker(pools, now, 600_000)) {
      assertTrue(
          tracker.adoptRecovered(
              1,
              2,
              process,
              store.api,
              engine,
              (tableId, processId, result) -> terminal.add(result)));
      timer.fireNext(POLL_MS, now);
      try {
        await(probing);
        tracker.detachTableWithoutCancel(1);
        assertFalse(tracker.isTracked(1, 2));
        assertFalse(
            tracker.adoptRecovered(
                1,
                2,
                process,
                store.api,
                engine,
                (tableId, processId, result) -> terminal.add(result)));
      } finally {
        release.countDown();
      }
      pools.asyncExternalPollerExecutor().submit(() -> {}).get(10, TimeUnit.SECONDS);
      assertEquals(ProcessStatus.RUNNING, store.status.get());
      assertTrue(terminal.isEmpty());
      assertTrue(timer.dispatches.isEmpty());
      verify(engine, never()).tryCancelTableProcess(any(), any());
      verify(process, never()).afterComplete(any());
    }
  }

  @Test
  void retiresWhenCancellationWinsWhileSuccessfulPollIsInFlight() throws Exception {
    ManualTimer timer = new ManualTimer();
    AtomicLong now = new AtomicLong();
    CountDownLatch probing = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    TableProcess process = mock(TableProcess.class);
    ExecuteEngine engine = mock(ExecuteEngine.class);
    StoreFixture store = new StoreFixture(ProcessStatus.RUNNING, "canceling");
    when(engine.getStatusInfo("canceling"))
        .thenAnswer(
            invocation -> {
              probing.countDown();
              await(release);
              return status(ProcessStatus.SUCCESS);
            });
    doReturn(false)
        .when(store.api)
        .tryTransitState(
            eq(ProcessStatus.SUCCESS),
            eq(ProcessEvent.COMPLETE_SUCCESS),
            eq("canceling"),
            anyString(),
            any(),
            any());
    BlockingQueue<ProcessStatus> terminal = new LinkedBlockingQueue<>();

    try (BoundedAsyncStagePools pools = new BoundedAsyncStagePools(1, 1, 1, 32, 1, timer);
        AsyncExternalActionTracker tracker = tracker(pools, now, 600_000)) {
      assertTrue(
          tracker.adoptRecovered(
              1,
              2,
              process,
              store.api,
              engine,
              (tableId, processId, result) -> terminal.add(result)));
      timer.fireNext(POLL_MS, now);
      try {
        await(probing);
        store.status.set(ProcessStatus.CANCELING);
      } finally {
        release.countDown();
      }
      pools.asyncExternalPollerExecutor().submit(() -> {}).get(10, TimeUnit.SECONDS);

      assertEquals(0, tracker.trackedCount());
      assertEquals(ProcessStatus.CANCELING, store.status.get());
      assertTrue(timer.dispatches.isEmpty());
      assertTrue(terminal.isEmpty());
      verify(process, never()).afterComplete(any());
      pools.reserveTimerSlot().close();
    }
  }

  @Test
  void reschedulesRejectedDispatchWithoutPollingOnTimerThread() throws Exception {
    ManualTimer timer = new ManualTimer();
    AtomicLong now = new AtomicLong();
    CountDownLatch started = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    TableProcess process = mock(TableProcess.class);
    ExecuteEngine engine = mock(ExecuteEngine.class);
    when(engine.getStatusInfo("ready")).thenReturn(status(ProcessStatus.SUCCESS));
    StoreFixture store = new StoreFixture(ProcessStatus.RUNNING, "ready");
    BlockingQueue<ProcessStatus> terminal = new LinkedBlockingQueue<>();
    try (BoundedAsyncStagePools pools = new BoundedAsyncStagePools(1, 1, 1, 1, 8, timer);
        AsyncExternalActionTracker tracker = tracker(pools, now, 600_000)) {
      pools
          .asyncExternalPollerExecutor()
          .execute(
              () -> {
                started.countDown();
                await(release);
              });
      CountDownLatch queued = new CountDownLatch(1);
      try {
        await(started);
        pools.asyncExternalPollerExecutor().execute(queued::countDown);
        assertTrue(
            tracker.adoptRecovered(
                1,
                2,
                process,
                store.api,
                engine,
                (tableId, processId, result) -> terminal.add(result)));
        timer.fireNext(POLL_MS, now);
        assertEquals(1, pools.externalPollerRejectionCount());
        verify(engine, never()).getStatusInfo(anyString());
        assertTrue(tracker.isTracked(1, 2));
      } finally {
        release.countDown();
      }
      await(queued);
      timer.fireNext(POLL_MS, now);
      assertEquals(ProcessStatus.SUCCESS, take(terminal));
      verify(engine).getStatusInfo("ready");
    }
  }

  @Test
  void cancelsAfterContinuousUnknownGraceAndPersistsFailureWithDiagnostic() {
    ManualTimer timer = new ManualTimer();
    AtomicLong now = new AtomicLong();
    TableProcess process = mock(TableProcess.class);
    ExecuteEngine engine = mock(ExecuteEngine.class);
    when(engine.getStatusInfo("orphan"))
        .thenReturn(ProcessStatusInfo.of(ProcessStatus.UNKNOWN, "Lost in engine"));
    when(engine.tryCancelTableProcess(process, "orphan")).thenReturn(ProcessStatus.CANCELING);
    StoreFixture store = new StoreFixture(ProcessStatus.RUNNING, "orphan");
    BlockingQueue<ProcessStatus> terminal = new LinkedBlockingQueue<>();
    try (BoundedAsyncStagePools pools = pools(timer);
        AsyncExternalActionTracker tracker = tracker(pools, now, 7_000)) {
      assertTrue(
          tracker.adoptRecovered(
              1,
              2,
              process,
              store.api,
              engine,
              (tableId, processId, result) -> terminal.add(result)));
      for (long delay : new long[] {POLL_MS, 3_000, 3_000, 1_000}) {
        assertTrue(tracker.isTracked(1, 2));
        timer.fireNext(delay, now);
      }
      assertEquals(ProcessStatus.FAILED, take(terminal));
      assertEquals(ProcessStatus.FAILED, store.status.get());
      assertEquals(ProcessEvent.COMPLETE_FAILED, store.event.get());
      assertTrue(store.message.get().contains("remained UNKNOWN for 7000 ms"));
      assertTrue(store.message.get().contains("Lost in engine"));
      assertFalse(tracker.isTracked(1, 2));
      verify(engine).tryCancelTableProcess(process, "orphan");
      verify(process).afterComplete(ProcessStatus.FAILED);
    }
  }

  @Test
  void explicitCancelRunsOnceAfterInFlightPollAndStopsTracking() {
    ManualTimer timer = new ManualTimer();
    AtomicLong now = new AtomicLong();
    CountDownLatch polling = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    TableProcess process = mock(TableProcess.class);
    ExecuteEngine engine = mock(ExecuteEngine.class);
    when(engine.getStatusInfo("job"))
        .thenAnswer(
            invocation -> {
              polling.countDown();
              await(release);
              return status(ProcessStatus.RUNNING);
            });
    when(engine.tryCancelTableProcess(process, "job")).thenReturn(ProcessStatus.CANCELING);
    StoreFixture store = new StoreFixture(ProcessStatus.RUNNING, "job");
    BlockingQueue<ProcessStatus> terminal = new LinkedBlockingQueue<>();
    try (BoundedAsyncStagePools pools = pools(timer);
        AsyncExternalActionTracker tracker = tracker(pools, now, 600_000)) {
      assertTrue(
          tracker.adoptRecovered(
              1,
              2,
              process,
              store.api,
              engine,
              (tableId, processId, result) -> terminal.add(result)));
      timer.fireNext(POLL_MS, now);
      try {
        await(polling);
        for (int i = 0; i < 100; i++) {
          assertTrue(tracker.nudge(1, 2));
        }
        assertTrue(tracker.cancelProcess(1, 2, "Operator request"));
        assertTrue(timer.dispatches.isEmpty());
        verify(engine, never()).tryCancelTableProcess(any(), any());
      } finally {
        release.countDown();
      }
      timer.fireNext(0, now);
      assertEquals(ProcessStatus.CANCELED, take(terminal));
      assertEquals(ProcessStatus.CANCELED, store.status.get());
      assertEquals(ProcessEvent.CANCEL_REQUESTED, store.event.get());
      assertEquals("Operator request", store.message.get());
      verify(engine).getStatusInfo("job");
      verify(engine).tryCancelTableProcess(process, "job");
      verify(process).afterComplete(ProcessStatus.CANCELED);
      assertFalse(tracker.isTracked(1, 2));
    }
  }

  @Test
  void retriesSubmitPersistenceWithoutSubmittingToEngineAgain() {
    ManualTimer timer = new ManualTimer();
    AtomicLong now = new AtomicLong();
    TableProcess process = mock(TableProcess.class);
    ExecuteEngine engine = mock(ExecuteEngine.class);
    when(engine.submitTableProcess(process)).thenReturn("job");
    when(engine.getStatusInfo("job")).thenReturn(status(ProcessStatus.SUCCESS));
    StoreFixture store = new StoreFixture(ProcessStatus.PENDING, null);
    store.failOnce.set(true);
    BlockingQueue<ProcessStatus> terminal = new LinkedBlockingQueue<>();
    try (BoundedAsyncStagePools pools = pools(timer);
        AsyncExternalActionTracker tracker = tracker(pools, now, 600_000)) {
      assertTrue(
          tracker.trackAndSubmit(
              1,
              2,
              process,
              store.api,
              engine,
              (tableId, processId, result) -> terminal.add(result)));
      timer.fireNext(0, now);
      timer.fireNext(POLL_MS, now);
      timer.fireNext(POLL_MS, now);
      assertEquals(ProcessStatus.SUCCESS, take(terminal));
      verify(engine).submitTableProcess(process);
      verify(engine).getStatusInfo("job");
      verify(process).afterComplete(ProcessStatus.SUCCESS);
    }
  }

  @Test
  void boundedPoolsRejectAtCapacityAndReuseTimerReservations() {
    CountDownLatch release = new CountDownLatch(1);
    CountDownLatch started = new CountDownLatch(1);
    try (BoundedAsyncStagePools pools = new BoundedAsyncStagePools(1, 1, 1, 1, 1, 1)) {
      pools
          .evalPlanExecutor()
          .execute(
              () -> {
                started.countDown();
                await(release);
              });
      try {
        await(started);
        pools.evalPlanExecutor().execute(() -> {});
        assertThrows(
            RejectedExecutionException.class, () -> pools.evalPlanExecutor().execute(() -> {}));
        assertEquals(1, pools.evalPlanRejectionCount());
        assertEquals(0, pools.commitProbeRejectionCount());
      } finally {
        release.countDown();
      }
      try (BoundedAsyncStagePools.TimerSlot slot = pools.reserveTimerSlot()) {
        slot.schedule(() -> {}, TimeUnit.HOURS.toNanos(1));
        assertThrows(RejectedExecutionException.class, pools::reserveTimerSlot);
        assertEquals(1, pools.timerRejectionCount());
      }
      pools.reserveTimerSlot().close();
    }
  }

  private static BoundedAsyncStagePools pools(ManualTimer timer) {
    return new BoundedAsyncStagePools(1, 1, 1, 32, 32, timer);
  }

  private static AsyncExternalActionTracker tracker(
      BoundedAsyncStagePools pools, AtomicLong now, long graceMs) {
    return new AsyncExternalActionTracker(pools, POLL_MS, graceMs, now::get, BACKOFF_MS);
  }

  private static ProcessStatusInfo status(ProcessStatus status) {
    return ProcessStatusInfo.of(status);
  }

  private static void await(CountDownLatch latch) {
    try {
      assertTrue(latch.await(15, TimeUnit.SECONDS), "Timed out waiting for asynchronous operation");
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new AssertionError(e);
    }
  }

  private static <T> T take(BlockingQueue<T> queue) {
    try {
      T item = queue.poll(10, TimeUnit.SECONDS);
      assertNotNull(item, "Timed out waiting for asynchronous operation");
      return item;
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new AssertionError(e);
    }
  }

  private static final class ManualTimer extends ScheduledThreadPoolExecutor {
    private final BlockingQueue<Dispatch> dispatches = new LinkedBlockingQueue<>();

    private ManualTimer() {
      super(1);
    }

    @Override
    public ScheduledFuture<?> schedule(Runnable task, long delay, TimeUnit unit) {
      Dispatch dispatch = new Dispatch(task, unit.toNanos(delay));
      dispatches.add(dispatch);
      return dispatch;
    }

    private void fireNext(long delayMs, AtomicLong clock) {
      Dispatch dispatch = take(dispatches);
      assertEquals(delayMs, dispatch.getDelay(TimeUnit.MILLISECONDS));
      clock.addAndGet(dispatch.delayNanos);
      dispatch.run();
    }
  }

  private static final class Dispatch extends FutureTask<Void> implements ScheduledFuture<Void> {
    private final long delayNanos;

    private Dispatch(Runnable runnable, long delayNanos) {
      super(runnable, null);
      this.delayNanos = delayNanos;
    }

    @Override
    public long getDelay(TimeUnit unit) {
      return unit.convert(delayNanos, TimeUnit.NANOSECONDS);
    }

    @Override
    public int compareTo(Delayed other) {
      return Long.compare(delayNanos, other.getDelay(TimeUnit.NANOSECONDS));
    }
  }

  private static final class StoreFixture {
    private final TableProcessStore api = mock(TableProcessStore.class);
    private final AtomicReference<ProcessStatus> status;
    private final AtomicReference<String> identifier;
    private final AtomicReference<ProcessEvent> event = new AtomicReference<>();
    private final AtomicReference<String> message = new AtomicReference<>();
    private final AtomicReference<Map<String, String>> summary = new AtomicReference<>();
    private final AtomicBoolean failOnce = new AtomicBoolean();

    private StoreFixture(ProcessStatus initialStatus, String externalIdentifier) {
      this.status = new AtomicReference<>(initialStatus);
      this.identifier = new AtomicReference<>(externalIdentifier);
      when(api.getStatus()).thenAnswer(invocation -> status.get());
      when(api.getExternalProcessIdentifier()).thenAnswer(invocation -> identifier.get());
      when(api.getSummary()).thenAnswer(invocation -> summary.get());
      when(api.tryTransitState(
              any(), any(), nullable(String.class), nullable(String.class), any(), any()))
          .thenAnswer(
              invocation -> {
                if (failOnce.compareAndSet(true, false)) {
                  throw new IllegalStateException("Database temporarily unavailable");
                }
                status.set(invocation.getArgument(0));
                event.set(invocation.getArgument(1));
                identifier.set(invocation.getArgument(2));
                message.set(invocation.getArgument(3));
                summary.set(invocation.getArgument(5));
                return true;
              });
    }
  }
}
