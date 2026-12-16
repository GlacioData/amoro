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
import static org.junit.jupiter.api.Assertions.assertNull;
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

import org.apache.amoro.TableRuntime;
import org.apache.amoro.controlplane.spi.CleanupTimestampField;
import org.apache.amoro.controlplane.spi.ExternalAsyncJobSpec;
import org.apache.amoro.process.ExecuteEngine;
import org.apache.amoro.process.ProcessEvent;
import org.apache.amoro.process.ProcessStatus;
import org.apache.amoro.process.ProcessStatusInfo;
import org.apache.amoro.process.RemoteSubmitRejectedBeforeDispatchException;
import org.apache.amoro.process.SubmitProbeResult;
import org.apache.amoro.process.SubmitRecoveryCapability;
import org.apache.amoro.process.TableProcess;
import org.apache.amoro.process.TableProcessStore;
import org.apache.amoro.server.controlplane.envelope.TableControlEnvelope;
import org.apache.amoro.server.controlplane.persistence.ProcessRecoveryEvidence;
import org.apache.amoro.server.controlplane.reconcile.LifecycleCheckpoint;
import org.apache.amoro.server.controlplane.reconcile.LifecycleMetrics;
import org.apache.amoro.server.controlplane.scheduler.AsyncExternalActionTracker.AttemptGuard;
import org.apache.amoro.server.controlplane.scheduler.AsyncExternalActionTracker.AttemptUpdate;
import org.apache.amoro.server.controlplane.scheduler.AsyncExternalActionTracker.ExternalStatusReportResult;
import org.apache.amoro.server.controlplane.scheduler.AsyncExternalActionTracker.FencedAttemptDelegate;
import org.apache.amoro.server.persistence.TableRuntimeState;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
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
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;

class TestAsyncExternalActionTracker {
  private static final long POLL_MS = 100;
  private static final String FIRST_KEY = "amoro-1-2-r0";
  private static final String LAST_KEY = "amoro-1-2-r1";
  private static final long[] BACKOFF_MS = {
    3_000, 3_000, 5_000, 8_000, 13_000, 21_000, 34_000, 55_000
  };

  @Test
  void retainsUnknownAndRpcFlakesThenResetsBackoffAndCompletesOnce() {
    ManualTimer timer = new ManualTimer();
    AtomicLong now = new AtomicLong();
    TableProcess process = mock(TableProcess.class);
    ExecuteEngine engine = mock(ExecuteEngine.class);
    when(engine.submitTableProcess(process, FIRST_KEY)).thenReturn("job-1");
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
      verify(engine, times(1)).submitTableProcess(process, FIRST_KEY);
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
    when(engine.submitTableProcess(eq(process), anyString()))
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
      verify(engine, times(jobCount)).submitTableProcess(eq(process), anyString());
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
      verify(engine, never()).submitTableProcess(eq(process), any());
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
  void retriesRealTerminalWhenCancellationWinsFirstWriteDuringSuccessfulPoll() throws Exception {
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
        .doReturn(true)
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

      assertEquals(1, tracker.trackedCount());
      assertEquals(ProcessStatus.CANCELING, store.status.get());
      assertTrue(terminal.isEmpty());
      verify(process, never()).afterComplete(any());
      assertThrows(RejectedExecutionException.class, pools::reserveTimerSlot);
      timer.fireNext(POLL_MS, now);
      assertEquals(ProcessStatus.SUCCESS, take(terminal));
      verify(process).afterComplete(ProcessStatus.SUCCESS);
      verify(engine).getStatusInfo("canceling");
      assertEquals(0, tracker.trackedCount());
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
  void retainsSlotAfterContinuousUnknownGraceUntilConfirmedSuccess() throws Exception {
    ManualTimer timer = new ManualTimer();
    AtomicLong now = new AtomicLong();
    TableProcess process = mock(TableProcess.class);
    ExecuteEngine engine = mock(ExecuteEngine.class);
    when(engine.getStatusInfo("orphan"))
        .thenReturn(ProcessStatusInfo.of(ProcessStatus.UNKNOWN, "Lost in engine"));
    StoreFixture store = new StoreFixture(ProcessStatus.RUNNING, "orphan");
    BlockingQueue<ProcessStatus> terminal = new LinkedBlockingQueue<>();
    LifecycleMetrics metrics = new LifecycleMetrics();
    try (BoundedAsyncStagePools pools = new BoundedAsyncStagePools(1, 1, 1, 32, 1, timer);
        AsyncExternalActionTracker tracker =
            new AsyncExternalActionTracker(
                pools, POLL_MS, 7_000, now::get, BACKOFF_MS, System::currentTimeMillis, metrics)) {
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
      drain(pools);
      assertTrue(terminal.isEmpty());
      assertEquals(ProcessStatus.RUNNING, store.status.get());
      assertEquals(1, metrics.getRemoteUnknownProcesses());
      assertThrows(RejectedExecutionException.class, pools::reserveTimerSlot);
      verify(engine, never()).tryCancelTableProcess(any(), any());
      when(engine.getStatusInfo("orphan")).thenReturn(status(ProcessStatus.SUCCESS));
      timer.fireNext(POLL_MS, now);
      assertEquals(ProcessStatus.SUCCESS, take(terminal));
      assertFalse(tracker.isTracked(1, 2));
      assertEquals(0, metrics.getRemoteUnknownProcesses());
      verify(process).afterComplete(ProcessStatus.SUCCESS);
    }
  }

  @Test
  void explicitCancelRunsOnceAfterInFlightPollAndWaitsForConfirmation() throws Exception {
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
            })
        .thenReturn(status(ProcessStatus.CANCELED));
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
      drain(pools);
      assertEquals(ProcessStatus.CANCELING, store.status.get());
      assertEquals(ProcessEvent.CANCEL_REQUESTED, store.event.get());
      assertEquals("Operator request", store.message.get());
      assertTrue(terminal.isEmpty());
      timer.fireNext(POLL_MS, now);
      assertEquals(ProcessStatus.CANCELED, take(terminal));
      assertEquals(ProcessStatus.CANCELED, store.status.get());
      assertEquals(ProcessEvent.CANCEL_REQUESTED, store.event.get());
      verify(engine, times(2)).getStatusInfo("job");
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
    when(engine.submitTableProcess(process, FIRST_KEY)).thenReturn("job");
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
      verify(engine).submitTableProcess(process, FIRST_KEY);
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

  @Test
  void reservesTimerAndPollerBeforeFencedDispatch() throws Exception {
    try (Lane lane = new Lane()) {
      try (BoundedAsyncStagePools.TimerSlot occupied = lane.pools.reserveTimerSlot()) {
        assertFalse(lane.start());
        assertEquals(0, lane.tracker.trackedCount());
        assertTrue(lane.writes.isEmpty());
      }
      CountDownLatch started = new CountDownLatch(1);
      CountDownLatch release = new CountDownLatch(1);
      CountDownLatch queued = new CountDownLatch(4);
      lane.pools
          .asyncExternalPollerExecutor()
          .execute(
              () -> {
                started.countDown();
                await(release);
              });
      try {
        await(started);
        for (int i = 0; i < 4; i++) {
          lane.pools.asyncExternalPollerExecutor().execute(queued::countDown);
        }
        assertTrue(lane.start());
        lane.timer.fireNext(0, lane.now);
        assertEquals(1, lane.pools.externalPollerRejectionCount());
        assertTrue(lane.writes.isEmpty());
        assertEquals(ProcessRecoveryEvidence.PREPARED, lane.checkpoint.getRemoteSubmitState());
        assertEquals(0, lane.metrics.getRemoteUnknownProcesses());
        verify(lane.engine, never()).submitTableProcess(any(), any());
      } finally {
        release.countDown();
      }
      await(queued);
      lane.rejectCommit = true;
      lane.fire(POLL_MS);
      verify(lane.engine, never()).submitTableProcess(any(), any());
      when(lane.engine.submitTableProcess(any(), eq(FIRST_KEY))).thenReturn("job");
      lane.fire(POLL_MS);
      assertEquals(ProcessStatus.SUBMITTED, lane.store.status.get());
      verify(lane.engine).submitTableProcess(any(), eq(FIRST_KEY));
    }
  }

  @Test
  void dispatchesInitialAttemptWithoutRetryBudgetAndPublishesBeforeRpc() throws Exception {
    assertTrue(AsyncExternalActionTracker.canDispatchPreparedAttempt(false, true, false, 0, 0));
    assertFalse(AsyncExternalActionTracker.canCreateNextAttempt(false, true, false, 0, 0));
    try (Lane lane = new Lane()) {
      lane.maxRetries = 0;
      AtomicReference<String> atSubmit = new AtomicReference<>();
      when(lane.engine.submitTableProcess(any(), eq(FIRST_KEY)))
          .thenAnswer(
              call -> {
                atSubmit.set(lane.checkpoint.getRemoteSubmitState());
                return "  job  ";
              });
      when(lane.engine.getStatusInfo("job")).thenReturn(status(ProcessStatus.SUCCESS));
      assertTrue(lane.start());
      lane.fire(0);
      assertEquals(ProcessRecoveryEvidence.DISPATCHING, atSubmit.get());
      assertEquals(ProcessRecoveryEvidence.TRACKING, lane.checkpoint.getRemoteSubmitState());
      assertEquals("job", lane.store.identifier.get());
      lane.fire(POLL_MS);
      lane.assertTerminal(ProcessStatus.SUCCESS);
      verify(lane.engine).submitTableProcess(any(), eq(FIRST_KEY));
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"cancel", "disabled", "dropping", "overBudget"})
  void deniesIneligiblePreparedAttemptBeforeSubmit(String reason) throws Exception {
    try (Lane lane = new Lane()) {
      boolean canceled = "cancel".equals(reason);
      lane.enabled = !"disabled".equals(reason);
      lane.dropping = "dropping".equals(reason);
      if ("overBudget".equals(reason)) {
        lane.maxRetries = 0;
        lane.retry = 1;
        lane.checkpoint =
            lane.checkpoint.withRemoteSubmission(LAST_KEY, ProcessRecoveryEvidence.PREPARED, 0);
      }
      assertTrue(lane.start());
      lane.checkpoint = lane.checkpoint.withCancelRequested(canceled);
      lane.fire(0);
      lane.assertTerminal(canceled ? ProcessStatus.CANCELED : ProcessStatus.FAILED);
      verify(lane.engine, never()).submitTableProcess(any(), any());
      assertEquals(1, lane.writes.size());
    }
  }

  @Test
  void archivesOnlyExistingQidAndDispatchesLastRetryAfterDurableDeadline() throws Exception {
    try (Lane lane = new Lane()) {
      when(lane.engine.submitTableProcess(any(), eq(FIRST_KEY))).thenReturn(" first ");
      when(lane.engine.submitTableProcess(any(), eq(LAST_KEY))).thenReturn("last");
      when(lane.engine.getStatusInfo(anyString())).thenReturn(status(ProcessStatus.FAILED));
      when(lane.engine.buildRetrySummary(eq("first"), any()))
          .thenReturn(Collections.singletonMap("qids", "[\"first\"]"));
      assertTrue(lane.start());
      lane.fire(0);
      lane.fire(POLL_MS);
      assertEquals(1, lane.retry);
      assertNull(lane.store.identifier.get());
      assertEquals("[\"first\"]", lane.store.summary.get().get("qids"));
      assertEquals(ProcessStatus.PENDING, lane.store.status.get());
      assertEquals(ProcessRecoveryEvidence.PREPARED, lane.checkpoint.getRemoteSubmitState());
      assertEquals(LAST_KEY, lane.checkpoint.getSubmitIntentKey());
      assertEquals(lane.millis() + Lane.RETRY_MS, lane.checkpoint.getNextRetryAtMs());
      assertTrue(lane.terminals.isEmpty());
      verify(lane.engine, never()).submitTableProcess(any(), eq(LAST_KEY));
      lane.fire(Lane.RETRY_MS);
      assertEquals(0, lane.checkpoint.getNextRetryAtMs());
      lane.fire(POLL_MS);
      lane.assertTerminal(ProcessStatus.FAILED);
      assertEquals(1, lane.retry);
      verify(lane.engine).submitTableProcess(any(), eq(LAST_KEY));
      verify(lane.engine).buildRetrySummary(eq("first"), any());
      verify(lane.engine, times(1)).buildRetrySummary(any(), any());
    }
  }

  @Test
  void recoveredPreparedRetryHonorsRemainingWallClockDelay() throws Exception {
    try (Lane lane = new Lane()) {
      lane.retry = 1;
      lane.checkpoint =
          lane.checkpoint.withRemoteSubmission(
              LAST_KEY, ProcessRecoveryEvidence.PREPARED, lane.millis() + 71);
      when(lane.engine.submitTableProcess(any(), eq(LAST_KEY))).thenReturn("job");
      lane.adopt();
      lane.fire(0);
      assertTrue(lane.writes.isEmpty());
      verify(lane.engine, never()).submitTableProcess(any(), any());
      lane.fire(71);
      verify(lane.engine).submitTableProcess(any(), eq(LAST_KEY));
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void rejectedBeforeDispatchRechecksCancellationWithoutArchivingNull(boolean cancel)
      throws Exception {
    try (Lane lane = new Lane()) {
      when(lane.engine.submitTableProcess(any(), eq(FIRST_KEY)))
          .thenAnswer(
              call -> {
                lane.checkpoint = lane.checkpoint.withCancelRequested(cancel);
                throw new RemoteSubmitRejectedBeforeDispatchException("bad request");
              });
      assertTrue(lane.start());
      lane.fire(0);
      if (cancel) {
        lane.assertTerminal(ProcessStatus.CANCELED);
        assertEquals(0, lane.retry);
      } else {
        assertEquals(ProcessRecoveryEvidence.PREPARED, lane.checkpoint.getRemoteSubmitState());
        assertEquals(LAST_KEY, lane.checkpoint.getSubmitIntentKey());
        assertNull(lane.store.identifier.get());
        assertFalse(lane.store.summary.get().containsKey("qids"));
        when(lane.engine.submitTableProcess(any(), eq(LAST_KEY)))
            .thenThrow(new RemoteSubmitRejectedBeforeDispatchException("still invalid"));
        lane.fire(Lane.RETRY_MS);
        lane.assertTerminal(ProcessStatus.FAILED);
      }
      verify(lane.engine, never()).buildRetrySummary(any(), any());
      verify(lane.engine, never()).probeSubmitIntent(any());
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void recoversFoundJobAndHonorsCancellationBeforePolling(boolean cancel) throws Exception {
    try (Lane lane = new Lane()) {
      when(lane.engine.submitRecoveryCapability()).thenReturn(SubmitRecoveryCapability.LOOKUP);
      when(lane.engine.probeSubmitIntent(FIRST_KEY)).thenReturn(SubmitProbeResult.found(" job "));
      when(lane.engine.tryCancelTableProcess(any(), eq("job"))).thenReturn(ProcessStatus.CANCELING);
      when(lane.engine.getStatusInfo("job")).thenReturn(status(ProcessStatus.SUCCESS));
      lane.recoverDispatch(cancel);
      assertEquals(ProcessStatus.SUBMITTED, lane.writes.get(0).getStatus());
      assertEquals("job", lane.writes.get(0).getExternalId());
      assertEquals(
          cancel ? ProcessRecoveryEvidence.CANCELING : ProcessRecoveryEvidence.TRACKING,
          lane.checkpoint.getRemoteSubmitState());
      verify(lane.engine, times(cancel ? 1 : 0)).tryCancelTableProcess(any(), eq("job"));
      verify(lane.engine, never()).submitTableProcess(any(), any());
      lane.fire(POLL_MS);
      lane.assertTerminal(ProcessStatus.SUCCESS);
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"cancel", "retry", "exhausted"})
  void definitiveNegativeProbePermitsOnlyEligibleRetry(String outcome) throws Exception {
    try (Lane lane = new Lane()) {
      lane.maxRetries = "exhausted".equals(outcome) ? 0 : 1;
      boolean cancel = "cancel".equals(outcome);
      when(lane.engine.submitRecoveryCapability()).thenReturn(SubmitRecoveryCapability.LOOKUP);
      when(lane.engine.probeSubmitIntent(FIRST_KEY))
          .thenReturn(SubmitProbeResult.definitelyNotSubmitted());
      lane.recoverDispatch(cancel);
      if ("retry".equals(outcome)) {
        assertEquals(LAST_KEY, lane.checkpoint.getSubmitIntentKey());
        assertEquals(ProcessRecoveryEvidence.PREPARED, lane.checkpoint.getRemoteSubmitState());
      } else {
        lane.assertTerminal(cancel ? ProcessStatus.CANCELED : ProcessStatus.FAILED);
      }
      verify(lane.engine, never()).submitTableProcess(any(), any());
      verify(lane.engine, never()).buildRetrySummary(any(), any());
    }
  }

  @ParameterizedTest
  @EnumSource(
      value = SubmitRecoveryCapability.class,
      names = {"IDEMPOTENT_SUBMIT", "IDEMPOTENT_SUBMIT_AND_LOOKUP"})
  void replaysSameKeyOnceOnlyWhenAllowed(SubmitRecoveryCapability capability) throws Exception {
    try (Lane lane = new Lane()) {
      when(lane.engine.submitRecoveryCapability()).thenReturn(capability);
      when(lane.engine.probeSubmitIntent(FIRST_KEY)).thenReturn(SubmitProbeResult.unknown());
      when(lane.engine.submitTableProcess(any(), eq(FIRST_KEY)))
          .thenThrow(new IllegalStateException("timeout"))
          .thenReturn("job");
      assertTrue(lane.start());
      lane.fire(0);
      assertEquals("job", lane.store.identifier.get());
      assertEquals(0, lane.retry);
      verify(lane.engine, times(2)).submitTableProcess(any(), eq(FIRST_KEY));
      verify(lane.engine, times(capability == SubmitRecoveryCapability.IDEMPOTENT_SUBMIT ? 0 : 1))
          .probeSubmitIntent(FIRST_KEY);
    }
    try (Lane lane = new Lane()) {
      when(lane.engine.submitRecoveryCapability()).thenReturn(capability);
      when(lane.engine.probeSubmitIntent(FIRST_KEY)).thenReturn(SubmitProbeResult.unknown());
      lane.recoverDispatch(true);
      lane.assertHeld();
      lane.fire(POLL_MS);
      lane.assertHeld();
      verify(lane.engine, never()).submitTableProcess(any(), any());
    }
  }

  @Test
  void inconclusiveLookupAfterBlankIdHoldsUntilReadOnlyProbeFindsJob() throws Exception {
    try (Lane lane = new Lane()) {
      when(lane.engine.submitTableProcess(any(), eq(FIRST_KEY))).thenReturn(" \t ");
      when(lane.engine.submitRecoveryCapability()).thenReturn(SubmitRecoveryCapability.LOOKUP);
      when(lane.engine.probeSubmitIntent(FIRST_KEY))
          .thenReturn(SubmitProbeResult.unknown(), SubmitProbeResult.found("job"));
      assertTrue(lane.start());
      lane.fire(0);
      lane.assertHeld();
      lane.fire(POLL_MS);
      assertEquals(0, lane.metrics.getRemoteUnknownProcesses());
      assertEquals("job", lane.store.identifier.get());
      assertEquals(ProcessRecoveryEvidence.TRACKING, lane.checkpoint.getRemoteSubmitState());
      verify(lane.engine).submitTableProcess(any(), any());
    }
  }

  @Test
  void holdsWithoutRecoveryCapabilityAndBalancesGaugeOnDetachAndReadoption() throws Exception {
    try (Lane lane = new Lane()) {
      when(lane.engine.submitRecoveryCapability()).thenReturn(SubmitRecoveryCapability.NONE);
      when(lane.engine.submitTableProcess(any(), eq(FIRST_KEY)))
          .thenThrow(new IllegalStateException("timeout"));
      assertTrue(lane.start());
      lane.fire(0);
      lane.assertHeld();
      lane.tracker.detachTableWithoutCancel(1);
      assertEquals(0, lane.metrics.getRemoteUnknownProcesses());
      lane.adopt();
      lane.assertHeld();
      lane.tracker.close();
      assertEquals(0, lane.metrics.getRemoteUnknownProcesses());
      verify(lane.engine).submitTableProcess(any(), eq(FIRST_KEY));
      verify(lane.engine, never()).probeSubmitIntent(any());
    }
  }

  @ParameterizedTest
  @EnumSource(
      value = ProcessStatus.class,
      names = {"KILLED", "SUCCESS", "FAILED", "CANCELED"})
  void pollsCancelingToActualTerminalWithoutNewAttempt(ProcessStatus terminal) throws Exception {
    try (Lane lane = new Lane()) {
      when(lane.engine.submitTableProcess(any(), eq(FIRST_KEY))).thenReturn("job");
      when(lane.engine.tryCancelTableProcess(any(), eq("job"))).thenReturn(ProcessStatus.CANCELING);
      when(lane.engine.getStatusInfo("job"))
          .thenReturn(
              status(ProcessStatus.RUNNING), status(ProcessStatus.CANCELING), status(terminal));
      assertTrue(lane.start());
      lane.fire(0);
      lane.checkpoint = lane.checkpoint.withCancelRequested(true);
      for (int i = 0; i < 3; i++) {
        lane.fire(POLL_MS);
        assertEquals(ProcessStatus.CANCELING, lane.store.status.get());
        assertEquals(ProcessRecoveryEvidence.CANCELING, lane.checkpoint.getRemoteSubmitState());
        assertTrue(lane.terminals.isEmpty());
        assertEquals(1, lane.tracker.trackedCount());
      }
      lane.fire(POLL_MS);
      lane.assertTerminal(terminal);
      assertEquals(0, lane.retry);
      verify(lane.engine).tryCancelTableProcess(any(), eq("job"));
      verify(lane.engine, times(3)).getStatusInfo("job");
      verify(lane.engine, never()).buildRetrySummary(any(), any());
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void unknownGraceExpiryInBothPhasesHoldsUntilTerminal(boolean cancel) throws Exception {
    try (Lane lane = new Lane()) {
      when(lane.engine.submitTableProcess(any(), eq(FIRST_KEY))).thenReturn("job");
      when(lane.engine.tryCancelTableProcess(any(), eq("job"))).thenReturn(ProcessStatus.UNKNOWN);
      when(lane.engine.getStatusInfo("job")).thenReturn(status(ProcessStatus.UNKNOWN));
      assertTrue(lane.start());
      lane.fire(0);
      if (cancel) {
        lane.checkpoint = lane.checkpoint.withCancelRequested(true);
        lane.fire(POLL_MS);
        assertEquals(ProcessStatus.CANCELING, lane.store.status.get());
      }
      lane.fire(POLL_MS);
      if (cancel) {
        // The first cancel preceded the first UNKNOWN poll by one poll interval.
        lane.fire(BACKOFF_MS[0] - POLL_MS);
        assertEquals(ProcessRecoveryEvidence.CANCELING, lane.checkpoint.getRemoteSubmitState());
        lane.fire(POLL_MS);
      } else {
        lane.fire(3_000);
      }
      lane.assertHeld();
      assertEquals(
          cancel ? ProcessStatus.CANCELING : ProcessStatus.SUBMITTED, lane.store.status.get());
      lane.fire(POLL_MS);
      lane.assertHeld();
      when(lane.engine.getStatusInfo("job")).thenReturn(status(ProcessStatus.KILLED));
      lane.fire(POLL_MS);
      lane.assertTerminal(ProcessStatus.KILLED);
      verify(lane.engine, times(cancel ? 5 : 4)).getStatusInfo("job");
      verify(lane.engine, times(cancel ? 2 : 0)).tryCancelTableProcess(any(), eq("job"));
    }
  }

  @Test
  void cancellationDuringFailedPollWinsBeforeRetryDecision() throws Exception {
    try (Lane lane = new Lane()) {
      when(lane.engine.submitTableProcess(any(), eq(FIRST_KEY))).thenReturn("job");
      when(lane.engine.getStatusInfo("job"))
          .thenAnswer(
              call -> {
                lane.checkpoint = lane.checkpoint.withCancelRequested(true);
                return status(ProcessStatus.FAILED);
              });
      assertTrue(lane.start());
      lane.fire(0);
      lane.fire(POLL_MS);
      lane.assertTerminal(ProcessStatus.FAILED);
      assertEquals(0, lane.retry);
      verify(lane.engine, never()).buildRetrySummary(any(), any());
    }
  }

  @Test
  void frozenParametersDriveSubmissionAndSingleSuccessWriteEvenAfterRejectedCommit()
      throws Exception {
    try (Lane lane = new Lane()) {
      Map<String, String> parameters =
          AsyncExternalActionTracker.frozenParameters(
              ExternalAsyncJobSpec.of(
                  "clean-orphans",
                  "spark",
                  Collections.singletonMap("hql", "CALL frozen()"),
                  1,
                  CleanupTimestampField.LAST_ORPHAN_FILES_CLEAN_TIME,
                  1234L));
      when(lane.store.api.getProcessType()).thenReturn("clean-orphans");
      when(lane.store.api.getProcessParameters()).thenReturn(parameters);
      lane.store.summary.set(Collections.singletonMap("clean-orphans-trigger-time", "9876"));
      AtomicReference<Map<String, String>> submitted = new AtomicReference<>();
      when(lane.engine.submitTableProcess(any(), eq(FIRST_KEY)))
          .thenAnswer(
              call -> {
                submitted.set(call.<TableProcess>getArgument(0).getProcessParameters());
                return "job";
              });
      when(lane.engine.getStatusInfo("job")).thenReturn(status(ProcessStatus.SUCCESS));
      assertTrue(lane.start());
      lane.fire(0);
      assertEquals(parameters, submitted.get());
      assertThrows(
          UnsupportedOperationException.class, () -> submitted.get().put("hql", "changed"));
      lane.rejectCommit = true;
      lane.fire(POLL_MS);
      assertTrue(lane.terminals.isEmpty());
      assertEquals(ProcessStatus.SUBMITTED, lane.store.status.get());
      lane.fire(POLL_MS);
      lane.assertTerminal(ProcessStatus.SUCCESS);
      assertEquals(3, lane.writes.size());
      assertEquals(parameters, lane.last().getProcessParameters());
      assertEquals(
          CleanupTimestampField.LAST_ORPHAN_FILES_CLEAN_TIME,
          lane.last().getCleanupTimestampField());
      assertEquals(Long.valueOf(1234L), lane.last().getEffectiveTimestampMillis());
      verify(lane.engine).getStatusInfo("job");
      verify(lane.process, never()).afterComplete(any());
      verify(lane.process, never()).getProcessParameters();
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"legacy", "unrelated", "explicitNone", "completionTime", "invalid"})
  void adoptedJobUsesOnlyPersistedWatermarkEvidence(String mode) throws Exception {
    try (Lane lane = new Lane()) {
      lane.store.status.set(ProcessStatus.RUNNING);
      lane.store.identifier.set("job");
      lane.checkpoint =
          lane.checkpoint.withRemoteSubmission(FIRST_KEY, ProcessRecoveryEvidence.TRACKING, 0);
      when(lane.store.api.getProcessType())
          .thenReturn("unrelated".equals(mode) ? "other" : "clean-orphans");
      Map<String, String> summary =
          Collections.singletonMap(
              "clean-orphans-trigger-time", "invalid".equals(mode) ? "bad" : "899");
      lane.store.summary.set(summary);
      Map<String, String> parameters = new HashMap<>();
      if ("explicitNone".equals(mode) || "completionTime".equals(mode)) {
        parameters.put(
            AsyncExternalActionTracker.CLEANUP_TIMESTAMP_FIELD_PARAM,
            "explicitNone".equals(mode) ? "NONE" : "LAST_SNAPSHOTS_EXPIRING_TIME");
      }
      when(lane.store.api.getProcessParameters()).thenReturn(parameters);
      when(lane.engine.getStatusInfo("job")).thenReturn(status(ProcessStatus.SUCCESS));
      lane.adopt();
      lane.fire(POLL_MS);
      lane.assertTerminal(ProcessStatus.SUCCESS);
      assertEquals(1, lane.writes.size());
      assertEquals(summary, lane.last().getSummary());
      assertEquals(parameters, lane.last().getProcessParameters());
      if ("legacy".equals(mode)) {
        assertEquals(
            CleanupTimestampField.LAST_ORPHAN_FILES_CLEAN_TIME,
            lane.last().getCleanupTimestampField());
        assertEquals(Long.valueOf(899), lane.last().getEffectiveTimestampMillis());
      } else if ("completionTime".equals(mode)) {
        assertEquals(
            CleanupTimestampField.LAST_SNAPSHOTS_EXPIRING_TIME,
            lane.last().getCleanupTimestampField());
        assertEquals(Long.valueOf(lane.millis()), lane.last().getEffectiveTimestampMillis());
      } else {
        assertEquals(CleanupTimestampField.NONE, lane.last().getCleanupTimestampField());
        assertNull(lane.last().getEffectiveTimestampMillis());
      }
      verify(lane.engine, never()).submitTableProcess(any(), any());
      verify(lane.process, never()).afterComplete(any());
    }
  }

  @Test
  void freshFencedAttemptPublishesPreparedBeforeDispatching() throws Exception {
    try (Lane lane = new Lane()) {
      lane.checkpoint = lane.checkpoint.withRemoteSubmission(null, null, 0);
      when(lane.engine.submitTableProcess(any(), eq(FIRST_KEY))).thenReturn("job");
      assertTrue(lane.start());
      lane.fire(0);
      assertEquals(3, lane.writes.size());
      assertEquals("prepared", lane.writes.get(0).getProcessStage());
      assertEquals("dispatching", lane.writes.get(1).getProcessStage());
      assertEquals(ProcessStatus.SUBMITTED, lane.last().getStatus());
    }
  }

  @Test
  void staleIntentCannotBecomeProofForNewSubmissionAfterHold() throws Exception {
    try (Lane lane = new Lane()) {
      lane.checkpoint =
          lane.checkpoint.withRemoteSubmission(LAST_KEY, ProcessRecoveryEvidence.DISPATCHING, 0);
      when(lane.engine.submitRecoveryCapability()).thenReturn(SubmitRecoveryCapability.LOOKUP);
      when(lane.engine.probeSubmitIntent(FIRST_KEY))
          .thenReturn(SubmitProbeResult.definitelyNotSubmitted());
      lane.adopt();
      lane.fire(0);
      lane.fire(POLL_MS);
      lane.assertHeld();
      assertNull(lane.checkpoint.getSubmitIntentKey());
      verify(lane.engine, never()).probeSubmitIntent(any());
      verify(lane.engine, never()).submitTableProcess(any(), any());
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void recoveredCancelingRedeliversEvenWithoutCheckpointCancelFlag(boolean rowOnly)
      throws Exception {
    try (Lane lane = new Lane()) {
      lane.checkpoint =
          lane.checkpoint.withRemoteSubmission(
              FIRST_KEY,
              rowOnly ? ProcessRecoveryEvidence.TRACKING : ProcessRecoveryEvidence.CANCELING,
              0);
      lane.store.status.set(rowOnly ? ProcessStatus.CANCELING : ProcessStatus.RUNNING);
      lane.store.identifier.set("job");
      when(lane.engine.tryCancelTableProcess(any(), eq("job"))).thenReturn(ProcessStatus.CANCELING);
      when(lane.engine.getStatusInfo("job"))
          .thenReturn(status(ProcessStatus.RUNNING), status(ProcessStatus.FAILED));
      lane.adopt();
      lane.fire(POLL_MS);
      verify(lane.engine).tryCancelTableProcess(any(), eq("job"));
      assertEquals(ProcessStatus.CANCELING, lane.store.status.get());
      lane.fire(POLL_MS);
      assertTrue(lane.terminals.isEmpty());
      lane.fire(POLL_MS);
      lane.assertTerminal(ProcessStatus.FAILED);
      verify(lane.engine).tryCancelTableProcess(any(), eq("job"));
      verify(lane.engine, never()).buildRetrySummary(any(), any());
    }
  }

  @Test
  void retriesUnacknowledgedCancelWithoutStarvingPollOrRewritingIntent() throws Exception {
    try (Lane lane = new Lane()) {
      lane.store.identifier.set("job");
      lane.store.status.set(ProcessStatus.RUNNING);
      lane.checkpoint = lane.checkpoint.withCancelRequested(true);
      when(lane.engine.tryCancelTableProcess(any(), eq("job")))
          .thenThrow(new IllegalStateException("lost reply"))
          .thenReturn(
              ProcessStatus.UNKNOWN,
              ProcessStatus.RUNNING,
              ProcessStatus.SUBMITTED,
              ProcessStatus.CANCELING);
      when(lane.engine.getStatusInfo("job")).thenReturn(status(ProcessStatus.RUNNING));
      lane.adopt();
      lane.fire(POLL_MS);
      lane.fire(POLL_MS);
      verify(lane.engine).tryCancelTableProcess(any(), eq("job"));
      assertEquals(ProcessStatus.CANCELING, lane.store.status.get());
      for (int i = 0; i < 4; i++) {
        lane.now.addAndGet(TimeUnit.MILLISECONDS.toNanos(BACKOFF_MS[i] - POLL_MS));
        lane.fire(POLL_MS);
        verify(lane.engine, times(i + 2)).tryCancelTableProcess(any(), eq("job"));
        verify(lane.engine, times(i + 2)).getStatusInfo("job");
      }
      assertEquals(1, lane.writes.size());
      lane.now.addAndGet(TimeUnit.MINUTES.toNanos(1));
      when(lane.engine.getStatusInfo("job")).thenReturn(status(ProcessStatus.KILLED));
      lane.fire(POLL_MS);
      lane.assertTerminal(ProcessStatus.KILLED);
      verify(lane.engine, times(5)).tryCancelTableProcess(any(), eq("job"));
    }
  }

  @Test
  void rejectedCancelingCommitWaitsForPollIntervalAfterCancelDeadline() throws Exception {
    try (Lane lane = new Lane()) {
      lane.store.identifier.set("job");
      lane.store.status.set(ProcessStatus.RUNNING);
      lane.checkpoint = lane.checkpoint.withCancelRequested(true);
      when(lane.engine.tryCancelTableProcess(any(), eq("job"))).thenReturn(ProcessStatus.UNKNOWN);
      lane.adopt();
      lane.rejectCommit = true;
      lane.fire(POLL_MS);

      // The cancel retry is overdue, but the CANCELING transition still cannot be persisted.
      lane.now.addAndGet(TimeUnit.MILLISECONDS.toNanos(BACKOFF_MS[0]));
      lane.rejectCommit = true;
      lane.fire(POLL_MS);
      assertEquals(ProcessStatus.RUNNING, lane.store.status.get());

      lane.fire(POLL_MS);
      assertEquals(ProcessStatus.CANCELING, lane.store.status.get());
      verify(lane.engine).tryCancelTableProcess(any(), eq("job"));
    }
  }

  @Test
  void repeatedPatrolCancelPreservesPollingAndBackoffUntilTerminal() throws Exception {
    long patrolMs = 1_000L;
    try (Lane lane = new Lane(600_000L, patrolMs)) {
      lane.store.identifier.set("job");
      lane.store.status.set(ProcessStatus.RUNNING);
      when(lane.engine.tryCancelTableProcess(any(), eq("job")))
          .thenThrow(new IllegalStateException("lost reply"))
          .thenReturn(ProcessStatus.UNKNOWN);
      when(lane.engine.getStatusInfo("job")).thenReturn(status(ProcessStatus.RUNNING));
      lane.adopt();
      assertTrue(lane.tracker.latchCancel(1, 2, "Lifecycle action canceled"));
      assertTrue(take(lane.timer.dispatches).isCancelled());
      lane.fire(0);
      assertEquals(ProcessStatus.CANCELING, lane.store.status.get());

      for (int tick = 1; tick <= 4; tick++) {
        assertTrue(lane.tracker.latchCancel(1, 2, "Lifecycle action canceled"));
        lane.fire(patrolMs);
        verify(lane.engine, times(tick)).getStatusInfo("job");
        verify(lane.engine, times(tick < 3 ? 1 : 2)).tryCancelTableProcess(any(), eq("job"));
      }

      assertTrue(lane.tracker.cancelProcess(1, 2, "Operator request"));
      assertTrue(take(lane.timer.dispatches).isCancelled());
      lane.fire(0);
      verify(lane.engine, times(3)).tryCancelTableProcess(any(), eq("job"));
      when(lane.engine.getStatusInfo("job")).thenReturn(status(ProcessStatus.CANCELED));
      assertTrue(lane.tracker.latchCancel(1, 2, "Lifecycle action canceled"));
      lane.fire(patrolMs);
      lane.assertTerminal(ProcessStatus.CANCELED);
      verify(lane.engine, times(3)).tryCancelTableProcess(any(), eq("job"));
    }
  }

  @Test
  void zeroRetryDeadlineStillPollsBeforeCancelWhenPollIntervalIsLonger() throws Exception {
    long pollMs = 5_000L;
    try (Lane lane = new Lane(600_000L, pollMs)) {
      lane.store.identifier.set("job");
      lane.store.status.set(ProcessStatus.CANCELING);
      when(lane.engine.tryCancelTableProcess(any(), eq("job"))).thenReturn(ProcessStatus.UNKNOWN);
      when(lane.engine.getStatusInfo("job")).thenReturn(status(ProcessStatus.CANCELED));
      lane.now.set(-TimeUnit.MILLISECONDS.toNanos(pollMs + BACKOFF_MS[0]));
      lane.adopt();
      lane.fire(pollMs);
      lane.fire(BACKOFF_MS[0]);
      assertEquals(1L, lane.now.get());
      lane.assertTerminal(ProcessStatus.CANCELED);
      verify(lane.engine).tryCancelTableProcess(any(), eq("job"));
    }
  }

  @Test
  void manualCancelBypassesBackoffAndPollAcknowledgementStopsRetries() throws Exception {
    try (Lane lane = new Lane()) {
      when(lane.engine.submitTableProcess(any(), any())).thenReturn("job");
      when(lane.engine.tryCancelTableProcess(any(), eq("job"))).thenReturn(ProcessStatus.UNKNOWN);
      when(lane.engine.getStatusInfo("job"))
          .thenReturn(
              status(ProcessStatus.CANCELING),
              status(ProcessStatus.RUNNING),
              status(ProcessStatus.KILLED));
      assertTrue(lane.start());
      lane.fire(0);
      for (int i = 0; i < 2; i++) {
        assertTrue(lane.tracker.cancelProcess(1, 2, "stop"));
        assertTrue(take(lane.timer.dispatches).isCancelled());
        lane.fire(0);
      }
      verify(lane.engine, times(2)).tryCancelTableProcess(any(), eq("job"));
      lane.fire(POLL_MS);
      lane.now.addAndGet(TimeUnit.MINUTES.toNanos(1));
      lane.fire(POLL_MS);
      lane.fire(POLL_MS);
      lane.assertTerminal(ProcessStatus.KILLED);
      verify(lane.engine, times(2)).tryCancelTableProcess(any(), eq("job"));
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void cancelsAcceptedJobWhenOwnerRetiresOrPublicationLosesToTerminal(boolean retired)
      throws Exception {
    try (Lane lane = new Lane()) {
      when(lane.engine.submitTableProcess(any(), any()))
          .thenAnswer(
              call -> {
                if (retired) {
                  lane.tracker.retireProcess(1, 2);
                } else {
                  lane.rejectCommit = true;
                  lane.terminalOnRejection = true;
                }
                return "late-job";
              });
      when(lane.engine.tryCancelTableProcess(any(), eq("late-job")))
          .thenThrow(new IllegalStateException("unavailable"));
      assertTrue(lane.start());
      lane.fire(0);
      verify(lane.engine).tryCancelTableProcess(any(), eq("late-job"));
      assertFalse(lane.tracker.isTracked(1, 2));
      assertTrue(lane.terminals.isEmpty());
      assertNull(lane.store.identifier.get());
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void cancelsLateRunningProbeWhenRetirementOrTerminalWins(boolean retired) throws Exception {
    try (Lane lane = new Lane()) {
      lane.recoverDispatch(false);
      lane.assertHeld();
      CountDownLatch probing = new CountDownLatch(1);
      CountDownLatch release = new CountDownLatch(1);
      when(lane.engine.submitRecoveryCapability()).thenReturn(SubmitRecoveryCapability.LOOKUP);
      when(lane.engine.probeSubmitIntent(FIRST_KEY))
          .thenAnswer(
              call -> {
                probing.countDown();
                await(release);
                return SubmitProbeResult.found("late-job", status(ProcessStatus.RUNNING));
              });
      lane.timer.fireNext(POLL_MS, lane.now);
      try {
        await(probing);
        if (retired) {
          assertTrue(lane.tracker.retireProcess(1, 2));
        } else {
          lane.store.status.set(ProcessStatus.CANCELED);
        }
      } finally {
        release.countDown();
      }
      drain(lane.pools);
      verify(lane.engine).tryCancelTableProcess(any(), eq("late-job"));
      assertFalse(lane.tracker.isTracked(1, 2));
      assertEquals(1, lane.writes.size());
      assertNull(lane.store.identifier.get());
      assertTrue(lane.terminals.isEmpty());
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void cancelsOnlyUnfinishedProbeResultsAfterTerminalCommitConflict(boolean terminal)
      throws Exception {
    try (Lane lane = new Lane()) {
      when(lane.engine.submitRecoveryCapability()).thenReturn(SubmitRecoveryCapability.LOOKUP);
      when(lane.engine.probeSubmitIntent(FIRST_KEY))
          .thenReturn(
              terminal
                  ? SubmitProbeResult.found("late-job", status(ProcessStatus.SUCCESS))
                  : SubmitProbeResult.found("late-job"));
      lane.rejectCommit = true;
      lane.terminalOnRejection = true;
      lane.recoverDispatch(false);
      verify(lane.engine, times(terminal ? 0 : 1)).tryCancelTableProcess(any(), eq("late-job"));
      assertEquals(ProcessStatus.CANCELED, lane.store.status.get());
      assertFalse(lane.tracker.isTracked(1, 2));
      assertTrue(lane.writes.isEmpty());
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void preservesLateJobOnShardHandoffDuringSubmitOrProbe(boolean probe) throws Exception {
    try (Lane lane = new Lane()) {
      when(lane.process.getTableRuntime()).thenReturn(mock(TableRuntime.class));
      CountDownLatch started = new CountDownLatch(1);
      CountDownLatch release = new CountDownLatch(1);
      if (probe) {
        lane.checkpoint =
            lane.checkpoint.withRemoteSubmission(FIRST_KEY, ProcessRecoveryEvidence.DISPATCHING, 0);
        when(lane.engine.submitRecoveryCapability()).thenReturn(SubmitRecoveryCapability.LOOKUP);
        when(lane.engine.probeSubmitIntent(FIRST_KEY))
            .thenAnswer(
                call -> {
                  started.countDown();
                  await(release);
                  return SubmitProbeResult.found("late-job", status(ProcessStatus.RUNNING));
                });
        lane.adopt();
      } else {
        when(lane.engine.submitTableProcess(any(), eq(FIRST_KEY)))
            .thenAnswer(
                call -> {
                  started.countDown();
                  await(release);
                  return "late-job";
                });
        assertTrue(lane.start());
      }
      lane.timer.fireNext(0, lane.now);
      try {
        await(started);
        lane.tracker.detachTableWithoutCancel(1);
      } finally {
        release.countDown();
      }
      drain(lane.pools);
      verify(lane.engine, never()).tryCancelTableProcess(any(), any());
      assertFalse(lane.tracker.isTracked(1, 2));
      assertEquals(ProcessRecoveryEvidence.DISPATCHING, lane.checkpoint.getRemoteSubmitState());
      assertNull(lane.store.identifier.get());
      assertTrue(lane.terminals.isEmpty());

      // The successor can resolve the original intent without another submission.
      when(lane.engine.submitRecoveryCapability()).thenReturn(SubmitRecoveryCapability.LOOKUP);
      doReturn(SubmitProbeResult.found("late-job")).when(lane.engine).probeSubmitIntent(FIRST_KEY);
      lane.adopt();
      lane.fire(0);
      assertEquals("late-job", lane.store.identifier.get());
      verify(lane.engine, times(probe ? 0 : 1)).submitTableProcess(any(), any());
      verify(lane.engine, never()).tryCancelTableProcess(any(), any());
    }
  }

  @Test
  void rejectionOfSameKeyReplayDoesNotDisproveOriginalSubmission() throws Exception {
    try (Lane lane = new Lane()) {
      when(lane.engine.submitRecoveryCapability())
          .thenReturn(SubmitRecoveryCapability.IDEMPOTENT_SUBMIT);
      when(lane.engine.submitTableProcess(any(), eq(FIRST_KEY)))
          .thenThrow(RemoteSubmitRejectedBeforeDispatchException.nonRetryable("invalid replay"));
      lane.recoverDispatch(false);
      assertTrue(lane.store.message.get().contains("invalid replay"));
      lane.fire(POLL_MS);
      lane.assertHeld();
      verify(lane.engine).submitTableProcess(any(), eq(FIRST_KEY));
      assertEquals(0, lane.retry);
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void dispatchRejectionRespectsRetryPolicyAndKeepsEngineDetail(boolean retryable)
      throws Exception {
    try (Lane lane = new Lane()) {
      lane.maxRetries = 3;
      String detail = "HTTP POST rejected by gateway";
      when(lane.engine.submitTableProcess(any(), anyString()))
          .thenThrow(
              retryable
                  ? new RemoteSubmitRejectedBeforeDispatchException(detail, true)
                  : RemoteSubmitRejectedBeforeDispatchException.nonRetryable(detail));
      assertTrue(lane.start());
      lane.fire(0);
      int retries = retryable ? 3 : 0;
      for (int attempt = 1; attempt <= retries; attempt++) {
        assertEquals(attempt, lane.retry);
        assertEquals(lane.millis() + Lane.RETRY_MS, lane.checkpoint.getNextRetryAtMs());
        assertEquals(0L, lane.checkpoint.getUnknownHoldSinceMs());
        lane.fire(Lane.RETRY_MS);
      }
      lane.assertTerminal(ProcessStatus.FAILED);
      assertEquals(detail, lane.store.message.get());
      assertEquals(retries, lane.retry);
      verify(lane.engine, times(retries + 1)).submitTableProcess(any(), anyString());
      verify(lane.engine, never()).probeSubmitIntent(any());
    }
  }

  @Test
  void indeterminateSubmissionKeepsCauseAndExpiresExactlyOnceAcrossRestart() throws Exception {
    try (Lane lane = new Lane()) {
      when(lane.engine.submitRecoveryCapability()).thenReturn(SubmitRecoveryCapability.NONE);
      when(lane.engine.submitTableProcess(any(), anyString()))
          .thenThrow(new IllegalStateException("gateway read timed out"));
      assertTrue(lane.start());
      lane.fire(0);
      lane.assertHeld();
      String reason = "Indeterminate submission (" + FIRST_KEY + "): gateway read timed out";
      assertEquals(reason, lane.store.message.get());
      assertEquals(lane.millis(), lane.checkpoint.getUnknownHoldSinceMs());
      TableRuntimeState saved = new TableRuntimeState();
      saved.setStateValue(lane.checkpoint.snapshot().encode());
      lane.checkpoint =
          LifecycleCheckpoint.decode(saved)
              .withRemoteSubmission(FIRST_KEY, ProcessRecoveryEvidence.UNKNOWN_SUBMIT_HOLD, 0L);
      assertEquals(lane.millis(), lane.checkpoint.getUnknownHoldSinceMs());
      lane.tracker.detachTableWithoutCancel(1);
      assertTrue(take(lane.timer.dispatches).isCancelled());
      lane.now.addAndGet(TimeUnit.MILLISECONDS.toNanos(599_999L));
      lane.adopt();
      lane.fire(0);
      lane.assertHeld();
      lane.fire(1L);
      lane.assertTerminal(ProcessStatus.FAILED);
      assertEquals(
          reason + " (unknown_submit_hold timed out after 600000ms)", lane.last().getMessage());
      assertEquals(0L, lane.checkpoint.getUnknownHoldSinceMs());
      assertFalse(lane.checkpoint.encode().contains("unknownHoldSinceMs"));
      assertEquals(0, lane.retry);
      verify(lane.engine).submitTableProcess(any(), anyString());
    }
  }

  @ParameterizedTest
  @ValueSource(longs = {0L, 600_000L})
  void legacyHoldUsesCreateTimeUnlessExpiryDisabled(long timeout) throws Exception {
    try (Lane lane = new Lane(timeout)) {
      lane.now.set(TimeUnit.DAYS.toNanos(1));
      lane.checkpoint =
          lane.checkpoint.withRemoteSubmission(
              null, ProcessRecoveryEvidence.UNKNOWN_SUBMIT_HOLD, 0);
      when(lane.store.api.getCreateTime()).thenReturn(1234L);
      lane.store.message.set("original transport failure");
      lane.adopt();
      lane.fire(0);
      if (timeout == 0) {
        lane.assertHeld();
      } else {
        lane.assertTerminal(ProcessStatus.FAILED);
        assertTrue(lane.last().getMessage().contains("original transport failure"));
      }
      verify(lane.engine, never()).submitTableProcess(any(), anyString());
    }
  }

  @Test
  void rejectsNegativeTimeoutAndNullReports() {
    try (BoundedAsyncStagePools pools = pools(new ManualTimer());
        AsyncExternalActionTracker tracker = new AsyncExternalActionTracker(pools)) {
      assertThrows(
          IllegalArgumentException.class,
          () -> new AsyncExternalActionTracker(pools, -1L, new LifecycleMetrics()));
      assertThrows(
          NullPointerException.class,
          () -> tracker.reportExternalStatus(1, 2, FIRST_KEY, null, null));
    }
  }

  @ParameterizedTest
  @EnumSource(
      value = ProcessStatus.class,
      names = {"UNKNOWN", "RUNNING", "SUBMITTED", "KILLED"})
  void boundHoldSurvivesRestartAndProbesBeforeExpiring(ProcessStatus answer) throws Exception {
    try (Lane lane = new Lane(2 * POLL_MS)) {
      when(lane.engine.submitTableProcess(any(), any())).thenReturn("job");
      when(lane.engine.getStatusInfo("job"))
          .thenReturn(status(ProcessStatus.UNKNOWN))
          .thenThrow(new IllegalStateException("history purged"));
      when(lane.engine.tryCancelTableProcess(any(), eq("job"))).thenReturn(answer);
      assertTrue(lane.start());
      lane.fire(0);
      lane.fire(POLL_MS);
      lane.fire(3_000);
      lane.assertHeld();
      assertEquals(lane.millis(), lane.checkpoint.getUnknownHoldSinceMs());
      lane.tracker.detachTableWithoutCancel(1);
      assertTrue(take(lane.timer.dispatches).isCancelled());
      lane.now.addAndGet(TimeUnit.MILLISECONDS.toNanos(POLL_MS));
      lane.adopt();
      lane.fire(POLL_MS);
      verify(lane.engine).tryCancelTableProcess(any(), eq("job"));
      if (answer == ProcessStatus.UNKNOWN) {
        lane.assertTerminal(ProcessStatus.FAILED);
        assertEquals(
            "Remote status remained UNKNOWN in unknown_submit_hold after 200ms (externalId=job)",
            lane.last().getMessage());
      } else if (answer == ProcessStatus.KILLED) {
        lane.assertTerminal(answer);
      } else {
        assertTrue(lane.tracker.isTracked(1, 2));
        assertEquals(ProcessRecoveryEvidence.TRACKING, lane.checkpoint.getRemoteSubmitState());
        assertEquals(0, lane.metrics.getRemoteUnknownProcesses());
      }
      assertEquals(0, lane.retry);
    }
  }

  @ParameterizedTest
  @EnumSource(
      value = ProcessStatus.class,
      names = {"UNKNOWN", "RUNNING", "SUBMITTED", "KILLED"})
  void repeatedBoundHoldCancelRequiresOneLastEngineCheck(ProcessStatus answer) throws Exception {
    try (Lane lane = new Lane(0)) {
      lane.store.identifier.set("job");
      lane.store.status.set(ProcessStatus.RUNNING);
      lane.checkpoint =
          lane.checkpoint.withRemoteSubmission(
              FIRST_KEY, ProcessRecoveryEvidence.UNKNOWN_SUBMIT_HOLD, 0, lane.millis());
      when(lane.engine.tryCancelTableProcess(any(), eq("job")))
          .thenThrow(new IllegalStateException("lost response"))
          .thenReturn(answer);
      when(lane.engine.getStatusInfo("job")).thenReturn(status(ProcessStatus.UNKNOWN));
      lane.adopt();
      assertTrue(lane.tracker.cancelProcess(1, 2, "first"));
      assertTrue(take(lane.timer.dispatches).isCancelled());
      lane.fire(0);
      lane.fire(POLL_MS);
      lane.assertHeld();
      assertEquals(ProcessStatus.CANCELING, lane.store.status.get());
      assertTrue(lane.tracker.cancelProcess(1, 2, "second"));
      assertTrue(take(lane.timer.dispatches).isCancelled());
      lane.fire(0);
      verify(lane.engine, times(2)).tryCancelTableProcess(any(), eq("job"));
      if (answer == ProcessStatus.UNKNOWN) {
        lane.assertTerminal(ProcessStatus.CANCELED);
      } else if (answer == ProcessStatus.KILLED) {
        lane.assertTerminal(answer);
      } else {
        assertTrue(lane.tracker.isTracked(1, 2));
        assertEquals(ProcessStatus.CANCELING, lane.store.status.get());
        assertEquals(ProcessRecoveryEvidence.CANCELING, lane.checkpoint.getRemoteSubmitState());
        assertEquals(0, lane.metrics.getRemoteUnknownProcesses());
      }
    }
  }

  @Test
  void explicitHoldCancelReleasesWithoutWaitingForLookupOrExpiry() throws Exception {
    try (Lane lane = new Lane(0)) {
      lane.recoverDispatch(false);
      lane.assertHeld();
      assertTrue(lane.tracker.cancelProcess(1, 2, "stop waiting"));
      assertTrue(take(lane.timer.dispatches).isCancelled());
      lane.fire(0);
      lane.assertTerminal(ProcessStatus.CANCELED);
      assertEquals("finished", lane.last().getProcessStage());
      verify(lane.engine, never()).tryCancelTableProcess(any(), any());
    }
  }

  @ParameterizedTest
  @EnumSource(
      value = ProcessStatus.class,
      names = {"SUCCESS", "RUNNING"})
  void successfulProbeAtDeadlineWinsAndBindsStatusInOneCommit(ProcessStatus outcome)
      throws Exception {
    try (Lane lane = new Lane(POLL_MS)) {
      when(lane.store.api.getProcessType()).thenReturn("clean-orphans");
      lane.store.summary.set(Collections.singletonMap("clean-orphans-trigger-time", "1234"));
      when(lane.engine.submitRecoveryCapability()).thenReturn(SubmitRecoveryCapability.LOOKUP);
      when(lane.engine.probeSubmitIntent(FIRST_KEY))
          .thenReturn(
              SubmitProbeResult.unknown(),
              SubmitProbeResult.found(
                  " job ", ProcessStatusInfo.of(outcome, "found", "engine/link")));
      lane.recoverDispatch(false);
      lane.assertHeld();
      lane.fire(POLL_MS);
      assertEquals(2, lane.writes.size());
      assertEquals("job", lane.last().getExternalId());
      assertEquals("engine/link", lane.last().getSummary().get("trackUri"));
      assertEquals(outcome, lane.last().getStatus());
      assertEquals(0L, lane.checkpoint.getUnknownHoldSinceMs());
      if (outcome == ProcessStatus.SUCCESS) {
        lane.assertTerminal(outcome);
        assertEquals(Long.valueOf(1234), lane.last().getEffectiveTimestampMillis());
      } else {
        assertEquals(ProcessRecoveryEvidence.TRACKING, lane.checkpoint.getRemoteSubmitState());
      }
      verify(lane.engine, never()).getStatusInfo(any());
    }
  }

  @Test
  void restoredDispatchObservesCancelBeforeItsFirstProbeAndNeverReplays() throws Exception {
    try (Lane lane = new Lane()) {
      lane.checkpoint =
          lane.checkpoint.withRemoteSubmission(FIRST_KEY, ProcessRecoveryEvidence.DISPATCHING, 0);
      lane.adopt();
      lane.checkpoint = lane.checkpoint.withCancelRequested(true);
      when(lane.engine.submitRecoveryCapability())
          .thenReturn(SubmitRecoveryCapability.IDEMPOTENT_SUBMIT_AND_LOOKUP);
      when(lane.engine.probeSubmitIntent(FIRST_KEY)).thenReturn(SubmitProbeResult.unknown());
      lane.fire(0);
      lane.assertHeld();
      assertTrue(lane.checkpoint.isCancelRequested());
      verify(lane.engine).probeSubmitIntent(FIRST_KEY);
      verify(lane.engine, never()).submitTableProcess(any(), any());
    }
  }

  @Test
  void inheritedCancelProbesUntilResolvedThenCancelsBoundJob() throws Exception {
    try (Lane lane = new Lane()) {
      when(lane.engine.submitRecoveryCapability()).thenReturn(SubmitRecoveryCapability.LOOKUP);
      when(lane.engine.probeSubmitIntent(FIRST_KEY))
          .thenReturn(
              SubmitProbeResult.unknown(),
              SubmitProbeResult.found("job", status(ProcessStatus.RUNNING)));
      when(lane.engine.tryCancelTableProcess(any(), eq("job"))).thenReturn(ProcessStatus.KILLED);
      lane.recoverDispatch(true);
      lane.assertHeld();
      lane.fire(POLL_MS);
      lane.assertTerminal(ProcessStatus.KILLED);
      verify(lane.engine).tryCancelTableProcess(any(), eq("job"));
    }
  }

  @Test
  void inheritedCancelStillTimesOutAsFailureWhenProbeIsInconclusive() throws Exception {
    try (Lane lane = new Lane(POLL_MS)) {
      when(lane.engine.submitRecoveryCapability()).thenReturn(SubmitRecoveryCapability.LOOKUP);
      when(lane.engine.probeSubmitIntent(FIRST_KEY)).thenReturn(SubmitProbeResult.unknown());
      lane.recoverDispatch(true);
      lane.assertHeld();
      lane.fire(POLL_MS);
      lane.assertTerminal(ProcessStatus.FAILED);
      assertEquals(0, lane.retry);
      verify(lane.engine, times(2)).probeSubmitIntent(FIRST_KEY);
    }
  }

  @ParameterizedTest
  @EnumSource(
      value = ProcessStatus.class,
      names = {"SUCCESS", "FAILED", "KILLED", "CANCELED", "CLOSED"})
  void reportBindsHeldIdentifierAndTerminalOutcomeAtomically(ProcessStatus terminal)
      throws Exception {
    try (Lane lane = new Lane()) {
      lane.maxRetries = 0;
      when(lane.store.api.getProcessType()).thenReturn("clean-orphans");
      lane.store.summary.set(Collections.singletonMap("clean-orphans-trigger-time", "734"));
      lane.recoverDispatch(false);
      lane.assertHeld();
      assertEquals(
          ExternalStatusReportResult.ACCEPTED_TERMINAL,
          lane.report(" " + FIRST_KEY, " job ", terminal));
      lane.assertTerminal(terminal);
      assertEquals(2, lane.writes.size());
      assertEquals("job", lane.last().getExternalId());
      assertEquals("observed " + terminal, lane.last().getMessage());
      assertEquals("uri/" + terminal, lane.last().getSummary().get("trackUri"));
      assertEquals(
          terminal == ProcessStatus.SUCCESS ? Long.valueOf(734) : null,
          lane.last().getEffectiveTimestampMillis());
      assertEquals(ExternalStatusReportResult.NOT_TRACKED, lane.report(FIRST_KEY, "job", terminal));
    }
  }

  @Test
  void rejectsWrongIdentityAndNeverRegressesRunningOrCanceling() throws Exception {
    try (Lane lane = new Lane()) {
      lane.checkpoint =
          lane.checkpoint.withRemoteSubmission(FIRST_KEY, ProcessRecoveryEvidence.DISPATCHING, 0);
      lane.adopt();
      assertEquals(
          ExternalStatusReportResult.REJECTED_STALE_OR_MISMATCH,
          lane.report(" ", null, ProcessStatus.SUCCESS));
      assertEquals(
          ExternalStatusReportResult.REJECTED_STALE_OR_MISMATCH,
          lane.report(LAST_KEY, "job", ProcessStatus.SUCCESS));
      assertEquals(
          ExternalStatusReportResult.ACCEPTED_TRACKING,
          lane.report(FIRST_KEY, null, ProcessStatus.UNKNOWN));
      assertTrue(lane.writes.isEmpty());
      assertEquals(
          ExternalStatusReportResult.ACCEPTED_TRACKING,
          lane.report(null, "job", ProcessStatus.UNKNOWN));
      assertEquals(ProcessStatus.SUBMITTED, lane.store.status.get());
      assertEquals(ProcessRecoveryEvidence.TRACKING, lane.checkpoint.getRemoteSubmitState());
      assertEquals(
          ExternalStatusReportResult.REJECTED_STALE_OR_MISMATCH,
          lane.report(FIRST_KEY, "other", ProcessStatus.SUCCESS));
      assertEquals(
          ExternalStatusReportResult.ACCEPTED_TRACKING,
          lane.report(FIRST_KEY, null, ProcessStatus.RUNNING));
      int writes = lane.writes.size();
      assertEquals(
          ExternalStatusReportResult.ACCEPTED_TRACKING,
          lane.report(FIRST_KEY, "job", ProcessStatus.RUNNING));
      assertEquals(
          ExternalStatusReportResult.ACCEPTED_TRACKING,
          lane.report(null, "job", ProcessStatus.UNKNOWN));
      assertEquals(writes, lane.writes.size());
      lane.report(null, "job", ProcessStatus.SUBMITTED);
      assertEquals(ProcessStatus.RUNNING, lane.store.status.get());
      lane.report(null, "job", ProcessStatus.CANCELING);
      lane.report(FIRST_KEY, "job", ProcessStatus.RUNNING);
      assertEquals(ProcessStatus.CANCELING, lane.store.status.get());
      assertEquals("uri/RUNNING", lane.store.summary.get().get("trackUri"));
      lane.report(FIRST_KEY, "job", ProcessStatus.FAILED);
      lane.assertTerminal(ProcessStatus.FAILED);
      assertEquals(0, lane.retry);
    }
  }

  @Test
  void identifierAloneCannotClaimPreparedRetryOrReviveRetiredJob() throws Exception {
    try (Lane lane = new Lane()) {
      when(lane.store.api.getProcessType()).thenReturn("clean-orphans");
      lane.store.summary.set(Collections.singletonMap("clean-orphans-trigger-time", "734"));
      lane.recoverDispatch(false);
      when(lane.engine.buildRetrySummary(eq("job-0"), any()))
          .thenAnswer(call -> call.getArgument(1));
      assertEquals(
          ExternalStatusReportResult.ACCEPTED_TRACKING,
          lane.report(FIRST_KEY, "job-0", ProcessStatus.FAILED));
      int writes = lane.writes.size();
      for (ProcessStatus stale :
          new ProcessStatus[] {
            ProcessStatus.FAILED, ProcessStatus.RUNNING, ProcessStatus.SUCCESS
          }) {
        assertEquals(
            ExternalStatusReportResult.REJECTED_STALE_OR_MISMATCH,
            lane.report(null, "job-0", stale));
      }
      assertEquals(
          ExternalStatusReportResult.REJECTED_STALE_OR_MISMATCH,
          lane.report(null, "unseen", ProcessStatus.SUCCESS));
      assertEquals(writes, lane.writes.size());
      assertEquals(1, lane.retry);
      assertEquals(ProcessRecoveryEvidence.PREPARED, lane.checkpoint.getRemoteSubmitState());
      assertEquals(LAST_KEY, lane.checkpoint.getSubmitIntentKey());
      assertNull(lane.store.identifier.get());
      assertNull(lane.last().getEffectiveTimestampMillis());
      assertTrue(take(lane.timer.dispatches).isCancelled());
      lane.fire(Lane.RETRY_MS);
      lane.assertHeld();
      assertEquals(
          ExternalStatusReportResult.REJECTED_STALE_OR_MISMATCH,
          lane.report(null, "job-0", ProcessStatus.SUCCESS));
      lane.assertHeld();
      assertEquals(
          ExternalStatusReportResult.ACCEPTED_TERMINAL,
          lane.report(LAST_KEY, "job-1", ProcessStatus.SUCCESS));
      assertEquals(Long.valueOf(734), lane.last().getEffectiveTimestampMillis());
    }
  }

  @Test
  void recoveredRetryRejectsArchivedIdentifiersWithoutAnIntent() {
    try (Lane lane = new Lane()) {
      lane.retry = 1;
      lane.checkpoint =
          lane.checkpoint.withRemoteSubmission(LAST_KEY, ProcessRecoveryEvidence.DISPATCHING, 0);
      lane.store.summary.set(Collections.singletonMap("qids", "[\" job-0 \"]"));
      lane.adopt();
      assertEquals(
          ExternalStatusReportResult.REJECTED_STALE_OR_MISMATCH,
          lane.report(" ", "job-0", ProcessStatus.SUCCESS));
      assertEquals(
          ExternalStatusReportResult.REJECTED_STALE_OR_MISMATCH,
          lane.report(LAST_KEY, "job-0", ProcessStatus.FAILED));
      assertTrue(lane.writes.isEmpty());
      assertEquals(
          ExternalStatusReportResult.ACCEPTED_TRACKING,
          lane.report(LAST_KEY, "job-1", ProcessStatus.RUNNING));
      assertEquals("job-1", lane.store.identifier.get());
    }
  }

  @Test
  void restoredUnboundRetryRequiresIntentAndRejectsRetiredIdWithoutEngineHistory()
      throws Exception {
    try (Lane lane = new Lane()) {
      when(lane.engine.buildRetrySummary(eq("extA"), any())).thenCallRealMethod();
      lane.recoverDispatch(false);
      assertEquals(
          ExternalStatusReportResult.ACCEPTED_TRACKING,
          lane.report(FIRST_KEY, "extA", ProcessStatus.FAILED));
      assertEquals("[\"extA\"]", lane.store.summary.get().get("amoro.retiredExternalIds"));
      assertFalse(lane.store.summary.get().containsKey("qids"));
      lane.tracker.detachTableWithoutCancel(1);
      lane.checkpoint =
          lane.checkpoint.withRemoteSubmission(LAST_KEY, ProcessRecoveryEvidence.DISPATCHING, 0);
      lane.adopt();
      assertEquals(1, lane.retry);
      assertEquals(
          ExternalStatusReportResult.REJECTED_STALE_OR_MISMATCH,
          lane.report(null, "extA", ProcessStatus.FAILED));
      assertEquals(
          ExternalStatusReportResult.REJECTED_STALE_OR_MISMATCH,
          lane.report(LAST_KEY, "extA", ProcessStatus.FAILED));
      assertEquals(
          ExternalStatusReportResult.REJECTED_STALE_OR_MISMATCH,
          lane.report(null, "extB", ProcessStatus.FAILED));
      assertNull(lane.store.identifier.get());
      assertEquals(
          ExternalStatusReportResult.ACCEPTED_TRACKING,
          lane.report(LAST_KEY, "extB", ProcessStatus.RUNNING));
      assertEquals("extB", lane.store.identifier.get());
      assertEquals(
          ExternalStatusReportResult.ACCEPTED_TERMINAL,
          lane.report(null, "extB", ProcessStatus.SUCCESS));
      lane.assertTerminal(ProcessStatus.SUCCESS);
    }
  }

  @Test
  void intentOnlyProgressCannotExtendUnresolvedHold() throws Exception {
    try (Lane lane = new Lane(2 * POLL_MS)) {
      lane.recoverDispatch(false);
      long start = lane.checkpoint.getUnknownHoldSinceMs();
      String reason = lane.store.message.get();
      lane.fire(POLL_MS);
      assertEquals(
          ExternalStatusReportResult.ACCEPTED_TRACKING,
          lane.report(FIRST_KEY, null, ProcessStatus.RUNNING));
      lane.assertHeld();
      assertEquals(start, lane.checkpoint.getUnknownHoldSinceMs());
      assertEquals(ProcessStatus.PENDING, lane.store.status.get());
      assertEquals(reason, lane.store.message.get());
      assertEquals(1, lane.writes.size());
      lane.fire(POLL_MS);
      lane.assertTerminal(ProcessStatus.FAILED);
      assertEquals(start + 2 * POLL_MS, lane.millis());
      assertEquals(0, lane.retry);
    }
  }

  @Test
  void identicalCancelingReportsDoNotRewriteTheAttempt() throws Exception {
    try (Lane lane = new Lane()) {
      lane.recoverDispatch(false);
      assertEquals(
          ExternalStatusReportResult.ACCEPTED_TRACKING,
          lane.report(FIRST_KEY, "job", ProcessStatus.CANCELING));
      assertTrue(lane.checkpoint.isCancelRequested());
      int writes = lane.writes.size();
      for (int i = 0; i < 3; i++) {
        assertEquals(
            ExternalStatusReportResult.ACCEPTED_TRACKING,
            lane.report(null, "job", ProcessStatus.CANCELING));
      }
      assertEquals(writes, lane.writes.size());
      assertEquals(ProcessStatus.CANCELING, lane.store.status.get());
    }
  }

  @Test
  void legacyClosedReportUsesValidTerminalEvent() {
    StoreFixture store = new StoreFixture(ProcessStatus.RUNNING, "job");
    try (BoundedAsyncStagePools pools = pools(new ManualTimer());
        AsyncExternalActionTracker tracker = tracker(pools, new AtomicLong(), 600_000)) {
      assertTrue(
          tracker.adoptRecovered(
              1,
              2,
              mock(TableProcess.class),
              store.api,
              mock(ExecuteEngine.class),
              (tableId, processId, status) -> {}));
      assertEquals(
          ExternalStatusReportResult.ACCEPTED_TERMINAL,
          tracker.reportExternalStatus(1, 2, null, "job", status(ProcessStatus.CLOSED)));
      assertEquals(ProcessEvent.KILL_REQUESTED, store.event.get());
      assertTrue(store.event.get().acceptsTarget(store.status.get()));
      assertEquals(ProcessStatus.KILLED, store.status.get());
      assertEquals(0, tracker.trackedCount());
    }
  }

  @Test
  void failedReportRotatesAttemptOnlyAfterCommit() throws Exception {
    try (Lane lane = new Lane()) {
      lane.recoverDispatch(false);
      lane.rejectCommit = true;
      assertEquals(
          ExternalStatusReportResult.REJECTED_STALE_OR_MISMATCH,
          lane.report(FIRST_KEY, "bad", ProcessStatus.RUNNING));
      lane.assertHeld();
      assertNull(lane.store.identifier.get());
      when(lane.engine.buildRetrySummary(eq("job"), any()))
          .thenReturn(Collections.singletonMap("qids", "job"));
      assertEquals(
          ExternalStatusReportResult.ACCEPTED_TRACKING,
          lane.report(FIRST_KEY, "job", ProcessStatus.FAILED));
      assertEquals(1, lane.retry);
      assertEquals(0L, lane.checkpoint.getUnknownHoldSinceMs());
      assertEquals(
          ExternalStatusReportResult.REJECTED_STALE_OR_MISMATCH,
          lane.report(FIRST_KEY, "job", ProcessStatus.SUCCESS));
      assertEquals(LAST_KEY, lane.checkpoint.getSubmitIntentKey());
      assertTrue(take(lane.timer.dispatches).isCancelled());
      when(lane.engine.submitTableProcess(any(), eq(LAST_KEY))).thenReturn("job2");
      lane.fire(Lane.RETRY_MS);
      assertEquals("job2", lane.store.identifier.get());
    }
  }

  @Test
  void reportedIdNudgesLatchedCancelOnPoller() throws Exception {
    try (Lane lane = new Lane()) {
      lane.recoverDispatch(true);
      lane.assertHeld();
      when(lane.engine.tryCancelTableProcess(any(), eq("job"))).thenReturn(ProcessStatus.CANCELED);
      assertEquals(
          ExternalStatusReportResult.ACCEPTED_TRACKING,
          lane.report(FIRST_KEY, "job", ProcessStatus.RUNNING));
      assertEquals(0, lane.metrics.getRemoteUnknownProcesses());
      verify(lane.engine, never()).tryCancelTableProcess(any(), any());
      assertTrue(take(lane.timer.dispatches).isCancelled());
      lane.fire(0);
      lane.assertTerminal(ProcessStatus.CANCELED);
    }
  }

  @Test
  void reportRetiresHandleIfAnotherWriterAlreadySettled() throws Exception {
    try (Lane lane = new Lane()) {
      lane.recoverDispatch(false);
      lane.store.status.set(ProcessStatus.CANCELED);
      assertEquals(
          ExternalStatusReportResult.IGNORED_ALREADY_TERMINAL,
          lane.report(FIRST_KEY, "job", ProcessStatus.SUCCESS));
      assertEquals(0, lane.metrics.getRemoteUnknownProcesses());
      assertFalse(lane.tracker.isTracked(1, 2));
      assertTrue(lane.terminals.isEmpty());
    }
  }

  @Test
  void reportSerializesWithInflightPollWithoutBlockingRegistry() throws Exception {
    try (Lane lane = new Lane()) {
      CountDownLatch probing = new CountDownLatch(1);
      CountDownLatch release = new CountDownLatch(1);
      when(lane.engine.submitTableProcess(any(), anyString())).thenReturn("job");
      when(lane.engine.getStatusInfo("job"))
          .thenAnswer(
              invocation -> {
                probing.countDown();
                await(release);
                return status(ProcessStatus.RUNNING);
              });
      assertTrue(lane.start());
      lane.fire(0);
      lane.timer.fireNext(POLL_MS, lane.now);
      await(probing);
      CountDownLatch reporting = new CountDownLatch(1);
      FutureTask<ExternalStatusReportResult> report =
          new FutureTask<>(
              () -> {
                reporting.countDown();
                return lane.report(null, "job", ProcessStatus.SUCCESS);
              });
      new Thread(report).start();
      try {
        await(reporting);
        assertThrows(TimeoutException.class, () -> report.get(100, TimeUnit.MILLISECONDS));
        assertTrue(lane.tracker.isTracked(1, 2));
      } finally {
        release.countDown();
      }
      assertEquals(ExternalStatusReportResult.ACCEPTED_TERMINAL, report.get(10, TimeUnit.SECONDS));
      drain(lane.pools);
      lane.assertTerminal(ProcessStatus.SUCCESS);
      assertEquals(ProcessStatus.RUNNING, lane.writes.get(lane.writes.size() - 2).getStatus());
    }
  }

  private static void drain(BoundedAsyncStagePools pools) throws Exception {
    pools.asyncExternalPollerExecutor().submit(() -> {}).get(10, TimeUnit.SECONDS);
  }

  /** One worker, one timer permit and an in-memory owner that publishes both records together. */
  private static final class Lane implements FencedAttemptDelegate, AutoCloseable {
    private static final long RETRY_MS = 500;
    private final ManualTimer timer = new ManualTimer();
    private final BoundedAsyncStagePools pools = new BoundedAsyncStagePools(1, 1, 1, 4, 1, timer);
    private final LifecycleMetrics metrics = new LifecycleMetrics();
    private final AtomicLong now = new AtomicLong();
    private final AsyncExternalActionTracker tracker;
    private final TableProcess process = mock(TableProcess.class);
    private final ExecuteEngine engine = mock(ExecuteEngine.class);
    private final StoreFixture store = new StoreFixture(ProcessStatus.PENDING, null);
    private final List<AttemptUpdate> writes = new ArrayList<>();
    private final List<ProcessStatus> terminals = new ArrayList<>();
    private LifecycleCheckpoint checkpoint;
    private int maxRetries = 1;
    private int retry;
    private boolean enabled = true;
    private boolean dropping;
    private boolean rejectCommit;
    private boolean terminalOnRejection;

    private Lane() {
      this(600_000L);
    }

    private Lane(long timeoutMs) {
      this(timeoutMs, POLL_MS);
    }

    private Lane(long timeoutMs, long pollMs) {
      tracker =
          new AsyncExternalActionTracker(
              pools, pollMs, 3_000, timeoutMs, now::get, BACKOFF_MS, this::millis, metrics);
      TableRuntimeState row = new TableRuntimeState();
      String initial = LifecycleCheckpoint.initial(new TableControlEnvelope(1, (byte) 1)).encode();
      row.setStateValue(initial.replace("\"processId\":0", "\"processId\":2"));
      checkpoint =
          LifecycleCheckpoint.decode(row)
              .withRemoteSubmission(FIRST_KEY, ProcessRecoveryEvidence.PREPARED, 0);
      assertEquals(2, checkpoint.getProcessId());
      when(store.api.getRetryNumber()).thenAnswer(call -> retry);
    }

    private long millis() {
      return 100_000L + TimeUnit.NANOSECONDS.toMillis(now.get());
    }

    @Override
    public LifecycleCheckpoint checkpoint() {
      return checkpoint;
    }

    @Override
    public AttemptUpdate commit(
        int expectedRetryNumber, Function<AttemptGuard, AttemptUpdate> decide) {
      if (expectedRetryNumber != retry) {
        throw new IllegalStateException("Stale attempt");
      }
      AttemptUpdate change =
          decide.apply(
              new AttemptGuard(
                  checkpoint.isCancelRequested(), enabled, dropping, maxRetries, RETRY_MS));
      if (change == null || rejectCommit) {
        if (terminalOnRejection) {
          store.status.set(ProcessStatus.CANCELED);
        }
        rejectCommit = false;
        return null;
      }
      checkpoint = change.applyTo(checkpoint);
      retry = change.getRetryNumber();
      store.status.set(change.getStatus());
      store.identifier.set(change.getExternalId());
      store.summary.set(change.getSummary());
      store.message.set(change.getMessage());
      writes.add(change);
      return change;
    }

    private AttemptUpdate last() {
      return writes.get(writes.size() - 1);
    }

    private boolean start() {
      return tracker.trackAndSubmit(
          1,
          2,
          process,
          store.api,
          engine,
          this,
          (tableId, processId, status) -> terminals.add(status));
    }

    private void adopt() {
      assertTrue(
          tracker.adoptRecovered(
              1,
              2,
              process,
              store.api,
              engine,
              this,
              (tableId, processId, status) -> terminals.add(status)));
    }

    private void recoverDispatch(boolean canceled) throws Exception {
      checkpoint =
          checkpoint
              .withRemoteSubmission(FIRST_KEY, ProcessRecoveryEvidence.DISPATCHING, 0)
              .withCancelRequested(canceled);
      adopt();
      fire(0);
    }

    private ExternalStatusReportResult report(String intent, String id, ProcessStatus status) {
      return tracker.reportExternalStatus(
          1, 2, intent, id, ProcessStatusInfo.of(status, "observed " + status, "uri/" + status));
    }

    private void fire(long delay) throws Exception {
      timer.fireNext(delay, now);
      drain(pools);
    }

    private void assertHeld() {
      assertEquals(ProcessRecoveryEvidence.UNKNOWN_SUBMIT_HOLD, checkpoint.getRemoteSubmitState());
      assertTrue(terminals.isEmpty());
      assertEquals(1, tracker.trackedCount());
      assertEquals(1, metrics.getRemoteUnknownProcesses());
      assertThrows(RejectedExecutionException.class, pools::reserveTimerSlot);
    }

    private void assertTerminal(ProcessStatus status) {
      assertEquals(Collections.singletonList(status), terminals);
      assertEquals(status, store.status.get());
      assertEquals(0, tracker.trackedCount());
      assertEquals(0, metrics.getRemoteUnknownProcesses());
      assertNotNull(last().getProcessStage());
      if (status == ProcessStatus.FAILED) {
        assertEquals("failed_terminal", last().getProcessStage());
      }
      pools.reserveTimerSlot().close();
    }

    @Override
    public void close() {
      tracker.close();
      pools.close();
      assertEquals(0, metrics.getRemoteUnknownProcesses());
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
      when(api.getFailMessage()).thenAnswer(invocation -> message.get());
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
