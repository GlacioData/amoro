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

import org.apache.amoro.shade.guava32.com.google.common.util.concurrent.ThreadFactoryBuilder;

import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.Semaphore;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/** Isolated I/O pools and a bounded, dispatch-only timer for control-plane stages. */
public final class BoundedAsyncStagePools implements AutoCloseable {
  static final String EXTERNAL_POLLER_PREFIX = "ams-external-poller-";
  static final String TIMER_PREFIX = "ams-stage-timer-";

  private final ThreadPoolExecutor evalPlanExecutor;
  private final ThreadPoolExecutor commitProbeExecutor;
  private final ThreadPoolExecutor asyncExternalPollerExecutor;
  private final ScheduledThreadPoolExecutor sharedTimerScheduler;
  private final Semaphore timerSlots;
  private final AtomicLong evalPlanRejections = new AtomicLong();
  private final AtomicLong commitProbeRejections = new AtomicLong();
  private final AtomicLong externalPollerRejections = new AtomicLong();
  private final AtomicLong timerRejections = new AtomicLong();

  public BoundedAsyncStagePools(
      int evalPlanThreads,
      int commitProbeThreads,
      int externalPollerThreads,
      int queueCapacity,
      int timerThreads,
      int timerCapacity) {
    this(
        evalPlanThreads,
        commitProbeThreads,
        externalPollerThreads,
        queueCapacity,
        timerCapacity,
        newTimer(timerThreads));
  }

  BoundedAsyncStagePools(
      int evalPlanThreads,
      int commitProbeThreads,
      int externalPollerThreads,
      int queueCapacity,
      int timerCapacity,
      ScheduledThreadPoolExecutor timer) {
    if (timerCapacity <= 0) {
      throw new IllegalArgumentException("timerCapacity must be positive");
    }
    evalPlanExecutor =
        newPool("ams-eval-plan-", evalPlanThreads, queueCapacity, evalPlanRejections);
    commitProbeExecutor =
        newPool("ams-commit-probe-", commitProbeThreads, queueCapacity, commitProbeRejections);
    asyncExternalPollerExecutor =
        newPool(
            EXTERNAL_POLLER_PREFIX, externalPollerThreads, queueCapacity, externalPollerRejections);
    timerSlots = new Semaphore(timerCapacity);
    sharedTimerScheduler = timer;
    timer.setRejectedExecutionHandler((task, executor) -> reject(timerRejections));
    timer.setRemoveOnCancelPolicy(true);
    timer.setExecuteExistingDelayedTasksAfterShutdownPolicy(false);
  }

  private static ScheduledThreadPoolExecutor newTimer(int threads) {
    if (threads < 1 || threads > 2) {
      throw new IllegalArgumentException("timerThreads must be one or two");
    }
    return new ScheduledThreadPoolExecutor(threads, daemonFactory(TIMER_PREFIX));
  }

  private static ThreadPoolExecutor newPool(
      String prefix, int threads, int capacity, AtomicLong rejections) {
    return new ThreadPoolExecutor(
        threads,
        threads,
        0,
        TimeUnit.NANOSECONDS,
        new ArrayBlockingQueue<>(capacity),
        daemonFactory(prefix),
        (task, executor) -> reject(rejections));
  }

  private static ThreadFactory daemonFactory(String prefix) {
    return new ThreadFactoryBuilder().setDaemon(true).setNameFormat(prefix + "%d").build();
  }

  private static void reject(AtomicLong counter) {
    counter.incrementAndGet();
    throw new RejectedExecutionException("Control-plane stage is saturated or closed");
  }

  public ExecutorService evalPlanExecutor() {
    return evalPlanExecutor;
  }

  public ExecutorService commitProbeExecutor() {
    return commitProbeExecutor;
  }

  public ExecutorService asyncExternalPollerExecutor() {
    return asyncExternalPollerExecutor;
  }

  /**
   * Reserves capacity for one pending timer across repeated dispatches. Callers must close the slot
   * when their work completes. Timer callbacks may only dispatch non-blocking work.
   */
  public TimerSlot reserveTimerSlot() {
    if (sharedTimerScheduler.isShutdown() || !timerSlots.tryAcquire()) {
      reject(timerRejections);
    }
    return new TimerSlot();
  }

  public long evalPlanRejectionCount() {
    return evalPlanRejections.get();
  }

  public long commitProbeRejectionCount() {
    return commitProbeRejections.get();
  }

  public long externalPollerRejectionCount() {
    return externalPollerRejections.get();
  }

  public long timerRejectionCount() {
    return timerRejections.get();
  }

  @Override
  public void close() {
    List<ExecutorService> executors =
        Arrays.asList(
            sharedTimerScheduler,
            evalPlanExecutor,
            commitProbeExecutor,
            asyncExternalPollerExecutor);
    executors.forEach(ExecutorService::shutdown);
    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
    try {
      for (ExecutorService executor : executors) {
        if (!executor.awaitTermination(
            Math.max(0, deadline - System.nanoTime()), TimeUnit.NANOSECONDS)) {
          executor.shutdownNow();
        }
      }
    } catch (InterruptedException e) {
      executors.forEach(ExecutorService::shutdownNow);
      Thread.currentThread().interrupt();
    }
  }

  /** A reusable reservation for one delayed dispatch, released on close. */
  public final class TimerSlot implements AutoCloseable {
    private ScheduledFuture<?> pending;
    private long generation;
    private boolean closed;

    private TimerSlot() {}

    public synchronized void schedule(Runnable dispatch, long delayNanos) {
      Objects.requireNonNull(dispatch, "dispatch");
      if (closed) {
        return;
      }
      long ticket = ++generation;
      cancelPending();
      pending =
          sharedTimerScheduler.schedule(
              () -> fire(ticket, dispatch), delayNanos, TimeUnit.NANOSECONDS);
    }

    private void fire(long ticket, Runnable dispatch) {
      synchronized (this) {
        if (closed || ticket != generation) {
          return;
        }
        pending = null;
      }
      dispatch.run();
    }

    private void cancelPending() {
      if (pending != null) {
        pending.cancel(false);
        pending = null;
      }
    }

    @Override
    public synchronized void close() {
      if (!closed) {
        closed = true;
        cancelPending();
        timerSlots.release();
      }
    }
  }
}
