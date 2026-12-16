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
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.apache.amoro.controlplane.ControlFailure;
import org.apache.amoro.controlplane.Either;
import org.apache.amoro.controlplane.TerminalState;
import org.apache.amoro.controlplane.TransitionResult;
import org.apache.amoro.server.controlplane.envelope.ControlPhase;
import org.apache.amoro.server.controlplane.envelope.TableControlEnvelope;
import org.apache.amoro.server.controlplane.scheduler.SingleFlightMailBoxScheduler.ReconcileResult;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.Logger;
import org.apache.logging.log4j.core.appender.AbstractAppender;
import org.apache.logging.log4j.core.config.Property;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.SplittableRandom;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

class TestSingleFlightMailBoxScheduler {
  private static final Either<ControlFailure, ReconcileResult> IDLE =
      Either.right(ReconcileResult.of(TransitionResult.COMPLETED));
  private static final Either<ControlFailure, ReconcileResult> TRANSIENT =
      Either.left(ControlFailure.recoverable("TRANSIENT", "Retry reconcile"));

  @Test
  void isolatesPluginErrorsAndKeepsServingOtherTablesOnTheSameWorker() {
    AtomicLong now = new AtomicLong();
    AtomicInteger faults = new AtomicInteger();
    AtomicReference<Thread> worker = new AtomicReference<>();
    BlockingQueue<Long> invoked = new LinkedBlockingQueue<>();
    try (SingleFlightMailBoxScheduler scheduler =
        new SingleFlightMailBoxScheduler(
            1,
            envelope -> {
              Thread previous = worker.getAndSet(Thread.currentThread());
              if (previous != null) {
                assertSame(previous, Thread.currentThread());
              }
              invoked.add(envelope.getTableId());
              if (envelope.getTableId() == 1) {
                if (faults.incrementAndGet() % 2 == 0) {
                  throw new AssertionError("plugin invariant");
                }
                throw new NoSuchMethodError("plugin ABI");
              }
              return IDLE;
            },
            now::get,
            new long[] {1L})) {
      assertTrue(scheduler.registerAndWake(table(1)));
      for (int attempt = 1; attempt <= 5; attempt++) {
        flush(scheduler, invoked, 2L + attempt);
        assertEquals(attempt, scheduler.totalTransientFailures());
        assertEquals(1, scheduler.liveWorkerCount());
        now.addAndGet(TimeUnit.SECONDS.toNanos(1));
        scheduler.signalTimeAdvanced();
      }
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void fatalWorkerErrorEscapesAndWorkerIsReplacedOnlyWhileOpen(boolean closeBeforeFailure) {
    OutOfMemoryError fatal = new OutOfMemoryError("fault injection");
    AtomicReference<Throwable> uncaught = new AtomicReference<>();
    AtomicReference<Thread> original = new AtomicReference<>();
    AtomicReference<Thread> replacement = new AtomicReference<>();
    AtomicReference<SingleFlightMailBoxScheduler> owner = new AtomicReference<>();
    CountDownLatch exited = new CountDownLatch(1);
    CountDownLatch healthy = new CountDownLatch(1);
    try (SingleFlightMailBoxScheduler scheduler =
        new SingleFlightMailBoxScheduler(
            1,
            envelope -> {
              if (envelope.getTableId() == 1) {
                original.set(Thread.currentThread());
                original
                    .get()
                    .setUncaughtExceptionHandler(
                        (worker, failure) -> {
                          uncaught.set(failure);
                          exited.countDown();
                        });
                if (closeBeforeFailure) {
                  owner.get().close();
                }
                throw fatal;
              }
              replacement.set(Thread.currentThread());
              healthy.countDown();
              return IDLE;
            })) {
      owner.set(scheduler);
      assertTrue(scheduler.registerAndWake(table(1)));
      await(exited);
      assertSame(fatal, uncaught.get());
      assertEquals(0, scheduler.totalTransientFailures());
      if (closeBeforeFailure) {
        assertFalse(scheduler.registerAndWake(table(2)));
        assertEquals(0, scheduler.liveWorkerCount());
      } else {
        assertTrue(scheduler.registerAndWake(table(2)));
        await(healthy);
        assertFalse(original.get() == replacement.get());
        assertEquals(1, scheduler.liveWorkerCount());
      }
    }
    assertEquals(0, owner.get().liveWorkerCount());
  }

  @Test
  void serializesSixteenConcurrentWakeupProducersAndReconcilesAfterLastWakeup() throws Exception {
    AtomicLong now = new AtomicLong();
    TableControlEnvelope table = table(1);
    CountDownLatch firstStarted = new CountDownLatch(1);
    CountDownLatch releaseFirst = new CountDownLatch(1);
    CountDownLatch secondStarted = new CountDownLatch(1);
    CountDownLatch startStorm = new CountDownLatch(1);
    AtomicInteger calls = new AtomicInteger();
    AtomicInteger active = new AtomicInteger();
    AtomicInteger maxActive = new AtomicInteger();
    ExecutorService producers = Executors.newFixedThreadPool(16);

    try (SingleFlightMailBoxScheduler scheduler =
        new SingleFlightMailBoxScheduler(
            4,
            envelope -> {
              maxActive.accumulateAndGet(active.incrementAndGet(), Math::max);
              try {
                if (calls.incrementAndGet() == 1) {
                  firstStarted.countDown();
                  await(releaseFirst);
                } else {
                  secondStarted.countDown();
                }
                return IDLE;
              } finally {
                active.decrementAndGet();
              }
            },
            now::get,
            new long[] {TimeUnit.SECONDS.toNanos(3)})) {
      assertTrue(scheduler.register(table));
      assertFalse(scheduler.register(table(1)));
      assertTrue(scheduler.wakeUp(table, 0));
      await(firstStarted);
      List<Future<?>> wakeups = new ArrayList<>();
      for (int i = 0; i < 16; i++) {
        wakeups.add(
            producers.submit(
                () -> {
                  await(startStorm);
                  for (int j = 0; j < 1_000; j++) {
                    assertTrue(scheduler.wakeUp(table, 0));
                  }
                }));
      }
      startStorm.countDown();
      for (Future<?> wakeup : wakeups) {
        wakeup.get(15, TimeUnit.SECONDS);
      }
      assertEquals(1, calls.get());
      assertEquals(1, scheduler.activeWorkerCount());
      assertEquals(0, scheduler.queuedCount());
      assertEquals(16_000, scheduler.totalDirtyWakeups());
      releaseFirst.countDown();
      await(secondStarted);
      assertEquals(2, scheduler.totalReconcileCount());
      assertEquals(1, maxActive.get());
    } finally {
      releaseFirst.countDown();
      producers.shutdownNow();
    }
  }

  @Test
  void scattersTenThousandTablesAndKeepsOneSlotAfterRepeatedEarlyWakeups() {
    AtomicLong now = new AtomicLong(TimeUnit.SECONDS.toNanos(1));
    long window = TimeUnit.HOURS.toNanos(1);
    List<TableControlEnvelope> tables = new ArrayList<>();
    for (int i = 0; i < 10_000; i++) {
      tables.add(table(i));
    }
    SplittableRandom random = new SplittableRandom(3);
    try (SingleFlightMailBoxScheduler scheduler =
        new SingleFlightMailBoxScheduler(
            2,
            envelope -> IDLE,
            now::get,
            RetryBackoff.DEFAULT,
            bound -> random.nextLong(1, bound))) {
      scheduler.registerAndScatter(tables, window);
      assertEquals(10_000, scheduler.envelopeCount());
      assertEquals(10_000, scheduler.queuedCount());
      int[] buckets = new int[10];
      for (TableControlEnvelope table : tables) {
        long delay = table.getNextDesiredNanos() - now.get();
        assertTrue(delay >= 0 && delay <= window);
        buckets[(int) Math.min(9, delay / (window / 10))]++;
        for (int seconds = 3; seconds > 0; seconds--) {
          assertTrue(scheduler.wakeUp(table, TimeUnit.SECONDS.toNanos(seconds)));
        }
      }
      for (int bucket : buckets) {
        assertTrue(bucket > 750 && bucket < 1_250, Arrays.toString(buckets));
      }
      scheduler.registerAndScatter(tables, window);
      assertEquals(10_000, scheduler.queuedCount());
      for (int i = 1; i < tables.size(); i += 2) {
        assertTrue(scheduler.detach(i));
        assertFalse(scheduler.wakeUp(tables.get(i), 0));
      }
      assertEquals(5_000, scheduler.queuedCount());
      assertEquals(scheduler.envelopeCount(), scheduler.queuedCount());
    }
  }

  @Test
  void ordersEqualDeadlinesByTableIdAndHandlesNanoTimeWraparound() {
    AtomicLong now = new AtomicLong(Long.MAX_VALUE - 5);
    BlockingQueue<Long> order = new LinkedBlockingQueue<>();
    long delay = TimeUnit.SECONDS.toNanos(1);
    try (SingleFlightMailBoxScheduler scheduler =
        new SingleFlightMailBoxScheduler(
            1,
            table -> {
              order.add(table.getTableId());
              return IDLE;
            },
            now::get,
            new long[] {delay})) {
      for (long id : new long[] {8, 2, 7, 5, 1, 9, 3}) {
        TableControlEnvelope envelope = table(id);
        assertTrue(scheduler.register(envelope));
        assertTrue(scheduler.wakeUp(envelope, delay));
      }
      scheduler.detach(7);
      now.addAndGet(delay);
      scheduler.signalTimeAdvanced();
      for (long id : new long[] {1, 2, 3, 5, 8, 9}) {
        assertEquals(id, take(order));
      }
      assertEquals(0, scheduler.queuedCount());
    }
  }

  @Test
  void backsOffWithFibonacciAndJitterResetsOnSuccessAndStopsOnTerminalState() {
    AtomicLong now = new AtomicLong();
    BlockingQueue<Long> invoked = new LinkedBlockingQueue<>();
    AtomicInteger attempts = new AtomicInteger();
    TableControlEnvelope table = table(1);
    // Use the production retry sequence with an injected clock.
    long[] delays = {3, 3, 5, 8, 13, 21, 34, 55, 55, 3};
    AtomicInteger jitter = new AtomicInteger();
    try (SingleFlightMailBoxScheduler scheduler =
        new SingleFlightMailBoxScheduler(
            1,
            current -> {
              invoked.add(current.getTableId());
              if (current.getTableId() != 1) {
                return IDLE;
              }
              int attempt = attempts.incrementAndGet();
              if (attempt == 1) {
                throw new IllegalStateException("Transient exception");
              }
              if (attempt == 10) {
                return IDLE;
              }
              if (attempt == 12) {
                throw TerminalState.INSTANCE;
              }
              return TRANSIENT;
            },
            now::get,
            RetryBackoff.DEFAULT,
            bound -> (jitter.getAndIncrement() % 2 == 0) ? 0 : bound - 1)) {
      assertTrue(scheduler.register(table));
      assertTrue(scheduler.wakeUp(table, 0));
      for (int i = 0; i < delays.length; i++) {
        if (i == 9) {
          flush(scheduler, invoked, -20L);
          assertEquals(0, table.getConsecutiveFailures());
          assertEquals(0, scheduler.queuedCount());
          assertTrue(scheduler.wakeUp(table, 0));
        }
        flush(scheduler, invoked, -i - 1L);
        long delay = table.getNextDesiredNanos() - now.get();
        long base = TimeUnit.SECONDS.toNanos(delays[i]);
        assertEquals(base + (i % 2 == 0 ? 0 : TimeUnit.MILLISECONDS.toNanos(250)), delay);
        now.addAndGet(delay);
        scheduler.signalTimeAdvanced();
      }
      flush(scheduler, invoked, -21L);
      assertEquals(10, scheduler.totalTransientFailures());
      assertTrue(table.isDetached());
      assertFalse(scheduler.wakeUp(table, 0));
      assertEquals(0, scheduler.queuedCount());
    }
  }

  @Test
  void detachedRunningTableCannotOverlapItsReplacement() {
    CountDownLatch started = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    BlockingQueue<Long> invoked = new LinkedBlockingQueue<>();
    TableControlEnvelope original = table(1);
    TableControlEnvelope replacement = table(1);
    try (SingleFlightMailBoxScheduler scheduler =
        new SingleFlightMailBoxScheduler(
            1,
            current -> {
              invoked.add(current.getTableId());
              if (current == original) {
                started.countDown();
                await(release);
              }
              return current == original
                  ? Either.right(ReconcileResult.after(TransitionResult.UNCOMPLETED, 0))
                  : IDLE;
            })) {
      assertTrue(scheduler.register(original));
      assertTrue(scheduler.wakeUp(original, 0));
      await(started);
      assertTrue(scheduler.detach(1));
      assertEquals(0, scheduler.envelopeCount());
      assertFalse(scheduler.wakeUp(original, 0));
      assertFalse(scheduler.register(replacement));
      release.countDown();
      flush(scheduler, invoked, 2L);
      assertTrue(scheduler.register(replacement));
      assertTrue(scheduler.wakeUp(replacement, 0));
      assertEquals(1L, take(invoked));
    } finally {
      release.countDown();
    }
  }

  @Test
  void closeWaitsForAnInFlightReconcileToFinish() throws Exception {
    CountDownLatch started = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    CountDownLatch finished = new CountDownLatch(1);
    ExecutorService closer = Executors.newSingleThreadExecutor();
    TableControlEnvelope envelope = table(1);
    SingleFlightMailBoxScheduler scheduler =
        new SingleFlightMailBoxScheduler(
            2,
            table -> {
              started.countDown();
              await(release);
              finished.countDown();
              return IDLE;
            });
    try {
      assertTrue(scheduler.register(envelope));
      assertTrue(scheduler.wakeUp(envelope, 0));
      await(started);

      Future<Long> closed =
          closer.submit(
              () -> {
                scheduler.close();
                return finished.getCount();
              });
      assertThrows(TimeoutException.class, () -> closed.get(200, TimeUnit.MILLISECONDS));
      assertTrue(envelope.isDetached());
      assertEquals(1, scheduler.activeWorkerCount());

      release.countDown();
      assertEquals(0L, closed.get(10, TimeUnit.SECONDS).longValue());
      assertEquals(0, scheduler.activeWorkerCount());
    } finally {
      release.countDown();
      scheduler.close();
      closer.shutdownNow();
    }
  }

  @Test
  void honorsPeriodicPatrolAndSettlesFatalFailuresUntilExplicitlyWoken() {
    AtomicLong now = new AtomicLong();
    BlockingQueue<Long> invoked = new LinkedBlockingQueue<>();
    AtomicInteger calls = new AtomicInteger();
    long patrol = TimeUnit.HOURS.toNanos(1);
    TableControlEnvelope table = table(1);
    try (SingleFlightMailBoxScheduler scheduler =
        new SingleFlightMailBoxScheduler(
            1,
            current -> {
              invoked.add(current.getTableId());
              if (current != table) {
                return IDLE;
              }
              switch (calls.incrementAndGet()) {
                case 1:
                  return Either.right(ReconcileResult.after(TransitionResult.FINISHED, patrol));
                case 2:
                  return Either.left(ControlFailure.nonRecoverable("FATAL", "Await new input"));
                default:
                  return IDLE;
              }
            },
            now::get,
            new long[] {patrol})) {
      assertTrue(scheduler.register(table));
      assertTrue(scheduler.wakeUp(table, 0));
      flush(scheduler, invoked, 2);
      assertEquals(patrol, table.getNextDesiredNanos());
      assertEquals(1, scheduler.queuedCount());

      now.addAndGet(patrol);
      scheduler.signalTimeAdvanced();
      flush(scheduler, invoked, 3);
      assertEquals(0, scheduler.queuedCount());
      assertEquals(0, scheduler.totalTransientFailures());
      assertTrue(scheduler.wakeUp(table, 0));
      flush(scheduler, invoked, 4);
      assertEquals(3, calls.get());
    }
  }

  @Test
  void urgentCommitAndDrainPhasesPreemptOverdueNormalEnvelopes() {
    AtomicLong now = new AtomicLong(TimeUnit.SECONDS.toNanos(100));
    CountDownLatch blockerEntered = new CountDownLatch(1);
    CountDownLatch releaseBlocker = new CountDownLatch(1);
    BlockingQueue<Long> order = new LinkedBlockingQueue<>();

    TableControlEnvelope blocker = table(1);
    TableControlEnvelope idle = table(2);
    TableControlEnvelope evaluating = table(3);
    evaluating.setPhase(ControlPhase.EVALUATING);
    TableControlEnvelope planning = table(4);
    planning.setPhase(ControlPhase.PLANNING);
    TableControlEnvelope executing = table(5);
    executing.setPhase(ControlPhase.EXECUTING);

    TableControlEnvelope committing = table(6);
    committing.setPhase(ControlPhase.COMMITTING);
    TableControlEnvelope reconcilingCommit = table(7);
    reconcilingCommit.setPhase(ControlPhase.RECONCILING_COMMIT);
    TableControlEnvelope draining = table(8);
    draining.setPhase(ControlPhase.DRAINING);

    try (SingleFlightMailBoxScheduler scheduler =
        new SingleFlightMailBoxScheduler(
            1,
            current -> {
              order.add(current.getTableId());
              if (current == blocker) {
                blockerEntered.countDown();
                await(releaseBlocker);
              }
              return IDLE;
            },
            now::get,
            new long[] {TimeUnit.SECONDS.toNanos(1)})) {
      assertTrue(scheduler.register(blocker));
      assertTrue(scheduler.wakeUp(blocker, 0));
      await(blockerEntered);
      assertEquals(1L, take(order));

      // Queue overdue normal tables first, then urgent tables after advancing the clock slightly
      // so the urgent items have strictly newer (still due) deadlines than the normal backlog.
      for (TableControlEnvelope normal : Arrays.asList(idle, evaluating, planning, executing)) {
        assertTrue(scheduler.register(normal));
        assertTrue(scheduler.wakeUp(normal, 0));
      }
      now.addAndGet(TimeUnit.MILLISECONDS.toNanos(50));
      for (TableControlEnvelope urgent : Arrays.asList(draining, reconcilingCommit, committing)) {
        assertTrue(scheduler.register(urgent));
        assertTrue(scheduler.wakeUp(urgent, 0));
      }
      assertEquals(7, scheduler.queuedCount());

      releaseBlocker.countDown();

      List<Long> firstThree = Arrays.asList(take(order), take(order), take(order));
      assertEquals(Arrays.asList(6L, 7L, 8L), firstThree);
      List<Long> remainingFour = Arrays.asList(take(order), take(order), take(order), take(order));
      assertEquals(Arrays.asList(2L, 3L, 4L, 5L), remainingFour);
      assertEquals(0, scheduler.queuedCount());
    } finally {
      releaseBlocker.countDown();
    }
  }

  @ParameterizedTest
  @EnumSource(
      value = ControlPhase.class,
      names = {"COMMITTING", "RECONCILING_COMMIT"})
  void overdueCommitRetryYieldsToFreshCommit(ControlPhase phase) {
    AtomicLong now = new AtomicLong();
    CountDownLatch blockerEntered = new CountDownLatch(1);
    CountDownLatch releaseBlocker = new CountDownLatch(1);
    BlockingQueue<Long> order = new LinkedBlockingQueue<>();
    TableControlEnvelope retrying = table(1);
    TableControlEnvelope blocker = table(2);
    TableControlEnvelope fresh = table(3);
    retrying.setPhase(phase);
    fresh.setPhase(ControlPhase.COMMITTING);

    try (SingleFlightMailBoxScheduler scheduler =
        new SingleFlightMailBoxScheduler(
            1,
            current -> {
              order.add(current.getTableId());
              if (current == retrying && current.getConsecutiveFailures() == 0) {
                return TRANSIENT;
              }
              if (current == blocker) {
                blockerEntered.countDown();
                await(releaseBlocker);
              }
              return IDLE;
            },
            now::get,
            RetryBackoff.DEFAULT,
            bound -> 0)) {
      scheduler.registerAndWake(retrying);
      assertEquals(1L, take(order));
      scheduler.registerAndWake(blocker);
      await(blockerEntered);
      assertEquals(2L, take(order));
      assertEquals(1, retrying.getConsecutiveFailures());
      assertFalse(retrying.isQueuedUrgent());
      now.set(retrying.getNextDesiredNanos() + 1);
      scheduler.registerAndWake(fresh);
      assertTrue(fresh.isQueuedUrgent());

      releaseBlocker.countDown();
      assertEquals(3L, take(order));
      assertEquals(1L, take(order));
    } finally {
      releaseBlocker.countDown();
    }
  }

  @Test
  void movesQueuedEnvelopesBetweenTiersWithoutDelayingThem() {
    AtomicLong now = new AtomicLong(TimeUnit.SECONDS.toNanos(100));
    CountDownLatch blockerEntered = new CountDownLatch(1);
    CountDownLatch releaseBlocker = new CountDownLatch(1);
    BlockingQueue<Long> order = new LinkedBlockingQueue<>();

    TableControlEnvelope blocker = table(1);
    TableControlEnvelope normalOverdue = table(2);
    TableControlEnvelope promoted = table(3);
    promoted.setPhase(ControlPhase.EXECUTING);
    TableControlEnvelope demoted = table(4);
    demoted.setPhase(ControlPhase.RECONCILING_COMMIT);

    try (SingleFlightMailBoxScheduler scheduler =
        new SingleFlightMailBoxScheduler(
            1,
            current -> {
              order.add(current.getTableId());
              if (current == blocker) {
                blockerEntered.countDown();
                await(releaseBlocker);
              }
              return IDLE;
            },
            now::get,
            new long[] {TimeUnit.SECONDS.toNanos(1)})) {
      assertTrue(scheduler.register(blocker));
      assertTrue(scheduler.wakeUp(blocker, 0));
      await(blockerEntered);
      assertEquals(1L, take(order));

      assertTrue(scheduler.register(normalOverdue));
      assertTrue(scheduler.wakeUp(normalOverdue, 0));

      // Initially queued in normalHeap with a 60s patrol delay.
      assertTrue(scheduler.register(promoted));
      assertTrue(scheduler.wakeUp(promoted, TimeUnit.SECONDS.toNanos(60)));
      assertEquals(2, scheduler.queuedCount());
      assertFalse(promoted.isQueuedUrgent());

      // Phase advances to COMMITTING while queued; wakeUp must move it to urgentHeap cleanly.
      now.addAndGet(TimeUnit.MILLISECONDS.toNanos(10));
      promoted.setPhase(ControlPhase.COMMITTING);
      assertTrue(scheduler.wakeUp(promoted, 0));
      assertTrue(promoted.isQueuedUrgent());
      assertEquals(2, scheduler.queuedCount());

      assertTrue(scheduler.register(demoted));
      assertTrue(scheduler.wakeUp(demoted, 0));
      long originalDeadline = demoted.getNextDesiredNanos();
      demoted.setPhase(ControlPhase.IDLE);
      assertTrue(scheduler.wakeUp(demoted, TimeUnit.MINUTES.toNanos(1)));
      assertFalse(demoted.isQueuedUrgent());
      assertEquals(originalDeadline, demoted.getNextDesiredNanos());
      assertEquals(3, scheduler.queuedCount());

      releaseBlocker.countDown();
      assertEquals(3L, take(order));
      assertEquals(2L, take(order));
      assertEquals(4L, take(order));
      assertEquals(0, scheduler.queuedCount());
    } finally {
      releaseBlocker.countDown();
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void wakesTimedWorkerWhenUrgentHeadBecomesDueAtSameDeadline(boolean promote) {
    AtomicLong now = new AtomicLong(Long.MAX_VALUE - 5);
    long delay = TimeUnit.HOURS.toNanos(1);
    CountDownLatch workerReadClock = new CountDownLatch(1);
    Thread testThread = Thread.currentThread();
    BlockingQueue<Long> order = new LinkedBlockingQueue<>();
    TableControlEnvelope normal = table(1);
    TableControlEnvelope urgent = table(2);

    try (SingleFlightMailBoxScheduler scheduler =
        new SingleFlightMailBoxScheduler(
            1,
            current -> {
              order.add(current.getTableId());
              return IDLE;
            },
            () -> {
              long sampled = now.get();
              if (Thread.currentThread() != testThread) {
                workerReadClock.countDown();
              }
              return sampled;
            },
            new long[] {delay})) {
      assertTrue(scheduler.register(normal));
      assertTrue(scheduler.register(urgent));
      assertTrue(scheduler.wakeUp(normal, delay));
      if (promote) {
        assertTrue(scheduler.wakeUp(urgent, 2 * delay));
      }
      await(workerReadClock);
      // The worker sampled the previous time while holding heapLock. Only the urgent wakeup
      // signals it after the clock advances to the equal deadline.
      now.addAndGet(delay);
      urgent.setPhase(ControlPhase.COMMITTING);
      assertTrue(scheduler.wakeUp(urgent, 0));

      assertEquals(2L, take(order));
      assertEquals(1L, take(order));
    }
  }

  @Test
  void detachAndCloseCleanBothUrgentAndNormalHeaps() {
    AtomicLong now = new AtomicLong();
    long future = TimeUnit.HOURS.toNanos(1);
    TableControlEnvelope urgentCommit = table(1);
    urgentCommit.setPhase(ControlPhase.COMMITTING);
    TableControlEnvelope urgentDrain = table(2);
    urgentDrain.setPhase(ControlPhase.DRAINING);
    TableControlEnvelope normalIdle = table(3);
    TableControlEnvelope normalExec = table(4);
    normalExec.setPhase(ControlPhase.EXECUTING);

    SingleFlightMailBoxScheduler scheduler =
        new SingleFlightMailBoxScheduler(1, envelope -> IDLE, now::get, new long[] {future});
    try {
      for (TableControlEnvelope env :
          Arrays.asList(urgentCommit, urgentDrain, normalIdle, normalExec)) {
        assertTrue(scheduler.register(env));
        assertTrue(scheduler.wakeUp(env, future));
      }
      assertEquals(4, scheduler.queuedCount());
      assertTrue(scheduler.detach(1));
      assertTrue(scheduler.detach(3));
      assertEquals(2, scheduler.queuedCount());
      assertTrue(urgentCommit.isDetached());
      assertTrue(normalIdle.isDetached());
      assertFalse(urgentCommit.isQueuedUrgent());
      assertFalse(scheduler.wakeUp(urgentCommit, 0));
      assertFalse(scheduler.wakeUp(normalIdle, 0));
    } finally {
      scheduler.close();
    }
    assertEquals(0, scheduler.queuedCount());
    assertEquals(0, scheduler.envelopeCount());
    assertTrue(urgentDrain.isDetached());
    assertTrue(normalExec.isDetached());
    assertFalse(urgentDrain.isQueuedUrgent());
  }

  @Test
  void logsWarnForReconcileStepPersistentRetriesAndRuntimeExceptions() {
    AtomicLong now = new AtomicLong();
    AtomicInteger calls = new AtomicInteger();
    BlockingQueue<Long> invoked = new LinkedBlockingQueue<>();
    TableControlEnvelope table = table(77);
    table.setPhase(ControlPhase.COMMITTING);

    Logger backend = (Logger) LogManager.getLogger(SingleFlightMailBoxScheduler.class);
    Level previousLevel = backend.getLevel();
    List<LogEvent> captured = new ArrayList<>();
    AbstractAppender appender =
        new AbstractAppender("scheduler-warn-capture", null, null, false, Property.EMPTY_ARRAY) {
          @Override
          public void append(LogEvent event) {
            synchronized (captured) {
              captured.add(event.toImmutable());
            }
          }
        };
    appender.start();
    backend.addAppender(appender);
    backend.setLevel(Level.DEBUG);
    long retryDelay = TimeUnit.SECONDS.toNanos(1);
    try (SingleFlightMailBoxScheduler scheduler =
        new SingleFlightMailBoxScheduler(
            1,
            current -> {
              invoked.add(current.getTableId());
              if (current != table) {
                return IDLE;
              }
              switch (calls.incrementAndGet()) {
                case 1:
                  return Either.left(
                      ControlFailure.recoverable(
                          "reconcile-step",
                          "Retry lifecycle transition",
                          new IllegalStateException("deserialization failure")));
                case 2:
                  return IDLE;
                case 3:
                  throw new IllegalStateException("uncaught runtime boom");
                case 4:
                  return IDLE;
                case 5:
                case 8:
                case 9:
                  return Either.left(
                      ControlFailure.recoverable("state-conflict", "Reload control state"));
                case 6:
                  return Either.left(
                      ControlFailure.recoverable("ownership-unknown", "Retry table ownership"));
                case 7:
                  return Either.left(
                      ControlFailure.recoverable("commit-uncertain", "Wait for publication"));
                default:
                  return IDLE;
              }
            },
            now::get,
            new long[] {retryDelay})) {
      assertTrue(scheduler.register(table));
      assertTrue(scheduler.wakeUp(table, 0));
      // A marker reconciled by the same worker confirms the previous invocation has rescheduled.
      flushTable(scheduler, invoked, 77L, -1L);
      now.addAndGet(TimeUnit.SECONDS.toNanos(2));
      scheduler.signalTimeAdvanced();
      flushTable(scheduler, invoked, 77L, -2L);

      assertTrue(scheduler.wakeUp(table, 0));
      flushTable(scheduler, invoked, 77L, -3L);
      now.addAndGet(TimeUnit.SECONDS.toNanos(2));
      scheduler.signalTimeAdvanced();
      flushTable(scheduler, invoked, 77L, -4L);

      assertTrue(scheduler.wakeUp(table, 0));
      for (int i = 0; i < 5; i++) {
        flushTable(scheduler, invoked, 77L, -10L - i);
        now.addAndGet(TimeUnit.SECONDS.toNanos(2));
        scheduler.signalTimeAdvanced();
      }
      flushTable(scheduler, invoked, 77L, -99L);

      List<LogEvent> snapshot;
      synchronized (captured) {
        snapshot = new ArrayList<>(captured);
      }
      List<LogEvent> warnEvents = new ArrayList<>();
      List<LogEvent> debugRetryEvents = new ArrayList<>();
      for (LogEvent event : snapshot) {
        String msg = event.getMessage().getFormattedMessage();
        if (!msg.contains("table 77")) {
          continue;
        }
        if (event.getLevel() == Level.WARN) {
          warnEvents.add(event);
        } else if (event.getLevel() == Level.DEBUG) {
          debugRetryEvents.add(event);
        }
      }
      assertEquals(3, debugRetryEvents.size());
      assertTrue(
          debugRetryEvents.get(0).getMessage().getFormattedMessage().contains("state-conflict"));
      assertTrue(
          debugRetryEvents.get(1).getMessage().getFormattedMessage().contains("ownership-unknown"));
      assertTrue(
          debugRetryEvents.get(2).getMessage().getFormattedMessage().contains("commit-uncertain"));
      assertEquals(4, warnEvents.size());
      assertTrue(warnEvents.get(0).getMessage().getFormattedMessage().contains("attempt=1"));
      assertTrue(warnEvents.get(0).getMessage().getFormattedMessage().contains("reconcile-step"));
      assertTrue(warnEvents.get(1).getMessage().getFormattedMessage().contains("attempt=1"));
      assertTrue(
          warnEvents
              .get(1)
              .getMessage()
              .getFormattedMessage()
              .contains("Transient reconcile failure"));
      assertTrue(warnEvents.get(2).getMessage().getFormattedMessage().contains("attempt=4"));
      assertTrue(warnEvents.get(2).getMessage().getFormattedMessage().contains("state-conflict"));
      assertTrue(warnEvents.get(3).getMessage().getFormattedMessage().contains("attempt=5"));
    } finally {
      backend.removeAppender(appender);
      backend.setLevel(previousLevel);
      appender.stop();
    }
  }

  @Test
  void delayedReplacementWaitsForDetachedRunningEnvelopeAndHonorsDelay() {
    AtomicLong now = new AtomicLong(TimeUnit.SECONDS.toNanos(10));
    long delay = TimeUnit.SECONDS.toNanos(5);
    CountDownLatch started = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    BlockingQueue<TableControlEnvelope> invoked = new LinkedBlockingQueue<>();
    TableControlEnvelope original = table(1);
    TableControlEnvelope replacement = table(1);
    try (SingleFlightMailBoxScheduler scheduler =
        new SingleFlightMailBoxScheduler(
            1,
            current -> {
              invoked.add(current);
              if (current == original) {
                started.countDown();
                await(release);
              }
              return IDLE;
            },
            now::get,
            new long[] {delay})) {
      assertTrue(scheduler.registerAndWake(original));
      await(started);
      assertSame(original, takeEnvelope(invoked));

      assertTrue(scheduler.detach(1));
      assertTrue(scheduler.registerAndWake(replacement, delay));
      assertFalse(replacement.isDetached());

      release.countDown();
      // Flushing a marker on the single worker proves original finished release() and installed
      // replacement into the queue without running it early.
      TableControlEnvelope marker1 = table(2);
      assertTrue(scheduler.registerAndWake(marker1));
      assertSame(marker1, takeEnvelope(invoked));
      assertTrue(invoked.isEmpty());
      assertEquals(1, scheduler.queuedCount());
      assertEquals(2, scheduler.envelopeCount());
      assertEquals(now.get() + delay, replacement.getNextDesiredNanos());

      now.addAndGet(delay - 1);
      scheduler.signalTimeAdvanced();
      TableControlEnvelope marker2 = table(3);
      assertTrue(scheduler.registerAndWake(marker2));
      assertSame(marker2, takeEnvelope(invoked));
      assertTrue(invoked.isEmpty());
      assertEquals(1, scheduler.queuedCount());

      now.addAndGet(1L);
      scheduler.signalTimeAdvanced();
      assertSame(replacement, takeEnvelope(invoked));
      assertEquals(0, scheduler.queuedCount());
    } finally {
      release.countDown();
    }
  }

  @Test
  void doubleReplacementDetachesDisplacedEnvelopeAndRunsOnlyLatestReplacement() {
    AtomicLong now = new AtomicLong(TimeUnit.SECONDS.toNanos(10));
    long longDelay = TimeUnit.SECONDS.toNanos(10);
    long shortDelay = TimeUnit.SECONDS.toNanos(2);
    CountDownLatch started = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    BlockingQueue<TableControlEnvelope> invoked = new LinkedBlockingQueue<>();
    TableControlEnvelope original = table(1);
    TableControlEnvelope displaced = table(1);
    TableControlEnvelope latest = table(1);
    try (SingleFlightMailBoxScheduler scheduler =
        new SingleFlightMailBoxScheduler(
            1,
            current -> {
              invoked.add(current);
              if (current == original) {
                started.countDown();
                await(release);
              }
              return IDLE;
            },
            now::get,
            new long[] {longDelay})) {
      assertTrue(scheduler.registerAndWake(original));
      await(started);
      assertSame(original, takeEnvelope(invoked));

      assertTrue(scheduler.detach(1));
      assertTrue(scheduler.registerAndWake(displaced, longDelay));
      assertFalse(displaced.isDetached());

      assertTrue(scheduler.registerAndWake(latest, longDelay));
      assertTrue(displaced.isDetached());
      assertFalse(latest.isDetached());
      // Re-registering the same latest envelope updates its deadline without detaching it.
      assertTrue(scheduler.registerAndWake(latest, shortDelay));
      assertFalse(latest.isDetached());

      release.countDown();
      TableControlEnvelope marker = table(2);
      assertTrue(scheduler.registerAndWake(marker));
      assertSame(marker, takeEnvelope(invoked));
      assertTrue(invoked.isEmpty());
      assertEquals(now.get() + shortDelay, latest.getNextDesiredNanos());

      now.addAndGet(shortDelay);
      scheduler.signalTimeAdvanced();
      assertSame(latest, takeEnvelope(invoked));
      assertTrue(invoked.isEmpty());
    } finally {
      release.countDown();
    }
  }

  @Test
  void delayedReplacementTracksElapsedTimeWhileDetachedRunnerIsActive() {
    AtomicLong now = new AtomicLong(TimeUnit.SECONDS.toNanos(10));
    long delay = TimeUnit.SECONDS.toNanos(5);
    CountDownLatch started = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    BlockingQueue<TableControlEnvelope> invoked = new LinkedBlockingQueue<>();
    TableControlEnvelope original = table(1);
    TableControlEnvelope replacement = table(1);
    try (SingleFlightMailBoxScheduler scheduler =
        new SingleFlightMailBoxScheduler(
            1,
            current -> {
              invoked.add(current);
              if (current == original) {
                started.countDown();
                await(release);
              }
              return IDLE;
            },
            now::get,
            new long[] {delay})) {
      assertTrue(scheduler.registerAndWake(original));
      await(started);
      assertSame(original, takeEnvelope(invoked));

      assertTrue(scheduler.detach(1));
      assertTrue(scheduler.registerAndWake(replacement, delay));
      // Advance 3s while original is still running -> 2s remaining once installed.
      now.addAndGet(TimeUnit.SECONDS.toNanos(3));
      release.countDown();

      TableControlEnvelope marker1 = table(2);
      assertTrue(scheduler.registerAndWake(marker1));
      assertSame(marker1, takeEnvelope(invoked));
      assertTrue(invoked.isEmpty());

      now.addAndGet(TimeUnit.MILLISECONDS.toNanos(1_900));
      scheduler.signalTimeAdvanced();
      TableControlEnvelope marker2 = table(3);
      assertTrue(scheduler.registerAndWake(marker2));
      assertSame(marker2, takeEnvelope(invoked));
      assertTrue(invoked.isEmpty());
      assertEquals(1, scheduler.queuedCount());

      now.addAndGet(TimeUnit.MILLISECONDS.toNanos(100));
      scheduler.signalTimeAdvanced();
      assertSame(replacement, takeEnvelope(invoked));
      assertEquals(0, scheduler.queuedCount());
    } finally {
      release.countDown();
    }
  }

  @Test
  void delayedReplacementFiresImmediatelyIfDelayElapsesWhileDetachedRunnerIsActive() {
    AtomicLong now = new AtomicLong(TimeUnit.SECONDS.toNanos(10));
    long delay = TimeUnit.SECONDS.toNanos(5);
    CountDownLatch started = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    BlockingQueue<TableControlEnvelope> invoked = new LinkedBlockingQueue<>();
    TableControlEnvelope original = table(1);
    TableControlEnvelope replacement = table(1);
    try (SingleFlightMailBoxScheduler scheduler =
        new SingleFlightMailBoxScheduler(
            1,
            current -> {
              invoked.add(current);
              if (current == original) {
                started.countDown();
                await(release);
              }
              return IDLE;
            },
            now::get,
            new long[] {delay})) {
      assertTrue(scheduler.registerAndWake(original));
      await(started);
      assertSame(original, takeEnvelope(invoked));

      assertTrue(scheduler.detach(1));
      assertTrue(scheduler.registerAndWake(replacement, delay));
      // Advance 6s (> 5s delay) before releasing original -> fires immediately upon release.
      now.addAndGet(TimeUnit.SECONDS.toNanos(6));
      release.countDown();

      assertSame(replacement, takeEnvelope(invoked));
      assertEquals(0, scheduler.queuedCount());
    } finally {
      release.countDown();
    }
  }

  @Test
  void reRegisteringDisplacedDetachedEnvelopeIsRejectedWithoutLeakingRegistry() {
    CountDownLatch started = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    BlockingQueue<TableControlEnvelope> invoked = new LinkedBlockingQueue<>();
    TableControlEnvelope original = table(1);
    TableControlEnvelope displaced = table(1);
    TableControlEnvelope latest = table(1);
    TableControlEnvelope fresh = table(1);
    try (SingleFlightMailBoxScheduler scheduler =
        new SingleFlightMailBoxScheduler(
            1,
            current -> {
              invoked.add(current);
              if (current == original) {
                started.countDown();
                await(release);
              }
              return IDLE;
            })) {
      assertTrue(scheduler.registerAndWake(original));
      await(started);
      assertSame(original, takeEnvelope(invoked));

      assertTrue(scheduler.detach(1));
      assertTrue(scheduler.registerAndWake(displaced, 0));
      assertTrue(scheduler.registerAndWake(latest, 0));
      assertTrue(displaced.isDetached());

      release.countDown();
      assertSame(latest, takeEnvelope(invoked));
      assertTrue(scheduler.detach(1));
      assertEquals(0, scheduler.envelopeCount());

      assertFalse(scheduler.register(displaced));
      assertFalse(scheduler.registerAndWake(displaced, 0));
      assertEquals(0, scheduler.envelopeCount());

      assertTrue(scheduler.registerAndWake(fresh));
      assertSame(fresh, takeEnvelope(invoked));
      assertEquals(1, scheduler.envelopeCount());
    } finally {
      release.countDown();
    }
  }

  @Test
  void foreignSchedulerEnvelopeRejectedInReplacementPathAndWakeUpExpeditesPendingOnly() {
    AtomicLong now = new AtomicLong(TimeUnit.SECONDS.toNanos(10));
    long delay = TimeUnit.SECONDS.toNanos(10);
    CountDownLatch started = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    BlockingQueue<TableControlEnvelope> s1Invoked = new LinkedBlockingQueue<>();
    BlockingQueue<TableControlEnvelope> s2Invoked = new LinkedBlockingQueue<>();
    TableControlEnvelope original = table(1);
    TableControlEnvelope pending = table(1);
    TableControlEnvelope foreign = table(1);
    try (SingleFlightMailBoxScheduler s1 =
            new SingleFlightMailBoxScheduler(
                1,
                current -> {
                  s1Invoked.add(current);
                  if (current == original) {
                    started.countDown();
                    await(release);
                  }
                  return IDLE;
                },
                now::get,
                new long[] {delay});
        SingleFlightMailBoxScheduler s2 =
            new SingleFlightMailBoxScheduler(
                1,
                current -> {
                  s2Invoked.add(current);
                  return IDLE;
                },
                now::get,
                new long[] {delay})) {
      assertTrue(s2.register(foreign));
      assertTrue(s1.registerAndWake(original));
      await(started);
      assertSame(original, takeEnvelope(s1Invoked));

      assertTrue(s1.detach(1));
      assertTrue(s1.registerAndWake(pending, delay));
      // Foreign envelope already owned by s2 must be rejected and left intact.
      assertFalse(s1.registerAndWake(foreign, 0));
      assertFalse(foreign.isDetached());
      assertTrue(s2.wakeUp(foreign, 0));
      assertSame(foreign, takeEnvelope(s2Invoked));

      // WakeUp on a pending replacement expedites its deadline without bypassing the running
      // detached envelope.
      assertTrue(s1.wakeUp(pending, 0));
      assertEquals(0, s1.queuedCount());
      assertTrue(s1Invoked.isEmpty());

      release.countDown();
      assertSame(pending, takeEnvelope(s1Invoked));
    } finally {
      release.countDown();
    }
  }

  private static TableControlEnvelope table(long id) {
    return new TableControlEnvelope(id, (byte) 1);
  }

  private static void flush(
      SingleFlightMailBoxScheduler scheduler, BlockingQueue<Long> invoked, long markerId) {
    flushTable(scheduler, invoked, 1L, markerId);
  }

  private static void flushTable(
      SingleFlightMailBoxScheduler scheduler,
      BlockingQueue<Long> invoked,
      long tableId,
      long markerId) {
    assertEquals(tableId, take(invoked));
    TableControlEnvelope marker = table(markerId);
    assertTrue(scheduler.register(marker));
    assertTrue(scheduler.wakeUp(marker, 0));
    assertEquals(markerId, take(invoked));
  }

  private static long take(BlockingQueue<Long> queue) {
    try {
      Long id = queue.poll(10, TimeUnit.SECONDS);
      assertTrue(id != null, "Timed out waiting for reconcile");
      return id;
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new AssertionError(e);
    }
  }

  private static TableControlEnvelope takeEnvelope(BlockingQueue<TableControlEnvelope> queue) {
    try {
      TableControlEnvelope envelope = queue.poll(10, TimeUnit.SECONDS);
      assertTrue(envelope != null, "Timed out waiting for reconcile");
      return envelope;
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new AssertionError(e);
    }
  }

  private static void await(CountDownLatch latch) {
    try {
      assertTrue(latch.await(10, TimeUnit.SECONDS), "Timed out waiting for test barrier");
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new AssertionError(e);
    }
  }
}
