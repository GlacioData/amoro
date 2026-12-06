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
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.apache.amoro.controlplane.ControlFailure;
import org.apache.amoro.controlplane.Either;
import org.apache.amoro.controlplane.TerminalState;
import org.apache.amoro.controlplane.TransitionResult;
import org.apache.amoro.server.controlplane.envelope.TableControlEnvelope;
import org.apache.amoro.server.controlplane.scheduler.SingleFlightMailBoxScheduler.ReconcileResult;
import org.junit.jupiter.api.Test;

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

class TestSingleFlightMailBoxScheduler {
  private static final Either<ControlFailure, ReconcileResult> IDLE =
      Either.right(ReconcileResult.of(TransitionResult.COMPLETED));
  private static final Either<ControlFailure, ReconcileResult> TRANSIENT =
      Either.left(ControlFailure.recoverable("TRANSIENT", "Retry reconcile"));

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
          assertEquals(0, table.getBackoffStep());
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

  private static TableControlEnvelope table(long id) {
    return new TableControlEnvelope(id, (byte) 1);
  }

  private static void flush(
      SingleFlightMailBoxScheduler scheduler, BlockingQueue<Long> invoked, long markerId) {
    assertEquals(1L, take(invoked));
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

  private static void await(CountDownLatch latch) {
    try {
      assertTrue(latch.await(10, TimeUnit.SECONDS), "Timed out waiting for test barrier");
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new AssertionError(e);
    }
  }
}
