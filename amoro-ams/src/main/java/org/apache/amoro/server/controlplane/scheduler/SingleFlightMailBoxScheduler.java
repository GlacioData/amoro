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

import static org.apache.amoro.server.controlplane.envelope.TableControlEnvelope.DETACHED;
import static org.apache.amoro.server.controlplane.envelope.TableControlEnvelope.DIRTY_WAKEUP;
import static org.apache.amoro.server.controlplane.envelope.TableControlEnvelope.IDLE;
import static org.apache.amoro.server.controlplane.envelope.TableControlEnvelope.QUEUED;
import static org.apache.amoro.server.controlplane.envelope.TableControlEnvelope.RUNNING;
import static org.apache.amoro.server.controlplane.envelope.TableControlEnvelope.STATE_MASK;

import org.apache.amoro.controlplane.ControlFailure;
import org.apache.amoro.controlplane.Controller;
import org.apache.amoro.controlplane.Either;
import org.apache.amoro.controlplane.TerminalState;
import org.apache.amoro.controlplane.TransitionResult;
import org.apache.amoro.server.controlplane.envelope.ControlPhase;
import org.apache.amoro.server.controlplane.envelope.IndexedEnvelopeHeap;
import org.apache.amoro.server.controlplane.envelope.TableControlEnvelope;
import org.apache.amoro.shade.guava32.com.google.common.util.concurrent.ThreadFactoryBuilder;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Collection;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Function;
import java.util.function.LongUnaryOperator;

/** Bounded-by-registration mailbox scheduler with one intrusive queue slot per table. */
public final class SingleFlightMailBoxScheduler implements AutoCloseable {
  private static final Logger LOG = LoggerFactory.getLogger(SingleFlightMailBoxScheduler.class);
  private static final long NO_SCHEDULE = -1L;
  private static final long SHUTDOWN_GRACE_NANOS = TimeUnit.SECONDS.toNanos(5);
  private static final long INTERRUPT_GRACE_NANOS = TimeUnit.MILLISECONDS.toNanos(250);
  private static final AtomicInteger NEXT_SCHEDULER_ID = new AtomicInteger();

  private final int schedulerId = NEXT_SCHEDULER_ID.incrementAndGet();
  private final Reconciler reconciler;
  private final NanoClock clock;
  private final RetryBackoff backoff;
  private final LongUnaryOperator randomBelow;
  private final Thread[] workers;
  private final ThreadFactory workerFactory =
      new ThreadFactoryBuilder().setDaemon(true).setNameFormat("ams-mailbox-%d").build();

  private final ReentrantLock heapLock = new ReentrantLock();
  private final Condition headChanged = heapLock.newCondition();
  private final IndexedEnvelopeHeap urgentHeap = new IndexedEnvelopeHeap();
  private final IndexedEnvelopeHeap normalHeap = new IndexedEnvelopeHeap();
  private final Map<Long, TableControlEnvelope> registry = new HashMap<>();
  private final Map<Long, Replacement> replacements = new HashMap<>();
  private Thread timedWaiter;
  private boolean closed;

  private volatile int envelopeCount;
  private final AtomicInteger liveWorkers = new AtomicInteger();
  private final AtomicInteger activeWorkers = new AtomicInteger();
  private final AtomicLong totalReconciles = new AtomicLong();
  private final AtomicLong totalDirtyWakeups = new AtomicLong();
  private final AtomicLong totalTransientFailures = new AtomicLong();

  public SingleFlightMailBoxScheduler(int workerCount, Reconciler reconciler) {
    this(
        workerCount,
        reconciler,
        System::nanoTime,
        RetryBackoff.DEFAULT,
        bound -> ThreadLocalRandom.current().nextLong(bound));
  }

  public SingleFlightMailBoxScheduler(
      int workerCount, Reconciler reconciler, NanoClock clock, long[] backoffNanos) {
    this(
        workerCount,
        reconciler,
        clock,
        new RetryBackoff(backoffNanos, TimeUnit.NANOSECONDS),
        bound -> ThreadLocalRandom.current().nextLong(bound));
  }

  SingleFlightMailBoxScheduler(
      int workerCount,
      Reconciler reconciler,
      NanoClock clock,
      RetryBackoff backoff,
      LongUnaryOperator randomBelow) {
    if (workerCount <= 0) {
      throw new IllegalArgumentException("workerCount must be positive");
    }
    this.reconciler = Objects.requireNonNull(reconciler, "reconciler");
    this.clock = Objects.requireNonNull(clock, "clock");
    this.backoff = backoff;
    this.randomBelow = randomBelow;
    this.workers = new Thread[workerCount];
    heapLock.lock();
    try {
      for (int i = 0; i < workers.length; i++) {
        startWorker(i);
      }
    } finally {
      heapLock.unlock();
    }
  }

  private void startWorker(int slot) {
    Thread worker = workerFactory.newThread(() -> runWorker(slot));
    workers[slot] = worker;
    worker.start();
  }

  /**
   * Registers one idle envelope. A detached running instance reserves its table ID until its
   * already admitted invocation returns.
   */
  public boolean register(TableControlEnvelope envelope) {
    heapLock.lock();
    try {
      return registerUnderLock(envelope);
    } finally {
      heapLock.unlock();
    }
  }

  /** Schedules a replacement after the detached invocation releases its table ID. */
  public boolean registerAndWake(TableControlEnvelope envelope) {
    return registerAndWake(envelope, 0L);
  }

  /**
   * Registers and schedules an envelope after {@code delayNanos}, or stores it as a pending
   * replacement if a detached running envelope still holds the table ID.
   */
  public boolean registerAndWake(TableControlEnvelope envelope, long delayNanos) {
    long clampedDelay = Math.max(0L, Math.min(delayNanos, RetryBackoff.MAX_DELAY_NANOS));
    heapLock.lock();
    try {
      long deadline = clock.nanoTime() + clampedDelay;
      if (registerUnderLock(envelope)) {
        return enqueue(envelope, IDLE, deadline);
      }
      long tableId = envelope.getTableId();
      TableControlEnvelope previous = registry.get(tableId);
      if (closed || previous == null || !previous.isDetached() || envelope.mailboxState() != IDLE) {
        return false;
      }
      Replacement current = replacements.get(tableId);
      if (current != null && current.envelope == envelope) {
        replacements.put(tableId, new Replacement(envelope, deadline));
        return true;
      }
      if (!envelope.claimScheduler(schedulerId)) {
        return false;
      }
      Replacement displaced = replacements.put(tableId, new Replacement(envelope, deadline));
      if (displaced != null) {
        displaced.envelope.compareAndSetMailboxState(IDLE, DETACHED | IDLE);
      }
      return true;
    } finally {
      heapLock.unlock();
    }
  }

  public void registerAndScatter(
      Collection<TableControlEnvelope> envelopes, long scatterWindowNanos) {
    long window = Math.max(0, Math.min(scatterWindowNanos, RetryBackoff.MAX_DELAY_NANOS));
    heapLock.lock();
    try {
      long now = clock.nanoTime();
      for (TableControlEnvelope envelope : envelopes) {
        if (registerUnderLock(envelope)) {
          long deadline = now + randomBelow.applyAsLong(window + 1);
          enqueue(envelope, IDLE, deadline);
        }
      }
    } finally {
      heapLock.unlock();
    }
  }

  private boolean registerUnderLock(TableControlEnvelope envelope) {
    Long key = envelope.getTableId();
    if (closed
        || registry.containsKey(key)
        || envelope.mailboxState() != IDLE
        || !envelope.claimScheduler(schedulerId)) {
      return false;
    }
    registry.put(key, envelope);
    envelopeCount++;
    return true;
  }

  /**
   * Advances a queued deadline. Wakeups received during a reconcile coalesce into one immediate
   * follow-up, without touching the heap.
   */
  public boolean wakeUp(TableControlEnvelope envelope, long delayNanos) {
    if (!envelope.isOwnedBy(schedulerId)) {
      return false;
    }
    while (true) {
      int bits = envelope.mailboxState();
      if ((bits & DETACHED) != 0) {
        return false;
      }
      if ((bits & STATE_MASK) == RUNNING) {
        // CAS even if already dirty, to linearize against the worker consuming the dirty bit.
        if (envelope.compareAndSetMailboxState(bits, bits | DIRTY_WAKEUP)) {
          totalDirtyWakeups.incrementAndGet();
          return true;
        }
        continue;
      }

      long deadline =
          clock.nanoTime() + Math.max(0, Math.min(delayNanos, RetryBackoff.MAX_DELAY_NANOS));
      heapLock.lock();
      try {
        if (bits != envelope.mailboxState()) {
          continue;
        }
        long tableId = envelope.getTableId();
        if (registry.get(tableId) != envelope) {
          Replacement pending = replacements.get(tableId);
          if (pending == null || pending.envelope != envelope) {
            return false;
          }
          if (deadline - pending.deadlineNanos < 0L) {
            replacements.put(tableId, new Replacement(envelope, deadline));
          }
          return true;
        }
        if (bits == IDLE) {
          enqueue(envelope, bits, deadline);
        } else {
          updateQueuedEnvelope(envelope, deadline);
        }
        return true;
      } finally {
        heapLock.unlock();
      }
    }
  }

  /**
   * Revokes all future dispatches of this envelope. An invocation already admitted by a worker may
   * finish, but cannot reschedule the envelope or overlap a replacement for the same table ID.
   */
  public boolean detach(long tableId) {
    heapLock.lock();
    try {
      Replacement replacement = replacements.remove(tableId);
      if (replacement != null) {
        replacement.envelope.compareAndSetMailboxState(IDLE, DETACHED | IDLE);
        return true;
      }
      TableControlEnvelope envelope = registry.get(tableId);
      if (envelope == null || envelope.isDetached()) {
        return false;
      }
      detachUnderLock(envelope);
      return true;
    } finally {
      heapLock.unlock();
    }
  }

  private void detachUnderLock(TableControlEnvelope envelope) {
    int bits;
    int state;
    do {
      bits = envelope.mailboxState();
      state = bits & STATE_MASK;
    } while (!envelope.compareAndSetMailboxState(
        bits, (state == RUNNING ? RUNNING : IDLE) | DETACHED));

    if (state == QUEUED) {
      IndexedEnvelopeHeap targetHeap = heapFor(envelope.isQueuedUrgent());
      boolean wasHead = targetHeap.peek() == envelope;
      targetHeap.remove(envelope);
      envelope.setQueuedUrgent(false);
      if (wasHead) {
        signalHeadChanged();
      }
    }
    if (state != RUNNING) {
      registry.remove(envelope.getTableId());
    }
    envelopeCount--;
  }

  private static boolean isUrgent(TableControlEnvelope envelope) {
    if (envelope.getConsecutiveFailures() > 0) {
      return false;
    }
    ControlPhase phase = envelope.getPhase();
    return phase.isCommitPhase() || phase == ControlPhase.DRAINING;
  }

  private IndexedEnvelopeHeap heapFor(boolean urgent) {
    return urgent ? urgentHeap : normalHeap;
  }

  private void updateQueuedEnvelope(TableControlEnvelope envelope, long deadline) {
    boolean urgent = isUrgent(envelope);
    IndexedEnvelopeHeap currentHeap = heapFor(envelope.isQueuedUrgent());
    IndexedEnvelopeHeap targetHeap = heapFor(urgent);
    long oldDeadline = envelope.getNextDesiredNanos();
    if (currentHeap == targetHeap) {
      currentHeap.expedite(envelope, deadline);
      if (currentHeap.peek() == envelope && deadline - oldDeadline < 0) {
        signalHeadChanged();
      }
      return;
    }

    boolean removedHead = currentHeap.peek() == envelope;
    currentHeap.remove(envelope);
    envelope.setQueuedUrgent(urgent);
    targetHeap.add(envelope, deadline - oldDeadline < 0 ? deadline : oldDeadline);
    // The dispatch order can change even when the earliest deadline across both heaps is equal.
    if (removedHead || targetHeap.peek() == envelope) {
      signalHeadChanged();
    }
  }

  private boolean enqueue(TableControlEnvelope envelope, int bits, long deadline) {
    if (!envelope.compareAndSetMailboxState(bits, QUEUED)) {
      return false;
    }
    boolean urgent = isUrgent(envelope);
    IndexedEnvelopeHeap heap = heapFor(urgent);
    envelope.setQueuedUrgent(urgent);
    heap.add(envelope, deadline);
    if (heap.peek() == envelope) {
      signalHeadChanged();
    }
    return true;
  }

  private void signalHeadChanged() {
    timedWaiter = null;
    headChanged.signal();
  }

  /** Wakes workers after an injected clock has advanced. */
  public void signalTimeAdvanced() {
    heapLock.lock();
    try {
      timedWaiter = null;
      headChanged.signalAll();
    } finally {
      heapLock.unlock();
    }
  }

  private TableControlEnvelope takeDue() throws InterruptedException {
    heapLock.lockInterruptibly();
    try {
      while (!closed) {
        TableControlEnvelope urgentHead = urgentHeap.peek();
        TableControlEnvelope normalHead = normalHeap.peek();
        if (urgentHead == null && normalHead == null) {
          headChanged.await();
          continue;
        }
        long now = clock.nanoTime();
        // Compare relative times so a deadline beyond the nanoTime wrap stays in the future.
        long urgentRemaining = remainingNanos(urgentHead, now);
        long normalRemaining = remainingNanos(normalHead, now);
        if (urgentRemaining <= 0 || normalRemaining <= 0) {
          IndexedEnvelopeHeap heap = heapFor(urgentRemaining <= 0);
          TableControlEnvelope due = heap.peek();
          heap.remove(due);
          due.setQueuedUrgent(false);
          if (due.compareAndSetMailboxState(QUEUED, RUNNING)) {
            return due;
          }
          continue;
        }
        if (timedWaiter != null) {
          headChanged.await();
        } else {
          Thread current = Thread.currentThread();
          timedWaiter = current;
          try {
            headChanged.awaitNanos(Math.min(urgentRemaining, normalRemaining));
          } finally {
            if (timedWaiter == current) {
              timedWaiter = null;
            }
          }
        }
      }
      return null;
    } finally {
      if (timedWaiter == null && (urgentHeap.peek() != null || normalHeap.peek() != null)) {
        headChanged.signal();
      }
      heapLock.unlock();
    }
  }

  private static long remainingNanos(TableControlEnvelope head, long now) {
    return head == null ? Long.MAX_VALUE : head.getNextDesiredNanos() - now;
  }

  private void runWorker(int slot) {
    liveWorkers.incrementAndGet();
    try {
      while (true) {
        try {
          TableControlEnvelope envelope = takeDue();
          if (envelope == null) {
            return;
          }
          reconcile(envelope);
        } catch (InterruptedException e) {
          // Close signals the condition. A controller's interrupt must not shrink the worker pool.
          LOG.debug("Mailbox worker interrupted", e);
        }
      }
    } catch (RuntimeException | Error failure) {
      LOG.error(
          "Mailbox worker {} terminated abnormally", Thread.currentThread().getName(), failure);
      throw failure;
    } finally {
      heapLock.lock();
      try {
        liveWorkers.decrementAndGet();
        if (!closed) {
          LOG.error("Replacing terminated mailbox worker {}", Thread.currentThread().getName());
          startWorker(slot);
        }
      } finally {
        heapLock.unlock();
      }
    }
  }

  private void reconcile(TableControlEnvelope envelope) {
    long delay = NO_SCHEDULE;
    boolean honorDirty = false;
    activeWorkers.incrementAndGet();
    try {
      if (envelope.isDetached()) {
        return;
      }
      totalReconciles.incrementAndGet();
      Either<ControlFailure, ReconcileResult> outcome = reconciler.invoke(envelope);
      if (outcome.isRight()) {
        ReconcileResult result = outcome.getRight();
        if (result.resetsFailures()) {
          envelope.setConsecutiveFailures(0);
        }
        delay = result.nextDelayNanos;
        honorDirty = true;
      } else {
        ControlFailure failure = outcome.getLeft();
        if (failure.isRecoverable()) {
          int attempt = recordTransientFailure(envelope);
          delay = retryDelay(attempt);
          long retryDelayMs = TimeUnit.NANOSECONDS.toMillis(delay);
          if ("reconcile-step".equals(failure.getCode()) || attempt >= 4) {
            LOG.warn(
                "Retrying reconcile for table {} in phase {} (attempt={}, retryDelayMs={}): {}",
                envelope.getTableId(),
                envelope.getPhase(),
                attempt,
                retryDelayMs,
                failure,
                failure.getCause());
          } else {
            LOG.debug(
                "Retrying reconcile for table {} in phase {} (attempt={}, retryDelayMs={}): {}",
                envelope.getTableId(),
                envelope.getPhase(),
                attempt,
                retryDelayMs,
                failure,
                failure.getCause());
          }
        } else {
          LOG.warn(
              "Reconcile failed for table {}: {}",
              envelope.getTableId(),
              failure,
              failure.getCause());
          honorDirty = true;
        }
      }
    } catch (TerminalState terminal) {
      heapLock.lock();
      try {
        if (!envelope.isDetached()) {
          detachUnderLock(envelope);
        }
      } finally {
        heapLock.unlock();
      }
    } catch (VirtualMachineError | ThreadDeath fatal) {
      honorDirty = true;
      throw fatal;
    } catch (RuntimeException | Error failure) {
      int attempt = recordTransientFailure(envelope);
      delay = retryDelay(attempt);
      LOG.warn(
          "Transient reconcile failure for table {} in phase {} (attempt={}, retryDelayMs={})",
          envelope.getTableId(),
          envelope.getPhase(),
          attempt,
          TimeUnit.NANOSECONDS.toMillis(delay),
          failure);
    } finally {
      activeWorkers.decrementAndGet();
      release(envelope, delay, honorDirty);
    }
  }

  private int recordTransientFailure(TableControlEnvelope envelope) {
    totalTransientFailures.incrementAndGet();
    int failures = envelope.getConsecutiveFailures();
    int attempt = failures == Integer.MAX_VALUE ? failures : failures + 1;
    envelope.setConsecutiveFailures(attempt);
    return attempt;
  }

  private long retryDelay(int attempt) {
    return backoff.delay(attempt - 1) + randomBelow.applyAsLong(RetryBackoff.MAX_JITTER_NANOS + 1);
  }

  private void release(TableControlEnvelope envelope, long delay, boolean honorDirty) {
    heapLock.lock();
    try {
      while (true) {
        int bits = envelope.mailboxState();
        if ((bits & DETACHED) != 0) {
          envelope.compareAndSetMailboxState(bits, DETACHED | IDLE);
          long tableId = envelope.getTableId();
          registry.remove(tableId);
          Replacement replacement = replacements.remove(tableId);
          if (replacement != null
              && !closed
              && !replacement.envelope.isDetached()
              && replacement.envelope.mailboxState() == IDLE
              && !registry.containsKey(tableId)) {
            registry.put(tableId, replacement.envelope);
            envelopeCount++;
            enqueue(replacement.envelope, IDLE, replacement.deadlineNanos);
          }
          return;
        }
        long nextDelay = honorDirty && (bits & DIRTY_WAKEUP) != 0 ? 0 : delay;
        if (nextDelay == NO_SCHEDULE) {
          if (envelope.compareAndSetMailboxState(bits, IDLE)) {
            return;
          }
        } else if (enqueue(envelope, bits, clock.nanoTime() + nextDelay)) {
          return;
        }
      }
    } finally {
      heapLock.unlock();
    }
  }

  public boolean isCurrentWorkerThread() {
    Thread current = Thread.currentThread();
    heapLock.lock();
    try {
      for (Thread worker : workers) {
        if (worker == current) {
          return true;
        }
      }
      return false;
    } finally {
      heapLock.unlock();
    }
  }

  public int envelopeCount() {
    return envelopeCount;
  }

  public int queuedCount() {
    heapLock.lock();
    try {
      return urgentHeap.size() + normalHeap.size();
    } finally {
      heapLock.unlock();
    }
  }

  public int activeWorkerCount() {
    return activeWorkers.get();
  }

  public int liveWorkerCount() {
    return liveWorkers.get();
  }

  public long totalReconcileCount() {
    return totalReconciles.get();
  }

  public long totalDirtyWakeups() {
    return totalDirtyWakeups.get();
  }

  public long totalTransientFailures() {
    return totalTransientFailures.get();
  }

  @Override
  public void close() {
    heapLock.lock();
    try {
      closed = true;
      urgentHeap.clear();
      normalHeap.clear();
      for (TableControlEnvelope envelope : registry.values()) {
        envelope.setQueuedUrgent(false);
        int bits;
        do {
          bits = envelope.mailboxState();
        } while (!envelope.compareAndSetMailboxState(bits, DETACHED | (bits & RUNNING)));
      }
      registry.clear();
      for (Replacement replacement : replacements.values()) {
        replacement.envelope.compareAndSetMailboxState(IDLE, DETACHED | IDLE);
      }
      replacements.clear();
      envelopeCount = 0;
      headChanged.signalAll();
    } finally {
      heapLock.unlock();
    }

    // A reconciler can request shutdown. Returning lets it finish and avoids workers joining
    // themselves or each other.
    for (Thread worker : workers) {
      if (worker == Thread.currentThread()) {
        return;
      }
    }

    try {
      if (!awaitWorkers(SHUTDOWN_GRACE_NANOS)) {
        interruptWorkers();
        if (!awaitWorkers(INTERRUPT_GRACE_NANOS)) {
          LOG.warn("Mailbox workers did not terminate after interruption");
        }
      }
    } catch (InterruptedException e) {
      interruptWorkers();
      Thread.currentThread().interrupt();
    }
  }

  private boolean awaitWorkers(long timeoutNanos) throws InterruptedException {
    long deadline = System.nanoTime() + timeoutNanos;
    for (Thread worker : workers) {
      long remaining = deadline - System.nanoTime();
      if (remaining > 0 && worker.isAlive()) {
        TimeUnit.NANOSECONDS.timedJoin(worker, remaining);
      }
      if (worker.isAlive()) {
        return false;
      }
    }
    return true;
  }

  private void interruptWorkers() {
    for (Thread worker : workers) {
      if (worker.isAlive()) {
        worker.interrupt();
      }
    }
  }

  /** Envelope-aware adapter for the existing parameterless control-plane controller contract. */
  @FunctionalInterface
  public interface Reconciler {
    Either<ControlFailure, ReconcileResult> invoke(TableControlEnvelope envelope);

    static Reconciler fromControllers(Function<TableControlEnvelope, Controller> controllers) {
      return envelope -> Either.right(ReconcileResult.of(controllers.apply(envelope).invoke()));
    }
  }

  /** Extends the shared transition result with an optional mailbox deadline. */
  public static final class ReconcileResult {
    private static final ReconcileResult ASYNC_PENDING =
        new ReconcileResult(TransitionResult.COMPLETED, NO_SCHEDULE, false);
    private static final ReconcileResult[] DEFAULTS =
        new ReconcileResult[TransitionResult.values().length];

    static {
      for (TransitionResult result : TransitionResult.values()) {
        DEFAULTS[result.ordinal()] =
            new ReconcileResult(
                result, result == TransitionResult.UNCOMPLETED ? 0 : NO_SCHEDULE, true);
      }
    }

    private final TransitionResult transition;
    private final long nextDelayNanos;

    private final boolean resetsFailures;

    private ReconcileResult(
        TransitionResult transition, long nextDelayNanos, boolean resetsFailures) {
      this.transition = Objects.requireNonNull(transition, "transition");
      this.nextDelayNanos = nextDelayNanos;
      this.resetsFailures = resetsFailures;
    }

    public static ReconcileResult of(TransitionResult transition) {
      return DEFAULTS[transition.ordinal()];
    }

    public static ReconcileResult after(TransitionResult transition, long delayNanos) {
      if (delayNanos < 0 || delayNanos > RetryBackoff.MAX_DELAY_NANOS) {
        throw new IllegalArgumentException("Invalid reconcile delay");
      }
      return new ReconcileResult(transition, delayNanos, true);
    }

    public static ReconcileResult asyncPending() {
      return ASYNC_PENDING;
    }

    public boolean resetsFailures() {
      return resetsFailures;
    }

    public TransitionResult transition() {
      return transition;
    }

    public long nextDelayNanos() {
      return nextDelayNanos;
    }
  }

  private static final class Replacement {
    private final TableControlEnvelope envelope;
    private final long deadlineNanos;

    private Replacement(TableControlEnvelope envelope, long deadlineNanos) {
      this.envelope = envelope;
      this.deadlineNanos = deadlineNanos;
    }
  }
}
