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
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.concurrent.AbstractExecutorService;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.Semaphore;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;

/** Isolated I/O pools and a bounded, dispatch-only timer for control-plane stages. */
public final class BoundedAsyncStagePools implements AutoCloseable {
  /**
   * Optional lifecycle hook for queued tasks drained prior to execution, e.g. on {@link
   * ExecutorService#shutdownNow()}.
   */
  public interface CancellableTask extends Runnable {
    void onCancel();
  }

  private static final Logger LOG = LoggerFactory.getLogger(BoundedAsyncStagePools.class);

  static final String EXTERNAL_POLLER_PREFIX = "ams-external-poller-";
  static final String TIMER_PREFIX = "ams-stage-timer-";
  static final String LOCAL_MAINTENANCE_PREFIX = "ams-local-maint-";
  static final String MAINTENANCE_EVAL_PREFIX = "ams-maint-eval-";

  public static final int DEFAULT_LOCAL_MAINTENANCE_THREADS = 10;
  public static final int DEFAULT_LOCAL_MAINTENANCE_QUEUE_CAPACITY = 256;
  public static final int DEFAULT_MAINTENANCE_EVAL_THREADS = 4;

  private final ThreadPoolExecutor evalPlanExecutor;
  private final ThreadPoolExecutor commitProbeExecutor;
  private final ThreadPoolExecutor asyncExternalPollerExecutor;
  private final ThreadPoolExecutor localMaintenancePool;
  private final ThreadPoolExecutor maintenanceEvalPool;
  private final ExecutorService localMaintenanceExecutor;
  private final ExecutorService maintenanceEvalExecutor;
  private final ScheduledThreadPoolExecutor sharedTimerScheduler;
  private final Semaphore timerSlots;
  private final Semaphore localMaintenanceSlots;
  private final Semaphore maintenanceEvalSlots;
  private final int localMaintenanceCapacity;
  private final int maintenanceEvalCapacity;
  private final AtomicLong evalPlanRejections = new AtomicLong();
  private final AtomicLong commitProbeRejections = new AtomicLong();
  private final AtomicLong externalPollerRejections = new AtomicLong();
  private final AtomicLong localMaintenanceRejections = new AtomicLong();
  private final AtomicLong maintenanceEvalRejections = new AtomicLong();
  private final AtomicLong timerRejections = new AtomicLong();
  private volatile Runnable localMaintenanceRejectionHook;
  private volatile Runnable maintenanceEvalRejectionHook;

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
        timerThreads,
        timerCapacity,
        DEFAULT_LOCAL_MAINTENANCE_THREADS,
        DEFAULT_LOCAL_MAINTENANCE_QUEUE_CAPACITY,
        DEFAULT_MAINTENANCE_EVAL_THREADS);
  }

  public BoundedAsyncStagePools(
      int evalPlanThreads,
      int commitProbeThreads,
      int externalPollerThreads,
      int queueCapacity,
      int timerThreads,
      int timerCapacity,
      int localMaintenanceThreads,
      int localMaintenanceQueueCapacity,
      int maintenanceEvalThreads) {
    this(
        evalPlanThreads,
        commitProbeThreads,
        externalPollerThreads,
        queueCapacity,
        timerCapacity,
        newValidatedTimer(
            evalPlanThreads,
            commitProbeThreads,
            externalPollerThreads,
            queueCapacity,
            timerThreads,
            timerCapacity,
            localMaintenanceThreads,
            localMaintenanceQueueCapacity,
            maintenanceEvalThreads),
        localMaintenanceThreads,
        localMaintenanceQueueCapacity,
        maintenanceEvalThreads);
  }

  BoundedAsyncStagePools(
      int evalPlanThreads,
      int commitProbeThreads,
      int externalPollerThreads,
      int queueCapacity,
      int timerCapacity,
      ScheduledThreadPoolExecutor timer) {
    this(
        evalPlanThreads,
        commitProbeThreads,
        externalPollerThreads,
        queueCapacity,
        timerCapacity,
        timer,
        DEFAULT_LOCAL_MAINTENANCE_THREADS,
        DEFAULT_LOCAL_MAINTENANCE_QUEUE_CAPACITY,
        DEFAULT_MAINTENANCE_EVAL_THREADS);
  }

  BoundedAsyncStagePools(
      int evalPlanThreads,
      int commitProbeThreads,
      int externalPollerThreads,
      int queueCapacity,
      int timerCapacity,
      ScheduledThreadPoolExecutor timer,
      int localMaintenanceThreads,
      int localMaintenanceQueueCapacity,
      int maintenanceEvalThreads) {
    validateDimensions(
        evalPlanThreads,
        commitProbeThreads,
        externalPollerThreads,
        queueCapacity,
        timerCapacity,
        localMaintenanceThreads,
        localMaintenanceQueueCapacity,
        maintenanceEvalThreads);
    Objects.requireNonNull(timer, "timer");
    localMaintenanceCapacity =
        Math.addExact(localMaintenanceThreads, localMaintenanceQueueCapacity);
    maintenanceEvalCapacity = Math.addExact(maintenanceEvalThreads, queueCapacity);

    evalPlanExecutor =
        newPool("ams-eval-plan-", evalPlanThreads, queueCapacity, evalPlanRejections, null);
    commitProbeExecutor =
        newPool(
            "ams-commit-probe-", commitProbeThreads, queueCapacity, commitProbeRejections, null);
    asyncExternalPollerExecutor =
        newPool(
            EXTERNAL_POLLER_PREFIX,
            externalPollerThreads,
            queueCapacity,
            externalPollerRejections,
            null);
    localMaintenancePool =
        newPool(
            LOCAL_MAINTENANCE_PREFIX,
            localMaintenanceThreads,
            localMaintenanceCapacity,
            localMaintenanceRejections,
            () -> localMaintenanceRejectionHook);
    maintenanceEvalPool =
        newPool(
            MAINTENANCE_EVAL_PREFIX,
            maintenanceEvalThreads,
            maintenanceEvalCapacity,
            maintenanceEvalRejections,
            () -> maintenanceEvalRejectionHook);
    localMaintenanceSlots = new Semaphore(localMaintenanceCapacity);
    maintenanceEvalSlots = new Semaphore(maintenanceEvalCapacity);
    localMaintenanceExecutor =
        new GuardedExecutorService(
            localMaintenancePool,
            localMaintenanceSlots,
            localMaintenanceRejections,
            () -> localMaintenanceRejectionHook);
    maintenanceEvalExecutor =
        new GuardedExecutorService(
            maintenanceEvalPool,
            maintenanceEvalSlots,
            maintenanceEvalRejections,
            () -> maintenanceEvalRejectionHook);
    timerSlots = new Semaphore(timerCapacity);
    sharedTimerScheduler = timer;
    timer.setRejectedExecutionHandler((task, executor) -> reject(timerRejections, null));
    timer.setRemoveOnCancelPolicy(true);
    timer.setExecuteExistingDelayedTasksAfterShutdownPolicy(false);
  }

  private static ScheduledThreadPoolExecutor newValidatedTimer(
      int evalPlanThreads,
      int commitProbeThreads,
      int externalPollerThreads,
      int queueCapacity,
      int timerThreads,
      int timerCapacity,
      int localMaintenanceThreads,
      int localMaintenanceQueueCapacity,
      int maintenanceEvalThreads) {
    validateDimensions(
        evalPlanThreads,
        commitProbeThreads,
        externalPollerThreads,
        queueCapacity,
        timerCapacity,
        localMaintenanceThreads,
        localMaintenanceQueueCapacity,
        maintenanceEvalThreads);
    return newTimer(timerThreads);
  }

  private static void validateDimensions(
      int evalPlanThreads,
      int commitProbeThreads,
      int externalPollerThreads,
      int queueCapacity,
      int timerCapacity,
      int localMaintenanceThreads,
      int localMaintenanceQueueCapacity,
      int maintenanceEvalThreads) {
    requirePositive(evalPlanThreads, "evalPlanThreads");
    requirePositive(commitProbeThreads, "commitProbeThreads");
    requirePositive(externalPollerThreads, "externalPollerThreads");
    requirePositive(queueCapacity, "queueCapacity");
    requirePositive(timerCapacity, "timerCapacity");
    requirePositive(localMaintenanceThreads, "localMaintenanceThreads");
    requirePositive(localMaintenanceQueueCapacity, "localMaintenanceQueueCapacity");
    requirePositive(maintenanceEvalThreads, "maintenanceEvalThreads");
    Math.addExact(localMaintenanceThreads, localMaintenanceQueueCapacity);
    Math.addExact(maintenanceEvalThreads, queueCapacity);
  }

  private static void requirePositive(int value, String name) {
    if (value <= 0) {
      throw new IllegalArgumentException(name + " must be positive, got: " + value);
    }
  }

  private static ScheduledThreadPoolExecutor newTimer(int threads) {
    if (threads < 1 || threads > 2) {
      throw new IllegalArgumentException("timerThreads must be one or two");
    }
    return new ScheduledThreadPoolExecutor(threads, daemonFactory(TIMER_PREFIX));
  }

  private static ThreadPoolExecutor newPool(
      String prefix,
      int threads,
      int capacity,
      AtomicLong rejections,
      @Nullable Supplier<Runnable> rejectionHook) {
    return new ThreadPoolExecutor(
        threads,
        threads,
        0,
        TimeUnit.NANOSECONDS,
        new ArrayBlockingQueue<>(capacity),
        daemonFactory(prefix),
        (task, executor) -> reject(rejections, rejectionHook == null ? null : rejectionHook.get()));
  }

  private static ThreadFactory daemonFactory(String prefix) {
    return new ThreadFactoryBuilder().setDaemon(true).setNameFormat(prefix + "%d").build();
  }

  private static void recordRejection(AtomicLong counter, @Nullable Runnable hook) {
    counter.incrementAndGet();
    if (hook != null) {
      try {
        hook.run();
      } catch (RuntimeException e) {
        LOG.warn("Control-plane stage rejection hook failed", e);
      }
    }
  }

  private static void reject(AtomicLong counter, @Nullable Runnable hook) {
    recordRejection(counter, hook);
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

  /** Returns the bounded executor isolating local AMS maintenance execution. */
  public ExecutorService localMaintenanceExecutor() {
    return localMaintenanceExecutor;
  }

  /** Returns the bounded executor isolating storage-heavy maintenance evaluations. */
  public ExecutorService maintenanceEvalExecutor() {
    return maintenanceEvalExecutor;
  }

  /**
   * Reserves capacity for one local maintenance execution prior to persisting an {@code
   * ActionLane}.
   *
   * @return a release/execution token if capacity is available, or {@code null} when saturated or
   *     shut down.
   */
  @Nullable
  public LocalMaintenanceSlot tryReserveLocalMaintenanceSlot() {
    SlotReservation reservation =
        tryReserve(
            localMaintenanceSlots,
            localMaintenancePool,
            localMaintenanceRejections,
            () -> localMaintenanceRejectionHook);
    return reservation == null ? null : new LocalMaintenanceSlot(reservation);
  }

  /**
   * Reserves capacity for one maintenance evaluation task in {@link #maintenanceEvalExecutor()}.
   *
   * @return a release/execution token if capacity is available, or {@code null} when saturated or
   *     shut down.
   */
  @Nullable
  public MaintenanceEvalSlot tryReserveMaintenanceEvalSlot() {
    SlotReservation reservation =
        tryReserve(
            maintenanceEvalSlots,
            maintenanceEvalPool,
            maintenanceEvalRejections,
            () -> maintenanceEvalRejectionHook);
    return reservation == null ? null : new MaintenanceEvalSlot(reservation);
  }

  @Nullable
  private static SlotReservation tryReserve(
      Semaphore slots,
      ThreadPoolExecutor pool,
      AtomicLong rejections,
      Supplier<Runnable> rejectionHook) {
    if (!tryAcquirePermit(slots, pool, rejections, rejectionHook)) {
      return null;
    }
    return new SlotReservation(slots, pool);
  }

  private static boolean tryAcquirePermit(
      Semaphore slots,
      ThreadPoolExecutor pool,
      AtomicLong rejections,
      Supplier<Runnable> rejectionHook) {
    if (pool.isShutdown() || !slots.tryAcquire()) {
      recordRejection(rejections, rejectionHook.get());
      return false;
    }
    if (pool.isShutdown()) {
      slots.release();
      recordRejection(rejections, rejectionHook.get());
      return false;
    }
    return true;
  }

  private static void executeWithPermitRelease(
      ThreadPoolExecutor pool, Semaphore slots, Runnable command) {
    PermitTask task = new PermitTask(command, slots);
    try {
      pool.execute(task);
    } catch (Throwable failure) {
      task.releaseOnce();
      throw failure;
    }
  }

  private static void cancelAndReleaseNotStarted(List<Runnable> notStarted) {
    for (Runnable task : notStarted) {
      if (task instanceof PermitTask) {
        ((PermitTask) task).cancelAndRelease();
      } else if (task instanceof Future<?>) {
        ((Future<?>) task).cancel(false);
      }
    }
  }

  /** Installs an optional backpressure callback invoked whenever local maintenance rejects. */
  public void setLocalMaintenanceRejectionHook(@Nullable Runnable hook) {
    this.localMaintenanceRejectionHook = hook;
  }

  /** Installs an optional backpressure callback invoked whenever maintenance evaluation rejects. */
  public void setMaintenanceEvalRejectionHook(@Nullable Runnable hook) {
    this.maintenanceEvalRejectionHook = hook;
  }

  /**
   * Reserves capacity for one pending timer across repeated dispatches. Callers must close the slot
   * when their work completes. Timer callbacks may only dispatch non-blocking work.
   */
  public TimerSlot reserveTimerSlot() {
    if (sharedTimerScheduler.isShutdown() || !timerSlots.tryAcquire()) {
      reject(timerRejections, null);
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

  public int localMaintenanceQueueDepth() {
    return localMaintenancePool.getQueue().size();
  }

  public int localMaintenanceCapacity() {
    return localMaintenanceCapacity;
  }

  public int localMaintenanceAvailableSlots() {
    return localMaintenanceSlots.availablePermits();
  }

  public long localMaintenanceRejectionCount() {
    return localMaintenanceRejections.get();
  }

  public int maintenanceEvalQueueDepth() {
    return maintenanceEvalPool.getQueue().size();
  }

  public int maintenanceEvalCapacity() {
    return maintenanceEvalCapacity;
  }

  public int maintenanceEvalAvailableSlots() {
    return maintenanceEvalSlots.availablePermits();
  }

  public long maintenanceEvalRejectionCount() {
    return maintenanceEvalRejections.get();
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
            asyncExternalPollerExecutor,
            localMaintenanceExecutor,
            maintenanceEvalExecutor);
    executors.forEach(ExecutorService::shutdown);
    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
    try {
      for (ExecutorService executor : executors) {
        if (!executor.awaitTermination(
            Math.max(0, deadline - System.nanoTime()), TimeUnit.NANOSECONDS)) {
          cancelAndReleaseNotStarted(executor.shutdownNow());
        }
      }
    } catch (InterruptedException e) {
      executors.forEach(executor -> cancelAndReleaseNotStarted(executor.shutdownNow()));
      Thread.currentThread().interrupt();
    }
  }

  /**
   * Pre-persistence capacity reservation for one local AMS maintenance execution. Callers may
   * submit guaranteed-admissible work via {@link #execute(Runnable)} or release the permit via
   * {@link #close()} if persistence or admission is aborted prior to submission.
   */
  public static final class LocalMaintenanceSlot implements Executor, AutoCloseable {
    private final SlotReservation reservation;

    private LocalMaintenanceSlot(SlotReservation reservation) {
      this.reservation = reservation;
    }

    /** Submits guaranteed-admissible work using this reserved capacity slot. */
    @Override
    public void execute(Runnable command) {
      reservation.execute(command);
    }

    /** Returns {@code true} if this reservation has not yet been submitted or released. */
    public boolean isReserved() {
      return reservation.isReserved();
    }

    /** Idempotently releases the reservation if work has not yet been submitted. */
    @Override
    public void close() {
      reservation.releaseIfReserved();
    }
  }

  /**
   * Pre-execution capacity reservation for one maintenance evaluation task. Callers may submit
   * guaranteed-admissible work via {@link #execute(Runnable)} or release the permit via {@link
   * #close()} if evaluation is aborted prior to submission.
   */
  public static final class MaintenanceEvalSlot implements Executor, AutoCloseable {
    private final SlotReservation reservation;

    private MaintenanceEvalSlot(SlotReservation reservation) {
      this.reservation = reservation;
    }

    /** Submits guaranteed-admissible work using this reserved capacity slot. */
    @Override
    public void execute(Runnable command) {
      reservation.execute(command);
    }

    /** Returns {@code true} if this reservation has not yet been submitted or released. */
    public boolean isReserved() {
      return reservation.isReserved();
    }

    /** Idempotently releases the reservation if work has not yet been submitted. */
    @Override
    public void close() {
      reservation.releaseIfReserved();
    }
  }

  private static final class SlotReservation {
    private enum State {
      RESERVED,
      SUBMITTED,
      RELEASED
    }

    private final Semaphore slots;
    private final ThreadPoolExecutor pool;
    private final AtomicReference<State> state = new AtomicReference<>(State.RESERVED);

    private SlotReservation(Semaphore slots, ThreadPoolExecutor pool) {
      this.slots = slots;
      this.pool = pool;
    }

    private void execute(Runnable command) {
      Objects.requireNonNull(command, "command");
      if (!state.compareAndSet(State.RESERVED, State.SUBMITTED)) {
        throw new IllegalStateException(
            "Stage capacity slot has already been " + state.get().name().toLowerCase(Locale.ROOT));
      }
      executeWithPermitRelease(pool, slots, command);
    }

    private boolean isReserved() {
      return state.get() == State.RESERVED;
    }

    private void releaseIfReserved() {
      if (state.compareAndSet(State.RESERVED, State.RELEASED)) {
        slots.release();
      }
    }
  }

  private static final class GuardedExecutorService extends AbstractExecutorService {
    private final ThreadPoolExecutor delegate;
    private final Semaphore slots;
    private final AtomicLong rejections;
    private final Supplier<Runnable> rejectionHook;

    private GuardedExecutorService(
        ThreadPoolExecutor delegate,
        Semaphore slots,
        AtomicLong rejections,
        Supplier<Runnable> rejectionHook) {
      this.delegate = delegate;
      this.slots = slots;
      this.rejections = rejections;
      this.rejectionHook = rejectionHook;
    }

    @Override
    public void execute(Runnable command) {
      Objects.requireNonNull(command, "command");
      if (!tryAcquirePermit(slots, delegate, rejections, rejectionHook)) {
        throw new RejectedExecutionException("Control-plane stage is saturated or closed");
      }
      executeWithPermitRelease(delegate, slots, command);
    }

    @Override
    public void shutdown() {
      delegate.shutdown();
    }

    @Override
    public List<Runnable> shutdownNow() {
      List<Runnable> notStarted = delegate.shutdownNow();
      cancelAndReleaseNotStarted(notStarted);
      List<Runnable> unwrapped = new ArrayList<>(notStarted.size());
      for (Runnable task : notStarted) {
        unwrapped.add(task instanceof PermitTask ? ((PermitTask) task).command : task);
      }
      return unwrapped;
    }

    @Override
    public boolean isShutdown() {
      return delegate.isShutdown();
    }

    @Override
    public boolean isTerminated() {
      return delegate.isTerminated();
    }

    @Override
    public boolean awaitTermination(long timeout, TimeUnit unit) throws InterruptedException {
      return delegate.awaitTermination(timeout, unit);
    }
  }

  private static final class PermitTask implements Runnable {
    private final Runnable command;
    private final Semaphore slots;
    private final AtomicBoolean released = new AtomicBoolean();

    private PermitTask(Runnable command, Semaphore slots) {
      this.command = command;
      this.slots = slots;
    }

    @Override
    public void run() {
      try {
        command.run();
      } finally {
        releaseOnce();
      }
    }

    private void cancelAndRelease() {
      try {
        if (command instanceof Future<?>) {
          ((Future<?>) command).cancel(false);
        }
        if (command instanceof CancellableTask) {
          try {
            ((CancellableTask) command).onCancel();
          } catch (RuntimeException failure) {
            LOG.warn("Control-plane stage task cancellation callback failed", failure);
          }
        }
      } finally {
        releaseOnce();
      }
    }

    private void releaseOnce() {
      if (released.compareAndSet(false, true)) {
        slots.release();
      }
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
