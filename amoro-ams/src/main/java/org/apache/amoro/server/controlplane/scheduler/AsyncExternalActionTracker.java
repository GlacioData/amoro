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

import org.apache.amoro.process.ExecuteEngine;
import org.apache.amoro.process.ProcessEvent;
import org.apache.amoro.process.ProcessStatus;
import org.apache.amoro.process.ProcessStatusInfo;
import org.apache.amoro.process.TableProcess;
import org.apache.amoro.process.TableProcessStore;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.HashMap;
import java.util.Iterator;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/** Owns local asynchronous submission and observation of external table processes. */
public final class AsyncExternalActionTracker implements AutoCloseable {
  private static final Logger LOG = LoggerFactory.getLogger(AsyncExternalActionTracker.class);
  private static final String TRACK_URI = "trackUri";
  private static final long DISPATCH_RETRY_NANOS = TimeUnit.MILLISECONDS.toNanos(250);

  private final BoundedAsyncStagePools pools;
  private final long pollIntervalNanos;
  private final long unknownGraceNanos;
  private final NanoClock clock;
  private final RetryBackoff backoff;
  private final Map<ProcessKey, Handle> handles = new HashMap<>();
  private boolean closed;
  private int trackedCount;

  public AsyncExternalActionTracker(BoundedAsyncStagePools pools) {
    this(pools, 5_000, 600_000, System::nanoTime, RetryBackoff.DEFAULT);
  }

  public AsyncExternalActionTracker(
      BoundedAsyncStagePools pools,
      long pollIntervalMs,
      long unknownGraceTimeoutMs,
      NanoClock clock,
      long[] backoffMillis) {
    this(
        pools,
        pollIntervalMs,
        unknownGraceTimeoutMs,
        clock,
        new RetryBackoff(backoffMillis, TimeUnit.MILLISECONDS));
  }

  private AsyncExternalActionTracker(
      BoundedAsyncStagePools pools,
      long pollIntervalMs,
      long unknownGraceTimeoutMs,
      NanoClock clock,
      RetryBackoff backoff) {
    this.pools = Objects.requireNonNull(pools, "pools");
    this.clock = Objects.requireNonNull(clock, "clock");
    this.pollIntervalNanos = checkedNanos(pollIntervalMs);
    this.unknownGraceNanos = checkedNanos(unknownGraceTimeoutMs);
    this.backoff = backoff;
  }

  private static long checkedNanos(long millis) {
    long nanos = TimeUnit.MILLISECONDS.toNanos(millis);
    if (nanos <= 0 || nanos > RetryBackoff.MAX_DELAY_NANOS) {
      throw new IllegalArgumentException("Invalid polling duration: " + millis + " ms");
    }
    return nanos;
  }

  /** Starts the process asynchronously, or resumes observation if its identifier is persisted. */
  public boolean trackAndSubmit(
      long tableId,
      long processId,
      TableProcess process,
      TableProcessStore store,
      ExecuteEngine engine,
      CompletionCallback onTerminal) {
    return track(tableId, processId, process, store, engine, onTerminal, null);
  }

  /** Adopts a durable external identifier without issuing a new engine submission. */
  public boolean adoptRecovered(
      long tableId,
      long processId,
      TableProcess process,
      TableProcessStore store,
      ExecuteEngine engine,
      CompletionCallback onTerminal) {
    String identifier = store.getExternalProcessIdentifier();
    if (!isPresent(identifier)) {
      return false;
    }
    return track(tableId, processId, process, store, engine, onTerminal, identifier);
  }

  private boolean track(
      long tableId,
      long processId,
      TableProcess process,
      TableProcessStore store,
      ExecuteEngine engine,
      CompletionCallback onTerminal,
      String identifier) {
    Objects.requireNonNull(process, "process");
    Objects.requireNonNull(store, "store");
    Objects.requireNonNull(engine, "engine");
    Objects.requireNonNull(onTerminal, "onTerminal");
    ProcessKey key = new ProcessKey(tableId, processId);
    synchronized (handles) {
      if (closed || handles.containsKey(key)) {
        return false;
      }
      Handle handle = new Handle(key, process, store, engine, onTerminal, identifier);
      handles.put(key, handle);
      trackedCount++;
      try {
        handle.timer.schedule(handle.trigger, identifier == null ? 0 : pollIntervalNanos);
        return true;
      } catch (RejectedExecutionException e) {
        retire(handle);
        throw e;
      }
    }
  }

  public int trackedCount() {
    synchronized (handles) {
      return trackedCount;
    }
  }

  public boolean isClosed() {
    synchronized (handles) {
      return closed;
    }
  }

  public boolean isTracked(long tableId, long processId) {
    return findActive(tableId, processId) != null;
  }

  /** Requests an early poll. A queued or in-flight probe absorbs concurrent nudges. */
  public boolean nudge(long tableId, long processId) {
    Handle handle = findActive(tableId, processId);
    return handle != null && handle.nudge();
  }

  /**
   * Accepts an explicit cancellation request. The poller serializes the engine cancellation and
   * durable state transition with submission and status probes.
   */
  public boolean cancelProcess(long tableId, long processId, String reason) {
    Handle handle = findActive(tableId, processId);
    if (handle == null) {
      return false;
    }
    return handle.requestCancel(Objects.requireNonNull(reason, "reason"));
  }

  private Handle findActive(long tableId, long processId) {
    synchronized (handles) {
      Handle handle = handles.get(new ProcessKey(tableId, processId));
      return handle != null && handle.active ? handle : null;
    }
  }

  /** Removes local timers and tracking without changing the external job or its stored status. */
  public void detachTableWithoutCancel(long tableId) {
    synchronized (handles) {
      Iterator<Handle> iterator = handles.values().iterator();
      while (iterator.hasNext()) {
        Handle handle = iterator.next();
        if (handle.key.tableId == tableId) {
          deactivate(handle);
          // Reserve the key until any already dispatched engine operation has left the worker.
          if (!handle.polling.get()) {
            iterator.remove();
          }
        }
      }
    }
  }

  @Override
  public void close() {
    synchronized (handles) {
      closed = true;
      handles.values().forEach(this::deactivate);
      handles.clear();
    }
  }

  private void deactivate(Handle handle) {
    if (handle.active) {
      handle.active = false;
      handle.timer.close();
      trackedCount--;
    }
  }

  private boolean retire(Handle handle) {
    synchronized (handles) {
      boolean wasActive = handle.active;
      deactivate(handle);
      handles.remove(handle.key, handle);
      return wasActive;
    }
  }

  private void scheduleNext(Handle handle, long delayNanos) {
    try {
      handle.timer.schedule(handle.trigger, delayNanos);
    } catch (RejectedExecutionException e) {
      LOG.debug("Timer closed while tracking external process {}", handle.key.processId, e);
      retire(handle);
    }
  }

  private void dispatch(Handle handle) {
    synchronized (handle) {
      if (!handle.active || !handle.polling.compareAndSet(false, true)) {
        return;
      }
    }

    try {
      pools.asyncExternalPollerExecutor().execute(handle);
    } catch (RejectedExecutionException e) {
      synchronized (handle) {
        handle.polling.set(false);
        if (!handle.active || pools.asyncExternalPollerExecutor().isShutdown()) {
          retire(handle);
        } else {
          scheduleNext(handle, Math.min(pollIntervalNanos, DISPATCH_RETRY_NANOS));
        }
      }
    }
  }

  private long step(Handle handle) {
    ProcessStatus storedStatus = handle.store.getStatus();
    if (shouldRetire(storedStatus)) {
      retire(handle);
      return pollIntervalNanos;
    }
    if (handle.completion != null) {
      return persistCompletion(handle);
    }
    if (handle.externalId == null
        && storedStatus != ProcessStatus.PENDING
        && storedStatus != ProcessStatus.UNKNOWN) {
      handle.externalId = handle.store.getExternalProcessIdentifier();
      if (!isPresent(handle.externalId)) {
        handle.externalId = null;
      }
    }
    if (!handle.active) {
      return pollIntervalNanos;
    }
    if (handle.cancelReason != null) {
      return cancel(handle);
    }
    if (handle.externalId == null
        && (storedStatus == ProcessStatus.SUBMITTED || storedStatus == ProcessStatus.RUNNING)) {
      return complete(
          handle, ProcessStatus.FAILED, "Missing persisted external process identifier");
    }
    if (handle.externalId == null
        || handle.persistSubmission
        || storedStatus == ProcessStatus.UNKNOWN
        || storedStatus == ProcessStatus.PENDING) {
      return submit(handle);
    }
    return poll(handle);
  }

  private long submit(Handle handle) {
    if (handle.externalId == null) {
      try {
        handle.externalId = handle.engine.submitTableProcess(handle.process);
        if (!isPresent(handle.externalId)) {
          handle.externalId = null;
          throw new IllegalStateException("Engine returned an empty process identifier");
        }
        handle.persistSubmission = true;
      } catch (RuntimeException e) {
        LOG.warn("Submission of external process {} failed", handle.key.processId, e);
        return complete(handle, ProcessStatus.FAILED, "External submission failed: " + e);
      }
    }
    // A submission that has entered the engine still publishes its identifier if detached while
    // in flight. A subsequent owner needs the durable identifier to adopt the external job.
    if (handle.transition(
        ProcessStatus.SUBMITTED,
        ProcessEvent.SUBMIT_REQUESTED,
        "Process submitted.",
        handle.process.getSummary())) {
      handle.persistSubmission = false;
    }
    return pollIntervalNanos;
  }

  private long poll(Handle handle) {
    ProcessStatusInfo info;
    try {
      info = handle.engine.getStatusInfo(handle.externalId);
    } catch (RuntimeException e) {
      return unknown(handle, e.toString());
    }
    if (!handle.active) {
      return pollIntervalNanos;
    }
    if (info == null) {
      return unknown(handle, "Engine returned no status");
    }
    if (isPresent(info.getTrackUri())) {
      handle.trackUri = info.getTrackUri();
    }
    if (info.getStatus() == ProcessStatus.UNKNOWN) {
      return unknown(handle, info.getMessage());
    }
    handle.unknownStep = 0;
    if (isTerminal(info.getStatus())) {
      return complete(handle, info.getStatus(), info.getMessage());
    }
    ProcessStatus storedStatus = handle.store.getStatus();
    if (info.getStatus() == ProcessStatus.RUNNING
        && storedStatus != ProcessStatus.RUNNING
        && storedStatus != ProcessStatus.CANCELING
        && handle.active) {
      handle.transition(
          ProcessStatus.RUNNING,
          ProcessEvent.SUBMIT_REQUESTED,
          "Process is running.",
          handle.process.getSummary());
    }
    return pollIntervalNanos;
  }

  private long unknown(Handle handle, String reason) {
    if (!handle.active) {
      return pollIntervalNanos;
    }
    long now = clock.nanoTime();
    if (handle.unknownStep == 0) {
      handle.unknownSinceNanos = now;
    }
    long remaining = unknownGraceNanos - (now - handle.unknownSinceNanos);
    if (remaining > 0) {
      long delay = backoff.delay(handle.unknownStep);
      handle.unknownStep = backoff.advance(handle.unknownStep);
      return Math.min(delay, remaining);
    }
    String cancellation;
    try {
      cancellation =
          String.valueOf(handle.engine.tryCancelTableProcess(handle.process, handle.externalId));
    } catch (RuntimeException e) {
      cancellation = e.toString();
    }
    return complete(
        handle,
        ProcessStatus.FAILED,
        "External process "
            + handle.externalId
            + " remained UNKNOWN for "
            + TimeUnit.NANOSECONDS.toMillis(unknownGraceNanos)
            + " ms. Last observation: "
            + reason
            + ". Cancel attempt: "
            + cancellation);
  }

  private long cancel(Handle handle) {
    handle.cancelStarted = true;
    if (handle.externalId == null) {
      return complete(handle, ProcessStatus.CANCELED, handle.cancelReason);
    }
    ProcessStatus status = handle.engine.tryCancelTableProcess(handle.process, handle.externalId);
    if (status == ProcessStatus.CANCELING || status == ProcessStatus.CANCELED) {
      // The existing store accepts CANCELED for an accepted AMS cancel request.
      return complete(handle, ProcessStatus.CANCELED, handle.cancelReason);
    }
    if (isTerminal(status)) {
      return complete(handle, status, handle.cancelReason);
    }
    // An unacknowledged cancellation can race with normal engine completion.
    return handle.active ? poll(handle) : pollIntervalNanos;
  }

  private long complete(Handle handle, ProcessStatus status, String message) {
    if (handle.active) {
      handle.completion = ProcessStatusInfo.of(status, message);
      return persistCompletion(handle);
    }
    return pollIntervalNanos;
  }

  private long persistCompletion(Handle handle) {
    ProcessStatus status = handle.completion.getStatus();
    String message = handle.completion.getMessage();
    ProcessEvent event;
    switch (status) {
      case SUCCESS:
        event = ProcessEvent.COMPLETE_SUCCESS;
        break;
      case FAILED:
        event =
            handle.externalId == null && handle.store.getStatus() == ProcessStatus.UNKNOWN
                ? ProcessEvent.SUBMIT_REQUESTED
                : ProcessEvent.COMPLETE_FAILED;
        break;
      case CANCELED:
        event = ProcessEvent.CANCEL_REQUESTED;
        break;
      case CLOSED:
      case KILLED:
        // The persistence contract uses KILLED for engine-side termination.
        status = ProcessStatus.KILLED;
        event = ProcessEvent.KILL_REQUESTED;
        break;
      default:
        throw new IllegalStateException("Unexpected terminal status " + status);
    }

    if (!handle.active) {
      return pollIntervalNanos;
    }
    if (handle.transition(status, event, message, handle.terminalSummary())) {
      if (retire(handle)) {
        notifyCompletion(handle, status);
      }
    } else if (shouldRetire(handle.store.getStatus())) {
      retire(handle);
    }
    return pollIntervalNanos;
  }

  private void notifyCompletion(Handle handle, ProcessStatus status) {
    try {
      handle.process.afterComplete(status);
    } catch (RuntimeException e) {
      LOG.error("Completion hook failed for external process {}", handle.key.processId, e);
    }
    try {
      handle.onTerminal.onTerminal(handle.key.tableId, handle.key.processId, status);
    } catch (RuntimeException e) {
      LOG.error("Terminal callback failed for external process {}", handle.key.processId, e);
    }
  }

  private static boolean shouldRetire(ProcessStatus storedStatus) {
    return storedStatus == ProcessStatus.CANCELING || isTerminal(storedStatus);
  }

  private static boolean isTerminal(ProcessStatus status) {
    return status == ProcessStatus.SUCCESS
        || status == ProcessStatus.FAILED
        || status == ProcessStatus.CANCELED
        || status == ProcessStatus.KILLED
        || status == ProcessStatus.CLOSED;
  }

  private static boolean isPresent(String identifier) {
    return identifier != null && !identifier.isEmpty();
  }

  /** Called once after this tracker successfully persists a terminal transition. */
  @FunctionalInterface
  public interface CompletionCallback {
    void onTerminal(long tableId, long processId, ProcessStatus status);
  }

  private final class Handle implements Runnable {
    private final ProcessKey key;
    private final TableProcess process;
    private final TableProcessStore store;
    private final ExecuteEngine engine;
    private final CompletionCallback onTerminal;
    private final BoundedAsyncStagePools.TimerSlot timer;
    private final AtomicBoolean polling = new AtomicBoolean();
    private final Runnable trigger = () -> dispatch(this);

    private volatile boolean active = true;
    private volatile String cancelReason;
    private boolean cancelStarted;
    // These fields belong exclusively to the single-flight poller.
    private String externalId;
    private boolean persistSubmission;
    private String trackUri;
    private long unknownSinceNanos;
    private short unknownStep;
    private ProcessStatusInfo completion;

    private Handle(
        ProcessKey key,
        TableProcess process,
        TableProcessStore store,
        ExecuteEngine engine,
        CompletionCallback onTerminal,
        String externalId) {
      this.key = key;
      this.process = process;
      this.store = store;
      this.engine = engine;
      this.onTerminal = onTerminal;
      this.externalId = externalId;
      this.timer = pools.reserveTimerSlot();
    }

    private synchronized boolean requestCancel(String reason) {
      if (!active) {
        return false;
      }
      cancelReason = reason;
      return nudge();
    }

    private synchronized boolean nudge() {
      if (!active) {
        return false;
      }
      if (!polling.get()) {
        scheduleNext(this, 0);
      }
      return true;
    }

    private synchronized void finishStep(long delayNanos) {
      polling.set(false);
      if (active) {
        scheduleNext(this, cancelReason != null && !cancelStarted ? 0 : delayNanos);
      } else {
        retire(this);
      }
    }

    @Override
    public void run() {
      long delay = pollIntervalNanos;
      try {
        if (active) {
          delay = step(this);
        }
      } catch (RuntimeException e) {
        LOG.warn("External process {} could not advance", key.processId, e);
      } finally {
        finishStep(delay);
      }
    }

    private boolean transition(
        ProcessStatus status, ProcessEvent event, String message, Map<String, String> summary) {
      return store.tryTransitState(
          status, event, externalId, message, process.getProcessParameters(), summary);
    }

    private Map<String, String> terminalSummary() {
      Map<String, String> summary = new HashMap<>();
      Map<String, String> persisted = store.getSummary();
      if (persisted != null) {
        summary.putAll(persisted);
      }
      Map<String, String> processSummary = process.getSummary();
      if (processSummary != null) {
        summary.putAll(processSummary);
      }
      if (isPresent(trackUri)) {
        summary.put(TRACK_URI, trackUri);
      } else if (!isPresent(summary.get(TRACK_URI))
          && persisted != null
          && isPresent(persisted.get(TRACK_URI))) {
        summary.put(TRACK_URI, persisted.get(TRACK_URI));
      }
      return summary;
    }
  }

  private static final class ProcessKey {
    private final long tableId;
    private final long processId;

    private ProcessKey(long tableId, long processId) {
      this.tableId = tableId;
      this.processId = processId;
    }

    @Override
    public int hashCode() {
      return 31 * Long.hashCode(tableId) + Long.hashCode(processId);
    }

    @Override
    public boolean equals(Object other) {
      if (!(other instanceof ProcessKey)) {
        return false;
      }
      ProcessKey key = (ProcessKey) other;
      return tableId == key.tableId && processId == key.processId;
    }
  }
}
