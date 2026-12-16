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

import static org.apache.amoro.server.controlplane.persistence.ProcessRecoveryEvidence.CANCELING;
import static org.apache.amoro.server.controlplane.persistence.ProcessRecoveryEvidence.DISPATCHING;
import static org.apache.amoro.server.controlplane.persistence.ProcessRecoveryEvidence.NONE;
import static org.apache.amoro.server.controlplane.persistence.ProcessRecoveryEvidence.PREPARED;
import static org.apache.amoro.server.controlplane.persistence.ProcessRecoveryEvidence.TRACKING;
import static org.apache.amoro.server.controlplane.persistence.ProcessRecoveryEvidence.UNKNOWN_SUBMIT_HOLD;

import org.apache.amoro.Action;
import org.apache.amoro.controlplane.spi.CleanupTimestampField;
import org.apache.amoro.controlplane.spi.ExternalAsyncJobSpec;
import org.apache.amoro.process.ExecuteEngine;
import org.apache.amoro.process.ExternalProcessIds;
import org.apache.amoro.process.ProcessEvent;
import org.apache.amoro.process.ProcessStatus;
import org.apache.amoro.process.ProcessStatusInfo;
import org.apache.amoro.process.RemoteSubmitRejectedBeforeDispatchException;
import org.apache.amoro.process.SubmitProbeResult;
import org.apache.amoro.process.SubmitRecoveryCapability;
import org.apache.amoro.process.TableProcess;
import org.apache.amoro.process.TableProcessStore;
import org.apache.amoro.server.controlplane.persistence.ProcessRecoveryEvidence;
import org.apache.amoro.server.controlplane.reconcile.LifecycleCheckpoint;
import org.apache.amoro.server.controlplane.reconcile.LifecycleMetrics;
import org.apache.amoro.server.process.TableProcessMeta;
import org.apache.amoro.shade.jackson2.com.fasterxml.jackson.annotation.JsonFormat;
import org.apache.amoro.utils.JacksonUtil;
import org.apache.commons.lang3.exception.ExceptionUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Function;
import java.util.function.LongSupplier;

/** Owns local asynchronous submission and observation of external table processes. */
public final class AsyncExternalActionTracker implements AutoCloseable {
  public static final String CLEANUP_TIMESTAMP_FIELD_PARAM = "amoro.cleanup.timestamp.field";
  public static final String CLEANUP_TIMESTAMP_OVERRIDE_PARAM =
      "amoro.cleanup.timestamp.override.millis";
  // The existing three-argument cancel callback forwards this reason across the runtime boundary.
  public static final String RELEASE_UNKNOWN_HOLD_REASON =
      "Repeated cancellation of an unresolved remote job";
  private static final String RETIRED_EXTERNAL_IDS = "amoro.retiredExternalIds";
  private static final String LEGACY_TRIGGER_TIME = "clean-orphans-trigger-time";
  private static final Logger LOG = LoggerFactory.getLogger(AsyncExternalActionTracker.class);
  private static final String TRACK_URI = "trackUri";
  private static final long DEFAULT_HOLD_TIMEOUT_MS = TimeUnit.MINUTES.toMillis(10);
  private static final long DISPATCH_RETRY_NANOS = TimeUnit.MILLISECONDS.toNanos(250);

  private final BoundedAsyncStagePools pools;
  private final long pollIntervalNanos;
  private final long unknownGraceNanos;
  private final long unknownHoldTimeoutMs;
  private final NanoClock clock;
  private final LongSupplier nowMillis;
  private final LifecycleMetrics metrics;
  private final RetryBackoff backoff;
  private final Map<ProcessKey, Handle> handles = new HashMap<>();
  private boolean closed;
  private int trackedCount;

  public AsyncExternalActionTracker(BoundedAsyncStagePools pools) {
    this(pools, new LifecycleMetrics());
  }

  public AsyncExternalActionTracker(BoundedAsyncStagePools pools, LifecycleMetrics metrics) {
    this(pools, DEFAULT_HOLD_TIMEOUT_MS, metrics);
  }

  public AsyncExternalActionTracker(
      BoundedAsyncStagePools pools, long unknownHoldTimeoutMs, LifecycleMetrics metrics) {
    this(
        pools,
        5_000,
        600_000,
        unknownHoldTimeoutMs,
        System::nanoTime,
        RetryBackoff.DEFAULT,
        System::currentTimeMillis,
        metrics);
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
        backoffMillis,
        System::currentTimeMillis,
        new LifecycleMetrics());
  }

  public AsyncExternalActionTracker(
      BoundedAsyncStagePools pools,
      long pollIntervalMs,
      long unknownGraceTimeoutMs,
      NanoClock clock,
      long[] backoffMillis,
      LongSupplier nowMillis,
      LifecycleMetrics metrics) {
    this(
        pools,
        pollIntervalMs,
        unknownGraceTimeoutMs,
        DEFAULT_HOLD_TIMEOUT_MS,
        clock,
        backoffMillis,
        nowMillis,
        metrics);
  }

  public AsyncExternalActionTracker(
      BoundedAsyncStagePools pools,
      long pollIntervalMs,
      long unknownGraceTimeoutMs,
      long unknownHoldTimeoutMs,
      NanoClock clock,
      long[] backoffMillis,
      LongSupplier nowMillis,
      LifecycleMetrics metrics) {
    this(
        pools,
        pollIntervalMs,
        unknownGraceTimeoutMs,
        unknownHoldTimeoutMs,
        clock,
        new RetryBackoff(backoffMillis, TimeUnit.MILLISECONDS),
        nowMillis,
        metrics);
  }

  private AsyncExternalActionTracker(
      BoundedAsyncStagePools pools,
      long pollIntervalMs,
      long unknownGraceTimeoutMs,
      long unknownHoldTimeoutMs,
      NanoClock clock,
      RetryBackoff backoff,
      LongSupplier nowMillis,
      LifecycleMetrics metrics) {
    this.pools = Objects.requireNonNull(pools, "pools");
    this.clock = Objects.requireNonNull(clock, "clock");
    this.nowMillis = Objects.requireNonNull(nowMillis, "nowMillis");
    this.metrics = Objects.requireNonNull(metrics, "metrics");
    this.pollIntervalNanos = checkedNanos(pollIntervalMs);
    this.unknownGraceNanos = checkedNanos(unknownGraceTimeoutMs);
    if (unknownHoldTimeoutMs < 0L) {
      throw new IllegalArgumentException("Negative unknown hold timeout: " + unknownHoldTimeoutMs);
    }
    this.unknownHoldTimeoutMs = unknownHoldTimeoutMs;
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
    return track(tableId, processId, process, store, engine, onTerminal, null, false);
  }

  /** Starts a prepared attempt under the owner's table fence. */
  public boolean trackAndSubmit(
      long tableId,
      long processId,
      TableProcess process,
      TableProcessStore store,
      ExecuteEngine engine,
      FencedAttemptDelegate delegate,
      CompletionCallback onTerminal) {
    return track(
        tableId,
        processId,
        process,
        store,
        engine,
        onTerminal,
        Objects.requireNonNull(delegate, "delegate"),
        false);
  }

  /** Adopts a durable external identifier without issuing a new engine submission. */
  public boolean adoptRecovered(
      long tableId,
      long processId,
      TableProcess process,
      TableProcessStore store,
      ExecuteEngine engine,
      CompletionCallback onTerminal) {
    return track(tableId, processId, process, store, engine, onTerminal, null, true);
  }

  /** Recovery without an ID requires evidence for the exact process and attempt. */
  public boolean adoptRecovered(
      long tableId,
      long processId,
      TableProcess process,
      TableProcessStore store,
      ExecuteEngine engine,
      FencedAttemptDelegate delegate,
      CompletionCallback onTerminal) {
    return track(
        tableId,
        processId,
        process,
        store,
        engine,
        onTerminal,
        Objects.requireNonNull(delegate, "delegate"),
        true);
  }

  private boolean track(
      long tableId,
      long processId,
      TableProcess process,
      TableProcessStore store,
      ExecuteEngine engine,
      CompletionCallback onTerminal,
      @Nullable FencedAttemptDelegate delegate,
      boolean recovering) {
    Objects.requireNonNull(process, "process");
    Objects.requireNonNull(store, "store");
    Objects.requireNonNull(engine, "engine");
    Objects.requireNonNull(onTerminal, "onTerminal");
    ProcessKey key = new ProcessKey(tableId, processId);
    String identifier = ExternalProcessIds.normalize(store.getExternalProcessIdentifier());
    if (recovering && delegate == null && identifier == null) {
      return false;
    }
    Handle handle =
        new Handle(key, process, store, engine, onTerminal, identifier, delegate, recovering);
    synchronized (handles) {
      if (closed || handles.containsKey(key) || pools.asyncExternalPollerExecutor().isShutdown()) {
        return false;
      }
      try {
        handle.timer = pools.reserveTimerSlot();
        handles.put(key, handle);
        trackedCount++;
        setHeld(handle, UNKNOWN_SUBMIT_HOLD.equals(handle.state));
        handle.timer.schedule(handle.trigger, identifier == null ? 0 : pollIntervalNanos);
        return true;
      } catch (RejectedExecutionException e) {
        if (handle.timer != null) {
          retire(handle);
        }
        return false;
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

  /** Returns immutable, non-terminal process-store snapshots tracked for {@code tableId}. */
  public List<TableProcessStore> activeProcessStores(long tableId) {
    List<TableProcessStore> active = new ArrayList<>();
    synchronized (handles) {
      for (Handle handle : handles.values()) {
        if (handle.key.tableId == tableId && handle.active && handle.store != null) {
          ReadOnlyProcessStoreSnapshot snapshot = ReadOnlyProcessStoreSnapshot.copyOf(handle.store);
          if (!isTerminalStatus(snapshot)) {
            active.add(snapshot);
          }
        }
      }
    }
    return active.isEmpty() ? Collections.emptyList() : Collections.unmodifiableList(active);
  }

  private static boolean isTerminalStatus(@Nullable TableProcessStore store) {
    if (store == null) {
      return true;
    }
    ProcessStatus status = store.getStatus();
    if (status == ProcessStatus.FAILED) {
      return TableProcessMeta.FAILED_TERMINAL_STAGE.equals(store.getProcessStage());
    }
    return status != null && isTerminal(status);
  }

  /** Requests an early poll. A queued or in-flight probe absorbs concurrent nudges. */
  public boolean nudge(long tableId, long processId) {
    Handle handle = findActive(tableId, processId);
    return handle != null && handle.scheduleIfIdle(0L);
  }

  /**
   * Accepts an explicit cancellation request. The poller serializes the engine cancellation and
   * durable state transition with submission and status probes.
   */
  public boolean cancelProcess(long tableId, long processId, String reason) {
    return requestCancel(tableId, processId, reason, true);
  }

  /** Replay durable cancellation intent without abandoning an unresolved submission. */
  public boolean latchCancel(long tableId, long processId, String reason) {
    return requestCancel(tableId, processId, reason, false);
  }

  private boolean requestCancel(long tableId, long processId, String reason, boolean releaseHold) {
    Handle handle = findActive(tableId, processId);
    return handle != null
        && handle.requestCancel(Objects.requireNonNull(reason, "reason"), releaseHold);
  }

  /** Discard local tracking after another fenced writer has settled the process. */
  public boolean retireProcess(long tableId, long processId) {
    Handle handle = findActive(tableId, processId);
    return handle != null && retire(handle);
  }

  @JsonFormat(shape = JsonFormat.Shape.STRING)
  public enum ExternalStatusReportResult {
    ACCEPTED_TRACKING,
    ACCEPTED_TERMINAL,
    IGNORED_ALREADY_TERMINAL,
    REJECTED_STALE_OR_MISMATCH,
    NOT_TRACKED
  }

  /** Reports are scoped to one attempt. A failed attempt with a pending retry remains tracked. */
  public ExternalStatusReportResult reportExternalStatus(
      long tableId,
      long processId,
      @Nullable String submitIntentKey,
      @Nullable String externalProcessId,
      ProcessStatusInfo statusInfo) {
    Objects.requireNonNull(statusInfo, "statusInfo");
    Handle handle = findActive(tableId, processId);
    if (handle == null) {
      return ExternalStatusReportResult.NOT_TRACKED;
    }
    // Never wait for an RPC or the table fence while holding the registry monitor.
    synchronized (handle.progress) {
      return handle.report(
          ExternalProcessIds.normalize(submitIntentKey),
          ExternalProcessIds.normalize(externalProcessId),
          statusInfo);
    }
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
        if (handle.key.tableId == tableId && handle.active) {
          handle.detachedWithoutCancel = true;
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
      setHeld(handle, false);
      handle.active = false;
      handle.timer.close();
      trackedCount--;
    }
  }

  private void setHeld(Handle handle, boolean held) {
    synchronized (handles) {
      if (handle.active && handle.held != held) {
        handle.held = held;
        if (held) {
          metrics.incrementRemoteUnknownProcesses();
        } else {
          metrics.decrementRemoteUnknownProcesses();
        }
      }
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

  public static boolean canDispatchPreparedAttempt(
      boolean cancelRequested,
      boolean actionEnabled,
      boolean tableDropping,
      int retryNumber,
      int maxRetryCount) {
    return !cancelRequested && actionEnabled && !tableDropping && retryNumber <= maxRetryCount;
  }

  public static boolean canCreateNextAttempt(
      boolean cancelRequested,
      boolean actionEnabled,
      boolean tableDropping,
      int retryNumber,
      int maxRetryCount) {
    return !cancelRequested && actionEnabled && !tableDropping && retryNumber < maxRetryCount;
  }

  /** Freeze the plan once, when the owner inserts the initial PREPARED row. */
  public static Map<String, String> frozenParameters(ExternalAsyncJobSpec spec) {
    Map<String, String> parameters = new HashMap<>(spec.getParameters());
    parameters.put(CLEANUP_TIMESTAMP_FIELD_PARAM, spec.getCleanupTimestampField().name());
    Long override = spec.getCleanupTimestampOverrideMillis();
    if (override == null) {
      parameters.remove(CLEANUP_TIMESTAMP_OVERRIDE_PARAM);
    } else {
      parameters.put(CLEANUP_TIMESTAMP_OVERRIDE_PARAM, override.toString());
    }
    return Collections.unmodifiableMap(parameters);
  }

  /**
   * Bound to one table, process and shard epoch. The owner refreshes the store and guards under the
   * table fence and checks the expected retry and row version. During decide, checkpoint() must
   * expose the locked snapshot. It must persist the decision (process row, checkpoint, and on
   * success the cleanup timestamp) and terminal lane release in one transaction. Return the
   * decision only after commit, or null on a rejected transition (including a null decision). No
   * submit, cancel or probe RPC is made inside the decision.
   */
  public interface FencedAttemptDelegate {
    LifecycleCheckpoint checkpoint();

    @Nullable
    AttemptUpdate commit(int expectedRetryNumber, Function<AttemptGuard, AttemptUpdate> decide);
  }

  /** Values re-read inside the owner's transaction, including per-PID cancellation. */
  public static final class AttemptGuard {
    private final boolean cancelRequested;
    private final boolean actionEnabled;
    private final boolean tableDropping;
    private final int maxRetryCount;
    private final long retryDelayMs;

    public AttemptGuard(
        boolean cancelRequested,
        boolean actionEnabled,
        boolean tableDropping,
        int maxRetryCount,
        long retryDelayMs) {
      if (maxRetryCount < 0 || retryDelayMs < 0) {
        throw new IllegalArgumentException("Negative external retry policy");
      }
      this.cancelRequested = cancelRequested;
      this.actionEnabled = actionEnabled;
      this.tableDropping = tableDropping;
      this.maxRetryCount = maxRetryCount;
      this.retryDelayMs = retryDelayMs;
    }
  }

  /** A probe or report may supply both the identifier and the outcome in a single observation. */
  private static final class Observation {
    @Nullable private final String identifier;
    private final ProcessStatusInfo info;
    private final long observedAtMs;
    private final boolean retryAllowed;
    // Only set after the fence has verified the stored attempt, never on a rejected commit.
    private boolean unchanged;

    private Observation(
        @Nullable String identifier,
        ProcessStatusInfo info,
        long observedAtMs,
        boolean retryAllowed) {
      this.identifier = identifier;
      this.info = info;
      this.observedAtMs = observedAtMs;
      this.retryAllowed = retryAllowed;
    }

    private boolean matchesStoredDetails(TableProcessStore store) {
      if (!info.getMessage().equals(store.getFailMessage())) {
        return false;
      }
      String uri = info.getTrackUri();
      Map<String, String> summary = store.getSummary();
      return !isPresent(uri) || (summary != null && uri.equals(summary.get(TRACK_URI)));
    }
  }

  /** One atomic process/checkpoint change, with no plugin-dependent completion hook. */
  public static final class AttemptUpdate {
    private final ProcessStatus status;
    private final String processStage;
    private final String message;
    private final String externalId;
    private final int retryNumber;
    private final String submitIntentKey;
    private final String remoteSubmitState;
    private final boolean cancelRequested;
    private final long nextRetryAtMs;
    private final long unknownHoldSinceMs;
    private final Map<String, String> parameters;
    private final Map<String, String> summary;
    private final CleanupTimestampField cleanupTimestampField;
    private final Long effectiveTimestampMillis;

    private AttemptUpdate(
        Handle handle,
        String state,
        ProcessStatus status,
        String message,
        boolean cancelRequested,
        int retryNumber,
        long nextRetryAtMs,
        @Nullable Observation observation) {
      this.status = status;
      this.unknownHoldSinceMs = UNKNOWN_SUBMIT_HOLD.equals(state) ? handle.holdStart() : 0L;
      this.message = message;
      this.remoteSubmitState = state;
      this.retryNumber = retryNumber;
      this.nextRetryAtMs = nextRetryAtMs;
      this.cancelRequested = cancelRequested;
      this.submitIntentKey =
          UNKNOWN_SUBMIT_HOLD.equals(state) && !handle.trustedIntent
              ? null
              : ProcessRecoveryEvidence.intentKey(
                  handle.key.tableId, handle.key.processId, retryNumber);
      String identifier = observation == null ? handle.externalId : observation.identifier;
      this.externalId = PREPARED.equals(state) ? null : identifier;
      this.parameters = handle.parameters;
      this.processStage = stage(status, state);
      Map<String, String> current = handle.summary();
      if (observation != null && isPresent(observation.info.getTrackUri())) {
        current.put(TRACK_URI, observation.info.getTrackUri());
      }
      if (retryNumber != handle.retryNumber && identifier != null) {
        current = new HashMap<>(handle.engine.buildRetrySummary(identifier, current));
        // Stage the archive with the retry. The live set changes only after the fence commits.
        List<String> retired = new ArrayList<>(handle.retiredExternalIds);
        retired.add(identifier);
        current.put(RETIRED_EXTERNAL_IDS, JacksonUtil.toJSONString(retired));
      }
      this.summary = Collections.unmodifiableMap(current);
      this.cleanupTimestampField =
          status == ProcessStatus.SUCCESS ? handle.watermark.field : CleanupTimestampField.NONE;
      this.effectiveTimestampMillis =
          cleanupTimestampField == CleanupTimestampField.NONE
              ? null
              : handle.watermark.effectiveTime(observation.observedAtMs);
    }

    private static String stage(ProcessStatus status, String state) {
      if (status == ProcessStatus.FAILED) {
        return TableProcessMeta.FAILED_TERMINAL_STAGE;
      }
      if (isTerminal(status)) {
        return "finished";
      }
      if (status == ProcessStatus.CANCELING) {
        return "canceling";
      }
      if (PREPARED.equals(state)) {
        return "prepared";
      }
      if (DISPATCHING.equals(state)) {
        return "dispatching";
      }
      return UNKNOWN_SUBMIT_HOLD.equals(state) ? "unknown_submit_hold" : "running";
    }

    public LifecycleCheckpoint applyTo(LifecycleCheckpoint checkpoint) {
      return checkpoint
          .withRemoteSubmission(
              isTerminal(status) ? null : submitIntentKey,
              remoteSubmitState,
              nextRetryAtMs,
              unknownHoldSinceMs)
          .withCancelRequested(cancelRequested);
    }

    public ProcessStatus getStatus() {
      return status;
    }

    public String getProcessStage() {
      return processStage;
    }

    public String getMessage() {
      return message;
    }

    @Nullable
    public String getExternalId() {
      return externalId;
    }

    public int getRetryNumber() {
      return retryNumber;
    }

    public Map<String, String> getProcessParameters() {
      return parameters;
    }

    public Map<String, String> getSummary() {
      return summary;
    }

    public CleanupTimestampField getCleanupTimestampField() {
      return cleanupTimestampField;
    }

    @Nullable
    public Long getEffectiveTimestampMillis() {
      return effectiveTimestampMillis;
    }
  }

  private static final class Watermark {
    private static final Watermark ABSENT = new Watermark(CleanupTimestampField.NONE, null);
    private final CleanupTimestampField field;
    private final Long override;

    private Watermark(CleanupTimestampField field, @Nullable Long override) {
      this.field = field;
      this.override = override;
    }

    private long effectiveTime(long completedAtMs) {
      return override != null ? override : completedAtMs;
    }

    private static Watermark read(Map<String, String> parameters, TableProcessStore store) {
      String field = parameters.get(CLEANUP_TIMESTAMP_FIELD_PARAM);
      String value = parameters.get(CLEANUP_TIMESTAMP_OVERRIDE_PARAM);
      try {
        if (field != null) {
          Long override = value == null ? null : Long.valueOf(value);
          if (override != null && override < 0) {
            throw new IllegalArgumentException("Negative cleanup timestamp");
          }
          return new Watermark(CleanupTimestampField.valueOf(field), override);
        }
        if (value == null && "clean-orphans".equals(store.getProcessType())) {
          String trigger = parameters.get(LEGACY_TRIGGER_TIME);
          Map<String, String> summary = store.getSummary();
          if (trigger == null && summary != null) {
            trigger = summary.get(LEGACY_TRIGGER_TIME);
          }
          if (trigger != null) {
            long time = Long.parseLong(trigger);
            if (time > 0) {
              return new Watermark(CleanupTimestampField.LAST_ORPHAN_FILES_CLEAN_TIME, time);
            }
          }
        }
      } catch (IllegalArgumentException e) {
        // Never advance a watermark to "now" on malformed legacy or frozen evidence.
        LOG.warn("Ignoring invalid cleanup directive for process {}", store.getProcessId(), e);
      }
      return ABSENT;
    }
  }

  private void notifyCompletion(Handle handle, ProcessStatus status) {
    // Legacy plugins may write TableCleanupState in afterComplete. The fenced path has already
    // committed that write and must never run a second, unfenced plugin mutation.
    if (handle.delegate == null) {
      try {
        handle.process.afterComplete(status);
      } catch (RuntimeException e) {
        LOG.error("Completion hook failed for external process {}", handle.key.processId, e);
      }
    }
    try {
      handle.onTerminal.onTerminal(handle.key.tableId, handle.key.processId, status);
    } catch (RuntimeException e) {
      LOG.error("Terminal callback failed for external process {}", handle.key.processId, e);
    }
  }

  private static boolean isLive(ProcessStatus status) {
    return status == ProcessStatus.RUNNING
        || status == ProcessStatus.SUBMITTED
        || status == ProcessStatus.PENDING;
  }

  private static boolean isTerminal(ProcessStatus status) {
    return status == ProcessStatus.SUCCESS
        || status == ProcessStatus.FAILED
        || status == ProcessStatus.CANCELED
        || status == ProcessStatus.KILLED
        || status == ProcessStatus.CLOSED;
  }

  private static String formatFailureMessage(RuntimeException failure) {
    String message = failure.getMessage();
    Throwable cause = ExceptionUtils.getRootCause(failure);
    String detail = cause == null ? null : cause.getMessage();
    if (message == null || message.trim().isEmpty()) {
      return isPresent(detail) ? detail : failure.getClass().getSimpleName();
    }
    return isPresent(detail) && !message.contains(detail) ? message + ": " + detail : message;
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
    private final FencedAttemptDelegate delegate;
    private final Map<String, String> parameters;
    private final Watermark watermark;
    private final AtomicBoolean polling = new AtomicBoolean();
    private final Runnable trigger = () -> dispatch(this);

    private BoundedAsyncStagePools.TimerSlot timer;
    // Published by the volatile write to active in deactivate, read only after observing !active.
    private boolean detachedWithoutCancel;
    private volatile boolean active = true;
    private volatile String cancelReason;
    private boolean wakeForCancel;
    private boolean held;

    // Serialize observations with the worker. Keep the short timer/cancel monitor independent
    // so a blocked RPC cannot stall dispatch for other tables or prevent a cancellation request.
    private final Object progress = new Object();
    private volatile String state;
    private volatile String externalId;
    private volatile boolean forceCancelHold;
    private long holdSinceMs;
    private String lastSubmitError;
    private int retryNumber;
    private Set<String> retiredExternalIds = Collections.emptySet();
    private long nextRetryAtMs;
    private volatile boolean cancelAcknowledged;
    private volatile long nextCancelAttemptNanos;
    private short cancelRetryStep;
    private boolean awaitingPublication;
    private boolean trustedIntent;
    private boolean needsPrepare;
    private boolean replayed;
    private String holdReason;
    private String trackUri;
    private long unknownSinceNanos;
    private short unknownStep;
    private Observation pendingObservation;

    private Handle(
        ProcessKey key,
        TableProcess process,
        TableProcessStore store,
        ExecuteEngine engine,
        CompletionCallback onTerminal,
        String externalId,
        @Nullable FencedAttemptDelegate delegate,
        boolean recovering) {
      this.key = key;
      this.store = store;
      this.engine = engine;
      this.onTerminal = onTerminal;
      this.externalId = externalId;
      this.delegate = delegate;
      this.retryNumber = store.getRetryNumber();
      if (recovering) {
        restoreRetiredIds(store.getSummary());
      }
      Map<String, String> persisted = store.getProcessParameters();
      this.parameters =
          persisted == null || persisted.isEmpty()
              ? Collections.emptyMap()
              : Collections.unmodifiableMap(new HashMap<>(persisted));
      this.watermark = Watermark.read(parameters, store);
      this.process = delegate == null ? process : frozenProcess(process);
      LifecycleCheckpoint checkpoint = delegate == null ? null : delegate.checkpoint();
      ProcessStatus status = store.getStatus();
      boolean owned = checkpoint != null && checkpoint.getProcessId() == key.processId;
      String phase = owned ? checkpoint.getRemoteSubmitState() : null;
      trustedIntent = owned && intentKey().equals(checkpoint.getSubmitIntentKey());
      // Durable CANCELING records intent, not an RPC acknowledgement from this owner.
      boolean canceling = status == ProcessStatus.CANCELING || CANCELING.equals(phase);
      if (canceling || (owned && checkpoint.isCancelRequested())) {
        cancelReason = "Cancellation requested";
      }
      if (externalId != null) {
        state = UNKNOWN_SUBMIT_HOLD.equals(phase) ? phase : canceling ? CANCELING : TRACKING;
      } else if (status == ProcessStatus.PENDING
          && trustedIntent
          && (PREPARED.equals(phase)
              || DISPATCHING.equals(phase)
              || UNKNOWN_SUBMIT_HOLD.equals(phase))) {
        state = phase;
        nextRetryAtMs = checkpoint.getNextRetryAtMs();
      } else if (!recovering
          && status == ProcessStatus.PENDING
          && phase == null
          && (delegate == null || (owned && checkpoint.getSubmitIntentKey() == null))) {
        state = PREPARED;
        needsPrepare = delegate != null;
        trustedIntent = true;
      } else {
        // An absent ID or stale checkpoint is not evidence of a safe dispatch.
        trustedIntent = false;
        state =
            UNKNOWN_SUBMIT_HOLD.equals(phase)
                    || "unknown_submit_hold".equals(store.getProcessStage())
                ? UNKNOWN_SUBMIT_HOLD
                : NONE;
      }
      if (UNKNOWN_SUBMIT_HOLD.equals(state)) {
        holdSinceMs = owned ? checkpoint.getUnknownHoldSinceMs() : 0L;
        if (holdSinceMs <= 0L) {
          long created = store.getCreateTime();
          holdSinceMs = created > 0L ? created : nowMillis.getAsLong();
        }
        lastSubmitError = store.getFailMessage();
      }
    }

    private void restoreRetiredIds(@Nullable Map<String, String> summary) {
      if (summary != null) {
        restoreRetiredIdsFromJson(summary.get(RETIRED_EXTERNAL_IDS));
        restoreRetiredIdsFromJson(summary.get("qids"));
      }
    }

    private void restoreRetiredIdsFromJson(@Nullable String archived) {
      if (!isPresent(archived)) {
        return;
      }
      try {
        String[] identifiers = JacksonUtil.parseObject(archived, String[].class);
        if (identifiers != null) {
          for (String identifier : identifiers) {
            rememberRetiredId(ExternalProcessIds.normalize(identifier));
          }
        }
      } catch (IllegalStateException e) {
        LOG.warn("Cannot read archived external identifiers for process {}", key.processId, e);
      }
    }

    private void rememberRetiredId(@Nullable String identifier) {
      if (identifier != null) {
        if (retiredExternalIds.isEmpty()) {
          retiredExternalIds = new LinkedHashSet<>();
        }
        retiredExternalIds.add(identifier);
      }
    }

    private TableProcess frozenProcess(TableProcess original) {
      return new TableProcess(original.getTableRuntime(), engine) {
        @Override
        public Action getAction() {
          return original.getAction();
        }

        @Override
        public Map<String, String> getProcessParameters() {
          return parameters;
        }

        @Override
        public Map<String, String> getSummary() {
          return store.getSummary();
        }
      };
    }

    private String intentKey() {
      return ProcessRecoveryEvidence.intentKey(key.tableId, key.processId, retryNumber);
    }

    private synchronized boolean requestCancel(String reason, boolean releaseUnknownHold) {
      if (!active) {
        return false;
      }
      boolean firstCancel = cancelReason == null;
      // A delayed first notification must never authorize release, even if the worker has
      // already entered hold. The service distinguishes a repeat under the table fence.
      boolean releaseHold =
          UNKNOWN_SUBMIT_HOLD.equals(state)
              && (externalId == null
                  ? releaseUnknownHold
                  : RELEASE_UNKNOWN_HOLD_REASON.equals(reason)
                      || (releaseUnknownHold && cancelReason != null));
      if (firstCancel || releaseHold) {
        cancelReason = reason;
      }
      if (releaseHold) {
        forceCancelHold = true;
      }
      // A patrol replays durable intent. Keep the pending poll and its cancel retry deadline.
      if (!firstCancel && !releaseUnknownHold && !releaseHold) {
        return true;
      }
      if (externalId != null) {
        nextCancelAttemptNanos = 0L;
      }
      if (releaseHold || !cancelAcknowledged) {
        wakeForCancel = polling.get();
      }
      return scheduleIfIdle(0L);
    }

    private synchronized boolean scheduleIfIdle(long delayNanos) {
      if (!active) {
        return false;
      }
      if (!polling.get()) {
        // A retry report must not postpone a cancellation that just nudged the timer.
        scheduleNext(this, cancelReason == null ? delayNanos : 0L);
      }
      return true;
    }

    private synchronized void finishStep(long delayNanos) {
      polling.set(false);
      if (active) {
        scheduleNext(this, wakeForCancel ? 0 : delayNanos);
        wakeForCancel = false;
      } else {
        retire(this);
      }
    }

    @Override
    public void run() {
      synchronized (progress) {
        long delay = pollIntervalNanos;
        try {
          if (active) {
            delay = step();
          }
        } catch (RuntimeException e) {
          LOG.warn("External process {} could not advance", key.processId, e);
        } finally {
          // A live handle retries publication. On shard handoff the successor owns recovery.
          if (!active && awaitingPublication && !detachedWithoutCancel) {
            tryCancelRemote();
          }
          finishStep(delay);
        }
      }
    }

    private boolean canceled() {
      return cancelReason != null || store.getStatus() == ProcessStatus.CANCELING;
    }

    private long step() {
      ProcessStatus status = store.getStatus();
      if (isTerminal(status)) {
        retire(this);
        return pollIntervalNanos;
      }
      if (delegate != null) {
        refreshCheckpoint(delegate.checkpoint());
      }
      if (!active) {
        return pollIntervalNanos;
      }
      if (pendingObservation != null) {
        return persistObservation();
      }
      if (externalId != null
          && !UNKNOWN_SUBMIT_HOLD.equals(state)
          && !CANCELING.equals(state)
          && (status == ProcessStatus.PENDING || status == ProcessStatus.UNKNOWN)) {
        return publishIdentifier();
      }
      if (holdReason != null) {
        return hold(holdReason);
      }
      if (externalId == null) {
        externalId = ExternalProcessIds.normalize(store.getExternalProcessIdentifier());
        return externalId == null ? advanceSubmission() : publishIdentifier();
      }
      if (canceled()) {
        if (forceCancelHold && UNKNOWN_SUBMIT_HOLD.equals(state)) {
          forceCancelHold = false;
          return resolveBoundHold(true);
        }
        if (!cancelAcknowledged && nextCancelAttemptNanos == 0L) {
          return cancel();
        }
        if (status != ProcessStatus.CANCELING) {
          return persistCanceling();
        }
      }
      // Poll even when the retry interval is shorter than the poll period. A real terminal
      // observation wins over a due retry, including when its commit needs another tick.
      long delay = poll();
      long deadline = nextCancelAttemptNanos;
      // Compare by subtraction across nanoTime wraparound. Zero requests immediate delivery.
      // https://docs.oracle.com/javase/8/docs/api/java/lang/System.html#nanoTime--
      if (active && pendingObservation == null && !cancelAcknowledged && deadline != 0L) {
        long remaining = deadline - clock.nanoTime();
        return Math.min(delay, remaining <= 0L ? cancel() : remaining);
      }
      return delay;
    }

    private void refreshCheckpoint(LifecycleCheckpoint checkpoint) {
      if (checkpoint.getProcessId() != key.processId) {
        return;
      }
      if (checkpoint.isCancelRequested() && cancelReason == null) {
        cancelReason = "Cancellation requested";
      }
      // A dispatch commit may have succeeded even if its acknowledgement was lost.
      if (PREPARED.equals(state) && intentKey().equals(checkpoint.getSubmitIntentKey())) {
        if (DISPATCHING.equals(checkpoint.getRemoteSubmitState())) {
          state = DISPATCHING;
        } else if (PREPARED.equals(checkpoint.getRemoteSubmitState())) {
          needsPrepare = false;
          nextRetryAtMs = checkpoint.getNextRetryAtMs();
        }
      }
    }

    private long advanceSubmission() {
      switch (state) {
        case PREPARED:
          if (needsPrepare) {
            if (commit(this::prepare) == null) {
              return pollIntervalNanos;
            }
            needsPrepare = false;
          }
          long delay = retryDelay();
          return delay > 0 && !canceled() ? delay : admit(false);
        case DISPATCHING:
          return recover(!canceled());
        case UNKNOWN_SUBMIT_HOLD:
          if (forceCancelHold) {
            return complete(ProcessStatus.CANCELED, cancelReason);
          }
          return trustedIntent ? recover(false) : awaitResolution();
        case TRACKING:
        case CANCELING:
          // Intent-only reports can precede the external identifier.
          return trustedIntent ? recover(false) : hold("Missing external identifier");
        default:
          return hold("Missing external identifier or matching submit evidence");
      }
    }

    @Nullable
    private AttemptUpdate prepare(AttemptGuard guard) {
      LifecycleCheckpoint current = delegate.checkpoint();
      if (!active
          || current.getProcessId() != key.processId
          || current.getRemoteSubmitState() != null
          || current.getSubmitIntentKey() != null
          || store.getStatus() != ProcessStatus.PENDING
          || ExternalProcessIds.isPresent(store.getExternalProcessIdentifier())) {
        return null;
      }
      return update(
          PREPARED, ProcessStatus.PENDING, "Prepared", guard.cancelRequested || canceled());
    }

    private long retryDelay() {
      return TimeUnit.MILLISECONDS.toNanos(Math.max(0, nextRetryAtMs - nowMillis.getAsLong()));
    }

    @Nullable
    private AttemptUpdate decideDispatch(AttemptGuard guard, boolean replay) {
      boolean cancel = guard.cancelRequested || canceled();
      if (delegate != null) {
        LifecycleCheckpoint current = delegate.checkpoint();
        if (!active
            || current.getProcessId() != key.processId
            || !intentKey().equals(current.getSubmitIntentKey())
            || !state.equals(current.getRemoteSubmitState())
            || (!cancel && current.getNextRetryAtMs() > nowMillis.getAsLong())
            || store.getStatus() != ProcessStatus.PENDING
            || ExternalProcessIds.isPresent(store.getExternalProcessIdentifier())) {
          return null;
        }
      }
      if (canDispatchPreparedAttempt(
          cancel, guard.actionEnabled, guard.tableDropping, retryNumber, guard.maxRetryCount)) {
        return update(DISPATCHING, ProcessStatus.PENDING, "Dispatching", false);
      }
      if (replay) {
        return update(
            UNKNOWN_SUBMIT_HOLD, store.getStatus(), submissionReason("Replay blocked"), cancel);
      }
      return update(
          NONE,
          cancel ? ProcessStatus.CANCELED : ProcessStatus.FAILED,
          cancel ? "Canceled before dispatch" : "Dispatch denied",
          cancel);
    }

    private long admit(boolean replay) {
      // Admission happens on a worker with a reserved timer. All RPCs follow the fence commit.
      AttemptUpdate admitted = commit(guard -> decideDispatch(guard, replay));
      if (admitted == null || !active || !DISPATCHING.equals(state)) {
        return pollIntervalNanos;
      }
      if (canceled()) {
        return replay
            ? hold("Canceled before replay")
            : complete(ProcessStatus.CANCELED, "Canceled before dispatch");
      }
      replayed = replay;
      String identifier;
      try {
        identifier = ExternalProcessIds.normalize(engine.submitTableProcess(process, intentKey()));
      } catch (RemoteSubmitRejectedBeforeDispatchException e) {
        // Rejection of a replay alone cannot disprove acceptance of the original call.
        String detail = formatFailureMessage(e);
        if (replay) {
          lastSubmitError =
              isPresent(lastSubmitError) ? lastSubmitError + " (replay: " + detail + ")" : detail;
          return hold(detail);
        }
        return complete(ProcessStatus.FAILED, detail, e.isRetryable());
      } catch (RuntimeException e) {
        if (lastSubmitError == null) {
          lastSubmitError = formatFailureMessage(e);
        }
        LOG.warn("Indeterminate submission for {}", intentKey(), e);
        identifier = null;
      }
      return identifier == null ? recover(!replay) : publishDiscoveredJob(identifier, null);
    }

    private long recover(boolean allowReplay) {
      if (!active) {
        return pollIntervalNanos;
      }
      SubmitRecoveryCapability capability;
      try {
        capability = engine.submitRecoveryCapability();
      } catch (RuntimeException e) {
        return hold(formatFailureMessage(e));
      }
      if (capability == SubmitRecoveryCapability.LOOKUP
          || capability == SubmitRecoveryCapability.IDEMPOTENT_SUBMIT_AND_LOOKUP) {
        SubmitProbeResult result;
        try {
          result = engine.probeSubmitIntent(intentKey());
        } catch (RuntimeException e) {
          LOG.warn("Could not probe submit intent {}", intentKey(), e);
          result = SubmitProbeResult.unknown();
        }
        if (result != null && result.isFound()) {
          return publishDiscoveredJob(
              result.getExternalProcessId(), result.getStatusInfo().orElse(null));
        }
        if (result != null && result.isDefinitelyNotSubmitted()) {
          return complete(ProcessStatus.FAILED, "Engine confirmed attempt was not submitted");
        }
      }
      if (active
          && allowReplay
          && !replayed
          && !canceled()
          && (capability == SubmitRecoveryCapability.IDEMPOTENT_SUBMIT
              || capability == SubmitRecoveryCapability.IDEMPOTENT_SUBMIT_AND_LOOKUP)) {
        return admit(true);
      }
      return hold("Unresolved submit intent " + intentKey());
    }

    private long publishDiscoveredJob(String identifier, @Nullable ProcessStatusInfo info) {
      // Both submit and lookup can return after another writer has settled the process.
      externalId = identifier;
      awaitingPublication = info == null || !isTerminal(info.getStatus());
      if (!active) {
        return pollIntervalNanos;
      }
      if (isTerminal(store.getStatus())) {
        retire(this);
        return pollIntervalNanos;
      }
      return info == null ? publishIdentifier() : observe(info, true);
    }

    private long publishIdentifier() {
      return observe(ProcessStatusInfo.of(ProcessStatus.SUBMITTED, "Process submitted."), true);
    }

    private ProcessStatus tryCancelRemote() {
      try {
        return engine.tryCancelTableProcess(process, externalId);
      } catch (RuntimeException e) {
        LOG.warn("Indeterminate cancellation of external process {}", externalId, e);
        return ProcessStatus.UNKNOWN;
      }
    }

    private long cancel() {
      synchronized (this) {
        // Coalesce requests that arrived during submit. Never hold this monitor over the RPC.
        wakeForCancel = forceCancelHold;
      }
      ProcessStatus result = tryCancelRemote();
      cancelAcknowledged = isTerminal(result) || result == ProcessStatus.CANCELING;
      if (isTerminal(result)) {
        return complete(result, cancelReason, false);
      }
      if (!cancelAcknowledged) {
        deferCancel();
      }
      if (isLive(result)) {
        unknownStep = 0;
        if (UNKNOWN_SUBMIT_HOLD.equals(state)) {
          return observe(ProcessStatusInfo.of(result), false);
        }
      }
      return persistCanceling();
    }

    private synchronized void deferCancel() {
      // A manual request received during the RPC takes precedence over its backoff.
      if (!wakeForCancel) {
        long deadline = clock.nanoTime() + backoff.delay(cancelRetryStep);
        nextCancelAttemptNanos = deadline == 0L ? 1L : deadline;
        cancelRetryStep = backoff.advance(cancelRetryStep);
      }
    }

    private long persistCanceling() {
      // An inconclusive cancel must not erase the hold or restart its timeout.
      String phase = UNKNOWN_SUBMIT_HOLD.equals(state) ? UNKNOWN_SUBMIT_HOLD : CANCELING;
      if (active && (store.getStatus() != ProcessStatus.CANCELING || !phase.equals(state))) {
        if (commit(guard -> update(phase, ProcessStatus.CANCELING, cancelReason, true)) == null) {
          return pollIntervalNanos;
        }
      }
      long deadline = nextCancelAttemptNanos;
      if (!cancelAcknowledged && deadline != 0L) {
        return Math.min(pollIntervalNanos, Math.max(0L, deadline - clock.nanoTime()));
      }
      return pollIntervalNanos;
    }

    private long poll() {
      ProcessStatusInfo info;
      try {
        info = engine.getStatusInfo(externalId);
      } catch (RuntimeException e) {
        return unknown(e.toString());
      }
      if (!active) {
        return pollIntervalNanos;
      }
      if (info == null) {
        return unknown("Engine returned no status");
      }
      if (isPresent(info.getTrackUri())) {
        trackUri = info.getTrackUri();
      }
      ProcessStatus status = info.getStatus();
      if (status == ProcessStatus.UNKNOWN) {
        return unknown(info.getMessage());
      }
      unknownStep = 0;
      if (isTerminal(status) || status == ProcessStatus.CANCELING) {
        cancelAcknowledged = true;
      }
      if (isTerminal(status)
          || UNKNOWN_SUBMIT_HOLD.equals(state)
          || (status == ProcessStatus.CANCELING && !CANCELING.equals(state))
          || (status == ProcessStatus.RUNNING
              && !canceled()
              && store.getStatus() != ProcessStatus.RUNNING)) {
        return observe(info, true);
      }
      return pollIntervalNanos;
    }

    private long unknown(String reason) {
      if (!active) {
        return pollIntervalNanos;
      }
      if (UNKNOWN_SUBMIT_HOLD.equals(state)) {
        return awaitResolution();
      }
      long now = clock.nanoTime();
      if (unknownStep == 0) {
        unknownSinceNanos = now;
      }
      long remaining = unknownGraceNanos - (now - unknownSinceNanos);
      if (remaining <= 0) {
        return hold(reason);
      }
      long delay = backoff.delay(unknownStep);
      unknownStep = backoff.advance(unknownStep);
      return Math.min(delay, remaining);
    }

    private long holdStart() {
      if (UNKNOWN_SUBMIT_HOLD.equals(state) || holdSinceMs > 0L) {
        return holdSinceMs;
      }
      // A prior hold commit may have succeeded without acknowledgement.
      LifecycleCheckpoint locked = delegate == null ? null : delegate.checkpoint();
      if (locked != null
          && locked.getProcessId() == key.processId
          && locked.getUnknownHoldSinceMs() > 0L) {
        return locked.getUnknownHoldSinceMs();
      }
      return nowMillis.getAsLong();
    }

    private String submissionReason(String fallback) {
      String detail = lastSubmitError;
      if (detail == null || detail.trim().isEmpty()) {
        detail = store.getFailMessage();
      }
      if (detail == null
          || detail.trim().isEmpty()
          || "Dispatching".equals(detail)
          || "Prepared".equals(detail)) {
        detail = fallback;
      }
      if (detail.startsWith("Indeterminate submission (")
          || detail.startsWith("Unresolved submit intent ")) {
        return detail;
      }
      return "Indeterminate submission (" + intentKey() + "): " + detail;
    }

    private long hold(String reason) {
      if (!active) {
        return pollIntervalNanos;
      }
      if (!UNKNOWN_SUBMIT_HOLD.equals(state)) {
        String message = externalId == null ? submissionReason(reason) : reason;
        holdReason = message;
        if (commit(
                guard ->
                    update(
                        UNKNOWN_SUBMIT_HOLD,
                        store.getStatus(),
                        message,
                        guard.cancelRequested || canceled()))
            == null) {
          return pollIntervalNanos;
        }
        lastSubmitError = message;
        holdReason = null;
        LOG.warn("Holding external process {}: {}", key.processId, message);
      }
      return awaitResolution();
    }

    private long awaitResolution() {
      if (unknownHoldTimeoutMs == 0L) {
        return pollIntervalNanos;
      }
      long elapsed = Math.max(0L, nowMillis.getAsLong() - holdSinceMs);
      if (elapsed >= unknownHoldTimeoutMs) {
        if (externalId != null) {
          return resolveBoundHold(false);
        }
        String reason = submissionReason("Unresolved submit intent " + intentKey());
        return complete(
            ProcessStatus.FAILED,
            reason + " (unknown_submit_hold timed out after " + unknownHoldTimeoutMs + "ms)",
            false);
      }
      return Math.min(
          pollIntervalNanos, TimeUnit.MILLISECONDS.toNanos(unknownHoldTimeoutMs - elapsed));
    }

    private long resolveBoundHold(boolean explicitCancel) {
      if (explicitCancel || !cancelAcknowledged) {
        ProcessStatus result = tryCancelRemote();
        if (isTerminal(result)) {
          cancelAcknowledged = true;
          return complete(result, cancelReason, false);
        }
        if (isLive(result) || result == ProcessStatus.CANCELING) {
          cancelAcknowledged = result == ProcessStatus.CANCELING;
          if (canceled() && !cancelAcknowledged) {
            deferCancel();
          }
          return observe(ProcessStatusInfo.of(result), false);
        }
      }
      if (explicitCancel) {
        return complete(ProcessStatus.CANCELED, cancelReason, false);
      }
      return complete(
          ProcessStatus.FAILED,
          "Remote status remained UNKNOWN in unknown_submit_hold after "
              + unknownHoldTimeoutMs
              + "ms (externalId="
              + externalId
              + ")",
          false);
    }

    private long complete(ProcessStatus status, String message) {
      return complete(status, message, true);
    }

    private long complete(ProcessStatus status, String message, boolean retryAllowed) {
      return observe(ProcessStatusInfo.of(status, message), retryAllowed);
    }

    private long observe(ProcessStatusInfo info, boolean retryAllowed) {
      if (!active) {
        return pollIntervalNanos;
      }
      // Retain RPC results across failed commits. Do not repeat a submission or a terminal probe.
      pendingObservation = new Observation(externalId, info, nowMillis.getAsLong(), retryAllowed);
      return persistObservation();
    }

    private long persistObservation() {
      AttemptUpdate result = reconcile(pendingObservation, false);
      if (result == null) {
        return pollIntervalNanos;
      }
      pendingObservation = null;
      awaitingPublication = false;
      if (PREPARED.equals(state)) {
        return retryDelay();
      }
      if (active
          && externalId != null
          && canceled()
          && !cancelAcknowledged
          && nextCancelAttemptNanos == 0L) {
        return cancel();
      }
      return pollIntervalNanos;
    }

    private boolean matchesAttempt(@Nullable String intent, @Nullable String identifier) {
      if (intent != null && !intent.equals(intentKey())) {
        return false;
      }
      if (identifier == null) {
        return intent != null;
      }
      if (externalId != null) {
        return externalId.equals(identifier);
      }
      // Only the first attempt can be identified by an unbound ID alone.
      return !retiredExternalIds.contains(identifier)
          && (intent != null || (retryNumber == 0 && !PREPARED.equals(state)));
    }

    private ExternalStatusReportResult report(
        @Nullable String intent, @Nullable String identifier, ProcessStatusInfo info) {
      if (isTerminal(store.getStatus())) {
        retire(this);
        return ExternalStatusReportResult.IGNORED_ALREADY_TERMINAL;
      }
      if (!active) {
        return ExternalStatusReportResult.NOT_TRACKED;
      }
      if (pendingObservation != null || !matchesAttempt(intent, identifier)) {
        return ExternalStatusReportResult.REJECTED_STALE_OR_MISMATCH;
      }
      Observation observation =
          new Observation(
              identifier == null ? externalId : identifier, info, nowMillis.getAsLong(), true);
      AttemptUpdate result = reconcile(observation, true);
      if (observation.unchanged) {
        return ExternalStatusReportResult.ACCEPTED_TRACKING;
      }
      if (result == null) {
        return isTerminal(store.getStatus())
            ? ExternalStatusReportResult.IGNORED_ALREADY_TERMINAL
            : ExternalStatusReportResult.REJECTED_STALE_OR_MISMATCH;
      }
      if (isTerminal(result.status)) {
        return ExternalStatusReportResult.ACCEPTED_TERMINAL;
      }
      if (externalId != null && canceled() && !cancelAcknowledged) {
        scheduleIfIdle(0L);
      } else if (PREPARED.equals(state)) {
        scheduleIfIdle(retryDelay());
      }
      return ExternalStatusReportResult.ACCEPTED_TRACKING;
    }

    @Nullable
    private AttemptUpdate reconcile(Observation observation, boolean reported) {
      AttemptUpdate result = commit(guard -> decideObservation(guard, observation, reported));
      if (result != null) {
        holdReason = null;
        lastSubmitError = null;
        unknownStep = 0;
        if (observation.info.getStatus() == ProcessStatus.CANCELING) {
          cancelAcknowledged = true;
        }
        if (PREPARED.equals(state)) {
          // Only a committed retry retires the ID, which may first appear in the failure report.
          rememberRetiredId(observation.identifier);
          cancelAcknowledged = false;
          cancelRetryStep = 0;
          nextCancelAttemptNanos = 0L;
          trustedIntent = true;
          replayed = false;
          trackUri = null;
        } else if (isPresent(observation.info.getTrackUri())) {
          trackUri = observation.info.getTrackUri();
        }
      }
      return result;
    }

    @Nullable
    private AttemptUpdate decideObservation(
        AttemptGuard guard, Observation observation, boolean reported) {
      String bound = ExternalProcessIds.normalize(store.getExternalProcessIdentifier());
      if (!active || (bound != null && !bound.equals(observation.identifier))) {
        return null;
      }
      boolean cancel = guard.cancelRequested || canceled();
      ProcessStatus status = observation.info.getStatus();
      // The legacy store accepts KILL_REQUESTED only with KILLED. Keep CLOSED for fenced reports.
      if (status == ProcessStatus.CLOSED && (!reported || delegate == null)) {
        status = ProcessStatus.KILLED;
      }
      String message = observation.info.getMessage();
      String phase = NONE;
      if (!isTerminal(status)) {
        // Intent alone cannot resolve a hold or restart its expiry clock.
        if (reported
            && ((observation.identifier == null && UNKNOWN_SUBMIT_HOLD.equals(state))
                || (status == ProcessStatus.UNKNOWN
                    && (observation.identifier == null || bound != null)))) {
          observation.unchanged = true;
          return null;
        }
        ProcessStatus current = store.getStatus();
        if (current == ProcessStatus.CANCELING
            || status == ProcessStatus.CANCELING
            || CANCELING.equals(state)
            || (cancel && bound != null && UNKNOWN_SUBMIT_HOLD.equals(state))) {
          phase = CANCELING;
          status = ProcessStatus.CANCELING;
          cancel = true;
        } else {
          phase = TRACKING;
          status =
              current == ProcessStatus.RUNNING || status == ProcessStatus.RUNNING
                  ? ProcessStatus.RUNNING
                  : ProcessStatus.SUBMITTED;
        }
        if (reported
            && status == current
            && phase.equals(state)
            && Objects.equals(observation.identifier, bound)
            && cancel == guard.cancelRequested
            && observation.matchesStoredDetails(store)) {
          observation.unchanged = true;
          return null;
        }
      } else if (status == ProcessStatus.FAILED && observation.retryAllowed) {
        if (!reported && cancel && observation.identifier == null) {
          status = ProcessStatus.CANCELED;
        } else if (canCreateNextAttempt(
            cancel, guard.actionEnabled, guard.tableDropping, retryNumber, guard.maxRetryCount)) {
          return new AttemptUpdate(
              this,
              PREPARED,
              ProcessStatus.PENDING,
              message,
              false,
              retryNumber + 1,
              Math.addExact(nowMillis.getAsLong(), guard.retryDelayMs),
              observation);
        }
      }
      return new AttemptUpdate(this, phase, status, message, cancel, retryNumber, 0L, observation);
    }

    private AttemptUpdate update(
        String phase, ProcessStatus status, String message, boolean cancel) {
      return new AttemptUpdate(this, phase, status, message, cancel, retryNumber, 0, null);
    }

    @Nullable
    private AttemptUpdate commit(Function<AttemptGuard, AttemptUpdate> decide) {
      AttemptUpdate change;
      if (delegate != null) {
        change = delegate.commit(retryNumber, decide);
      } else {
        // The legacy store has no checkpoint CAS. Keep its existing epoch-fenced transition and
        // never create another attempt without a delegate to rotate both durable records.
        change = decide.apply(new AttemptGuard(canceled(), true, false, retryNumber, 0));
        if (change != null
            && !DISPATCHING.equals(change.remoteSubmitState)
            && !UNKNOWN_SUBMIT_HOLD.equals(change.remoteSubmitState)
            && !store.tryTransitState(
                change.status,
                event(change.status),
                change.externalId,
                change.message,
                parameters,
                change.summary)) {
          change = null;
        }
      }
      if (change == null) {
        if (isTerminal(store.getStatus())) {
          retire(this);
        }
        return null;
      }
      holdSinceMs = change.unknownHoldSinceMs;
      state = change.remoteSubmitState;
      if (!UNKNOWN_SUBMIT_HOLD.equals(state)) {
        forceCancelHold = false;
      }
      externalId = change.externalId;
      retryNumber = change.retryNumber;
      nextRetryAtMs = change.nextRetryAtMs;
      if (change.cancelRequested && cancelReason == null) {
        cancelReason = "Cancellation requested";
      }
      setHeld(this, UNKNOWN_SUBMIT_HOLD.equals(state));
      if (isTerminal(change.status) && retire(this)) {
        notifyCompletion(this, change.status);
      }
      return change;
    }

    private Map<String, String> summary() {
      Map<String, String> summary = new HashMap<>();
      Map<String, String> persisted = store.getSummary();
      if (persisted != null) {
        summary.putAll(persisted);
      }
      if (delegate == null) {
        Map<String, String> processSummary = process.getSummary();
        if (processSummary != null) {
          summary.putAll(processSummary);
          if (persisted != null && persisted.containsKey(LEGACY_TRIGGER_TIME)) {
            summary.put(LEGACY_TRIGGER_TIME, persisted.get(LEGACY_TRIGGER_TIME));
          }
        }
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

  private static ProcessEvent event(ProcessStatus status) {
    switch (status) {
      case SUCCESS:
        return ProcessEvent.COMPLETE_SUCCESS;
      case FAILED:
        return ProcessEvent.COMPLETE_FAILED;
      case CANCELED:
      case CANCELING:
        return ProcessEvent.CANCEL_REQUESTED;
      case KILLED:
        return ProcessEvent.KILL_REQUESTED;
      default:
        return ProcessEvent.SUBMIT_REQUESTED;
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

  /** Immutable value snapshot of a {@link TableProcessStore} for read-only inspection. */
  public static final class ReadOnlyProcessStoreSnapshot implements TableProcessStore {
    private static final String READ_ONLY_MESSAGE = "Read-only table process snapshot";

    private final long processId;
    private final long tableId;
    private final String externalProcessIdentifier;
    private final ProcessStatus status;
    private final String processType;
    private final String processStage;
    private final String executionEngine;
    private final int retryNumber;
    private final long createTime;
    private final long finishTime;
    private final String failMessage;
    private final Map<String, String> processParameters;
    private final Map<String, String> summary;
    private final Action action;

    public ReadOnlyProcessStoreSnapshot(
        long processId,
        long tableId,
        @Nullable String externalProcessIdentifier,
        @Nullable ProcessStatus status,
        @Nullable String processType,
        @Nullable String processStage,
        @Nullable String executionEngine,
        int retryNumber,
        long createTime,
        long finishTime,
        @Nullable String failMessage,
        @Nullable Map<String, String> processParameters,
        @Nullable Map<String, String> summary,
        @Nullable Action action) {
      this.processId = processId;
      this.tableId = tableId;
      this.externalProcessIdentifier = externalProcessIdentifier;
      this.status = status;
      this.processType = processType;
      this.processStage = processStage;
      this.executionEngine = executionEngine;
      this.retryNumber = retryNumber;
      this.createTime = createTime;
      this.finishTime = finishTime;
      this.failMessage = failMessage;
      this.processParameters = unmodifiableMapCopy(processParameters);
      this.summary = unmodifiableMapCopy(summary);
      this.action = action;
    }

    public static ReadOnlyProcessStoreSnapshot copyOf(TableProcessStore store) {
      Objects.requireNonNull(store, "store");
      if (store instanceof ReadOnlyProcessStoreSnapshot) {
        return (ReadOnlyProcessStoreSnapshot) store;
      }
      return new ReadOnlyProcessStoreSnapshot(
          store.getProcessId(),
          store.getTableId(),
          store.getExternalProcessIdentifier(),
          store.getStatus(),
          store.getProcessType(),
          store.getProcessStage(),
          store.getExecutionEngine(),
          store.getRetryNumber(),
          store.getCreateTime(),
          store.getFinishTime(),
          store.getFailMessage(),
          store.getProcessParameters(),
          store.getSummary(),
          store.getAction());
    }

    private static Map<String, String> unmodifiableMapCopy(@Nullable Map<String, String> source) {
      if (source == null || source.isEmpty()) {
        return Collections.emptyMap();
      }
      return Collections.unmodifiableMap(new LinkedHashMap<>(source));
    }

    @Override
    public long getProcessId() {
      return processId;
    }

    @Override
    public long getTableId() {
      return tableId;
    }

    @Override
    public String getExternalProcessIdentifier() {
      return externalProcessIdentifier;
    }

    @Override
    public ProcessStatus getStatus() {
      return status;
    }

    @Override
    public String getProcessType() {
      return processType;
    }

    @Override
    public String getProcessStage() {
      return processStage;
    }

    @Override
    public String getExecutionEngine() {
      return executionEngine;
    }

    @Override
    public int getRetryNumber() {
      return retryNumber;
    }

    @Override
    public long getCreateTime() {
      return createTime;
    }

    @Override
    public long getFinishTime() {
      return finishTime;
    }

    @Override
    public String getFailMessage() {
      return failMessage;
    }

    @Override
    public Map<String, String> getProcessParameters() {
      return processParameters;
    }

    @Override
    public Map<String, String> getSummary() {
      return summary;
    }

    @Override
    public Action getAction() {
      return action;
    }

    @Override
    public void dispose() {
      throw new UnsupportedOperationException(READ_ONLY_MESSAGE);
    }

    @Override
    public boolean tryTransitState(
        ProcessStatus newStatus,
        ProcessEvent processEvent,
        String externalProcessIdentifier,
        String reason,
        Map<String, String> processParameters,
        Map<String, String> summary) {
      throw new UnsupportedOperationException(READ_ONLY_MESSAGE);
    }

    @Override
    public TableProcessOperation begin() {
      throw new UnsupportedOperationException(READ_ONLY_MESSAGE);
    }
  }
}
