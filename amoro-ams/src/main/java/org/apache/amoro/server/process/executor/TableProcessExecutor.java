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

package org.apache.amoro.server.process.executor;

import org.apache.amoro.process.ExecuteEngine;
import org.apache.amoro.process.ProcessEvent;
import org.apache.amoro.process.ProcessStatus;
import org.apache.amoro.process.ProcessStatusInfo;
import org.apache.amoro.process.TableProcess;
import org.apache.amoro.process.TableProcessStore;
import org.apache.amoro.shade.guava32.com.google.common.annotations.VisibleForTesting;
import org.apache.amoro.shade.guava32.com.google.common.base.Strings;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.PrintWriter;
import java.io.StringWriter;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;

/**
 * Submits and tracks a {@link TableProcess} on an {@link ExecuteEngine}. Each status probe runs in
 * a scheduled step and releases its worker before the next poll.
 */
public final class TableProcessExecutor {
  private static final Logger LOG = LoggerFactory.getLogger(TableProcessExecutor.class);

  private static final long DEFAULT_POLL_INTERVAL_MS = 5000L;
  private static final String TRACK_URI_SUMMARY_KEY = "trackUri";
  private final ExecuteEngine executeEngine;
  private final TableProcess tableProcess;
  private final ScheduledExecutorService scheduler;
  private final TableProcessStore store;
  private final long pollIntervalMs;
  private Runnable finishedCallback;
  private ScheduledFuture<?> scheduledStep;
  private volatile boolean stopped;
  private String externalProcessIdentifier;
  private String latestTrackUri = "";

  public TableProcessExecutor(
      TableProcess tableProcess,
      TableProcessStore store,
      ExecuteEngine executeEngine,
      ScheduledExecutorService scheduler) {
    this(tableProcess, store, executeEngine, scheduler, DEFAULT_POLL_INTERVAL_MS);
  }

  @VisibleForTesting
  TableProcessExecutor(
      TableProcess tableProcess,
      TableProcessStore store,
      ExecuteEngine executeEngine,
      ScheduledExecutorService scheduler,
      long pollIntervalMs) {
    this.tableProcess = tableProcess;
    this.executeEngine = executeEngine;
    this.store = store;
    this.scheduler = scheduler;
    this.pollIntervalMs = pollIntervalMs;
  }

  public synchronized void start() {
    if (scheduledStep == null && !stopped) {
      scheduledStep = scheduler.schedule(() -> advance(true), 0, TimeUnit.MILLISECONDS);
    }
  }

  public synchronized void stop() {
    stopped = true;
    if (scheduledStep != null) {
      // A submission already in flight still needs to persist its external identifier.
      scheduledStep.cancel(!Strings.isNullOrEmpty(store.getExternalProcessIdentifier()));
    }
  }

  private synchronized void schedulePoll() {
    if (!stopped) {
      scheduledStep =
          scheduler.schedule(() -> advance(false), pollIntervalMs, TimeUnit.MILLISECONDS);
    }
  }

  private void advance(boolean firstPoll) {
    if (stopped || isTableProcessCanceling(store.getStatus())) {
      return;
    }

    ProcessStatus status;
    String message;
    try {
      if (firstPoll && !prepareProcess()) {
        if (!stopped) {
          runFinishedCallback();
        }
        return;
      }
      if (stopped || isTableProcessCanceling(store.getStatus())) {
        return;
      }
      ProcessStatusInfo statusInfo = executeEngine.getStatusInfo(externalProcessIdentifier);
      status = statusInfo.getStatus();
      latestTrackUri = latestTrackUri(latestTrackUri, statusInfo);
      if (!firstPoll) {
        persistRunningStatusIfNecessary(status, externalProcessIdentifier);
      }
      if (isTableProcessExecuting(status)) {
        schedulePoll();
        return;
      }
      message = statusInfo.getMessage();
    } catch (Throwable failure) {
      if (failure instanceof InterruptedException || stopped || scheduler.isShutdown()) {
        return;
      }
      status = ProcessStatus.FAILED;
      message = buildFailureMessage(failure);
    }
    if (!stopped && !isTableProcessCanceling(store.getStatus())) {
      finish(status, message);
    }
  }

  private boolean prepareProcess() {
    externalProcessIdentifier = store.getExternalProcessIdentifier();
    ProcessStatus status = store.getStatus();
    if (status != ProcessStatus.UNKNOWN
        && status != ProcessStatus.PENDING
        && !Strings.isNullOrEmpty(externalProcessIdentifier)) {
      return true;
    }

    externalProcessIdentifier = executeEngine.submitTableProcess(tableProcess);
    validateIdentifier(externalProcessIdentifier);
    LOG.info(
        "Submit table process {} to engine {} success, external process identifier is {}",
        store.getProcessId(),
        executeEngine.engineType(),
        externalProcessIdentifier);
    if (persistSubmittedState(externalProcessIdentifier)) {
      return true;
    }
    LOG.error(
        "Failed to persist external process identifier {} for process {} after submit, stop polling.",
        externalProcessIdentifier,
        store.getProcessId());
    return false;
  }

  private void finish(ProcessStatus status, String message) {
    LOG.info("The process {} is finished with status {}", tableProcess, status);
    if (status == ProcessStatus.KILLED) {
      store.tryTransitState(
          status,
          ProcessEvent.KILL_REQUESTED,
          store.getExternalProcessIdentifier(),
          "Gracefully Killed.",
          tableProcess.getProcessParameters(),
          tableProcess.getSummary());
    } else if (status == ProcessStatus.CANCELED) {
      store.tryTransitState(
          status,
          ProcessEvent.CANCEL_REQUESTED,
          store.getExternalProcessIdentifier(),
          "Gracefully Cancelled.",
          tableProcess.getProcessParameters(),
          tableProcess.getSummary());
    } else if (status == ProcessStatus.CLOSED) {
      store.tryTransitState(
          status,
          ProcessEvent.KILL_REQUESTED,
          store.getExternalProcessIdentifier(),
          "Gracefully Closed.",
          tableProcess.getProcessParameters(),
          tableProcess.getSummary());
    } else if (status == ProcessStatus.FAILED) {
      Map<String, String> terminalSummary = buildTerminalSummary(latestTrackUri);
      store.tryTransitState(
          status,
          ProcessEvent.COMPLETE_FAILED,
          store.getExternalProcessIdentifier(),
          Strings.isNullOrEmpty(message) ? "Unknown failure." : message,
          tableProcess.getProcessParameters(),
          terminalSummary);
    } else if (status == ProcessStatus.SUCCESS) {
      Map<String, String> terminalSummary = buildTerminalSummary(latestTrackUri);
      store.tryTransitState(
          status,
          ProcessEvent.COMPLETE_SUCCESS,
          store.getExternalProcessIdentifier(),
          "Complete Success",
          tableProcess.getProcessParameters(),
          terminalSummary);
    } else {
      LOG.warn("Un expected terminal status: {} for process: {}.", status, store.getProcessId());
    }

    try {
      tableProcess.afterComplete(status);
    } catch (Exception e) {
      LOG.error("afterComplete hook failed for process {}", store.getProcessId(), e);
    }

    runFinishedCallback();
  }

  private String latestTrackUri(String currentTrackUri, ProcessStatusInfo statusInfo) {
    return Strings.isNullOrEmpty(statusInfo.getTrackUri())
        ? currentTrackUri
        : statusInfo.getTrackUri();
  }

  private Map<String, String> buildTerminalSummary(String latestTrackUri) {
    Map<String, String> persistedSummary = store.getSummary();
    Map<String, String> terminalSummary = new HashMap<>();
    if (persistedSummary != null) {
      terminalSummary.putAll(persistedSummary);
    }
    Map<String, String> processSummary = tableProcess.getSummary();
    if (processSummary != null) {
      terminalSummary.putAll(processSummary);
    }

    if (!Strings.isNullOrEmpty(latestTrackUri)) {
      terminalSummary.put(TRACK_URI_SUMMARY_KEY, latestTrackUri);
    } else if (Strings.isNullOrEmpty(terminalSummary.get(TRACK_URI_SUMMARY_KEY))
        && persistedSummary != null
        && !Strings.isNullOrEmpty(persistedSummary.get(TRACK_URI_SUMMARY_KEY))) {
      terminalSummary.put(TRACK_URI_SUMMARY_KEY, persistedSummary.get(TRACK_URI_SUMMARY_KEY));
    }
    return terminalSummary;
  }

  /**
   * Register a callback to be invoked when process finished.
   *
   * @param runnable callback runnable
   */
  public void onProcessFinished(Runnable runnable) {
    this.finishedCallback = runnable;
  }

  /**
   * Validate the external process identifier.
   *
   * @param externalProcessIdentifier identifier from engine
   * @throws IllegalStateException if identifier is null or empty
   */
  private void validateIdentifier(String externalProcessIdentifier) {
    if (Strings.isNullOrEmpty(externalProcessIdentifier)) {
      LOG.warn(
          "The process {} is un-accessible with null or empty external process identifier.",
          tableProcess);
      throw new IllegalStateException(
          String.format(
              "The process %s is submitted or recovered from a illegal external process identifier.",
              tableProcess));
    }
  }

  /**
   * Whether a process is in canceling/canceled status.
   *
   * @param status process status
   * @return true if canceling/canceled
   */
  private boolean isTableProcessCanceling(ProcessStatus status) {
    return (status == ProcessStatus.CANCELING || status == ProcessStatus.CANCELED);
  }

  /**
   * Whether a process is in executing status.
   *
   * @param status process status
   * @return true if running/submitted
   */
  private boolean isTableProcessExecuting(ProcessStatus status) {
    return (status == ProcessStatus.PENDING
        || status == ProcessStatus.RUNNING
        || status == ProcessStatus.SUBMITTED);
  }

  private void persistRunningStatusIfNecessary(
      ProcessStatus status, String externalProcessIdentifier) {
    if (status == ProcessStatus.RUNNING && store.getStatus() != ProcessStatus.RUNNING) {
      store.tryTransitState(
          ProcessStatus.RUNNING,
          ProcessEvent.SUBMIT_REQUESTED,
          externalProcessIdentifier,
          "Process is running.",
          tableProcess.getProcessParameters(),
          tableProcess.getSummary());
    }
  }

  static String buildFailureMessage(Throwable throwable) {
    if (throwable == null) {
      return "";
    }
    StringWriter sw = new StringWriter();
    throwable.printStackTrace(new PrintWriter(sw));
    return sw.toString();
  }

  private boolean persistSubmittedState(String externalProcessIdentifier) {
    return store.tryTransitState(
        ProcessStatus.SUBMITTED,
        ProcessEvent.SUBMIT_REQUESTED,
        externalProcessIdentifier,
        "Complete Submitted.",
        tableProcess.getProcessParameters(),
        tableProcess.getSummary());
  }

  private void runFinishedCallback() {
    if (finishedCallback != null) {
      finishedCallback.run();
    }
  }
}
