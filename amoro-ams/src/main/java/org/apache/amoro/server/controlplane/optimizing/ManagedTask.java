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

package org.apache.amoro.server.controlplane.optimizing;

import org.apache.amoro.api.OptimizingTask;
import org.apache.amoro.api.OptimizingTaskId;
import org.apache.amoro.controlplane.spi.CapabilityTag;
import org.apache.amoro.optimizing.TaskProperties;
import org.apache.amoro.server.optimizing.TaskRuntime;
import org.apache.amoro.server.optimizing.TaskRuntime.Status;
import org.apache.amoro.server.persistence.mapper.OptimizingProcessMapper;
import org.apache.amoro.utils.SerializationUtil;

import java.util.HashMap;
import java.util.Map;
import java.util.Objects;

/** Persisted task and its fenced attempt counters, owned exclusively by the process. */
public final class ManagedTask {
  static final long MISSING_ATTEMPT = Long.MIN_VALUE;
  final TaskRuntime<?> runtime;
  final long inputBytes;
  private byte[] serializedInput;
  long outputBytes;
  long attempt;
  int retry;
  int timeoutRetries;
  String token;
  int threadId;
  long start;
  long cost;

  public ManagedTask(TaskRuntime<?> runtime, long attempt, int timeoutRetries, long inputBytes) {
    this(runtime, attempt, timeoutRetries, inputBytes, serializeInput(runtime));
  }

  ManagedTask(
      TaskRuntime<?> runtime,
      long attempt,
      int timeoutRetries,
      long inputBytes,
      byte[] serializedInput) {
    this.runtime = Objects.requireNonNull(runtime, "runtime");
    this.serializedInput = serializedInput;
    if (attempt < 0 || timeoutRetries < 0 || inputBytes < 0) {
      throw new IllegalArgumentException("Negative task counter");
    }
    this.attempt = attempt;
    this.retry = runtime.getRunTimes();
    this.timeoutRetries = timeoutRetries;
    this.inputBytes = inputBytes;
    this.token = runtime.getToken();
    this.threadId = runtime.getThreadId();
    this.start = runtime.getStartTime();
    this.cost = runtime.getCostTime();
  }

  public static ManagedTask planned(TaskRuntime<?> runtime) {
    byte[] input = serializeInput(runtime);
    return new ManagedTask(runtime, 0, 0, input == null ? 0 : input.length, input);
  }

  static byte[] serializeInput(TaskRuntime<?> runtime) {
    return runtime.finished() || runtime.getTaskDescriptor().getInput() == null
        ? null
        : SerializationUtil.simpleSerialize(runtime.getTaskDescriptor().getInput()).array();
  }

  public long inputBytes() {
    return inputBytes;
  }

  void releaseInput() {
    serializedInput = null;
    runtime.getTaskDescriptor().releaseInput();
  }

  void releaseOutput() {
    outputBytes = 0L;
    runtime.getTaskDescriptor().reset();
  }

  static long attemptId(Map<String, String> properties) {
    String value = properties == null ? null : properties.get(TaskProperties.TASK_ATTEMPT_ID);
    if (value == null) {
      return MISSING_ATTEMPT;
    }
    try {
      return Math.max(-1, Long.parseLong(value));
    } catch (NumberFormatException ignored) {
      return -1;
    }
  }

  OptimizingTask schedule(
      OptimizingProcessMapper mapper,
      String token,
      int thread,
      long now,
      CapabilityTag capability) {
    long nextAttempt = Math.addExact(attempt, 1);
    OptimizingTask protocol = new OptimizingTask(runtime.getTaskId());
    protocol.setTaskInput(serializedInput);
    Map<String, String> properties = new HashMap<>();
    if (runtime.getProperties() != null) {
      properties.putAll(runtime.getProperties());
    }
    properties.put(TaskProperties.TASK_ATTEMPT_ID, Long.toString(nextAttempt));
    properties.put(TaskProperties.CAPABILITY_TAG, capability.value());
    protocol.setProperties(properties);
    return mapper.scheduleTaskFenced(
                runtime.getProcessId(), id(), token, thread, nextAttempt, now, properties)
            == 1
        ? protocol
        : null;
  }

  boolean complete(
      OptimizingProcessMapper mapper,
      TaskCompletion completion,
      byte[] persistedOutput,
      Status status,
      long now,
      long cost,
      int retries,
      boolean retrying) {
    long pid = runtime.getProcessId();
    return (retrying
            ? mapper.completeAndRetryTaskFenced(
                pid,
                id(),
                token,
                threadId,
                attempt,
                cost,
                retries,
                completion.summary,
                completion.reason)
            : mapper.completeTaskFenced(
                pid,
                id(),
                token,
                threadId,
                attempt,
                status,
                now,
                cost,
                retries,
                persistedOutput,
                completion.summary,
                completion.reason))
        == 1;
  }

  boolean timeout(OptimizingProcessMapper mapper, long now, boolean retrying) {
    long pid = runtime.getProcessId();
    return (retrying
            ? mapper.resetTaskFenced(pid, id(), attempt, true)
            : mapper.failTimedOutTaskFenced(
                pid, id(), attempt, now, "Task timeout retry limit reached"))
        == 1;
  }

  boolean matches(Status expected, String worker, int thread, long expectedAttempt) {
    return status() == expected
        && threadId == thread
        && attempt == expectedAttempt
        && Objects.equals(token, worker);
  }

  int id() {
    return runtime.getTaskId().getTaskId();
  }

  Status status() {
    return runtime.getStatus();
  }

  void clearAssignment() {
    token = null;
    threadId = -1;
    start = 0;
  }

  Attempt snapshot() {
    return new Attempt(
        new OptimizingTaskId(runtime.getProcessId(), id()), status(), attempt, token, start);
  }

  public static final class Attempt {
    public final OptimizingTaskId taskId;
    public final Status status;
    public final long attemptId;
    public final String token;
    public final long startTime;

    private Attempt(
        OptimizingTaskId taskId, Status status, long attemptId, String token, long startTime) {
      this.taskId = taskId;
      this.status = status;
      this.attemptId = attemptId;
      this.token = token;
      this.startTime = startTime;
    }
  }
}
