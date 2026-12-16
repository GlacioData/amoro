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

package org.apache.amoro.server.controlplane.dispatch;

import org.apache.amoro.optimizing.TaskProperties;
import org.apache.amoro.server.controlplane.envelope.ControlPhase;
import org.apache.amoro.server.controlplane.optimizing.ManagedOptimizingProcess;
import org.apache.amoro.server.controlplane.optimizing.ManagedTask;
import org.apache.amoro.server.optimizing.TaskRuntime;
import org.apache.amoro.server.optimizing.TaskRuntime.Status;

import java.util.Map;
import java.util.Objects;
import java.util.function.Predicate;

/** Selects timed-out attempts on local shards and delegates the atomic retry to the task owner. */
public final class TaskTimeoutReaper {
  private final long ackTimeoutMs;
  private final long executeTimeoutMs;

  public TaskTimeoutReaper(long ackTimeoutMs, long executeTimeoutMs) {
    this.ackTimeoutMs = ackTimeoutMs;
    this.executeTimeoutMs = executeTimeoutMs;
  }

  public void reap(
      ManagedOptimizingProcess process,
      long now,
      int maxTimeoutRetryCount,
      Predicate<String> deadToken) {
    resetMatching(
        process,
        now,
        maxTimeoutRetryCount,
        attempt -> shouldRetry(attempt.status, attempt.token, attempt.startTime, now, deadToken));
  }

  public void evict(
      ManagedOptimizingProcess process, long now, int maxTimeoutRetryCount, String token) {
    resetMatching(process, now, maxTimeoutRetryCount, attempt -> token.equals(attempt.token));
  }

  private static void resetMatching(
      ManagedOptimizingProcess process,
      long now,
      int maxTimeoutRetryCount,
      Predicate<ManagedTask.Attempt> matches) {
    for (ManagedTask.Attempt attempt : process.inFlightTasks()) {
      if (matches.test(attempt)) {
        // An exhausted attempt can drain its siblings in the same transaction.
        if (process.isDetached() || process.getPhase() != ControlPhase.EXECUTING) {
          return;
        }
        process.timeoutReset(
            attempt.taskId, attempt.status, attempt.attemptId, now, maxTimeoutRetryCount);
      }
    }
  }

  public void reap(
      Iterable<TaskRuntime<?>> tasks,
      long now,
      Predicate<TaskRuntime<?>> owned,
      Predicate<String> deadToken,
      RetryIfCurrent retry) {
    for (TaskRuntime<?> task : tasks) {
      Status status = task.getStatus();
      if (status != Status.SCHEDULED && status != Status.ACKED) {
        continue;
      }
      String attempt = attemptId(task);
      if (shouldRetry(task, now, deadToken) && owned.test(task)) {
        retry.reset(
            task,
            current ->
                current.getStatus() == status
                    && Objects.equals(attempt, attemptId(current))
                    && owned.test(current)
                    && shouldRetry(current, now, deadToken));
      }
    }
  }

  private boolean shouldRetry(TaskRuntime<?> task, long now, Predicate<String> deadToken) {
    return shouldRetry(task.getStatus(), task.getToken(), task.getStartTime(), now, deadToken);
  }

  private boolean shouldRetry(
      Status status, String token, long start, long now, Predicate<String> deadToken) {
    long timeout = status == Status.SCHEDULED ? ackTimeoutMs : executeTimeoutMs;
    return (timeout > 0 && start > 0 && now - start >= timeout)
        || (token != null && deadToken.test(token));
  }

  private static String attemptId(TaskRuntime<?> task) {
    Map<String, String> properties = task.getTaskDescriptor().getProperties();
    return properties == null ? null : properties.get(TaskProperties.TASK_ATTEMPT_ID);
  }

  @FunctionalInterface
  public interface RetryIfCurrent {
    /** Evaluates the guard and resets the attempt under the same task mutation lock. */
    void reset(TaskRuntime<?> task, Predicate<TaskRuntime<?>> guard);
  }
}
