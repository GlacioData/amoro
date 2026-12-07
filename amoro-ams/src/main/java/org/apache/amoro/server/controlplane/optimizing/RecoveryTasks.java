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

import org.apache.amoro.TableFormat;
import org.apache.amoro.exception.RuntimeStateConflictException;
import org.apache.amoro.optimizing.BaseOptimizingInput;
import org.apache.amoro.process.ProcessStatus;
import org.apache.amoro.process.StagedTaskDescriptor;
import org.apache.amoro.server.controlplane.envelope.ControlPhase;
import org.apache.amoro.server.optimizing.TaskRuntime;
import org.apache.amoro.server.optimizing.TaskRuntime.Status;
import org.apache.amoro.server.persistence.OptimizingPayloadException;
import org.apache.amoro.server.persistence.TaskFilesPersistence;
import org.apache.amoro.server.persistence.converter.TaskRecoveryRegistry;
import org.apache.amoro.server.persistence.mapper.OptimizingProcessMapper;

import java.util.ArrayList;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.ToLongFunction;

/** Classifies the persisted tasks before offering them to the dispatch ring. */
final class RecoveryTasks {
  private final List<TaskRuntime<?>> tasks;
  private final ToLongFunction<TaskRuntime<?>> retainedBytes;
  private final Map<TaskRuntime<?>, byte[]> serializedInputs = new IdentityHashMap<>();
  private final Map<TaskRuntime<?>, Long> inputSizes = new IdentityHashMap<>();
  private final int successes;
  private final int unfinished;

  RecoveryTasks(List<TaskRuntime<?>> tasks, ToLongFunction<TaskRuntime<?>> retainedBytes) {
    this.tasks = tasks;
    this.retainedBytes = retainedBytes;
    int succeeded = 0;
    int pending = 0;
    for (TaskRuntime<?> task : tasks) {
      if (task.getStatus() == Status.SUCCESS) {
        succeeded++;
      } else if (!task.finished()) {
        pending++;
      }
    }
    successes = succeeded;
    unfinished = pending;
  }

  ControlPhase phase(ControlPhase previous, boolean canceled, boolean allowPartial) {
    if (previous == ControlPhase.COMMITTING && unfinished > 0) {
      return ControlPhase.DRAINING;
    }
    if (previous != ControlPhase.COMMITTING
        && !canceled
        && unfinished > 0
        && unfinished + successes == tasks.size()) {
      return ControlPhase.EXECUTING;
    }
    return ManagedTasks.canPublish(tasks.size(), successes, canceled, allowPartial)
        ? ControlPhase.COMMITTING
        : ControlPhase.DRAINING;
  }

  ProcessStatus outcome(ControlPhase next, ControlPhase previous, boolean canceled) {
    if (next == ControlPhase.EXECUTING || (next == ControlPhase.COMMITTING && previous == next)) {
      return null;
    }
    return ManagedTasks.outcome(tasks.size(), successes, canceled, next == ControlPhase.COMMITTING);
  }

  @SuppressWarnings("unchecked")
  void restoreInputs(byte[] blob, long pid, TableFormat format) {
    Map<Integer, BaseOptimizingInput> inputs = TaskFilesPersistence.decodeTaskInputs(blob, pid);
    TaskRecoveryRegistry codecs = TaskRecoveryRegistry.instance();
    String defaultFactory =
        format == null ? null : codecs.legacyDefaultExecutorFactory(format).orElse(null);
    for (TaskRuntime<?> task : tasks) {
      BaseOptimizingInput input = inputs.get(task.getTaskId().getTaskId());
      if (input == null && !task.finished()) {
        throw new OptimizingPayloadException(
            OptimizingPayloadException.FailureReason.DESERIALIZATION_FAILED, "Missing task input");
      }
      StagedTaskDescriptor<?, ?, ?> descriptor = task.getTaskDescriptor();
      try {
        if (descriptor != null && defaultFactory != null) {
          descriptor.ensureExecutorFactoryImpl(defaultFactory);
        }
        if (format != null) {
          codecs.validateTask(descriptor, input, format, task.getStatus());
        }
        if (!task.finished()) {
          ((StagedTaskDescriptor<BaseOptimizingInput, ?, ?>) descriptor).setInput(input);
        }
      } catch (IllegalArgumentException | ClassCastException invalid) {
        String message =
            invalid.getMessage() != null && invalid.getMessage().contains("output")
                ? "Persisted optimizing payload is unreadable: " + task.getTaskId()
                : "Invalid recovered task " + task.getTaskId();
        throw new OptimizingPayloadException(
            OptimizingPayloadException.FailureReason.DESERIALIZATION_FAILED, message, invalid);
      }
    }
  }

  long retainedBytes() {
    long bytes = 0;
    for (TaskRuntime<?> task : tasks) {
      if (!task.finished()) {
        byte[] serialized = ManagedTask.serializeInput(task);
        serializedInputs.put(task, serialized);
        long size =
            retainedBytes == null
                ? (serialized == null ? 0 : serialized.length)
                : retainedBytes.applyAsLong(task);
        inputSizes.put(task, size);
        bytes = Math.addExact(bytes, size);
      }
    }
    return bytes;
  }

  List<ManagedTask> adopt(
      OptimizingProcessMapper mapper, long tableId, long pid, ControlPhase phase, long now) {
    boolean committing = phase == ControlPhase.COMMITTING;
    if (committing
        && unfinished > 0
        && mapper.cancelUnfinishedTasksFenced(tableId, pid, now, "Recovered partial commit")
            != unfinished) {
      throw new RuntimeStateConflictException(tableId, "task_runtime");
    }
    List<ManagedTask> recovered = new ArrayList<>(tasks.size());
    for (TaskRuntime<?> task : tasks) {
      if (committing && !task.finished()) {
        continue;
      }
      int tid = task.getTaskId().getTaskId();
      long stored = mapper.selectTaskAttemptId(pid, tid);
      long attempt = Math.max(stored, ManagedTask.attemptId(task.getProperties()));
      if (!task.finished()
          && attempt > stored
          && mapper.backfillTaskAttemptId(pid, tid, attempt) != 1) {
        throw new RuntimeStateConflictException(tableId, "task_runtime");
      }
      recovered.add(
          new ManagedTask(
              task,
              attempt,
              mapper.selectTaskTimeoutRetryCount(pid, tid),
              inputSizes.getOrDefault(task, 0L),
              serializedInputs.get(task)));
    }
    return recovered;
  }
}
