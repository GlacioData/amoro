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

import org.apache.amoro.process.ProcessStatus;
import org.apache.amoro.server.optimizing.TaskRuntime.Status;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;
import java.util.stream.Collectors;

/** Task storage and its committed projections, accessed under the owning process lock. */
final class ManagedTasks {
  private final long tableId;
  private final long generation;
  private final QuotaLedger quota;
  private final PlanningMemoryBudget budget;
  private final Map<Integer, ManagedTask> taskMap = new LinkedHashMap<>();
  private final ArrayDeque<ManagedTask> readyTaskQueue = new ArrayDeque<>();
  private int unfinished;
  private int acked;
  private int successes;

  ManagedTasks(
      long tableId,
      long processId,
      long generation,
      QuotaLedger quota,
      PlanningMemoryBudget budget,
      Collection<ManagedTask> tasks) {
    this.tableId = tableId;
    this.generation = generation;
    this.quota = quota;
    this.budget = budget;
    for (ManagedTask task : tasks) {
      if (task.runtime.getProcessId() != processId
          || task.runtime.getTableId() != tableId
          || taskMap.putIfAbsent(task.id(), task) != null) {
        throw new IllegalArgumentException("Task has invalid process, table or duplicate identity");
      }
      if (task.status() == Status.SUCCESS) {
        successes++;
      }
      if (!task.runtime.finished()) {
        unfinished++;
      }
      if (task.status() == Status.PLANNED) {
        readyTaskQueue.add(task);
      } else if (task.status() == Status.ACKED) {
        acked++;
      }
    }
  }

  static boolean canPublish(int total, int successes, boolean canceled, boolean allowPartial) {
    return successes > 0 && (allowPartial || (!canceled && successes == total));
  }

  static ProcessStatus outcome(int total, int successes, boolean canceled, boolean publish) {
    return publish && successes == total
        ? ProcessStatus.SUCCESS
        : canceled ? ProcessStatus.CLOSED : ProcessStatus.FAILED;
  }

  long generation() {
    return generation;
  }

  ManagedTask peek() {
    return readyTaskQueue.peek();
  }

  ManagedTask get(int id) {
    return taskMap.get(id);
  }

  int unfinished() {
    return unfinished;
  }

  int acked() {
    return acked;
  }

  int successes() {
    return successes;
  }

  int size() {
    return taskMap.size();
  }

  void scheduled(
      ManagedTask task, String token, int thread, long now, Map<String, String> properties) {
    readyTaskQueue.remove();
    task.attempt++;
    task.token = token;
    task.threadId = thread;
    task.start = now;
    task.runtime.projectScheduled(token, thread, now, properties);
    quota.onScheduled(tableId);
  }

  void ack(ManagedTask task) {
    task.runtime.setStatus(Status.ACKED);
    acked++;
  }

  void reset(ManagedTask task) {
    clearAssignment(task);
    task.runtime.setStatus(Status.PLANNED);
    readyTaskQueue.add(task);
  }

  private void clearAssignment(ManagedTask task) {
    if (task.status() == Status.ACKED) {
      acked--;
    }
    task.clearAssignment();
  }

  void completeTerminal(ManagedTask task, Status status, long outputBytes) {
    clearAssignment(task);
    task.runtime.setStatus(status);
    unfinished--;
    if (status == Status.SUCCESS) {
      successes++;
    }
    task.releaseInput();
    task.outputBytes = outputBytes;
  }

  boolean tradeTaskPayload(long releaseInputBytes, long reserveOutputBytes, long[] actualReleased) {
    return budget.tradePayload(
        tableId, generation, releaseInputBytes, reserveOutputBytes, actualReleased);
  }

  void revertTaskPayload(long outputBytes, long actualReleasedInput) {
    budget.tradePayload(tableId, generation, outputBytes, actualReleasedInput);
  }

  void releaseCompletedOutputs() {
    for (ManagedTask task : taskMap.values()) {
      if (task.outputBytes > 0L) {
        long bytes = task.outputBytes;
        task.releaseOutput();
        budget.releasePayload(tableId, generation, bytes);
      }
    }
  }

  void terminal(ManagedTask task, Status status) {
    clearAssignment(task);
    task.runtime.setStatus(status);
    unfinished--;
    if (status == Status.SUCCESS) {
      successes++;
    }
    task.releaseInput();
    budget.releasePayload(tableId, generation, task.inputBytes);
  }

  void cancelUnfinished() {
    for (ManagedTask task : taskMap.values()) {
      if (!task.runtime.finished()) {
        terminal(task, Status.CANCELED);
      }
    }
    readyTaskQueue.clear();
    quota.onProcessTerminatedOrDetached(tableId);
  }

  void detach(boolean active) {
    if (active) {
      quota.onProcessTerminatedOrDetached(tableId);
      budget.detach(tableId, generation);
    }
    readyTaskQueue.clear();
    taskMap.clear();
  }

  void recomputeQuota() {
    quota.recomputeFromTasks(
        tableId, taskMap.values().stream().map(ManagedTask::status).collect(Collectors.toList()));
  }

  List<org.apache.amoro.server.optimizing.TaskRuntime<?>> runtimes() {
    return taskMap.values().stream().map(task -> task.runtime).collect(Collectors.toList());
  }

  List<ManagedTask.Attempt> inFlight() {
    List<ManagedTask.Attempt> attempts = new ArrayList<>();
    for (ManagedTask task : taskMap.values()) {
      if (QuotaLedger.isInFlight(task.status())) {
        attempts.add(task.snapshot());
      }
    }
    return attempts;
  }

  void forEachAcked(Consumer<ManagedTask> consumer) {
    taskMap.values().stream().filter(task -> task.status() == Status.ACKED).forEach(consumer);
  }
}
