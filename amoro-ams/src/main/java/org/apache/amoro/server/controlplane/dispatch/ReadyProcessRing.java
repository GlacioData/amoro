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

import org.apache.amoro.controlplane.spi.ActionUrgency;
import org.apache.amoro.controlplane.spi.CapabilityTag;
import org.apache.amoro.server.controlplane.optimizing.ManagedReadyProcessRing;
import org.apache.amoro.server.optimizing.TaskRuntime;
import org.apache.amoro.server.persistence.NestedSqlSession;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;

/** Capability-partitioned ready queues. A reservation leaves its task queued until DB commit. */
public final class ReadyProcessRing {
  private final ManagedReadyProcessRing managed = new ManagedReadyProcessRing();

  public ManagedReadyProcessRing managed() {
    return managed;
  }

  private final Map<RingKey, PartitionRing> partitions = new ConcurrentHashMap<>();
  private final Map<String, AtomicLong> groupClocks = new ConcurrentHashMap<>();
  private final Map<Long, ProcessEntry> processes = new ConcurrentHashMap<>();
  private final AtomicInteger readyProcesses = new AtomicInteger();
  private final AtomicInteger readyTasks = new AtomicInteger();
  private final LongAdder scheduled = new LongAdder();
  private final LongAdder stale = new LongAdder();
  private final LongAdder commitFailures = new LongAdder();

  public void registerProcess(
      long tableId,
      long processId,
      long shardEpoch,
      String groupName,
      ActionUrgency urgency,
      double quotaWeight,
      Map<CapabilityTag, ? extends Collection<? extends TaskRuntime<?>>> tasks) {
    Objects.requireNonNull(groupName, "groupName");
    Objects.requireNonNull(urgency, "urgency");
    checkQuota(quotaWeight);
    tasks.forEach(
        (capability, queue) -> {
          Objects.requireNonNull(capability, "capability");
          queue.forEach(task -> checkProcessId(processId, task));
        });
    ProcessEntry process =
        processes.compute(
            processId,
            (id, existing) -> {
              if (existing != null && existing.shardEpoch >= shardEpoch) {
                return existing;
              }
              if (existing != null) {
                retire(existing);
              }
              return new ProcessEntry(
                  tableId,
                  id,
                  shardEpoch,
                  groupName,
                  urgency,
                  quotaWeight,
                  groupClocks.computeIfAbsent(groupName, key -> new AtomicLong()));
            });
    if (process.shardEpoch == shardEpoch) {
      tasks.forEach(
          (capability, queue) -> queue.forEach(task -> enqueue(process, capability, task)));
    }
  }

  /** Requeues a durably PLANNED task from an active process. */
  public boolean requeueTask(long processId, CapabilityTag capability, TaskRuntime<?> task) {
    checkProcessId(processId, task);
    ProcessEntry process = processes.get(processId);
    return process != null && enqueue(process, capability, task);
  }

  private boolean enqueue(ProcessEntry process, CapabilityTag capability, TaskRuntime<?> task) {
    if (task.getStatus() != TaskRuntime.Status.PLANNED) {
      return false;
    }
    synchronized (process) {
      if (process.removed) {
        return false;
      }
      Bucket bucket =
          process.buckets.computeIfAbsent(
              capability,
              tag -> {
                PartitionRing partition =
                    partitions.computeIfAbsent(
                        new RingKey(process.groupName, tag), key -> new PartitionRing());
                return new Bucket(process, partition);
              });
      return bucket.partition.enqueue(bucket, task);
    }
  }

  public void removeProcess(long processId) {
    processes.computeIfPresent(processId, (id, process) -> retire(process));
  }

  /** Removes exactly the registration whose ownership has expired. */
  public void removeProcess(long processId, long shardEpoch) {
    processes.computeIfPresent(
        processId, (id, process) -> process.shardEpoch == shardEpoch ? retire(process) : process);
  }

  private ProcessEntry retire(ProcessEntry process) {
    synchronized (process) {
      process.removed = true;
      process.buckets.values().forEach(bucket -> bucket.partition.remove(bucket));
    }
    return null;
  }

  public void updateQuota(long processId, double quotaWeight) {
    checkQuota(quotaWeight);
    ProcessEntry process = processes.get(processId);
    if (process != null) {
      synchronized (process) {
        process.quotaWeight = quotaWeight;
        process.buckets.values().forEach(bucket -> bucket.partition.updateQuota(bucket));
      }
    }
  }

  /**
   * Attempts to schedule a task. The committer must return true only after its outermost
   * transaction commits. No ring lock is held during the database call.
   */
  public TaskRuntime<?> pollTask(
      String groupName,
      Set<CapabilityTag> optimizerCapabilities,
      String optimizerToken,
      int threadId,
      TaskScheduleCommitter scheduleCommitter) {
    if (NestedSqlSession.hasActiveSession()) {
      throw new IllegalStateException("Polling requires an independent scheduling transaction");
    }
    Set<CapabilityTag> capabilities =
        optimizerCapabilities == null || optimizerCapabilities.isEmpty()
            ? Collections.singleton(CapabilityTag.CPU_GENERAL)
            : optimizerCapabilities;
    while (true) {
      Head best = null;
      for (CapabilityTag capability : capabilities) {
        PartitionRing partition = partitions.get(new RingKey(groupName, capability));
        Head head = partition == null ? null : partition.head;
        if (head != null && (best == null || head.compareTo(best) < 0)) {
          best = head;
        }
      }
      if (best == null) {
        return null;
      }
      Bucket bucket = best.bucket;
      TaskRuntime<?> task = bucket.partition.reserve(best);
      if (task == null) {
        // Another poller moved the head. Re-rank the matching partitions before giving up.
        continue;
      }
      boolean committed;
      try {
        committed =
            scheduleCommitter.commitScheduled(bucket.process, task, optimizerToken, threadId);
      } catch (RuntimeException | Error failure) {
        commitFailures.increment();
        bucket.partition.release(bucket, false, false);
        throw failure;
      }
      if (committed) {
        NestedSqlSession.registerAfterCommit(
            () -> {
              bucket.partition.release(bucket, true, true);
              scheduled.increment();
            });
        return task;
      }
      stale.increment();
      bucket.partition.release(bucket, true, false);
    }
  }

  public boolean containsProcess(long processId, long shardEpoch) {
    ProcessEntry process = processes.get(processId);
    return process != null && !process.removed && process.shardEpoch == shardEpoch;
  }

  public int readyProcessCount() {
    return readyProcesses.get();
  }

  public int readyTaskCount() {
    return readyTasks.get();
  }

  public RingMetrics ringMetrics() {
    return new RingMetrics(
        readyProcessCount(), readyTaskCount(), scheduled.sum(), stale.sum(), commitFailures.sum());
  }

  private static void checkProcessId(long processId, TaskRuntime<?> task) {
    if (task.getProcessId() != processId) {
      throw new IllegalArgumentException("Task belongs to a different process");
    }
  }

  private static void checkQuota(double quotaWeight) {
    if (!(quotaWeight > 0) || !Double.isFinite(quotaWeight)) {
      throw new IllegalArgumentException("Quota weight must be finite and positive");
    }
  }

  @FunctionalInterface
  public interface TaskScheduleCommitter {
    boolean commitScheduled(
        ProcessEntry entry, TaskRuntime<?> task, String optimizerToken, int threadId);
  }

  public static final class ProcessEntry {
    private final long tableId;
    private final long processId;
    private final long shardEpoch;
    private final String groupName;
    private final ActionUrgency urgency;
    private final AtomicLong groupClock;
    private final AtomicInteger pending = new AtomicInteger();
    private final Map<CapabilityTag, Bucket> buckets = new HashMap<>();
    private volatile double quotaWeight;
    private volatile boolean removed;

    private ProcessEntry(
        long tableId,
        long processId,
        long shardEpoch,
        String groupName,
        ActionUrgency urgency,
        double quotaWeight,
        AtomicLong groupClock) {
      this.tableId = tableId;
      this.processId = processId;
      this.shardEpoch = shardEpoch;
      this.groupName = groupName;
      this.urgency = urgency;
      this.quotaWeight = quotaWeight;
      this.groupClock = groupClock;
    }

    public long getTableId() {
      return tableId;
    }

    public long getProcessId() {
      return processId;
    }

    public long getShardEpoch() {
      return shardEpoch;
    }

    private long taskCost() {
      return Math.max(1L, (long) (1_000_000.0 / urgency.weight() / quotaWeight));
    }
  }

  public static final class RingMetrics {
    public final int readyProcesses;
    public final int readyTasks;
    public final long scheduled;
    public final long stale;
    public final long commitFailures;

    private RingMetrics(
        int readyProcesses, int readyTasks, long scheduled, long stale, long commitFailures) {
      this.readyProcesses = readyProcesses;
      this.readyTasks = readyTasks;
      this.scheduled = scheduled;
      this.stale = stale;
      this.commitFailures = commitFailures;
    }
  }

  private static final class RingKey {
    private final String groupName;
    private final CapabilityTag capability;

    private RingKey(String groupName, CapabilityTag capability) {
      this.groupName = groupName;
      this.capability = capability;
    }

    @Override
    public boolean equals(Object other) {
      if (!(other instanceof RingKey)) {
        return false;
      }
      RingKey key = (RingKey) other;
      return groupName.equals(key.groupName) && capability.equals(key.capability);
    }

    @Override
    public int hashCode() {
      return 31 * groupName.hashCode() + capability.hashCode();
    }
  }

  private static final class Bucket {
    private final ProcessEntry process;
    private final PartitionRing partition;
    private Map<Integer, TaskRuntime<?>> tasks = new LinkedHashMap<>();
    private int heapIndex = -1;
    private boolean reserved;
    private long virtualStartNanos;
    private long virtualFinishNanos;

    private Bucket(ProcessEntry process, PartitionRing partition) {
      this.process = process;
      this.partition = partition;
    }

    private void priceTask() {
      long cost = process.taskCost();
      virtualFinishNanos = virtualStartNanos + Math.min(cost, Long.MAX_VALUE - virtualStartNanos);
    }
  }

  private static final class Head implements Comparable<Head> {
    private final Bucket bucket;
    private final long finishNanos;
    private final TaskRuntime<?> task;

    private Head(Bucket bucket) {
      this.bucket = bucket;
      this.finishNanos = bucket.virtualFinishNanos;
      this.task = bucket.tasks.values().iterator().next();
    }

    @Override
    public int compareTo(Head other) {
      int order = Long.compare(finishNanos, other.finishNanos);
      if (order == 0) {
        order = Long.compare(bucket.process.processId, other.bucket.process.processId);
      }
      return order == 0
          ? Integer.compare(task.getTaskId().getTaskId(), other.task.getTaskId().getTaskId())
          : order;
    }
  }

  /** The only mutable heap state is protected by its partition's short in-memory monitor. */
  private final class PartitionRing {
    private final List<Bucket> heap = new ArrayList<>();
    private volatile Head head;

    private synchronized boolean enqueue(Bucket bucket, TaskRuntime<?> task) {
      if (bucket.tasks.putIfAbsent(task.getTaskId().getTaskId(), task) != null) {
        return false;
      }
      readyTasks.incrementAndGet();
      if (bucket.process.pending.getAndIncrement() == 0) {
        readyProcesses.incrementAndGet();
      }
      if (bucket.tasks.size() == 1) {
        bucket.virtualStartNanos =
            Math.max(bucket.virtualStartNanos, bucket.process.groupClock.get());
        bucket.priceTask();
        insert(bucket);
      }
      return true;
    }

    private synchronized TaskRuntime<?> reserve(Head observed) {
      if (head != observed) {
        return null;
      }
      Bucket bucket = observed.bucket;
      removeFromHeap(bucket);
      if (bucket.process.removed) {
        return null;
      }
      bucket.reserved = true;
      return observed.task;
    }

    private synchronized void release(Bucket bucket, boolean dequeue, boolean charged) {
      bucket.reserved = false;
      if (bucket.tasks.isEmpty()) {
        return;
      }
      if (dequeue) {
        bucket.tasks.remove(bucket.tasks.keySet().iterator().next());
        decrement(bucket, 1);
      }
      if (charged) {
        long finish = bucket.virtualFinishNanos;
        bucket.process.groupClock.accumulateAndGet(finish, Math::max);
        bucket.virtualStartNanos = Math.max(finish, bucket.process.groupClock.get());
      }
      if (!bucket.tasks.isEmpty() && !bucket.process.removed) {
        bucket.priceTask();
        insert(bucket);
      }
    }

    private synchronized void remove(Bucket bucket) {
      removeFromHeap(bucket);
      decrement(bucket, bucket.tasks.size());
      bucket.tasks = Collections.emptyMap();
    }

    private void decrement(Bucket bucket, int count) {
      if (count > 0) {
        readyTasks.addAndGet(-count);
        if (bucket.process.pending.addAndGet(-count) == 0) {
          readyProcesses.decrementAndGet();
        }
      }
    }

    private synchronized void updateQuota(Bucket bucket) {
      if (!bucket.reserved && bucket.heapIndex >= 0) {
        bucket.priceTask();
        repair(bucket.heapIndex);
      }
    }

    private void insert(Bucket bucket) {
      bucket.heapIndex = heap.size();
      heap.add(bucket);
      repair(bucket.heapIndex);
    }

    private void removeFromHeap(Bucket bucket) {
      int index = bucket.heapIndex;
      if (index < 0) {
        return;
      }
      Bucket last = heap.remove(heap.size() - 1);
      bucket.heapIndex = -1;
      if (index < heap.size()) {
        heap.set(index, last);
        last.heapIndex = index;
        repair(index);
      } else {
        publishHead();
      }
    }

    private void repair(int index) {
      int parent = (index - 1) / 2;
      while (index > 0 && precedes(index, parent)) {
        swap(index, parent);
        index = parent;
        parent = (index - 1) / 2;
      }
      int child = 2 * index + 1;
      while (child < heap.size()) {
        if (child + 1 < heap.size() && precedes(child + 1, child)) {
          child++;
        }
        if (!precedes(child, index)) {
          break;
        }
        swap(index, child);
        index = child;
        child = 2 * index + 1;
      }
      publishHead();
    }

    private boolean precedes(int first, int second) {
      Bucket left = heap.get(first);
      Bucket right = heap.get(second);
      int order = Long.compare(left.virtualFinishNanos, right.virtualFinishNanos);
      return order < 0 || (order == 0 && left.process.processId < right.process.processId);
    }

    private void swap(int left, int right) {
      Bucket a = heap.get(left);
      Bucket b = heap.get(right);
      heap.set(left, b);
      heap.set(right, a);
      a.heapIndex = right;
      b.heapIndex = left;
    }

    private void publishHead() {
      if (heap.isEmpty()) {
        head = null;
      } else {
        Bucket root = heap.get(0);
        if (head == null
            || head.bucket != root
            || head.finishNanos != root.virtualFinishNanos
            || head.task != root.tasks.values().iterator().next()) {
          head = new Head(root);
        }
      }
    }
  }
}
