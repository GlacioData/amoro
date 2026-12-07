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
import org.apache.amoro.controlplane.spi.CapabilityTag;
import org.apache.amoro.server.controlplane.envelope.ControlPhase;
import org.apache.amoro.server.optimizing.sorter.BalancedSorter;
import org.apache.amoro.server.optimizing.sorter.QuotaOccupySorter;
import org.apache.amoro.server.optimizing.sorter.SorterFactory;
import org.apache.amoro.server.table.DefaultTableRuntime;

import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

/** Capability-partitioned ready processes. A claim never holds a dispatch lock across SQL. */
public final class ManagedReadyProcessRing {
  private final Map<String, Group> groups = new ConcurrentHashMap<>();
  private final ConcurrentHashMap<Long, Entry> processIndex = new ConcurrentHashMap<>();

  public void configure(String groupName, int quotaLimit, SorterFactory sorter) {
    if (quotaLimit <= 0) {
      throw new IllegalArgumentException("Task quota must be positive");
    }
    Group group = groups.computeIfAbsent(groupName, ignored -> new Group());
    group.waitLock.lock();
    try {
      if (group.closed) {
        throw new IllegalStateException("Dispatch group was removed");
      }
      if (Group.isCustom(sorter)
          && group.registrations.stream().anyMatch(entry -> entry.legacySorterView == null)) {
        throw new IllegalArgumentException("Custom sorter requires a table runtime view");
      }
      group.registrations.forEach(ManagedReadyProcessRing::dequeue);
      group.quotaLimit = quotaLimit;
      group.sorter = sorter;
      group.order = Group.orderFor(sorter, false);
      group.orderVersion++;
      group.registrations.forEach(
          entry -> {
            if (entry.claimed) {
              entry.changedDuringClaim = true;
            } else {
              enqueue(entry);
            }
          });
      group.changed();
    } finally {
      group.waitLock.unlock();
    }
  }

  public ManagedOptimizingProcess get(long processId) {
    Entry entry = processIndex.get(processId);
    return entry == null ? null : entry.process;
  }

  public boolean register(
      String groupName,
      ManagedOptimizingProcess process,
      ControlPhase phase,
      boolean canceled,
      DefaultTableRuntime legacySorterView,
      Runnable wakeup) {
    return register(currentGroup(groupName), process, phase, canceled, legacySorterView, wakeup);
  }

  Group currentGroup(String groupName) {
    return groupName == null ? null : groups.get(groupName);
  }

  boolean register(
      Group group,
      ManagedOptimizingProcess process,
      ControlPhase phase,
      boolean canceled,
      DefaultTableRuntime legacySorterView,
      Runnable wakeup) {
    if (group == null) {
      return false;
    }
    Entry entry = new Entry(group, process, legacySorterView);
    Entry installed =
        processIndex.compute(
            process.getProcessId(),
            (id, previous) -> {
              if (previous != null
                  && (previous.process.getShardEpoch() > process.getShardEpoch()
                      || (previous.process.getShardEpoch() == process.getShardEpoch()
                          && previous.process.getSpecGeneration()
                              >= process.getSpecGeneration()))) {
                return previous;
              }
              if (!group.accepts(entry)) {
                return previous;
              }
              if (previous != null) {
                unregister(previous);
              }
              try {
                process.activate(
                    phase,
                    canceled,
                    () -> {
                      refresh(entry);
                      wakeup.run();
                    });
              } catch (IllegalStateException staleActivation) {
                return null;
              }
              group.waitLock.lock();
              try {
                if (!group.closed && (!group.customSorter() || legacySorterView != null)) {
                  group.registrations.add(entry);
                  enqueue(entry);
                  group.changed();
                  return entry;
                }
              } finally {
                group.waitLock.unlock();
              }
              process.detach();
              return null;
            });
    if (installed != entry) {
      return false;
    }
    if (!process.ownsEnvelope()) {
      removeEntry(entry);
      return false;
    }
    return true;
  }

  public void remove(long processId, long epoch) {
    processIndex.computeIfPresent(
        processId,
        (id, entry) -> entry.process.getShardEpoch() == epoch ? unregister(entry) : entry);
  }

  void remove(ManagedOptimizingProcess process) {
    Entry entry = processIndex.get(process.getProcessId());
    if (entry != null && entry.process == process) {
      removeEntry(entry);
    }
  }

  void removeTable(long tableId, long generation) {
    processIndex.forEach(
        (id, entry) -> {
          if (entry.process.getEnvelope().getTableId() == tableId
              && entry.process.getSpecGeneration() <= generation) {
            removeEntry(entry);
          }
        });
  }

  public void removeGroup(String groupName) {
    List<Entry> removed = new ArrayList<>();
    groups.computeIfPresent(
        groupName,
        (name, group) -> {
          group.waitLock.lock();
          try {
            group.closed = true;
            removed.addAll(group.registrations);
            group.changed();
          } finally {
            group.waitLock.unlock();
          }
          return null;
        });
    removed.forEach(this::removeEntry);
  }

  private void removeEntry(Entry expected) {
    processIndex.computeIfPresent(
        expected.process.getProcessId(),
        (id, entry) -> entry == expected ? unregister(entry) : entry);
  }

  private Entry unregister(Entry entry) {
    Group group = entry.group;
    group.waitLock.lock();
    try {
      entry.removed = true;
      dequeue(entry);
      group.registrations.remove(entry);
      group.changed();
    } finally {
      group.waitLock.unlock();
    }
    entry.process.detach();
    return null;
  }

  public void rankChanged(long processId) {
    Entry entry = processIndex.get(processId);
    if (entry != null) {
      refresh(entry);
    }
  }

  private void refresh(Entry entry) {
    Group group = entry.group;
    group.waitLock.lock();
    try {
      if (entry.claimed) {
        entry.changedDuringClaim = true;
      } else if (enqueue(entry)) {
        group.changed();
      }
    } finally {
      group.waitLock.unlock();
    }
  }

  private boolean enqueue(Entry entry) {
    dequeue(entry);
    if (entry.group.closed
        || entry.removed
        || entry.claimed
        || !entry.process.ownsEnvelope()
        || !entry.process.hasReadyTasks()) {
      return false;
    }
    Group group = entry.group;
    Tiers tiers =
        group.partitions.computeIfAbsent(entry.process.getCapabilityTag(), key -> new Tiers(group));
    int count = entry.process.inFlightCount();
    entry.lastOptimizingTimeMs = entry.process.getEnvelope().getLastOptimizingTimeMs();
    entry.quotaOccupancy = entry.process.getEnvelope().getQuotaOccupancy();
    entry.tier = count < group.quotaLimit ? tiers.eligible : tiers.overflow;
    entry.tier.insert(entry);
    return true;
  }

  private static void dequeue(Entry entry) {
    if (entry.tier != null) {
      entry.tier.remove(entry);
      entry.tier = null;
    }
  }

  public Runnable planningStarted(String groupName) {
    Group group = currentGroup(groupName);
    if (group == null) {
      return null;
    }
    group.waitLock.lock();
    try {
      if (group.closed) {
        return null;
      }
      group.activePlans++;
      group.changed();
      return () -> changePlanning(group, -1);
    } finally {
      group.waitLock.unlock();
    }
  }

  private static void changePlanning(Group group, int delta) {
    group.waitLock.lock();
    try {
      group.activePlans += delta;
      group.changed();
    } finally {
      group.waitLock.unlock();
    }
  }

  public OptimizingTask poll(
      String groupName,
      Set<CapabilityTag> capabilities,
      boolean breakQuotaLimit,
      String token,
      int threadId,
      long waitNanos)
      throws InterruptedException {
    Set<CapabilityTag> supported =
        capabilities == null || capabilities.isEmpty()
            ? Collections.singleton(CapabilityTag.CPU_GENERAL)
            : capabilities;
    Group group = groups.get(groupName);
    if (group == null) {
      return null;
    }
    long deadlineNanos = waitNanos > 0 ? System.nanoTime() + waitNanos : 0L;
    long remaining = waitNanos;
    Set<Entry> skipped = Collections.emptySet();
    for (; ; ) {
      long seenGen = group.dispatchGen.get();
      Entry candidate;
      int quotaLimit;
      group.waitLock.lockInterruptibly();
      try {
        if (group.closed) {
          return null;
        }
        candidate = group.best(supported, false, skipped);
        quotaLimit = group.quotaLimit;
        if (candidate == null && breakQuotaLimit && group.activePlans == 0) {
          candidate = group.best(supported, true, skipped);
          quotaLimit = Integer.MAX_VALUE;
        }
        if (candidate != null) {
          dequeue(candidate);
          candidate.claimed = true;
        } else {
          if (waitNanos > 0) {
            remaining = Math.min(remaining, deadlineNanos - System.nanoTime());
          }
          if (remaining <= 0 || group.activePlans == 0) {
            return null;
          }
          if (group.dispatchGen.get() == seenGen) {
            remaining = group.waitCond.awaitNanos(remaining);
          }
        }
      } finally {
        group.waitLock.unlock();
      }
      if (candidate != null) {
        OptimizingTask task;
        try {
          task = candidate.process.poll(token, threadId, System.currentTimeMillis(), quotaLimit);
        } finally {
          release(candidate);
        }
        if (task != null) {
          return task;
        }
        if (waitNanos > 0 && deadlineNanos - System.nanoTime() <= 0) {
          return null;
        }
        if (skipped.isEmpty()) {
          skipped = new HashSet<>();
        }
        skipped.add(candidate);
      }
    }
  }

  private void release(Entry candidate) {
    Group group = candidate.group;
    group.waitLock.lock();
    try {
      candidate.claimed = false;
      if (enqueue(candidate) && candidate.changedDuringClaim) {
        group.changed();
      }
      candidate.changedDuringClaim = false;
    } finally {
      group.waitLock.unlock();
    }
  }

  static final class Group {
    private final ReentrantLock waitLock = new ReentrantLock();
    private final Condition waitCond = waitLock.newCondition();
    private final AtomicLong dispatchGen = new AtomicLong();
    private final Map<CapabilityTag, Tiers> partitions = new HashMap<>();
    private int activePlans;
    private final Set<Entry> registrations = new HashSet<>();
    private boolean closed;
    private int quotaLimit = Integer.MAX_VALUE;
    private SorterFactory sorter;
    Comparator<Entry> order = Entry.BALANCED_ORDER;
    long orderVersion;
    private long sortedVersion;

    private void changed() {
      dispatchGen.incrementAndGet();
      waitCond.signalAll();
    }

    private boolean accepts(Entry entry) {
      waitLock.lock();
      try {
        if (customSorter() && entry.legacySorterView == null) {
          throw new IllegalArgumentException("Custom sorter requires a table runtime view");
        }
        return !closed;
      } finally {
        waitLock.unlock();
      }
    }

    @SuppressWarnings("unchecked")
    private static Comparator<Entry> orderFor(SorterFactory sorter, boolean custom) {
      if (custom) {
        Comparator<DefaultTableRuntime> comparator = sorter.createComparator();
        return Comparator.comparing((Entry entry) -> entry.legacySorterView, comparator)
            .thenComparingLong(entry -> entry.process.getProcessId());
      }
      return sorter != null && sorter.getClass() == QuotaOccupySorter.class
          ? Entry.QUOTA_ORDER
          : Entry.BALANCED_ORDER;
    }

    private static boolean isCustom(SorterFactory sorter) {
      return sorter != null
          && sorter.getClass() != BalancedSorter.class
          && sorter.getClass() != QuotaOccupySorter.class;
    }

    boolean customSorter() {
      return isCustom(sorter);
    }

    private Entry best(Set<CapabilityTag> caps, boolean overflow, Set<Entry> skipped) {
      if (customSorter() && sortedVersion != orderVersion) {
        order = orderFor(sorter, true);
        sortedVersion = orderVersion;
      }
      Entry best = null;
      for (CapabilityTag cap : caps) {
        Tiers tiers = partitions.get(cap);
        if (tiers != null) {
          Entry candidate = (overflow ? tiers.overflow : tiers.eligible).head(skipped);
          if (candidate != null && (best == null || order.compare(candidate, best) < 0)) {
            best = candidate;
          }
        }
      }
      return best;
    }
  }

  static final class Entry {
    private static final Comparator<Entry> BALANCED_ORDER =
        Comparator.comparingLong((Entry entry) -> entry.lastOptimizingTimeMs)
            .thenComparingLong(entry -> entry.process.getProcessId());
    private static final Comparator<Entry> QUOTA_ORDER =
        Comparator.comparingDouble((Entry entry) -> entry.quotaOccupancy)
            .thenComparingLong(entry -> entry.process.getProcessId());
    private final Group group;
    private final ManagedOptimizingProcess process;
    private final DefaultTableRuntime legacySorterView;
    private long lastOptimizingTimeMs;
    private double quotaOccupancy;
    private ManagedReadyTier tier;
    int index;
    private boolean claimed;
    private boolean changedDuringClaim;
    private boolean removed;

    private Entry(Group group, ManagedOptimizingProcess process, DefaultTableRuntime view) {
      this.group = group;
      this.process = process;
      this.legacySorterView = view;
    }
  }

  private static final class Tiers {
    private final ManagedReadyTier eligible;
    private final ManagedReadyTier overflow;

    private Tiers(Group group) {
      eligible = new ManagedReadyTier(group);
      overflow = new ManagedReadyTier(group);
    }
  }
}
