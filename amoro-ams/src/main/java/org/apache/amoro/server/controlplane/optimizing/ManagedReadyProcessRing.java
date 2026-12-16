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
import java.util.concurrent.atomic.LongAdder;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.LongSupplier;
import java.util.function.Supplier;
import java.util.stream.Collectors;

/** Capability-partitioned ready processes. A claim never holds a dispatch lock across SQL. */
public final class ManagedReadyProcessRing {
  private final Map<String, Group> groups = new ConcurrentHashMap<>();
  private final ConcurrentHashMap<Long, Entry> processIndex = new ConcurrentHashMap<>();

  public void configure(String groupName, int quotaLimit, SorterFactory sorter) {
    configure(groupName, quotaLimit, sorter, () -> 1L);
  }

  public void configure(
      String groupName, int quotaLimit, SorterFactory sorter, LongSupplier availableCores) {
    configure(
        groupName,
        quotaLimit,
        sorter,
        availableCores,
        ManagedOptimizingProcess.DEFAULT_MAX_TIMEOUT_RETRIES);
  }

  void configure(
      String groupName,
      int quotaLimit,
      SorterFactory sorter,
      LongSupplier availableCores,
      int maxTimeoutRetries) {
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
      group.maxTimeoutRetries = maxTimeoutRetries;
      group.availableCores = availableCores;
      group.cores = Math.max(1, availableCores.getAsLong());
      group.sorter = sorter;
      group.order = Group.orderFor(sorter, false);
      group.orderVersion++;
      group.registrations.forEach(
          entry -> {
            entry.eligibilityVersion++;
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

  List<ManagedOptimizingProcess> processes(String group) {
    return processIndex.values().stream()
        .map(entry -> entry.process)
        .filter(process -> group.equals(process.getEnvelope().getGroupName()))
        .collect(Collectors.toList());
  }

  int pendingTasks(String groupName) {
    Group group = currentGroup(groupName);
    return group == null ? 0 : group.pendingTasks.intValue();
  }

  int ackedTasks(String groupName) {
    Group group = currentGroup(groupName);
    return group == null ? 0 : group.ackedTasks.intValue();
  }

  DefaultTableRuntime runtime(long processId) {
    Entry entry = processIndex.get(processId);
    return entry == null ? null : entry.legacySorterView;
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
                    },
                    group.assignments,
                    () -> group.maxTimeoutRetries);
              } catch (IllegalStateException staleActivation) {
                return null;
              }
              group.waitLock.lock();
              try {
                if (!group.closed && (!group.customSorter() || legacySorterView != null)) {
                  group.registrations.add(entry);
                  entry.updateTaskCounts(process.pendingTasks(), process.ackedTasks());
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
      entry.updateTaskCounts(0, 0);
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
      if (entry.removed) {
        return;
      }
      entry.eligibilityVersion++;
      entry.updateTaskCounts(entry.process.pendingTasks(), entry.process.ackedTasks());
      if (entry.claimed) {
        entry.changedDuringClaim = true;
      } else if (enqueue(entry)) {
        group.changed();
      }
    } finally {
      group.waitLock.unlock();
    }
  }

  private static boolean enqueue(Entry entry) {
    dequeue(entry);
    if (entry.group.closed
        || entry.removed
        || entry.claimed
        || entry.process.getEnvelope().isDispatchBlocked()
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
    entry.tier = count < tableQuotaLimit(entry, group) ? tiers.eligible : tiers.overflow;
    entry.tier.insert(entry);
    return true;
  }

  private static int tableQuotaLimit(Entry entry, Group group) {
    double target = entry.process.getEnvelope().getTargetQuota();
    if (Double.isNaN(target)) {
      return group.quotaLimit;
    }
    return target > 1 ? (int) target : Math.max(1, (int) Math.ceil(target * group.cores));
  }

  void coresChanged(String groupName) {
    Group group = currentGroup(groupName);
    if (group != null) {
      group.waitLock.lock();
      try {
        if (!group.refreshCoreCount()) {
          group.changed();
        }
      } finally {
        group.waitLock.unlock();
      }
    }
  }

  void resetStaleTasks(String groupName, String token, int threadId) {
    Group group = currentGroup(groupName);
    if (group != null && token != null) {
      group.assignments.resetStale(token, threadId);
    }
  }

  private static void dequeue(Entry entry) {
    if (entry.tier != null) {
      entry.tier.remove(entry);
      entry.tier = null;
    }
  }

  public Runnable planningStarted(String groupName) {
    return planningStarted(groupName, null);
  }

  public Runnable planningStarted(String groupName, CapabilityTag capability) {
    Group group = currentGroup(groupName);
    if (group == null) {
      return null;
    }
    return planningStarted(
        group,
        capability == null ? Collections.emptySet() : Collections.singleton(capability),
        Collections.emptyMap());
  }

  private Runnable planningStarted(
      Group group, Set<CapabilityTag> supported, Map<Long, Long> skippedVersions) {
    group.waitLock.lock();
    try {
      if (group.closed || group.hasEligible(supported, skippedVersions)) {
        return null;
      }
      // A grant may outlive the poll and its caller-owned capability set.
      CapabilityTag[] scope = supported.toArray(new CapabilityTag[0]);
      group.changePlanning(scope, 1);
      return new Runnable() {
        private boolean finished;

        @Override
        public void run() {
          group.waitLock.lock();
          try {
            if (!finished) {
              finished = true;
              group.changePlanning(scope, -1);
            }
          } finally {
            group.waitLock.unlock();
          }
        }
      };
    } finally {
      group.waitLock.unlock();
    }
  }

  void pendingChanged(String groupName) {
    Group group = currentGroup(groupName);
    if (group != null) {
      group.waitLock.lock();
      try {
        group.changed();
      } finally {
        group.waitLock.unlock();
      }
    }
  }

  @FunctionalInterface
  interface PlanningDemand {
    long request(Set<CapabilityTag> supported, Supplier<Runnable> start);
  }

  public OptimizingTask poll(
      String groupName,
      Set<CapabilityTag> capabilities,
      boolean breakQuotaLimit,
      String token,
      int threadId,
      long waitNanos)
      throws InterruptedException {
    return poll(groupName, capabilities, breakQuotaLimit, token, threadId, waitNanos, null);
  }

  OptimizingTask poll(
      String groupName,
      Set<CapabilityTag> capabilities,
      boolean breakQuotaLimit,
      String token,
      int threadId,
      long waitNanos,
      PlanningDemand demand)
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
    long requestedGeneration = -1;
    boolean hasIntervalDeadline = false;
    long intervalDeadline = 0L;
    Map<Long, Long> skippedVersions = Collections.emptyMap();
    for (; ; ) {
      Entry candidate;
      long candidateEligibilityVersion = 0L;
      long requestGeneration = -1;
      int quotaLimit;
      group.waitLock.lockInterruptibly();
      try {
        if (group.closed) {
          return null;
        }
        group.refreshCoreCount();
        candidate = group.best(supported, false, skippedVersions);
        quotaLimit = candidate == null ? group.quotaLimit : tableQuotaLimit(candidate, group);
        long remaining = waitNanos > 0 ? deadlineNanos - System.nanoTime() : 0L;
        long intervalRemaining =
            hasIntervalDeadline ? intervalDeadline - System.nanoTime() : Long.MAX_VALUE;
        long generation = group.dispatchGen;
        // A changed generation means conditions may have changed while requesting grants.
        // Check under the condition lock before waiting to avoid losing the notification.
        if (candidate == null
            && demand != null
            && (requestedGeneration == -1
                || (remaining > 0
                    && (generation != requestedGeneration || intervalRemaining <= 0)))) {
          requestGeneration = generation;
        } else {
          if (candidate == null && breakQuotaLimit && !group.hasActivePlanning(supported)) {
            candidate = group.best(supported, true, skippedVersions);
            quotaLimit = Integer.MAX_VALUE;
          }
          if (candidate != null) {
            candidateEligibilityVersion = candidate.eligibilityVersion;
            dequeue(candidate);
            candidate.claimed = true;
          } else {
            if (remaining <= 0) {
              return null;
            }
            group.waiters++;
            try {
              group.waitCond.awaitNanos(Math.min(remaining, intervalRemaining));
            } finally {
              group.waiters--;
            }
          }
        }
      } finally {
        group.waitLock.unlock();
      }
      if (requestGeneration != -1) {
        Map<Long, Long> skipped = skippedVersions;
        long delay = demand.request(supported, () -> planningStarted(group, supported, skipped));
        requestedGeneration = requestGeneration;
        hasIntervalDeadline = delay != Long.MAX_VALUE;
        if (hasIntervalDeadline) {
          intervalDeadline = System.nanoTime() + delay;
        }
        continue;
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
        if (waitNanos > 0
            && deadlineNanos - System.nanoTime() <= 0
            && (demand == null || requestedGeneration != -1)) {
          return null;
        }
        if (skippedVersions.isEmpty()) {
          skippedVersions = new HashMap<>();
        }
        skippedVersions.put(candidate.process.getProcessId(), candidateEligibilityVersion);
      }
    }
  }

  private void release(Entry candidate) {
    Group group = candidate.group;
    group.waitLock.lock();
    try {
      candidate.claimed = false;
      if (enqueue(candidate) && (candidate.changedDuringClaim || group.waiters > 0)) {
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
    private long dispatchGen;
    private final LongAdder pendingTasks = new LongAdder();
    private final LongAdder ackedTasks = new LongAdder();
    private final Map<CapabilityTag, Tiers> partitions = new HashMap<>();
    private final Map<CapabilityTag, Integer> activePlansByCapability = new HashMap<>();
    private int unscopedActivePlans;
    private volatile int maxTimeoutRetries;
    private int waiters;
    private final Set<Entry> registrations = new HashSet<>();
    private boolean closed;
    private int quotaLimit = Integer.MAX_VALUE;
    private LongSupplier availableCores = () -> 1L;
    private long cores = 1;
    private final TaskAssignments assignments = new TaskAssignments();

    private void changePlanning(CapabilityTag[] scope, int delta) {
      if (scope.length == 0) {
        unscopedActivePlans += delta;
      } else {
        for (CapabilityTag capability : scope) {
          int count = activePlansByCapability.getOrDefault(capability, 0) + delta;
          if (count == 0) {
            activePlansByCapability.remove(capability);
          } else {
            activePlansByCapability.put(capability, count);
          }
        }
      }
      changed();
    }

    private boolean hasActivePlanning(Set<CapabilityTag> supported) {
      return unscopedActivePlans > 0
          || (!activePlansByCapability.isEmpty()
              && !Collections.disjoint(activePlansByCapability.keySet(), supported));
    }

    private boolean refreshCoreCount() {
      long available = Math.max(1, availableCores.getAsLong());
      if (cores != available) {
        cores = available;
        for (Entry entry : registrations) {
          entry.eligibilityVersion++;
          if (entry.claimed) {
            entry.changedDuringClaim = true;
          } else {
            enqueue(entry);
          }
        }
        changed();
        return true;
      }
      return false;
    }

    private SorterFactory sorter;
    Comparator<Entry> order = Entry.BALANCED_ORDER;
    long orderVersion;
    private long sortedVersion;

    private void changed() {
      dispatchGen++;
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

    private boolean hasEligible(Set<CapabilityTag> caps, Map<Long, Long> skippedVersions) {
      for (CapabilityTag cap : caps) {
        Tiers tiers = partitions.get(cap);
        if (tiers != null && tiers.eligible.hasAny(skippedVersions)) {
          return true;
        }
      }
      return false;
    }

    private Entry best(Set<CapabilityTag> caps, boolean overflow, Map<Long, Long> skippedVersions) {
      if (customSorter() && sortedVersion != orderVersion) {
        order = orderFor(sorter, true);
        sortedVersion = orderVersion;
      }
      Entry best = null;
      for (CapabilityTag cap : caps) {
        Tiers tiers = partitions.get(cap);
        if (tiers != null) {
          Entry candidate = (overflow ? tiers.overflow : tiers.eligible).head(skippedVersions);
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
    private int pendingTasks;
    private int ackedTasks;
    private long eligibilityVersion;

    boolean isSkipped(Map<Long, Long> skippedVersions) {
      if (skippedVersions.isEmpty()) {
        return false;
      }
      Long seen = skippedVersions.get(process.getProcessId());
      return seen != null && seen.longValue() == eligibilityVersion;
    }

    private void updateTaskCounts(int pending, int acked) {
      group.pendingTasks.add(pending - pendingTasks);
      group.ackedTasks.add(acked - ackedTasks);
      pendingTasks = pending;
      ackedTasks = acked;
    }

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
