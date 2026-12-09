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

import org.apache.amoro.controlplane.spi.CapabilityTag;
import org.apache.amoro.exception.RuntimeStateConflictException;
import org.apache.amoro.server.controlplane.envelope.ControlPhase;
import org.apache.amoro.server.controlplane.envelope.TableControlEnvelope;
import org.apache.amoro.server.optimizing.sorter.BalancedSorter;
import org.apache.amoro.server.optimizing.sorter.QuotaOccupySorter;
import org.apache.amoro.server.optimizing.sorter.SorterFactory;
import org.apache.amoro.server.persistence.NestedSqlSession;
import org.apache.amoro.server.table.DefaultTableRuntime;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BooleanSupplier;
import java.util.function.IntSupplier;
import java.util.function.LongSupplier;
import java.util.function.Supplier;

/** Node-global table admission with a separate concurrency limit for each resource group. */
public final class PlanningAdmissionCoordinator {
  private static final org.slf4j.Logger LOG =
      org.slf4j.LoggerFactory.getLogger(PlanningAdmissionCoordinator.class);
  private final ConcurrentHashMap<Long, Grant> planningTables = new ConcurrentHashMap<>();
  private final ConcurrentHashMap<String, SlotLimit> planningSlots = new ConcurrentHashMap<>();
  private final org.apache.amoro.server.controlplane.commit.FencedTableTransaction transaction =
      new org.apache.amoro.server.controlplane.commit.FencedTableTransaction();
  private final PlanningMemoryBudget budget;
  private final ManagedReadyProcessRing ring;

  public PlanningAdmissionCoordinator(PlanningMemoryBudget budget, ManagedReadyProcessRing ring) {
    this.budget = Objects.requireNonNull(budget, "budget");
    this.ring = Objects.requireNonNull(ring, "ring");
  }

  public void configure(String group, int maxParallelism) {
    if (maxParallelism <= 0) {
      throw new IllegalArgumentException("Invalid planning configuration for " + group);
    }
    planningSlots.compute(
        group,
        (name, slots) -> {
          SlotLimit limit = slots == null ? new SlotLimit() : slots;
          limit.configure(maxParallelism);
          return limit;
        });
  }

  public void removeGroup(String group) {
    SlotLimit slots = planningSlots.remove(group);
    if (slots != null) {
      synchronized (slots) {
        slots.configure(0);
        slots.pending.clear();
        for (Grant grant : new ArrayList<>(slots.grants.values())) {
          releaseUnclaimed(grant);
        }
      }
    }
  }

  public long reserveAnalysis(TableControlEnvelope envelope, long bytes) {
    synchronized (envelope) {
      return envelope.isDetached()
          ? 0
          : budget.reserveAnalysis(
              envelope.getTableId(), envelope.useManagedSpecGeneration(), bytes);
    }
  }

  void registerPending(
      TableControlEnvelope envelope,
      long processId,
      DefaultTableRuntime runtime,
      CapabilityTag capability,
      BooleanSupplier eligible,
      BooleanSupplier wakeUp) {
    String group = envelope.getGroupName();
    SlotLimit slots = group == null ? null : planningSlots.get(group);
    if (slots == null) {
      return;
    }
    Pending entry = new Pending(envelope, processId, runtime, capability, eligible, wakeUp);
    synchronized (slots) {
      long tableId = envelope.getTableId();
      Grant active = slots.grants.get(tableId);
      if (slots.limit == 0
          || planningSlots.get(group) != slots
          || !entry.isPending()
          || (active != null
              && active.envelope == envelope
              && active.generation == entry.generation)) {
        return;
      }
      Pending previous = slots.pending.get(tableId);
      if (previous != null
          && previous.envelope == envelope
          && previous.processId == processId
          && previous.generation == entry.generation
          && previous.epoch == entry.epoch) {
        return;
      }
      slots.pending.put(tableId, entry);
    }
    ring.pendingChanged(group);
  }

  long requestPlanning(
      String group,
      SorterFactory sorter,
      LongSupplier onlineCores,
      Set<CapabilityTag> capabilities,
      Supplier<Runnable> start) {
    SlotLimit slots = planningSlots.get(group);
    long cores = onlineCores.getAsLong();
    if (slots == null || cores <= 0L) {
      return Long.MAX_VALUE;
    }
    List<Pending> candidates;
    synchronized (slots) {
      if (slots.available() == 0 || slots.pending.isEmpty()) {
        return Long.MAX_VALUE;
      }
      candidates = new ArrayList<>(slots.pending.values());
    }
    long earliest = Long.MAX_VALUE;
    long now = System.currentTimeMillis();
    List<Pending> eligible = new ArrayList<>();
    for (Pending entry : candidates) {
      if (!entry.isPending()
          || !capabilities.contains(entry.capability)
          || isPlanning(entry.envelope.getTableId())
          || entry.envelope.isDispatchBlocked()
          || !isEligible(entry)) {
        continue;
      }
      long pause = minPlanDelayMillis(entry.runtime, now);
      if (pause > 0L) {
        earliest = Math.min(earliest, pause);
      } else {
        eligible.add(entry);
      }
    }
    sortPending(eligible, sorter, cores);
    Map<Grant, BooleanSupplier> granted = new LinkedHashMap<>();
    try {
      synchronized (slots) {
        for (Pending entry : eligible) {
          if (slots.available() == 0 || onlineCores.getAsLong() <= 0L) {
            break;
          }
          long tableId = entry.envelope.getTableId();
          if (slots.pending.get(tableId) != entry
              || !entry.isPending()
              || entry.envelope.isDispatchBlocked()) {
            continue;
          }
          Grant grant =
              reserve(
                  slots,
                  entry.envelope,
                  entry.processId,
                  entry.generation,
                  entry.epoch,
                  entry.group);
          if (grant == null) {
            continue;
          }
          if (!startGrant(grant, start)) {
            break;
          }
          slots.pending.remove(tableId);
          granted.put(grant, entry.wakeUp);
        }
      }
    } finally {
      // The mailbox can acquire its scheduler lock and re-enter group code.
      granted.forEach(this::wakeGranted);
    }
    return earliest == Long.MAX_VALUE
        ? Long.MAX_VALUE
        : TimeUnit.MILLISECONDS.toNanos(
            Math.max(0L, earliest - (System.currentTimeMillis() - now)));
  }

  private static boolean isEligible(Pending entry) {
    try {
      return entry.eligible.getAsBoolean();
    } catch (RuntimeException failure) {
      LOG.warn(
          "Could not check planning eligibility for table {}",
          entry.envelope.getTableId(),
          failure);
      return false;
    }
  }

  private static void sortPending(List<Pending> eligible, SorterFactory sorter, long cores) {
    if (eligible.size() < 2) {
      return;
    }
    boolean balanced = sorter == null || sorter.getClass() == BalancedSorter.class;
    boolean quota = !balanced && sorter.getClass() == QuotaOccupySorter.class;
    if (!balanced && !quota) {
      eligible.sort(
          Comparator.comparing(
              (Pending entry) -> entry.runtime, Comparator.nullsLast(sorter.createComparator())));
      return;
    }
    IntSupplier threadCount = () -> (int) Math.max(1L, cores);
    List<RankedPending> ranked = new ArrayList<>(eligible.size());
    for (Pending entry : eligible) {
      DefaultTableRuntime runtime = entry.runtime;
      long lastOptimizingTime = 0L;
      double quotaOccupancy = 0D;
      if (runtime != null) {
        if (balanced) {
          lastOptimizingTime =
              Math.max(
                  runtime.getLastFullOptimizingTime(),
                  Math.max(
                      runtime.getLastMajorOptimizingTime(), runtime.getLastMinorOptimizingTime()));
        } else {
          quotaOccupancy =
              runtime.getClass() == DefaultTableRuntime.class
                  ? runtime.calculateQuotaOccupy(threadCount)
                  : runtime.calculateQuotaOccupy();
        }
      }
      ranked.add(new RankedPending(entry, lastOptimizingTime, quotaOccupancy));
    }
    Comparator<RankedPending> nullsLast =
        Comparator.comparing(entry -> entry.pending.runtime == null);
    ranked.sort(
        balanced
            ? nullsLast.thenComparingLong(entry -> entry.lastOptimizingTime)
            : nullsLast.thenComparingDouble(entry -> entry.quotaOccupancy));
    eligible.clear();
    ranked.forEach(entry -> eligible.add(entry.pending));
  }

  private void wakeGranted(Grant grant, BooleanSupplier wakeUp) {
    try {
      if (!wakeUp.getAsBoolean()) {
        releaseUnclaimed(grant);
      }
    } catch (RuntimeException | Error failure) {
      releaseUnclaimed(grant);
      LOG.warn("Could not wake pending table {} for planning", grant.tableId(), failure);
    }
  }

  public static long minPlanDelayMillis(DefaultTableRuntime runtime, long now) {
    return runtime == null
        ? 0L
        : runtime.getOptimizingConfig().getMinPlanInterval() - (now - runtime.getLastPlanTime());
  }

  boolean hasGrant(TableControlEnvelope envelope, long processId) {
    return grantFor(envelope, processId) != null;
  }

  private Grant grantFor(TableControlEnvelope envelope, long processId) {
    Grant grant = planningTables.get(envelope.getTableId());
    return grant != null
            && grant.active
            && planningSlots.get(grant.group) == grant.slots
            && grant.envelope == envelope
            && grant.processId == processId
            && sameLease(envelope, grant.generation, grant.epoch, grant.group)
        ? grant
        : null;
  }

  void withdrawPending(TableControlEnvelope envelope, String group) {
    SlotLimit slots = planningSlots.get(group);
    if (slots != null) {
      synchronized (slots) {
        long tableId = envelope.getTableId();
        Pending entry = slots.pending.get(tableId);
        if (entry != null && entry.envelope == envelope) {
          slots.pending.remove(tableId);
          ring.pendingChanged(group);
        }
        Grant grant = slots.grants.get(tableId);
        if (grant != null && grant.envelope == envelope && grant.processId > 0) {
          releaseUnclaimed(grant);
        }
      }
    }
  }

  boolean planGranted(
      TableControlEnvelope envelope,
      long processId,
      BooleanSupplier eligible,
      BooleanSupplier owned,
      Supplier<PlannedWork> work) {
    Grant grant = grantFor(envelope, processId);
    return grant != null && runPlan(grant, eligible, owned, work);
  }

  /** Runs planning before opening the transaction that publishes its tasks. */
  public boolean plan(
      TableControlEnvelope envelope,
      BooleanSupplier eligible,
      BooleanSupplier owned,
      Supplier<PlannedWork> work) {
    long generation = envelope.useManagedSpecGeneration();
    long epoch = envelope.getShardEpoch();
    String group = envelope.getGroupName();
    SlotLimit slots = group == null ? null : planningSlots.get(group);
    if (slots == null || !current(envelope, generation, epoch, group, eligible, owned)) {
      return false;
    }
    Grant grant;
    synchronized (slots) {
      grant = reserve(slots, envelope, 0L, generation, epoch, group);
      if (grant == null || !startGrant(grant, () -> ring.planningStarted(group))) {
        return false;
      }
    }
    return runPlan(grant, eligible, owned, work);
  }

  private Grant reserve(
      SlotLimit slots,
      TableControlEnvelope envelope,
      long processId,
      long generation,
      long epoch,
      String group) {
    if (slots.available() == 0
        || planningSlots.get(group) != slots
        || slots.grants.containsKey(envelope.getTableId())
        || !sameLease(envelope, generation, epoch, group)) {
      return null;
    }
    Grant grant = new Grant(slots, envelope, processId, generation, epoch, group);
    return planningTables.putIfAbsent(grant.tableId(), grant) == null ? grant : null;
  }

  private boolean startGrant(Grant grant, Supplier<Runnable> start) {
    try {
      grant.finish = start.get();
      if (grant.finish == null) {
        return false;
      }
      grant.slots.grants.put(grant.tableId(), grant);
      grant.active = true;
      return true;
    } finally {
      if (grant.finish == null) {
        planningTables.remove(grant.tableId(), grant);
      }
    }
  }

  private void releaseUnclaimed(Grant grant) {
    synchronized (grant.slots) {
      if (grant.used.compareAndSet(false, true)) {
        release(grant);
      }
    }
  }

  private void release(Grant grant) {
    synchronized (grant.slots) {
      if (grant.slots.grants.remove(grant.tableId(), grant)) {
        grant.active = false;
        planningTables.remove(grant.tableId(), grant);
        grant.finish.run();
      }
    }
  }

  private boolean runPlan(
      Grant grant, BooleanSupplier eligible, BooleanSupplier owned, Supplier<PlannedWork> work) {
    if (!grant.used.compareAndSet(false, true)) {
      return false;
    }
    try {
      return publishPlan(grant, eligible, owned, work);
    } finally {
      release(grant);
    }
  }

  private boolean publishPlan(
      Grant grant, BooleanSupplier eligible, BooleanSupplier owned, Supplier<PlannedWork> work) {
    TableControlEnvelope envelope = grant.envelope;
    long tableId = grant.tableId();
    long generation = grant.generation;
    long epoch = grant.epoch;
    int profile = envelope.getConfigProfileId();
    long configVersion = envelope.getConfigVersion();
    BooleanSupplier fence =
        () ->
            envelope.getConfigProfileId() == profile
                && envelope.getConfigVersion() == configVersion
                && planningSlots.get(grant.group) == grant.slots
                && planningTables.get(tableId) == grant
                && current(envelope, generation, epoch, grant.group, eligible, owned);
    boolean published = false;
    try {
      if (!fence.getAsBoolean()) {
        return false;
      }
      PlannedWork planned = work.get();
      if (planned == null
          || !fence.getAsBoolean()
          || !budget.reservePayload(tableId, generation, planned.payloadBytes)) {
        return false;
      }
      published =
          transaction.execute(
              tableId,
              epoch,
              planned.identifier,
              session -> {
                if (!fence.getAsBoolean()) {
                  return false;
                }
                boolean committed = planned.publish.commit(session, fence);
                if (!fence.getAsBoolean()) {
                  throw new RuntimeStateConflictException(tableId, "planning generation");
                }
                return committed;
              });
      return published;
    } finally {
      if (published) {
        budget.releaseAnalysis(tableId, generation);
      } else {
        budget.detach(tableId, generation);
      }
    }
  }

  PlanningMemoryBudget budget() {
    return budget;
  }

  public long detach(TableControlEnvelope envelope) {
    long generation;
    String group;
    synchronized (envelope) {
      generation = envelope.useManagedSpecGeneration();
      group = envelope.getGroupName();
      envelope.incrementSpecGeneration();
      budget.detach(envelope.getTableId(), generation);
    }
    if (group != null) {
      withdrawPending(envelope, group);
    }
    Grant grant = planningTables.get(envelope.getTableId());
    if (grant != null && grant.envelope == envelope && grant.generation == generation) {
      releaseUnclaimed(grant);
      // A detached lease no longer excludes a replacement in another group. The old worker still
      // owns its local slot and its ready-ring permit until it exits.
      planningTables.remove(grant.tableId(), grant);
    }
    return generation;
  }

  public int availableSlots(String group) {
    SlotLimit slots = planningSlots.get(group);
    return slots == null ? 0 : slots.available();
  }

  public boolean isPlanning(long tableId) {
    return planningTables.containsKey(tableId);
  }

  private static final class SlotLimit {
    private int limit;
    private final Map<Long, Pending> pending = new LinkedHashMap<>();
    private final Map<Long, Grant> grants = new LinkedHashMap<>();

    synchronized void configure(int updated) {
      limit = updated;
    }

    synchronized int available() {
      return Math.max(0, limit - grants.size());
    }
  }

  private static final class Grant {
    private final SlotLimit slots;
    private final TableControlEnvelope envelope;
    private final long processId;
    private final long generation;
    private final long epoch;
    private final String group;
    private final AtomicBoolean used = new AtomicBoolean();
    private Runnable finish;
    private volatile boolean active;

    private Grant(
        SlotLimit slots,
        TableControlEnvelope envelope,
        long processId,
        long generation,
        long epoch,
        String group) {
      this.slots = slots;
      this.envelope = envelope;
      this.processId = processId;
      this.generation = generation;
      this.epoch = epoch;
      this.group = group;
    }

    private long tableId() {
      return envelope.getTableId();
    }
  }

  private static final class Pending {
    private final TableControlEnvelope envelope;
    private final long processId;
    private final DefaultTableRuntime runtime;
    private final CapabilityTag capability;
    private final long generation;
    private final long epoch;
    private final String group;
    private final BooleanSupplier eligible;
    private final BooleanSupplier wakeUp;

    private Pending(
        TableControlEnvelope envelope,
        long processId,
        DefaultTableRuntime runtime,
        CapabilityTag capability,
        BooleanSupplier eligible,
        BooleanSupplier wakeUp) {
      this.envelope = envelope;
      this.processId = processId;
      this.runtime = runtime;
      this.capability = capability == null ? CapabilityTag.CPU_GENERAL : capability;
      this.generation = envelope.useManagedSpecGeneration();
      this.epoch = envelope.getShardEpoch();
      this.group = envelope.getGroupName();
      this.eligible = eligible;
      this.wakeUp = wakeUp;
    }

    private boolean isPending() {
      return sameLease(envelope, generation, epoch, group)
          && envelope.getPhase() == ControlPhase.IDLE
          && envelope.getActiveProcessId() == processId;
    }
  }

  private static final class RankedPending {
    private final Pending pending;
    private final long lastOptimizingTime;
    private final double quotaOccupancy;

    private RankedPending(Pending pending, long lastOptimizingTime, double quotaOccupancy) {
      this.pending = pending;
      this.lastOptimizingTime = lastOptimizingTime;
      this.quotaOccupancy = quotaOccupancy;
    }
  }

  private static boolean current(
      TableControlEnvelope envelope,
      long generation,
      long epoch,
      String group,
      BooleanSupplier eligible,
      BooleanSupplier owned) {
    return sameLease(envelope, generation, epoch, group)
        && eligible.getAsBoolean()
        && owned.getAsBoolean();
  }

  private static boolean sameLease(
      TableControlEnvelope envelope, long generation, long epoch, String group) {
    return !envelope.isDetached()
        && Objects.equals(group, envelope.getGroupName())
        && envelope.getSpecGeneration() == generation
        && envelope.getShardEpoch() == epoch;
  }

  public static final class PlannedWork {
    private final long payloadBytes;
    private final Publisher publish;
    private final org.apache.amoro.table.TableIdentifier identifier;

    public boolean publish(NestedSqlSession session, BooleanSupplier fence) {
      return publish.commit(session, fence);
    }

    public PlannedWork(long payloadBytes, Publisher publish) {
      this(payloadBytes, null, publish);
    }

    public PlannedWork(
        long payloadBytes, org.apache.amoro.table.TableIdentifier identifier, Publisher publish) {
      this.identifier = identifier;
      if (payloadBytes < 0) {
        throw new IllegalArgumentException("Negative payload reservation");
      }
      this.payloadBytes = payloadBytes;
      this.publish = Objects.requireNonNull(publish, "publish");
    }
  }

  @FunctionalInterface
  public interface Publisher {
    /** Tests the fence again inside the publication transaction and reports durable success. */
    boolean commit(NestedSqlSession session, BooleanSupplier fence);
  }
}
