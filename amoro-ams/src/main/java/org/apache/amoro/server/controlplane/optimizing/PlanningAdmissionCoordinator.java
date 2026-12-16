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

import javax.annotation.Nullable;

import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashSet;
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
  // Direct plans use zero and legacy checkpoint-backed requests use their positive process id.
  static final long TABLE_DEMAND = -1L;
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

  /** Registers revocable demand without allocating a process or changing the table's phase. */
  public void registerPending(
      TableControlEnvelope envelope,
      DefaultTableRuntime runtime,
      CapabilityTag capability,
      BooleanSupplier eligible,
      BooleanSupplier wakeUp) {
    registerPending(envelope, runtime, capability, envelope.getPendingUrgency(), eligible, wakeUp);
  }

  public void registerPending(
      TableControlEnvelope envelope,
      DefaultTableRuntime runtime,
      CapabilityTag capability,
      int urgency,
      BooleanSupplier eligible,
      BooleanSupplier wakeUp) {
    registerPendingCapabilities(
        envelope, runtime, Collections.singleton(capability), urgency, eligible, wakeUp);
  }

  /** Tries candidates in iteration order, defaulting to CPU_GENERAL if none are specified. */
  public void registerPendingCapabilities(
      TableControlEnvelope envelope,
      DefaultTableRuntime runtime,
      @Nullable Set<CapabilityTag> capabilities,
      int urgency,
      BooleanSupplier eligible,
      BooleanSupplier wakeUp) {
    registerPending(envelope, TABLE_DEMAND, runtime, capabilities, urgency, eligible, wakeUp);
  }

  void registerPending(
      TableControlEnvelope envelope,
      long processId,
      DefaultTableRuntime runtime,
      CapabilityTag capability,
      BooleanSupplier eligible,
      BooleanSupplier wakeUp) {
    registerPending(
        envelope, processId, runtime, Collections.singleton(capability), 0, eligible, wakeUp);
  }

  private void registerPending(
      TableControlEnvelope envelope,
      long processId,
      DefaultTableRuntime runtime,
      @Nullable Set<CapabilityTag> capabilities,
      int urgency,
      BooleanSupplier eligible,
      BooleanSupplier wakeUp) {
    String group = envelope.getGroupName();
    SlotLimit slots = group == null ? null : planningSlots.get(group);
    if (slots == null) {
      return;
    }
    Pending entry =
        new Pending(envelope, processId, runtime, capabilities, urgency, eligible, wakeUp);
    Grant replaced = null;
    synchronized (slots) {
      long tableId = envelope.getTableId();
      if (slots.limit == 0
          || planningSlots.get(group) != slots
          || !group.equals(entry.group)
          || !entry.isPending()) {
        return;
      }
      Grant active = slots.grants.get(tableId);
      if (active != null) {
        if (active.processId == 0 || active.matches(entry) || !releaseUnclaimed(active)) {
          return;
        }
        replaced = active;
      }
      Pending previous = slots.pending.get(tableId);
      if (previous != null
          && previous.envelope == envelope
          && previous.processId == processId
          && previous.generation == entry.generation
          && previous.epoch == entry.epoch
          && previous.urgency == urgency
          && previous.capabilities.equals(entry.capabilities)
          && previous.runtime == runtime) {
        return;
      }
      slots.pending.put(tableId, entry);
    }
    ring.pendingChanged(group);
    if (replaced != null) {
      replaced.handoff();
    }
  }

  long requestPlanning(
      String group,
      SorterFactory sorter,
      LongSupplier onlineCores,
      Set<CapabilityTag> capabilities,
      Supplier<Runnable> start) {
    // A single-capability poll already has the exact scope and its skipped-task snapshot.
    return requestPlanning(
        planningSlots.get(group),
        sorter,
        onlineCores,
        capabilities,
        capabilities.size() == 1 ? start : null,
        false);
  }

  private long requestPlanning(
      SlotLimit slots,
      SorterFactory sorter,
      LongSupplier onlineCores,
      Set<CapabilityTag> capabilities,
      @Nullable Supplier<Runnable> start,
      boolean handoff) {
    long cores = onlineCores.getAsLong();
    if (slots == null || cores <= 0L) {
      return Long.MAX_VALUE;
    }
    List<Pending> candidates;
    int remaining;
    synchronized (slots) {
      remaining = slots.available();
      if (remaining == 0 || slots.pending.isEmpty()) {
        return Long.MAX_VALUE;
      }
      if (handoff) {
        remaining = 1;
      }
      candidates = new ArrayList<>(slots.pending.values());
    }
    long earliest = Long.MAX_VALUE;
    long now = System.currentTimeMillis();
    List<Pending> eligible = new ArrayList<>();
    for (Pending entry : candidates) {
      if (!entry.isPending()
          || entry.firstMatch(capabilities) == null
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
    Runnable next = null;
    for (Pending entry : eligible) {
      CapabilityTag matched = entry.firstMatch(capabilities);
      if (matched == null) {
        continue;
      }
      Grant grant;
      synchronized (slots) {
        if (slots.available() == 0 || onlineCores.getAsLong() <= 0L) {
          break;
        }
        long tableId = entry.envelope.getTableId();
        if (slots.pending.get(tableId) != entry
            || !entry.isPending()
            || entry.envelope.isDispatchBlocked()) {
          continue;
        }
        if (entry.processId == TABLE_DEMAND && next == null) {
          // Share the worker's capabilities, never a poller's mutable skipped-task map.
          Set<CapabilityTag> supported = handoff ? capabilities : new HashSet<>(capabilities);
          next = () -> requestPlanning(slots, sorter, onlineCores, supported, null, true);
        }
        grant =
            reserve(
                slots,
                entry.envelope,
                entry.processId,
                entry.generation,
                entry.epoch,
                entry.group,
                matched);
        if (grant == null) {
          continue;
        }
        grant.handoff = entry.processId == TABLE_DEMAND ? next : null;
        if (!startGrant(grant, start)) {
          break;
        }
        slots.pending.remove(tableId);
      }
      // Mailboxes may re-enter group code. A rejected wake leaves this permit for the next entry.
      if (wakeGranted(grant, entry.wakeUp) && --remaining == 0) {
        break;
      }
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
    Comparator<Pending> urgency =
        Comparator.comparingInt((Pending entry) -> entry.urgency).reversed();
    if (!balanced && !quota) {
      eligible.sort(
          urgency.thenComparing(
              entry -> entry.runtime, Comparator.nullsLast(sorter.createComparator())));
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
        Comparator.comparing((RankedPending entry) -> entry.pending, urgency)
            .thenComparing(entry -> entry.pending.runtime == null);
    ranked.sort(
        balanced
            ? nullsLast.thenComparingLong(entry -> entry.lastOptimizingTime)
            : nullsLast.thenComparingDouble(entry -> entry.quotaOccupancy));
    eligible.clear();
    ranked.forEach(entry -> eligible.add(entry.pending));
  }

  private boolean wakeGranted(Grant grant, BooleanSupplier wakeUp) {
    try {
      if (wakeUp.getAsBoolean()) {
        return true;
      }
    } catch (RuntimeException | Error failure) {
      LOG.warn("Could not wake pending table {} for planning", grant.tableId(), failure);
    }
    // Another worker may already be running the plan despite a failed wake.
    return !releaseUnclaimed(grant);
  }

  public static long minPlanDelayMillis(DefaultTableRuntime runtime, long now) {
    return runtime == null
        ? 0L
        : runtime.getOptimizingConfig().getMinPlanInterval() - (now - runtime.getLastPlanTime());
  }

  boolean hasGrant(TableControlEnvelope envelope, long processId) {
    return grantFor(envelope, processId) != null;
  }

  public boolean hasPlanningGrant(long tableId) {
    return hasPlanningGrant(tableId, TABLE_DEMAND);
  }

  public boolean hasPlanningGrant(long tableId, long processId) {
    return hasPlanningGrant(tableId, processId, null);
  }

  boolean hasPlanningGrant(long tableId, long processId, String group) {
    return grantFor(tableId, processId, group) != null;
  }

  @Nullable
  public CapabilityTag grantedCapability(long tableId, String group) {
    Grant grant = grantFor(tableId, TABLE_DEMAND, group);
    return grant == null ? null : grant.grantedCapability;
  }

  private Grant grantFor(TableControlEnvelope envelope, long processId) {
    Grant grant = grantFor(envelope.getTableId(), processId, envelope.getGroupName());
    return grant != null && grant.envelope == envelope ? grant : null;
  }

  private Grant grantFor(long tableId, long processId, String group) {
    Grant grant = planningTables.get(tableId);
    return grant != null
            && grant.active
            && (group == null || group.equals(grant.group))
            && planningSlots.get(grant.group) == grant.slots
            && grant.processId == processId
            && (processId != TABLE_DEMAND || !grant.used.get())
            && sameLease(grant.envelope, grant.generation, grant.epoch, grant.group)
        ? grant
        : null;
  }

  /** Consumes a one-shot admission. Use planGranted to hold the slot through fenced planning. */
  public boolean consumePlanningGrant(long tableId) {
    return consumePlanningGrant(tableId, null);
  }

  boolean consumePlanningGrant(long tableId, String group) {
    Grant grant = grantFor(tableId, TABLE_DEMAND, group);
    return grant != null && releaseUnclaimed(grant);
  }

  public boolean releaseUnusedGrant(long tableId) {
    return withdrawPending(tableId);
  }

  public boolean withdrawPending(long tableId) {
    for (String group : planningSlots.keySet()) {
      if (withdrawPending(tableId, group, null)) {
        return true;
      }
    }
    return false;
  }

  void withdrawPending(TableControlEnvelope envelope, String group) {
    withdrawPending(envelope.getTableId(), group, envelope);
  }

  // An envelope also identifies legacy PID requests. An id alone only revokes table demand.
  boolean withdrawPending(long tableId, String group, TableControlEnvelope envelope) {
    SlotLimit slots = planningSlots.get(group);
    if (slots == null) {
      return false;
    }
    Grant released = null;
    boolean removed = false;
    synchronized (slots) {
      Pending entry = slots.pending.get(tableId);
      if (entry != null
          && (envelope == null ? entry.processId == TABLE_DEMAND : entry.envelope == envelope)) {
        slots.pending.remove(tableId);
        removed = true;
      }
      Grant grant = slots.grants.get(tableId);
      if (grant != null
          && grant.processId != 0
          && (envelope == null ? grant.processId == TABLE_DEMAND : grant.envelope == envelope)
          && releaseUnclaimed(grant)) {
        released = grant;
      }
    }
    if (released != null) {
      // Eligibility checks and mailbox callbacks must run outside the group lock.
      released.handoff();
    } else if (removed) {
      ring.pendingChanged(group);
    }
    return removed || released != null;
  }

  public boolean planGranted(
      TableControlEnvelope envelope,
      BooleanSupplier eligible,
      BooleanSupplier owned,
      Supplier<PlannedWork> work) {
    return planGranted(envelope, TABLE_DEMAND, eligible, owned, work);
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
      grant = reserve(slots, envelope, 0L, generation, epoch, group, null);
      if (grant == null || !startGrant(grant, null)) {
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
      String group,
      @Nullable CapabilityTag grantedCapability) {
    if (slots.available() == 0
        || planningSlots.get(group) != slots
        || slots.grants.containsKey(envelope.getTableId())
        || !sameLease(envelope, generation, epoch, group)) {
      return null;
    }
    Grant grant =
        new Grant(slots, envelope, processId, generation, epoch, group, grantedCapability);
    return planningTables.putIfAbsent(grant.tableId(), grant) == null ? grant : null;
  }

  private boolean startGrant(Grant grant, @Nullable Supplier<Runnable> scopedStart) {
    try {
      grant.finish =
          scopedStart == null
              ? ring.planningStarted(grant.group, grant.grantedCapability)
              : scopedStart.get();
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

  private boolean releaseUnclaimed(Grant grant) {
    synchronized (grant.slots) {
      if (grant.used.compareAndSet(false, true)) {
        release(grant);
        return true;
      }
      return false;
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
    @Nullable private final CapabilityTag grantedCapability;
    private Runnable handoff;
    private Runnable finish;
    private volatile boolean active;

    private Grant(
        SlotLimit slots,
        TableControlEnvelope envelope,
        long processId,
        long generation,
        long epoch,
        String group,
        @Nullable CapabilityTag grantedCapability) {
      this.grantedCapability = grantedCapability;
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

    private boolean matches(Pending entry) {
      return envelope == entry.envelope
          && generation == entry.generation
          && epoch == entry.epoch
          && processId == entry.processId
          && entry.capabilities.contains(grantedCapability);
    }

    private void handoff() {
      if (handoff != null) {
        handoff.run();
      }
    }
  }

  private static final class Pending {
    private final TableControlEnvelope envelope;
    private final long processId;
    private final DefaultTableRuntime runtime;
    private final List<CapabilityTag> capabilities;
    private final int urgency;
    private final long generation;
    private final long epoch;
    private final String group;
    private final BooleanSupplier eligible;
    private final BooleanSupplier wakeUp;

    private Pending(
        TableControlEnvelope envelope,
        long processId,
        DefaultTableRuntime runtime,
        @Nullable Set<CapabilityTag> capabilities,
        int urgency,
        BooleanSupplier eligible,
        BooleanSupplier wakeUp) {
      this.envelope = envelope;
      this.processId = processId;
      this.runtime = runtime;
      if (capabilities == null || capabilities.isEmpty()) {
        this.capabilities = Collections.singletonList(CapabilityTag.CPU_GENERAL);
      } else if (capabilities.size() == 1) {
        CapabilityTag capability = capabilities.iterator().next();
        this.capabilities =
            Collections.singletonList(capability == null ? CapabilityTag.CPU_GENERAL : capability);
      } else {
        this.capabilities = new ArrayList<>(capabilities);
        this.capabilities.remove(null);
      }
      this.urgency = urgency;
      this.generation = envelope.useManagedSpecGeneration();
      this.epoch = envelope.getShardEpoch();
      this.group = envelope.getGroupName();
      this.eligible = eligible;
      this.wakeUp = wakeUp;
    }

    @Nullable
    private CapabilityTag firstMatch(Set<CapabilityTag> supported) {
      for (int i = 0; i < capabilities.size(); i++) {
        CapabilityTag candidate = capabilities.get(i);
        if (supported.contains(candidate)) {
          return candidate;
        }
      }
      return null;
    }

    private boolean isPending() {
      return sameLease(envelope, generation, epoch, group)
          && envelope.getPhase() == ControlPhase.IDLE
          && envelope.getActiveProcessId() == (processId == TABLE_DEMAND ? 0L : processId);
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
