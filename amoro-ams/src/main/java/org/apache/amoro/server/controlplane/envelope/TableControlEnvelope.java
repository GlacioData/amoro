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

package org.apache.amoro.server.controlplane.envelope;

import org.apache.amoro.controlplane.spi.TableActionClass;
import org.apache.amoro.optimizing.OptimizingType;
import org.apache.amoro.server.controlplane.optimizing.OptimizingStatusProjector;
import org.apache.amoro.server.optimizing.OptimizingStatus;

import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicIntegerFieldUpdater;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;
import java.util.function.LongConsumer;

/** Compact per-table state. Durable fields are projected by callers after persistence commits. */
public final class TableControlEnvelope {
  public static final int STATE_MASK = 0b11;
  public static final int IDLE = 0;
  public static final int QUEUED = 1;
  public static final int RUNNING = 2;
  public static final int DIRTY_WAKEUP = 0b100;
  public static final int DETACHED = 0b1000;

  private static final int MAX_INTERNED_GROUPS = 4096;
  private static final Map<String, String> GROUP_NAMES = new ConcurrentHashMap<>();
  private static final AtomicIntegerFieldUpdater<TableControlEnvelope> ACTION_MASK =
      AtomicIntegerFieldUpdater.newUpdater(TableControlEnvelope.class, "activeActionMask");
  private static final AtomicLong MANAGED_GENERATION = new AtomicLong();
  private static final AtomicIntegerFieldUpdater<TableControlEnvelope> SCHEDULER_ID =
      AtomicIntegerFieldUpdater.newUpdater(TableControlEnvelope.class, "schedulerId");

  private final long tableId;
  private final byte formatCode;
  private volatile short bucketId = -1;
  private volatile long shardEpoch;
  private volatile long stateVersion;
  private volatile long specGeneration;
  private boolean managedGeneration;
  private volatile ControlPhase phase = ControlPhase.IDLE;
  private volatile OptimizingType optimizingType;
  private volatile int pendingUrgency;
  private volatile OptimizingStatus projectedStatus =
      OptimizingStatusProjector.project(ControlPhase.IDLE, null, 0);
  private volatile long activeProcessId;
  private volatile int pendingFileCount;
  private volatile long pendingBytes;
  private volatile long lastPlanTimeMs;
  private volatile long lastOptimizingTimeMs;
  private volatile double quotaOccupancy;
  private volatile double targetQuota = Double.NaN;

  private volatile boolean dispatchBlocked;

  public boolean isDispatchBlocked() {
    return dispatchBlocked;
  }

  public boolean setDispatchBlocked(boolean blocked) {
    boolean changed = dispatchBlocked != blocked;
    dispatchBlocked = blocked;
    return changed;
  }

  public double getTargetQuota() {
    return targetQuota;
  }

  public void setTargetQuota(double targetQuota) {
    this.targetQuota = targetQuota;
  }

  private volatile long observedVersionId = -1L;
  private volatile long observedChangeVersionId = -1L;
  private volatile long lastReconciledVersionId = -1L;
  private volatile long lastReconciledChangeVersionId = -1L;
  private volatile long minPinnedVersionId = Long.MAX_VALUE;
  private volatile int activeActionMask;
  private volatile int configProfileId;
  private volatile long configVersion;
  private volatile String groupName;
  private final AtomicInteger mailBoxBits = new AtomicInteger(0);
  private volatile long nextDesiredNanos;
  private volatile int consecutiveFailures;
  private volatile int schedulerId;

  // Only the intrusive heap accesses this field, under its scheduler's heap lock.
  int heapIndex = -1;
  // Only the owning mailbox scheduler accesses this field, under its heap lock.
  private boolean queuedUrgent;

  private Consumer<org.apache.amoro.server.persistence.TableRuntimeMeta> runtimeProjection;
  private LongConsumer processProjection;

  public void bindRuntimeProjection(
      Consumer<org.apache.amoro.server.persistence.TableRuntimeMeta> projection) {
    this.runtimeProjection = projection;
  }

  public void bindRuntimeProcessProjection(LongConsumer projection) {
    this.processProjection = projection;
  }

  public void publishRuntimeMeta(org.apache.amoro.server.persistence.TableRuntimeMeta meta) {
    if (runtimeProjection != null) {
      runtimeProjection.accept(meta);
    }
  }

  public TableControlEnvelope(long tableId, byte formatCode) {
    this.tableId = tableId;
    this.formatCode = formatCode;
  }

  public long getTableId() {
    return tableId;
  }

  public byte getFormatCode() {
    return formatCode;
  }

  public short getBucketId() {
    return bucketId;
  }

  public void setBucketId(short bucketId) {
    this.bucketId = bucketId;
  }

  public long getShardEpoch() {
    return shardEpoch;
  }

  public synchronized void setShardEpoch(long shardEpoch) {
    this.shardEpoch = shardEpoch;
  }

  public long getStateVersion() {
    return stateVersion;
  }

  public synchronized void setStateVersion(long stateVersion) {
    this.stateVersion = Math.max(this.stateVersion, stateVersion);
  }

  public long getSpecGeneration() {
    return specGeneration;
  }

  public synchronized long incrementSpecGeneration() {
    specGeneration = managedGeneration ? MANAGED_GENERATION.incrementAndGet() : specGeneration + 1;
    return specGeneration;
  }

  /** Allocates a node-wide generation so replacement envelopes cannot reuse detached leases. */
  public synchronized long useManagedSpecGeneration() {
    if (!managedGeneration) {
      managedGeneration = true;
      specGeneration =
          MANAGED_GENERATION.updateAndGet(current -> Math.max(current, specGeneration) + 1);
    }
    return specGeneration;
  }

  public ControlPhase getPhase() {
    return phase;
  }

  public synchronized void setPhase(ControlPhase phase) {
    projectOptimizingState(phase, optimizingType, pendingUrgency);
  }

  public synchronized void projectOptimizingState(
      ControlPhase phase, OptimizingType type, int urgency) {
    this.phase = Objects.requireNonNull(phase, "phase");
    this.optimizingType = type;
    this.pendingUrgency = urgency;
    this.projectedStatus = OptimizingStatusProjector.project(phase, type, urgency);
  }

  /** Publishes a committed process projection only while its envelope lease is current. */
  public synchronized boolean projectManagedProcess(
      long generation, long epoch, long pid, ControlPhase next, OptimizingType type) {
    if (specGeneration != generation || shardEpoch != epoch || isDetached()) {
      return false;
    }
    activeProcessId = pid;
    if (processProjection != null) {
      processProjection.accept(pid);
    }
    projectOptimizingState(next, type, 0);
    return true;
  }

  public OptimizingType getOptimizingType() {
    return optimizingType;
  }

  public int getPendingUrgency() {
    return pendingUrgency;
  }

  public OptimizingStatus getProjectedStatus() {
    return projectedStatus;
  }

  public int getPendingFileCount() {
    return pendingFileCount;
  }

  public long getPendingBytes() {
    return pendingBytes;
  }

  public long getLastPlanTimeMs() {
    return lastPlanTimeMs;
  }

  public void updatePlanningSummary(int fileCount, long bytes, long planTimeMs) {
    pendingFileCount = fileCount;
    pendingBytes = bytes;
    lastPlanTimeMs = planTimeMs;
  }

  public void updateDispatchPriority(long lastOptimizingTimeMs, double quotaOccupancy) {
    this.lastOptimizingTimeMs = lastOptimizingTimeMs;
    this.quotaOccupancy = quotaOccupancy;
  }

  public long getLastOptimizingTimeMs() {
    return lastOptimizingTimeMs;
  }

  public double getQuotaOccupancy() {
    return quotaOccupancy;
  }

  public long getLastOptimizedVersionId() {
    return lastReconciledVersionId;
  }

  public long getActiveProcessId() {
    return activeProcessId;
  }

  public void setActiveProcessId(long activeProcessId) {
    setActiveProcessId(activeProcessId, activeProcessId);
  }

  /** Updates the envelope reservation id while projecting only persisted process ids to runtime. */
  public void setActiveProcessId(long activeProcessId, long runtimeProcessId) {
    this.activeProcessId = activeProcessId;
    if (processProjection != null) {
      processProjection.accept(runtimeProcessId);
    }
  }

  public long getObservedVersionId() {
    return observedVersionId;
  }

  public long getObservedChangeVersionId() {
    return observedChangeVersionId;
  }

  public void observeVersions(long versionId, long changeVersionId) {
    observedVersionId = versionId;
    observedChangeVersionId = changeVersionId;
  }

  public long getLastReconciledVersionId() {
    return lastReconciledVersionId;
  }

  public long getLastReconciledChangeVersionId() {
    return lastReconciledChangeVersionId;
  }

  public void reconcileVersions(long versionId, long changeVersionId) {
    lastReconciledVersionId = versionId;
    lastReconciledChangeVersionId = changeVersionId;
  }

  public boolean hasVersionChanged() {
    return observedVersionId != lastReconciledVersionId
        || observedChangeVersionId != lastReconciledChangeVersionId;
  }

  public long getMinPinnedVersionId() {
    return minPinnedVersionId;
  }

  public void setMinPinnedVersionId(long minPinnedVersionId) {
    this.minPinnedVersionId = minPinnedVersionId;
  }

  public void markActionActive(TableActionClass action) {
    ACTION_MASK.getAndAccumulate(this, 1 << action.ordinal(), (mask, bit) -> mask | bit);
  }

  public void clearActionActive(TableActionClass action) {
    ACTION_MASK.getAndAccumulate(this, 1 << action.ordinal(), (mask, bit) -> mask & ~bit);
  }

  public boolean isActionActive(TableActionClass action) {
    return (activeActionMask & (1 << action.ordinal())) != 0;
  }

  public int getConfigProfileId() {
    return configProfileId;
  }

  public long getConfigVersion() {
    return configVersion;
  }

  public synchronized long incrementConfigVersion() {
    return ++configVersion;
  }

  public synchronized void setConfigProfileId(int configProfileId) {
    this.configProfileId = configProfileId;
    this.configVersion++;
  }

  public String getGroupName() {
    return groupName;
  }

  public void setGroupName(String groupName) {
    this.groupName = internGroupName(groupName);
  }

  private static String internGroupName(String name) {
    if (name == null) {
      return null;
    }
    String existing = GROUP_NAMES.get(name);
    if (existing != null) {
      return existing;
    }
    synchronized (GROUP_NAMES) {
      existing = GROUP_NAMES.get(name);
      if (existing != null) {
        return existing;
      }
      if (GROUP_NAMES.size() < MAX_INTERNED_GROUPS) {
        GROUP_NAMES.put(name, name);
      }
      return name;
    }
  }

  public boolean isDetached() {
    return (mailboxState() & DETACHED) != 0;
  }

  public int mailboxState() {
    return mailBoxBits.get();
  }

  /** Scheduler SPI. Only the owning scheduler may mutate the mailbox. */
  public boolean compareAndSetMailboxState(int expected, int update) {
    return mailBoxBits.compareAndSet(expected, update);
  }

  /** Attaches this envelope to at most one scheduler for its lifetime. */
  public boolean claimScheduler(int owner) {
    return SCHEDULER_ID.compareAndSet(this, 0, owner);
  }

  public boolean isOwnedBy(int owner) {
    return schedulerId == owner;
  }

  public long getNextDesiredNanos() {
    return nextDesiredNanos;
  }

  void setNextDesiredNanos(long nextDesiredNanos) {
    this.nextDesiredNanos = nextDesiredNanos;
  }

  /** Scheduler SPI. Only the owning scheduler may access under its heap lock. */
  public boolean isQueuedUrgent() {
    return queuedUrgent;
  }

  /** Scheduler SPI. Only the owning scheduler may mutate under its heap lock. */
  public void setQueuedUrgent(boolean queuedUrgent) {
    this.queuedUrgent = queuedUrgent;
  }

  public int getConsecutiveFailures() {
    return consecutiveFailures;
  }

  /** Scheduler SPI. The running worker owns the consecutive failure counter. */
  public void setConsecutiveFailures(int consecutiveFailures) {
    this.consecutiveFailures = consecutiveFailures;
  }

  /** Best-effort diagnostic view of the current volatile fields. */
  public String diagnosticSnapshot() {
    return "TableControlEnvelope{tableId="
        + tableId
        + ", formatCode="
        + formatCode
        + ", bucketId="
        + bucketId
        + ", shardEpoch="
        + shardEpoch
        + ", stateVersion="
        + stateVersion
        + ", specGeneration="
        + specGeneration
        + ", phase="
        + phase
        + ", activeProcessId="
        + activeProcessId
        + ", observedVersions="
        + observedVersionId
        + "/"
        + observedChangeVersionId
        + ", reconciledVersions="
        + lastReconciledVersionId
        + "/"
        + lastReconciledChangeVersionId
        + ", minPinnedVersionId="
        + minPinnedVersionId
        + ", activeActionMask="
        + activeActionMask
        + ", configProfileId="
        + configProfileId
        + ", configVersion="
        + configVersion
        + ", groupName="
        + groupName
        + ", mailboxState="
        + mailboxState()
        + ", nextDesiredNanos="
        + nextDesiredNanos
        + ", consecutiveFailures="
        + consecutiveFailures
        + "}";
  }
}
