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

import org.apache.amoro.exception.RuntimeStateConflictException;
import org.apache.amoro.server.controlplane.envelope.TableControlEnvelope;
import org.apache.amoro.server.persistence.NestedSqlSession;

import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.BooleanSupplier;
import java.util.function.Supplier;

/** Node-global table admission with a separate concurrency limit for each resource group. */
public final class PlanningAdmissionCoordinator {
  private final ConcurrentHashMap<Long, Long> planningTables = new ConcurrentHashMap<>();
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
    planningSlots.computeIfPresent(
        group,
        (name, slots) -> {
          slots.configure(0);
          return null;
        });
  }

  public long reserveAnalysis(TableControlEnvelope envelope, long bytes) {
    synchronized (envelope) {
      return envelope.isDetached()
          ? 0
          : budget.reserveAnalysis(
              envelope.getTableId(), envelope.useManagedSpecGeneration(), bytes);
    }
  }

  /** Runs planning before opening the transaction that publishes its tasks. */
  public boolean plan(
      TableControlEnvelope envelope,
      BooleanSupplier eligible,
      BooleanSupplier owned,
      Supplier<PlannedWork> work) {
    long tableId = envelope.getTableId();
    long generation = envelope.useManagedSpecGeneration();
    long epoch = envelope.getShardEpoch();
    int profile = envelope.getConfigProfileId();
    long configVersion = envelope.getConfigVersion();
    String group = envelope.getGroupName();
    SlotLimit slots = group == null ? null : planningSlots.get(group);
    if (slots == null || !current(envelope, generation, epoch, group, eligible, owned)) {
      return false;
    }
    Runnable finish = slots.start(() -> ring.planningStarted(group));
    if (finish == null) {
      return false;
    }
    boolean admitted = false;
    boolean published = false;
    try {
      synchronized (envelope) {
        if (!sameLease(envelope, generation, epoch, group)
            || planningTables.putIfAbsent(tableId, generation) != null) {
          return false;
        }
        admitted = true;
      }
      BooleanSupplier fence =
          () ->
              envelope.getConfigProfileId() == profile
                  && envelope.getConfigVersion() == configVersion
                  && planningSlots.get(group) == slots
                  && Objects.equals(planningTables.get(tableId), generation)
                  && current(envelope, generation, epoch, group, eligible, owned);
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
      if (admitted) {
        if (published) {
          budget.releaseAnalysis(tableId, generation);
        } else {
          budget.detach(tableId, generation);
        }
        planningTables.remove(tableId, generation);
      }
      finish.run();
    }
  }

  PlanningMemoryBudget budget() {
    return budget;
  }

  public long detach(TableControlEnvelope envelope) {
    synchronized (envelope) {
      long generation = envelope.useManagedSpecGeneration();
      envelope.incrementSpecGeneration();
      planningTables.remove(envelope.getTableId(), generation);
      budget.detach(envelope.getTableId(), generation);
      return generation;
    }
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
    private int active;

    synchronized void configure(int updated) {
      limit = updated;
    }

    synchronized Runnable start(Supplier<Runnable> planningStarted) {
      if (active >= limit) {
        return null;
      }
      Runnable finish = planningStarted.get();
      if (finish == null) {
        return null;
      }
      active++;
      return () -> {
        try {
          finish.run();
        } finally {
          release();
        }
      };
    }

    private synchronized void release() {
      active--;
    }

    synchronized int available() {
      return Math.max(0, limit - active);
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
