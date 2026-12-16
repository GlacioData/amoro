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

import org.apache.amoro.server.AmoroManagementConf;

import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

/** Shared by all groups in a node. Every retained byte belongs to one table generation. */
public final class PlanningMemoryBudget {
  private final long limit;
  private final AtomicLong used = new AtomicLong();
  private final ConcurrentHashMap<Long, Reservation> reservations = new ConcurrentHashMap<>();

  public PlanningMemoryBudget() {
    this(forHeapRatio(AmoroManagementConf.SELF_OPTIMIZING_MEMORY_BUDGET_RATIO.defaultValue()));
  }

  public PlanningMemoryBudget(long limit) {
    if (limit < 0) {
      throw new IllegalArgumentException("Negative memory budget");
    }
    this.limit = limit;
  }

  public static long forHeapRatio(double ratio) {
    if (!(ratio >= 0 && ratio <= 1)) {
      throw new IllegalArgumentException("Memory budget ratio must be between zero and one");
    }
    return (long) (Runtime.getRuntime().maxMemory() * ratio);
  }

  /** Returns zero when the caller must keep only the scalar analysis summary. */
  public long reserveAnalysis(long tableId, long generation, long bytes) {
    return replace(tableId, generation, bytes, false) ? bytes : 0;
  }

  /** Trades retained analysis for the tasks to be published, in a single capacity check. */
  public boolean reservePayload(long tableId, long generation, long bytes) {
    return replace(tableId, generation, bytes, true);
  }

  /**
   * Trades released task input bytes for retained decoded output bytes in one capacity check.
   *
   * @param actualReleased optional single-element array receiving the input bytes actually released
   */
  public boolean tradePayload(
      long tableId, long generation, long releaseInputBytes, long reserveOutputBytes) {
    return tradePayload(tableId, generation, releaseInputBytes, reserveOutputBytes, null);
  }

  boolean tradePayload(
      long tableId,
      long generation,
      long releaseInputBytes,
      long reserveOutputBytes,
      long[] actualReleased) {
    if (releaseInputBytes < 0 || reserveOutputBytes < 0) {
      throw new IllegalArgumentException("Negative payload trade");
    }
    if (releaseInputBytes == 0 && reserveOutputBytes == 0) {
      if (actualReleased != null) {
        actualReleased[0] = 0L;
      }
      return true;
    }
    boolean[] traded = {false};
    reservations.compute(
        tableId,
        (id, old) -> {
          if (old != null && old.generation != generation) {
            return old;
          }
          long oldBytes = old == null ? 0L : old.bytes;
          long released = old == null ? 0L : Math.min(releaseInputBytes, oldBytes);
          long nextBytes = oldBytes - released + reserveOutputBytes;
          if (!adjust(nextBytes - oldBytes)) {
            return old;
          }
          if (actualReleased != null) {
            actualReleased[0] = released;
          }
          traded[0] = true;
          return nextBytes == 0L ? null : new Reservation(generation, nextBytes, true);
        });
    return traded[0];
  }

  private boolean replace(long tableId, long generation, long bytes, boolean payload) {
    if (bytes < 0) {
      throw new IllegalArgumentException("Negative reservation");
    }
    Reservation next = new Reservation(generation, bytes, payload);
    Reservation current =
        reservations.compute(
            tableId,
            (id, old) -> {
              if (old != null && (old.generation != generation || (old.payload && !payload))) {
                return old;
              }
              return adjust(bytes - (old == null ? 0 : old.bytes)) ? next : old;
            });
    if (current != next) {
      return false;
    }
    if (bytes == 0) {
      reservations.remove(tableId, next);
    }
    return true;
  }

  private boolean adjust(long delta) {
    long current;
    do {
      current = used.get();
      if (delta > limit - current) {
        return false;
      }
    } while (!used.compareAndSet(current, current + delta));
    return true;
  }

  public void releaseAnalysis(long tableId, long generation) {
    release(tableId, generation, Long.MAX_VALUE, false, false);
  }

  public void releasePayload(long tableId, long generation, long bytes) {
    if (bytes < 0) {
      throw new IllegalArgumentException("Negative release");
    }
    release(tableId, generation, bytes, true, false);
  }

  public void detach(long tableId, long generation) {
    release(tableId, generation, Long.MAX_VALUE, false, true);
  }

  private void release(long tableId, long generation, long bytes, boolean payload, boolean all) {
    reservations.computeIfPresent(
        tableId,
        (id, old) -> {
          if (old.generation != generation || (!all && old.payload != payload)) {
            return old;
          }
          long released = Math.min(bytes, old.bytes);
          used.addAndGet(-released);
          return released == old.bytes
              ? null
              : new Reservation(generation, old.bytes - released, payload);
        });
  }

  public long getLimitBytes() {
    return limit;
  }

  public long getUsedBytes() {
    return used.get();
  }

  public long getAnalysisBytes(long tableId) {
    Reservation reservation = reservations.get(tableId);
    return reservation != null && !reservation.payload ? reservation.bytes : 0;
  }

  public long getPayloadBytes(long tableId) {
    Reservation reservation = reservations.get(tableId);
    return reservation != null && reservation.payload ? reservation.bytes : 0;
  }

  private static final class Reservation {
    private final long generation;
    private final long bytes;
    private final boolean payload;

    private Reservation(long generation, long bytes, boolean payload) {
      this.generation = generation;
      this.bytes = bytes;
      this.payload = payload;
    }
  }
}
