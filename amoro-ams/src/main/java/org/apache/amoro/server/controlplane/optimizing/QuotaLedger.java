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

import org.apache.amoro.server.optimizing.TaskRuntime.Status;

import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

/** Group-local quota. The process serializes changes with its committed task projections. */
public final class QuotaLedger {
  private final ConcurrentHashMap<Long, AtomicInteger> inFlight = new ConcurrentHashMap<>();

  public void onScheduled(long tableId) {
    inFlight.compute(
        tableId,
        (id, count) -> {
          if (count == null) {
            return new AtomicInteger(1);
          }
          count.incrementAndGet();
          return count;
        });
  }

  public void onCompletedOrFailed(long tableId) {
    onReset(tableId);
  }

  public void onReset(long tableId) {
    inFlight.compute(
        tableId,
        (id, count) -> {
          if (count == null) {
            throw new IllegalStateException("No in-flight task to release for table " + tableId);
          }
          return count.decrementAndGet() == 0 ? null : count;
        });
  }

  public void onProcessTerminatedOrDetached(long tableId) {
    inFlight.remove(tableId);
  }

  public void recomputeFromTasks(long tableId, Iterable<Status> tasks) {
    int count = 0;
    for (Status status : tasks) {
      if (isInFlight(status)) {
        count++;
      }
    }
    if (count == 0) {
      inFlight.remove(tableId);
    } else {
      inFlight.put(tableId, new AtomicInteger(count));
    }
  }

  public int getInFlightCount(long tableId) {
    AtomicInteger count = inFlight.get(tableId);
    return count == null ? 0 : count.get();
  }

  public static boolean isInFlight(Status status) {
    return status == Status.SCHEDULED || status == Status.ACKED;
  }
}
