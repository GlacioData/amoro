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

import java.util.HashSet;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/** Group-wide lookup for attempts assigned to an optimizer thread. */
final class TaskAssignments {
  private final ConcurrentHashMap<Worker, Set<ManagedOptimizingProcess>> owners =
      new ConcurrentHashMap<>();

  void add(Worker worker, ManagedOptimizingProcess process) {
    owners.compute(
        worker,
        (key, processes) -> {
          Set<ManagedOptimizingProcess> updated =
              processes == null ? new HashSet<>() : new HashSet<>(processes);
          updated.add(process);
          return updated;
        });
  }

  void remove(Worker worker, ManagedOptimizingProcess process) {
    owners.computeIfPresent(
        worker,
        (key, processes) -> {
          Set<ManagedOptimizingProcess> updated = new HashSet<>(processes);
          updated.remove(process);
          return updated.isEmpty() ? null : updated;
        });
  }

  void resetStale(String token, int threadId) {
    Worker worker = new Worker(token, threadId);
    Set<ManagedOptimizingProcess> processes = owners.get(worker);
    if (processes != null) {
      for (ManagedOptimizingProcess process : processes) {
        process.resetStaleTasks(worker);
      }
    }
  }

  static final class Worker {
    final String token;
    final int threadId;

    Worker(String token, int threadId) {
      this.token = token;
      this.threadId = threadId;
    }

    @Override
    public int hashCode() {
      return 31 * Objects.hashCode(token) + threadId;
    }

    @Override
    public boolean equals(Object other) {
      if (!(other instanceof Worker)) {
        return false;
      }
      Worker worker = (Worker) other;
      return threadId == worker.threadId && Objects.equals(token, worker.token);
    }
  }
}
