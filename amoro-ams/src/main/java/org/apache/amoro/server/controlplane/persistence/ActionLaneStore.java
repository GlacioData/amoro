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

package org.apache.amoro.server.controlplane.persistence;

import org.apache.amoro.exception.RuntimeStateConflictException;
import org.apache.amoro.shade.jackson2.com.fasterxml.jackson.databind.JsonNode;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.function.UnaryOperator;

/** Persists a single active process per table while retaining the existing lane wire format. */
public class ActionLaneStore extends VersionedRuntimeStateStore<List<ActionLaneEntry>> {
  public static final String STATE_KEY = "action_lanes";

  public ActionLaneStore() {
    super(STATE_KEY, Collections.emptyList());
  }

  public List<ActionLaneEntry> loadOrGetActiveLanes(long tableId) {
    return loadOrGet(tableId);
  }

  public void registerLane(long tableId, ActionLaneEntry entry) {
    registerLane(tableId, entry, null);
  }

  public void registerLane(long tableId, ActionLaneEntry entry, Long expectedShardEpoch) {
    Objects.requireNonNull(entry, "entry");
    mutateLane(
        tableId,
        expectedShardEpoch,
        lanes -> {
          for (ActionLaneEntry lane : lanes) {
            if (lane.getProcessId() != entry.getProcessId()) {
              throw new LaneRejectedException();
            }
          }
          return Collections.singletonList(entry);
        });
  }

  /** Transfers the planning lane to the published process in a single versioned write. */
  public void replaceLaneProcessId(
      long tableId,
      long expectedCurrentProcessId,
      ActionLaneEntry replacement,
      Long expectedShardEpoch) {
    Objects.requireNonNull(replacement, "replacement");
    mutateLane(
        tableId,
        expectedShardEpoch,
        lanes -> {
          if (lanes.size() != 1 || lanes.get(0).getProcessId() != expectedCurrentProcessId) {
            throw new LaneRejectedException();
          }
          return Collections.singletonList(replacement);
        });
  }

  // Let mutate retry a cached rejection against the database before reporting a conflict.
  private void mutateLane(
      long tableId, Long expectedShardEpoch, UnaryOperator<List<ActionLaneEntry>> mutation) {
    try {
      mutate(tableId, expectedShardEpoch, mutation);
    } catch (LaneRejectedException rejected) {
      throw new RuntimeStateConflictException(tableId, STATE_KEY);
    }
  }

  private static final class LaneRejectedException extends IllegalStateException {}

  public void removeLane(long tableId, long processId) {
    removeLane(tableId, processId, null);
  }

  public void removeLane(long tableId, long processId, Long expectedShardEpoch) {
    mutate(
        tableId,
        expectedShardEpoch,
        lanes -> {
          List<ActionLaneEntry> updated = new ArrayList<>(lanes);
          updated.removeIf(lane -> lane.getProcessId() == processId);
          return Collections.unmodifiableList(updated);
        });
  }

  @Override
  protected List<ActionLaneEntry> decode(JsonNode json) {
    return readList(json, "active", ActionLaneEntry.class);
  }

  @Override
  protected Object encode(List<ActionLaneEntry> lanes) {
    return Collections.singletonMap("active", lanes);
  }
}
