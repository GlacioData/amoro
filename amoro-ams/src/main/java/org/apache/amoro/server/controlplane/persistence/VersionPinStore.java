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

import org.apache.amoro.controlplane.spi.TableVersionStamp;
import org.apache.amoro.controlplane.spi.VersionPin;
import org.apache.amoro.shade.jackson2.com.fasterxml.jackson.databind.JsonNode;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.OptionalLong;
import java.util.Set;
import java.util.stream.Collectors;

/** Persists the exact version pins held by active processes. */
public class VersionPinStore extends VersionedRuntimeStateStore<List<VersionPin>> {
  public static final String STATE_KEY = "version_pins";

  public VersionPinStore() {
    super(STATE_KEY, Collections.emptyList());
  }

  public List<VersionPin> loadOrGetActivePins(long tableId) {
    return loadOrGet(tableId);
  }

  public void addPin(long tableId, VersionPin pin) {
    addPin(tableId, pin, null);
  }

  public void addPin(long tableId, VersionPin pin, Long expectedShardEpoch) {
    Objects.requireNonNull(pin, "pin");
    mutate(
        tableId,
        expectedShardEpoch,
        pins -> {
          if (pins.contains(pin)) {
            return pins;
          }
          List<VersionPin> updated = new ArrayList<>(pins);
          updated.add(pin);
          return Collections.unmodifiableList(updated);
        });
  }

  public void removePin(long tableId, long processId) {
    removePin(tableId, processId, null);
  }

  public void removePin(long tableId, long processId, Long expectedShardEpoch) {
    mutate(
        tableId,
        expectedShardEpoch,
        pins -> {
          List<VersionPin> updated = new ArrayList<>(pins);
          updated.removeIf(pin -> pin.getProcessId() == processId);
          return Collections.unmodifiableList(updated);
        });
  }

  /** Rebinds the planning pins to the process returned by the format without a retention gap. */
  public void transferPins(long tableId, long planningId, long processId, long epoch) {
    if (planningId == processId) {
      return;
    }
    mutate(
        tableId,
        epoch,
        pins ->
            Collections.unmodifiableList(
                pins.stream()
                    .map(
                        pin ->
                            pin.getProcessId() == planningId
                                ? VersionPin.of(
                                    processId,
                                    pin.getActionClass(),
                                    pin.getVersionDomain(),
                                    pin.getPinnedVersionId(),
                                    pin.getRetentionOrderMillis(),
                                    pin.getPinnedAt())
                                : pin)
                    .collect(Collectors.toList())));
  }

  public OptionalLong minRetentionOrderMillis(long tableId, String domain) {
    return loadOrGetActivePins(tableId).stream()
        .filter(pin -> pin.getVersionDomain().equals(domain))
        .mapToLong(VersionPin::getRetentionOrderMillis)
        .filter(order -> order > TableVersionStamp.UNKNOWN_ORDER)
        .min();
  }

  public Set<Long> pinnedVersionIds(long tableId, String domain) {
    return loadOrGetActivePins(tableId).stream()
        .filter(pin -> pin.getVersionDomain().equals(domain))
        .map(VersionPin::getPinnedVersionId)
        .collect(Collectors.toSet());
  }

  @Override
  protected List<VersionPin> decode(JsonNode json) {
    return readList(json, "pins", VersionPin.class);
  }

  @Override
  protected Object encode(List<VersionPin> pins) {
    return Collections.singletonMap("pins", pins);
  }
}
