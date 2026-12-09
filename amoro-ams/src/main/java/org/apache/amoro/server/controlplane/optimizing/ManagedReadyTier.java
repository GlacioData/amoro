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

import org.apache.amoro.server.controlplane.optimizing.ManagedReadyProcessRing.Entry;
import org.apache.amoro.server.controlplane.optimizing.ManagedReadyProcessRing.Group;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/** Indexed priority queue or cached custom ranking, maintained under the group lock. */
final class ManagedReadyTier {
  private final Group group;
  private final List<Entry> entries = new ArrayList<>();
  private List<Entry> ordered;
  private long orderVersion;

  ManagedReadyTier(Group group) {
    this.group = group;
  }

  void insert(Entry entry) {
    ordered = null;
    entry.index = entries.size();
    entries.add(entry);
    if (group.customSorter()) {
      group.orderVersion++;
    } else {
      repair(entry.index);
    }
  }

  void remove(Entry entry) {
    ordered = null;
    if (group.customSorter()) {
      group.orderVersion++;
    }
    int index = entry.index;
    Entry tail = entries.remove(entries.size() - 1);
    if (index < entries.size()) {
      entries.set(index, tail);
      tail.index = index;
      if (!group.customSorter()) {
        repair(index);
      }
    }
  }

  boolean hasAny(Map<Long, Long> skippedVersions) {
    for (Entry entry : entries) {
      if (!entry.isSkipped(skippedVersions)) {
        return true;
      }
    }
    return false;
  }

  Entry head(Map<Long, Long> skippedVersions) {
    if (entries.isEmpty()) {
      return null;
    }
    if (!group.customSorter()) {
      Entry first = entries.get(0);
      return !first.isSkipped(skippedVersions)
          ? first
          : entries.stream()
              .filter(entry -> !entry.isSkipped(skippedVersions))
              .min(group.order)
              .orElse(null);
    }
    if (ordered == null || orderVersion != group.orderVersion) {
      ordered = new ArrayList<>(entries);
      ordered.sort(group.order);
      orderVersion = group.orderVersion;
    }
    return ordered.stream()
        .filter(entry -> !entry.isSkipped(skippedVersions))
        .findFirst()
        .orElse(null);
  }

  private void repair(int index) {
    int parent = (index - 1) / 2;
    while (index > 0 && precedes(index, parent)) {
      swap(index, parent);
      index = parent;
      parent = (index - 1) / 2;
    }
    int child = index * 2 + 1;
    while (child < entries.size()) {
      if (child + 1 < entries.size() && precedes(child + 1, child)) {
        child++;
      }
      if (!precedes(child, index)) {
        break;
      }
      swap(index, child);
      index = child;
      child = index * 2 + 1;
    }
  }

  private boolean precedes(int left, int right) {
    return group.order.compare(entries.get(left), entries.get(right)) < 0;
  }

  private void swap(int left, int right) {
    Entry a = entries.get(left);
    Entry b = entries.get(right);
    entries.set(left, b);
    entries.set(right, a);
    a.index = right;
    b.index = left;
  }
}
