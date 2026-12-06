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

package org.apache.amoro.formats.iceberg.controlplane;

import org.apache.amoro.controlplane.spi.VersionPin;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.SnapshotRef;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.util.PropertyUtil;

import javax.annotation.Nullable;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Pure retention boundary helper translating active {@link VersionPin}s into safe snapshot
 * expiration cutoffs and fail-closed branch/ref retention checks for Iceberg and Mixed-Format
 * tables ({@code TLA-15}).
 *
 * <p>Clamps {@code expireOlderThan} strictly below {@code minRetentionOrderMillis} and pinned
 * snapshot timestamps, AND verifies against {@code table.refs()} that no branch-level {@code
 * maxSnapshotAgeMs} / {@code maxRefAgeMs} policy in {@code org.apache.iceberg.RemoveSnapshots} can
 * override {@code expireOlderThan} to delete a pinned snapshot.
 */
public final class VersionPinRetentionGuard {

  private VersionPinRetentionGuard() {}

  /**
   * Computes the safe {@code expireOlderThan} cutoff strictly below {@link
   * #minRetentionOrderMillis(Collection, String)} when finite pins match {@code domain}.
   */
  public static long effectiveExpireOlderThan(
      long configuredExpireOlderThan,
      @Nullable Collection<VersionPin> activePins,
      @Nullable String domain) {
    long minOrder = minRetentionOrderMillis(activePins, domain);
    return minOrder == Long.MAX_VALUE
        ? configuredExpireOlderThan
        : clampStrictlyBelow(configuredExpireOlderThan, minOrder);
  }

  /**
   * Computes a table-aware {@code expireOlderThan} cutoff protecting both monotonic {@code
   * retentionOrderMillis} boundaries and exact pinned 64-bit Iceberg snapshot IDs in {@code
   * domain}.
   */
  public static long effectiveExpireOlderThan(
      @Nullable Table table,
      long configuredExpireOlderThan,
      @Nullable Collection<VersionPin> activePins,
      @Nullable String domain) {
    if (isBlank(domain)) {
      return configuredExpireOlderThan;
    }
    return effectiveExpireOlderThan(
        table, configuredExpireOlderThan, activePins, Collections.singleton(domain.trim()));
  }

  /**
   * Multi-domain variant protecting snapshots matching any domain in {@code domains} (e.g. {@code
   * base} and {@code default} on an unkeyed Mixed table).
   */
  public static long effectiveExpireOlderThan(
      @Nullable Table table,
      long configuredExpireOlderThan,
      @Nullable Collection<VersionPin> activePins,
      @Nullable Collection<String> domains) {
    Set<String> normalizedDomains = normalizeDomains(domains);
    if (activePins == null || activePins.isEmpty() || normalizedDomains.isEmpty()) {
      return configuredExpireOlderThan;
    }

    long cutoff = configuredExpireOlderThan;
    long minOrder = Long.MAX_VALUE;
    Set<Long> pinnedIds = new HashSet<>();
    for (VersionPin pin : activePins) {
      if (pin != null && normalizedDomains.contains(pin.getVersionDomain())) {
        minOrder = Math.min(minOrder, pin.getRetentionOrderMillis());
        pinnedIds.add(pin.getPinnedVersionId());
      }
    }
    if (minOrder != Long.MAX_VALUE) {
      cutoff = clampStrictlyBelow(cutoff, minOrder);
    }
    if (table == null || pinnedIds.isEmpty()) {
      return cutoff;
    }

    return clampByTableSnapshots(table, cutoff, pinnedIds);
  }

  /**
   * Fail-closed guard verifying whether {@code table.expireSnapshots().expireOlderThan(cutoff)} is
   * guaranteed to retain every pinned snapshot matching {@code domain} even in the presence of
   * branch/ref-level {@code maxSnapshotAgeMs} or {@code maxRefAgeMs} policies.
   */
  public static boolean canSafelyExpireSnapshots(
      @Nullable Table table,
      long protectedExpireOlderThan,
      @Nullable Collection<VersionPin> activePins,
      @Nullable String domain) {
    if (isBlank(domain)) {
      return true;
    }
    return canSafelyExpireSnapshots(
        table, protectedExpireOlderThan, activePins, Collections.singleton(domain.trim()));
  }

  /**
   * Multi-domain fail-closed check verifying that no Iceberg branch/ref retention policy can
   * override {@code protectedExpireOlderThan} and expire a pinned snapshot in {@code domains}.
   */
  public static boolean canSafelyExpireSnapshots(
      @Nullable Table table,
      long protectedExpireOlderThan,
      @Nullable Collection<VersionPin> activePins,
      @Nullable Collection<String> domains) {
    Set<Long> pinnedIds = matchingPinnedIds(activePins, domains);
    if (pinnedIds.isEmpty()) {
      return true;
    }
    if (table == null) {
      return false;
    }
    try {
      Map<String, SnapshotRef> refs = table.refs();
      if (refs == null || refs.isEmpty()) {
        return false;
      }
      Map<String, String> properties = table.properties();
      long defaultMaxRefAgeMs =
          properties == null
              ? TableProperties.MAX_REF_AGE_MS_DEFAULT
              : PropertyUtil.propertyAsLong(
                  properties,
                  TableProperties.MAX_REF_AGE_MS,
                  TableProperties.MAX_REF_AGE_MS_DEFAULT);

      List<Set<Long>> safeBranchChains = new ArrayList<>();
      Set<Long> safeTaggedSnapshots = new HashSet<>();
      for (Map.Entry<String, SnapshotRef> entry : refs.entrySet()) {
        String refName = entry.getKey();
        SnapshotRef ref = entry.getValue();
        if (ref == null) {
          continue;
        }
        if (ref.isBranch()) {
          // Iceberg RemoveSnapshots overrides defaultExpireOlderThan whenever branch
          // maxSnapshotAgeMs() != null (even on main). Fail closed on any branch-level age limit.
          if (ref.maxSnapshotAgeMs() != null) {
            return false;
          }
          if (!SnapshotRef.MAIN_BRANCH.equals(refName)
              && isRefAgeBounded(ref, defaultMaxRefAgeMs)) {
            continue;
          }
          Set<Long> retainedChain =
              collectRetainableBranchChain(table, ref.snapshotId(), protectedExpireOlderThan);
          if (retainedChain != null) {
            safeBranchChains.add(retainedChain);
          }
        } else if (ref.isTag() && !isRefAgeBounded(ref, defaultMaxRefAgeMs)) {
          safeTaggedSnapshots.add(ref.snapshotId());
        }
      }

      for (Long pinnedId : pinnedIds) {
        if (!isCoveredBySafeRetention(
            pinnedId.longValue(), safeBranchChains, safeTaggedSnapshots)) {
          return false;
        }
      }
      return true;
    } catch (Exception ex) {
      return false;
    }
  }

  /**
   * Returns {@code true} if {@code snapshotId} matches an active {@link VersionPin} in {@code
   * domain} using exact 64-bit comparison (safe for Iceberg random UUID snapshot IDs).
   */
  public static boolean isSnapshotPinned(
      long snapshotId, @Nullable Collection<VersionPin> activePins, @Nullable String domain) {
    if (snapshotId < 0L || activePins == null || activePins.isEmpty() || isBlank(domain)) {
      return false;
    }
    String normalizedDomain = domain.trim();
    for (VersionPin pin : activePins) {
      if (pin != null
          && normalizedDomain.equals(pin.getVersionDomain())
          && pin.getPinnedVersionId() == snapshotId) {
        return true;
      }
    }
    return false;
  }

  /**
   * Returns the minimum {@code retentionOrderMillis} across pins in {@code domain}, or {@link
   * Long#MAX_VALUE} when no matching pin exists.
   */
  public static long minRetentionOrderMillis(
      @Nullable Collection<VersionPin> activePins, @Nullable String domain) {
    if (activePins == null || activePins.isEmpty() || isBlank(domain)) {
      return Long.MAX_VALUE;
    }
    String normalizedDomain = domain.trim();
    long minOrder = Long.MAX_VALUE;
    for (VersionPin pin : activePins) {
      if (pin != null && normalizedDomain.equals(pin.getVersionDomain())) {
        minOrder = Math.min(minOrder, pin.getRetentionOrderMillis());
      }
    }
    return minOrder;
  }

  private static boolean isRefAgeBounded(SnapshotRef ref, long defaultMaxRefAgeMs) {
    Long maxRefAgeMs = ref.maxRefAgeMs();
    long effectiveMaxRefAgeMs = maxRefAgeMs != null ? maxRefAgeMs.longValue() : defaultMaxRefAgeMs;
    return effectiveMaxRefAgeMs < Long.MAX_VALUE;
  }

  @Nullable
  private static Set<Long> collectRetainableBranchChain(
      Table table, long headSnapshotId, long protectedExpireOlderThan) {
    Set<Long> retained = new HashSet<>();
    Snapshot cursor = table.snapshot(headSnapshotId);
    while (cursor != null && retained.add(cursor.snapshotId())) {
      if (cursor.timestampMillis() < protectedExpireOlderThan) {
        return retained;
      }
      Long parentId = cursor.parentId();
      if (parentId == null) {
        return retained;
      }
      Snapshot parent = table.snapshot(parentId);
      if (parent == null) {
        // Broken parent pointer in Incremental/ancestor walk leaves older history indeterminate.
        return retained;
      }
      cursor = parent;
    }
    return retained.isEmpty() ? null : retained;
  }

  private static boolean isCoveredBySafeRetention(
      long pinnedId, List<Set<Long>> safeBranchChains, Set<Long> safeTaggedSnapshots) {
    if (safeTaggedSnapshots.contains(pinnedId)) {
      return true;
    }
    for (Set<Long> chain : safeBranchChains) {
      if (chain.contains(pinnedId)) {
        return true;
      }
    }
    return false;
  }

  private static Set<Long> matchingPinnedIds(
      @Nullable Collection<VersionPin> activePins, @Nullable Collection<String> domains) {
    Set<String> normalizedDomains = normalizeDomains(domains);
    if (activePins == null || activePins.isEmpty() || normalizedDomains.isEmpty()) {
      return Collections.emptySet();
    }
    Set<Long> pinnedIds = new HashSet<>();
    for (VersionPin pin : activePins) {
      if (pin != null && normalizedDomains.contains(pin.getVersionDomain())) {
        pinnedIds.add(pin.getPinnedVersionId());
      }
    }
    return pinnedIds;
  }

  private static long clampByTableSnapshots(Table table, long cutoff, Set<Long> pinnedIds) {
    long protectedCutoff = cutoff;
    Map<Long, Snapshot> byId = new HashMap<>();
    for (Long pinnedId : pinnedIds) {
      Snapshot direct = table.snapshot(pinnedId);
      if (direct != null) {
        byId.put(direct.snapshotId(), direct);
        protectedCutoff = clampStrictlyBelow(protectedCutoff, direct.timestampMillis());
      }
    }
    Iterable<Snapshot> snapshots = table.snapshots();
    if (snapshots != null) {
      for (Snapshot snapshot : snapshots) {
        if (snapshot != null) {
          byId.put(snapshot.snapshotId(), snapshot);
          if (pinnedIds.contains(snapshot.snapshotId())) {
            protectedCutoff = clampStrictlyBelow(protectedCutoff, snapshot.timestampMillis());
          }
        }
      }
    }
    // Iceberg RemoveSnapshots stops ancestor traversal at the first snapshot < expireOlderThan.
    // Clamp below the running minimum timestamp along each branch head -> pinned ancestor so clock
    // skew on newer ancestors cannot cause RemoveSnapshots to truncate before reaching a pinned id.
    Map<String, SnapshotRef> refs = table.refs();
    if (refs != null) {
      for (SnapshotRef ref : refs.values()) {
        if (ref != null && ref.isBranch()) {
          protectedCutoff =
              clampAlongBranchAncestry(table, byId, ref.snapshotId(), protectedCutoff, pinnedIds);
        }
      }
    }
    Snapshot current = table.currentSnapshot();
    if (current != null) {
      protectedCutoff =
          clampAlongBranchAncestry(table, byId, current.snapshotId(), protectedCutoff, pinnedIds);
    }
    return protectedCutoff;
  }

  private static long clampAlongBranchAncestry(
      Table table,
      Map<Long, Snapshot> snapshotCache,
      long headSnapshotId,
      long cutoff,
      Set<Long> pinnedIds) {
    long protectedCutoff = cutoff;
    long chainMinTimestamp = Long.MAX_VALUE;
    Set<Long> visited = new HashSet<>();
    Snapshot cursor = resolveSnapshot(table, snapshotCache, headSnapshotId);
    while (cursor != null && visited.add(cursor.snapshotId())) {
      chainMinTimestamp = Math.min(chainMinTimestamp, cursor.timestampMillis());
      if (pinnedIds.contains(cursor.snapshotId())) {
        protectedCutoff = clampStrictlyBelow(protectedCutoff, chainMinTimestamp);
      }
      Long parentId = cursor.parentId();
      cursor = parentId == null ? null : resolveSnapshot(table, snapshotCache, parentId);
    }
    return protectedCutoff;
  }

  @Nullable
  private static Snapshot resolveSnapshot(
      Table table, Map<Long, Snapshot> snapshotCache, long snapshotId) {
    Snapshot cached = snapshotCache.get(snapshotId);
    return cached != null ? cached : table.snapshot(snapshotId);
  }

  static long clampStrictlyBelow(long cutoffMillis, long protectedTimestampMillis) {
    long strictFloor =
        protectedTimestampMillis == Long.MIN_VALUE ? Long.MIN_VALUE : protectedTimestampMillis - 1L;
    return Math.min(cutoffMillis, strictFloor);
  }

  private static Set<String> normalizeDomains(@Nullable Collection<String> domains) {
    if (domains == null || domains.isEmpty()) {
      return Collections.emptySet();
    }
    Set<String> normalized = new LinkedHashSet<>(domains.size());
    for (String domain : domains) {
      if (!isBlank(domain)) {
        normalized.add(domain.trim());
      }
    }
    return normalized;
  }

  private static boolean isBlank(@Nullable String value) {
    return value == null || value.trim().isEmpty();
  }
}
