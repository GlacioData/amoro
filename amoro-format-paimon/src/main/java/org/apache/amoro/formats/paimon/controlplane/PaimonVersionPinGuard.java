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

package org.apache.amoro.formats.paimon.controlplane;

import org.apache.amoro.controlplane.spi.TableVersionStamp;
import org.apache.amoro.controlplane.spi.VersionPin;
import org.apache.paimon.Snapshot;
import org.apache.paimon.utils.SnapshotManager;

import javax.annotation.Nullable;

import java.util.Collection;
import java.util.Objects;
import java.util.Optional;

/**
 * Pure Paimon retention boundary helper enforcing active {@link VersionPin} floors ({@code
 * minPinnedSnapshotId} and {@code minRetentionOrderMillis}) across {@code
 * PaimonExpireSnapshotProcess} and maintainer cleanup ({@code TLA-15}).
 *
 * <p>Unlike Iceberg, Paimon {@code ExpireSnapshotsImpl} expires snapshots strictly below {@code
 * latestId - retainMax + 1} (and bounds via {@code latestId - retainMin + 1}) dynamically using
 * {@code snapshotManager.latestSnapshotId()} inside {@code expire()}. While {@link
 * #effectiveExpireOlderThan(long, Collection)} and {@link #effectiveRetainMax(int, long,
 * Collection)} protect pinned snapshots on quiesced tables, concurrent writers advancing {@code
 * latestId} during {@code expire()} shift count-based bounds upward past {@code
 * minPinnedSnapshotId}. Under concurrent writes, callers must either defer expiration while pins
 * are active ({@link #isSafeUnderConcurrentWrites(Collection)}) or enforce a fixed inclusive/
 * exclusive snapshot ceiling ({@link #maxExpirableSnapshotId(Collection)} / {@link
 * RetentionFloor#clampExpireUntilExclusive(long)}).
 */
public final class PaimonVersionPinGuard {

  /** Canonical domain key used by Paimon single-domain {@link VersionPin}s. */
  public static final String PAIMON_DOMAIN = TableVersionStamp.DEFAULT_DOMAIN;

  private PaimonVersionPinGuard() {}

  /** Immutable retention boundary summary derived from active Paimon {@link VersionPin}s. */
  public static final class RetentionFloor {
    @Nullable private final Long minPinnedSnapshotId;
    private final long minRetentionOrderMillis;

    private RetentionFloor(@Nullable Long minPinnedSnapshotId, long minRetentionOrderMillis) {
      this.minPinnedSnapshotId = minPinnedSnapshotId;
      this.minRetentionOrderMillis = minRetentionOrderMillis;
    }

    /** Returns {@code true} if at least one active {@link VersionPin} constrains expiration. */
    public boolean hasActivePins() {
      return minPinnedSnapshotId != null;
    }

    /** Returns the lowest pinned Paimon snapshot ID across active pins, or empty if unpinned. */
    public Optional<Long> getMinPinnedSnapshotId() {
      return Optional.ofNullable(minPinnedSnapshotId);
    }

    /**
     * Returns the lowest {@code retentionOrderMillis} across active pins, or {@link Long#MAX_VALUE}
     * when unpinned.
     */
    public long getMinRetentionOrderMillis() {
      return minRetentionOrderMillis;
    }

    /**
     * Clamps {@code configuredExpireOlderThan} strictly below {@link #getMinRetentionOrderMillis}.
     */
    public long effectiveExpireOlderThan(long configuredExpireOlderThan) {
      if (minRetentionOrderMillis == Long.MAX_VALUE) {
        return configuredExpireOlderThan;
      }
      return clampStrictlyBelow(configuredExpireOlderThan, minRetentionOrderMillis);
    }

    /**
     * Raises {@code retain_max} so {@code latestSnapshotId - retainMax + 1 <= minPinnedSnapshotId}
     * whenever an active pin exists.
     *
     * <p><strong>Concurrency note:</strong> Count-based {@code retain_max} is only sufficient when
     * no concurrent writer advances {@code latestSnapshotId} during {@code expire()}; otherwise use
     * a fixed snapshot ceiling via {@link #maxExpirableSnapshotId()} or {@link
     * #clampExpireUntilExclusive(long)}.
     */
    public int effectiveRetainMax(int configuredRetainMax, long latestSnapshotId) {
      return raiseRetentionCount(configuredRetainMax, latestSnapshotId);
    }

    /**
     * Raises {@code retain_min} so Paimon's hard retention bound {@code latestSnapshotId -
     * retainMin + 1 <= minPinnedSnapshotId} preserves every pinned snapshot regardless of
     * wall-clock drift during {@code ExpireSnapshots.expire()}. Not concurrency-safe if {@code
     * latestSnapshotId} advances mid-expiration; prefer fixed snapshot ceilings or deferring
     * expiration while pinned.
     */
    public int effectiveRetainMin(int configuredRetainMin, long latestSnapshotId) {
      return raiseRetentionCount(configuredRetainMin, latestSnapshotId);
    }

    private int raiseRetentionCount(int configuredCount, long latestSnapshotId) {
      int normalized = Math.max(1, configuredCount);
      if (minPinnedSnapshotId == null || latestSnapshotId < minPinnedSnapshotId.longValue()) {
        return normalized;
      }
      long distance = latestSnapshotId - minPinnedSnapshotId.longValue();
      long required = distance == Long.MAX_VALUE ? Long.MAX_VALUE : distance + 1L;
      int clampedRequired = required >= Integer.MAX_VALUE ? Integer.MAX_VALUE : (int) required;
      return Math.max(normalized, clampedRequired);
    }

    /**
     * Returns the fixed inclusive snapshot ID ceiling ({@code minPinnedSnapshotId - 1}) that may be
     * safely expired without threatening any pinned snapshot, even under concurrent writes.
     */
    public Optional<Long> maxExpirableSnapshotId() {
      if (minPinnedSnapshotId == null) {
        return Optional.empty();
      }
      return Optional.of(
          minPinnedSnapshotId.longValue() == Long.MIN_VALUE
              ? Long.MIN_VALUE
              : minPinnedSnapshotId.longValue() - 1L);
    }

    /**
     * Returns {@code true} only when count-based retention is safe alongside concurrent writes
     * (i.e., when no active {@link VersionPin}s constrain this domain).
     */
    public boolean isSafeUnderConcurrentWrites() {
      return !hasActivePins();
    }

    /**
     * Returns {@code true} when expiration is safe under concurrent writes: either no active pins
     * constrain this domain or the caller enforces a fixed snapshot-ID expiration ceiling rather
     * than count-based {@code retainMax}/{@code retainMin}.
     */
    public boolean isSafeUnderConcurrentWrites(boolean usesFixedSnapshotCeiling) {
      return !hasActivePins() || usesFixedSnapshotCeiling;
    }

    /**
     * Caps an exclusive expiration upper bound {@code candidateEndExclusiveId} so pinned snapshot
     * IDs are never included in {@code expireUntil(earliestId, endExclusiveId)}.
     */
    public long clampExpireUntilExclusive(long candidateEndExclusiveId) {
      if (minPinnedSnapshotId == null) {
        return candidateEndExclusiveId;
      }
      return Math.min(candidateEndExclusiveId, minPinnedSnapshotId.longValue());
    }

    /** Returns {@code true} if {@code snapshotId} or {@code snapshotTimeMillis} is pinned. */
    public boolean protectsSnapshot(long snapshotId, long snapshotTimeMillis) {
      if (minPinnedSnapshotId != null && snapshotId >= minPinnedSnapshotId.longValue()) {
        return true;
      }
      return minRetentionOrderMillis != Long.MAX_VALUE
          && snapshotTimeMillis >= minRetentionOrderMillis;
    }

    @Override
    public boolean equals(Object o) {
      if (this == o) {
        return true;
      }
      if (!(o instanceof RetentionFloor)) {
        return false;
      }
      RetentionFloor that = (RetentionFloor) o;
      return minRetentionOrderMillis == that.minRetentionOrderMillis
          && Objects.equals(minPinnedSnapshotId, that.minPinnedSnapshotId);
    }

    @Override
    public int hashCode() {
      return Objects.hash(minPinnedSnapshotId, minRetentionOrderMillis);
    }

    @Override
    public String toString() {
      return "RetentionFloor{"
          + "minPinnedSnapshotId="
          + minPinnedSnapshotId
          + ", minRetentionOrderMillis="
          + minRetentionOrderMillis
          + '}';
    }
  }

  /** Computes the retention floor for {@link #PAIMON_DOMAIN}. */
  public static RetentionFloor retentionFloor(@Nullable Collection<VersionPin> activePins) {
    return retentionFloor(activePins, PAIMON_DOMAIN);
  }

  /** Computes the retention floor across active pins matching {@code domain}. */
  public static RetentionFloor retentionFloor(
      @Nullable Collection<VersionPin> activePins, @Nullable String domain) {
    if (activePins == null || activePins.isEmpty() || isBlank(domain)) {
      return new RetentionFloor(null, Long.MAX_VALUE);
    }
    String normalizedDomain = domain.trim();
    Long minSnapshotId = null;
    long minOrderMillis = Long.MAX_VALUE;
    for (VersionPin pin : activePins) {
      if (pin != null && normalizedDomain.equals(pin.getVersionDomain())) {
        long pinnedId = pin.getPinnedVersionId();
        minSnapshotId =
            minSnapshotId == null ? pinnedId : Math.min(minSnapshotId.longValue(), pinnedId);
        minOrderMillis = Math.min(minOrderMillis, pin.getRetentionOrderMillis());
      }
    }
    return new RetentionFloor(minSnapshotId, minOrderMillis);
  }

  /** Returns the lowest pinned Paimon snapshot ID in {@link #PAIMON_DOMAIN}, if any. */
  public static Optional<Long> minPinnedSnapshotId(@Nullable Collection<VersionPin> activePins) {
    return retentionFloor(activePins, PAIMON_DOMAIN).getMinPinnedSnapshotId();
  }

  /** Returns the lowest pinned Paimon snapshot ID in {@code domain}, if any. */
  public static Optional<Long> minPinnedSnapshotId(
      @Nullable Collection<VersionPin> activePins, @Nullable String domain) {
    return retentionFloor(activePins, domain).getMinPinnedSnapshotId();
  }

  /**
   * Returns the fixed inclusive snapshot ID ceiling ({@code minPinnedSnapshotId - 1}) safe to
   * expire in {@link #PAIMON_DOMAIN} even under concurrent writes.
   */
  public static Optional<Long> maxExpirableSnapshotId(@Nullable Collection<VersionPin> activePins) {
    return maxExpirableSnapshotId(activePins, PAIMON_DOMAIN);
  }

  /**
   * Returns the fixed inclusive snapshot ID ceiling ({@code minPinnedSnapshotId - 1}) safe to
   * expire in {@code domain} even under concurrent writes.
   */
  public static Optional<Long> maxExpirableSnapshotId(
      @Nullable Collection<VersionPin> activePins, @Nullable String domain) {
    return retentionFloor(activePins, domain).maxExpirableSnapshotId();
  }

  /**
   * Returns {@code true} only when count-based retention ({@code retainMax}/{@code retainMin}) is
   * safe under concurrent writes (i.e., when no active Paimon {@link VersionPin}s exist).
   */
  public static boolean isSafeUnderConcurrentWrites(@Nullable Collection<VersionPin> activePins) {
    return isSafeUnderConcurrentWrites(activePins, PAIMON_DOMAIN, false);
  }

  /**
   * Returns {@code true} when Paimon expiration is safe under concurrent writes, requiring {@code
   * usesFixedSnapshotCeiling == true} whenever active pins exist.
   */
  public static boolean isSafeUnderConcurrentWrites(
      @Nullable Collection<VersionPin> activePins, boolean usesFixedSnapshotCeiling) {
    return isSafeUnderConcurrentWrites(activePins, PAIMON_DOMAIN, usesFixedSnapshotCeiling);
  }

  /** Domain-parameterized concurrent-write safety check for Paimon snapshot expiration. */
  public static boolean isSafeUnderConcurrentWrites(
      @Nullable Collection<VersionPin> activePins,
      @Nullable String domain,
      boolean usesFixedSnapshotCeiling) {
    return retentionFloor(activePins, domain).isSafeUnderConcurrentWrites(usesFixedSnapshotCeiling);
  }

  /** Returns the minimum {@code retentionOrderMillis} in {@link #PAIMON_DOMAIN}. */
  public static long minRetentionOrderMillis(@Nullable Collection<VersionPin> activePins) {
    return retentionFloor(activePins, PAIMON_DOMAIN).getMinRetentionOrderMillis();
  }

  /** Returns the minimum {@code retentionOrderMillis} in {@code domain}. */
  public static long minRetentionOrderMillis(
      @Nullable Collection<VersionPin> activePins, @Nullable String domain) {
    return retentionFloor(activePins, domain).getMinRetentionOrderMillis();
  }

  /** Returns {@code true} if {@code snapshotId} is pinned in {@link #PAIMON_DOMAIN}. */
  public static boolean isSnapshotPinned(
      long snapshotId, @Nullable Collection<VersionPin> activePins) {
    return isSnapshotPinned(snapshotId, activePins, PAIMON_DOMAIN);
  }

  /** Returns {@code true} if {@code snapshotId} matches an active pin in {@code domain}. */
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

  /** Clamps {@code configuredExpireOlderThan} strictly below the Paimon pin floor. */
  public static long effectiveExpireOlderThan(
      long configuredExpireOlderThan, @Nullable Collection<VersionPin> activePins) {
    return effectiveExpireOlderThan(configuredExpireOlderThan, activePins, PAIMON_DOMAIN);
  }

  /** Clamps {@code configuredExpireOlderThan} strictly below the pin floor in {@code domain}. */
  public static long effectiveExpireOlderThan(
      long configuredExpireOlderThan,
      @Nullable Collection<VersionPin> activePins,
      @Nullable String domain) {
    return retentionFloor(activePins, domain).effectiveExpireOlderThan(configuredExpireOlderThan);
  }

  /**
   * SnapshotManager-aware cutoff computation that also clamps strictly below the actual timestamp
   * of every pinned snapshot, failing closed to {@link Long#MIN_VALUE} on snapshot lookup failure.
   */
  public static long effectiveExpireOlderThan(
      @Nullable SnapshotManager snapshotManager,
      long configuredExpireOlderThan,
      @Nullable Collection<VersionPin> activePins) {
    return effectiveExpireOlderThan(
        snapshotManager, configuredExpireOlderThan, activePins, PAIMON_DOMAIN);
  }

  /** Domain-parameterized {@link SnapshotManager}-aware expiration timestamp floor computation. */
  public static long effectiveExpireOlderThan(
      @Nullable SnapshotManager snapshotManager,
      long configuredExpireOlderThan,
      @Nullable Collection<VersionPin> activePins,
      @Nullable String domain) {
    RetentionFloor floor = retentionFloor(activePins, domain);
    long cutoff = floor.effectiveExpireOlderThan(configuredExpireOlderThan);
    if (!floor.hasActivePins() || snapshotManager == null) {
      return cutoff;
    }
    String normalizedDomain = domain.trim();
    try {
      for (VersionPin pin : activePins) {
        if (pin == null || !normalizedDomain.equals(pin.getVersionDomain())) {
          continue;
        }
        Snapshot pinned = snapshotManager.tryGetSnapshot(pin.getPinnedVersionId());
        if (pinned != null) {
          cutoff = clampStrictlyBelow(cutoff, pinned.timeMillis());
        }
      }
      return cutoff;
    } catch (Exception e) {
      // Fail closed rather than exposing a pinned snapshot whose timestamp cannot be verified.
      return Long.MIN_VALUE;
    }
  }

  /** Raises {@code retainMax} cleanly against {@code latestSnapshotId} and active Paimon pins. */
  public static int effectiveRetainMax(
      int configuredRetainMax, long latestSnapshotId, @Nullable Collection<VersionPin> activePins) {
    return effectiveRetainMax(configuredRetainMax, latestSnapshotId, activePins, PAIMON_DOMAIN);
  }

  /** Domain-parameterized {@code retainMax} floor calculation against {@code latestSnapshotId}. */
  public static int effectiveRetainMax(
      int configuredRetainMax,
      long latestSnapshotId,
      @Nullable Collection<VersionPin> activePins,
      @Nullable String domain) {
    return retentionFloor(activePins, domain)
        .effectiveRetainMax(configuredRetainMax, latestSnapshotId);
  }

  /**
   * SnapshotManager-aware {@code retainMax} calculation, failing closed to {@link
   * Integer#MAX_VALUE} if pins exist while {@code SnapshotManager} cannot read {@code
   * latestSnapshotId()}.
   */
  public static int effectiveRetainMax(
      int configuredRetainMax,
      @Nullable SnapshotManager snapshotManager,
      @Nullable Collection<VersionPin> activePins) {
    return effectiveRetainCount(configuredRetainMax, snapshotManager, activePins, true);
  }

  /** Raises {@code retainMin} cleanly against {@code latestSnapshotId} and active Paimon pins. */
  public static int effectiveRetainMin(
      int configuredRetainMin, long latestSnapshotId, @Nullable Collection<VersionPin> activePins) {
    return effectiveRetainMin(configuredRetainMin, latestSnapshotId, activePins, PAIMON_DOMAIN);
  }

  /** Domain-parameterized {@code retainMin} floor calculation against {@code latestSnapshotId}. */
  public static int effectiveRetainMin(
      int configuredRetainMin,
      long latestSnapshotId,
      @Nullable Collection<VersionPin> activePins,
      @Nullable String domain) {
    return retentionFloor(activePins, domain)
        .effectiveRetainMin(configuredRetainMin, latestSnapshotId);
  }

  /**
   * SnapshotManager-aware {@code retainMin} calculation, failing closed to {@link
   * Integer#MAX_VALUE} if pins exist while {@code SnapshotManager} cannot read {@code
   * latestSnapshotId()}.
   */
  public static int effectiveRetainMin(
      int configuredRetainMin,
      @Nullable SnapshotManager snapshotManager,
      @Nullable Collection<VersionPin> activePins) {
    return effectiveRetainCount(configuredRetainMin, snapshotManager, activePins, false);
  }

  private static int effectiveRetainCount(
      int configuredCount,
      @Nullable SnapshotManager snapshotManager,
      @Nullable Collection<VersionPin> activePins,
      boolean maxBound) {
    RetentionFloor floor = retentionFloor(activePins, PAIMON_DOMAIN);
    int normalized = Math.max(1, configuredCount);
    if (!floor.hasActivePins()) {
      return normalized;
    }
    if (snapshotManager == null) {
      return Integer.MAX_VALUE;
    }
    try {
      Long latestSnapshotId = snapshotManager.latestSnapshotId();
      if (latestSnapshotId == null || latestSnapshotId.longValue() < Snapshot.FIRST_SNAPSHOT_ID) {
        return Integer.MAX_VALUE;
      }
      return maxBound
          ? floor.effectiveRetainMax(normalized, latestSnapshotId.longValue())
          : floor.effectiveRetainMin(normalized, latestSnapshotId.longValue());
    } catch (Exception e) {
      return Integer.MAX_VALUE;
    }
  }

  private static long clampStrictlyBelow(long cutoffMillis, long protectedTimestampMillis) {
    long strictFloor =
        protectedTimestampMillis == Long.MIN_VALUE ? Long.MIN_VALUE : protectedTimestampMillis - 1L;
    return Math.min(cutoffMillis, strictFloor);
  }

  private static boolean isBlank(@Nullable String value) {
    return value == null || value.trim().isEmpty();
  }
}
