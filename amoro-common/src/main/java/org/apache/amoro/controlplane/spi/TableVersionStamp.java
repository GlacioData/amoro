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

package org.apache.amoro.controlplane.spi;

import org.apache.amoro.TableSnapshot;
import org.apache.amoro.shade.guava32.com.google.common.base.Preconditions;
import org.apache.amoro.shade.jackson2.com.fasterxml.jackson.annotation.JsonCreator;
import org.apache.amoro.shade.jackson2.com.fasterxml.jackson.annotation.JsonIgnore;
import org.apache.amoro.shade.jackson2.com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import org.apache.amoro.shade.jackson2.com.fasterxml.jackson.annotation.JsonProperty;

import javax.annotation.Nullable;

import java.io.Serializable;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

/**
 * Format-neutral table version coordinate capturing exact per-domain version identifiers (e.g.,
 * Iceberg random 64-bit UUID snapshot IDs, Paimon snapshots, Mixed {@code base}/{@code change}
 * domains, or Lance manifest versions), a monotonic retention ordering timestamp, and an optional
 * composite version fingerprint.
 */
@JsonIgnoreProperties(ignoreUnknown = true)
public final class TableVersionStamp implements Serializable {

  private static final long serialVersionUID = 1L;

  /** Canonical domain key for single-domain table formats (Iceberg, Paimon, Lance). */
  public static final String DEFAULT_DOMAIN = "default";

  /** Base table domain key for dual-store formats (Mixed-Iceberg, Mixed-Hive). */
  public static final String BASE_DOMAIN = "base";

  /** Change log domain key for dual-store formats (Mixed-Iceberg, Mixed-Hive). */
  public static final String CHANGE_DOMAIN = "change";

  /** Sentinel indicating unknown monotonic retention ordering time. */
  public static final long UNKNOWN_ORDER = -1L;

  private static final TableVersionStamp EMPTY =
      new TableVersionStamp(Collections.emptyMap(), UNKNOWN_ORDER, null);

  private static final ClassValue<MixedSnapshotAccessor> MIXED_SNAPSHOT_ACCESSORS =
      new ClassValue<MixedSnapshotAccessor>() {
        @Override
        protected MixedSnapshotAccessor computeValue(Class<?> type) {
          return MixedSnapshotAccessor.resolve(type);
        }
      };

  private final Map<String, Long> domainVersions;
  private final long retentionOrderMillis;
  @Nullable private final String versionFingerprint;

  @JsonCreator
  public TableVersionStamp(
      @JsonProperty("domainVersions") @Nullable Map<String, Long> domainVersions,
      @JsonProperty("retentionOrderMillis") long retentionOrderMillis,
      @JsonProperty("versionFingerprint") @Nullable String versionFingerprint) {
    Preconditions.checkArgument(
        retentionOrderMillis >= UNKNOWN_ORDER,
        "retentionOrderMillis must be >= -1, got %s",
        retentionOrderMillis);
    this.domainVersions = immutableDomains(domainVersions);
    this.retentionOrderMillis = retentionOrderMillis;
    this.versionFingerprint = normalizeFingerprint(versionFingerprint);
  }

  /** Returns the empty sentinel representing a table with no observable snapshots/versions. */
  public static TableVersionStamp empty() {
    return EMPTY;
  }

  /** Creates a single-domain version stamp under {@link #DEFAULT_DOMAIN}. */
  public static TableVersionStamp singleDomain(long versionId, long orderMillis) {
    return singleDomain(versionId, orderMillis, null);
  }

  /** Creates a single-domain version stamp with an optional composite fingerprint. */
  public static TableVersionStamp singleDomain(
      long versionId, long orderMillis, @Nullable String versionFingerprint) {
    Preconditions.checkArgument(versionId >= 0L, "versionId must be >= 0, got %s", versionId);
    Preconditions.checkArgument(orderMillis >= 0L, "orderMillis must be >= 0, got %s", orderMillis);
    return new TableVersionStamp(
        Collections.singletonMap(DEFAULT_DOMAIN, versionId), orderMillis, versionFingerprint);
  }

  /** Creates a dual-domain version stamp for {@link #BASE_DOMAIN} and {@link #CHANGE_DOMAIN}. */
  public static TableVersionStamp dualDomain(
      long baseVersionId, long changeVersionId, long orderMillis) {
    return dualDomain(baseVersionId, changeVersionId, orderMillis, null);
  }

  /**
   * Creates a dual-domain version stamp for {@link #BASE_DOMAIN} and {@link #CHANGE_DOMAIN} with an
   * optional composite fingerprint. Negative domain IDs omit that domain; at least one domain must
   * be non-negative.
   */
  public static TableVersionStamp dualDomain(
      long baseVersionId,
      long changeVersionId,
      long orderMillis,
      @Nullable String versionFingerprint) {
    Preconditions.checkArgument(orderMillis >= 0L, "orderMillis must be >= 0, got %s", orderMillis);
    Map<String, Long> domains = new LinkedHashMap<>(2);
    if (baseVersionId >= 0L) {
      domains.put(BASE_DOMAIN, baseVersionId);
    }
    if (changeVersionId >= 0L) {
      domains.put(CHANGE_DOMAIN, changeVersionId);
    }
    Preconditions.checkArgument(
        !domains.isEmpty(),
        "dualDomain requires at least one non-negative versionId (base=%s, change=%s)",
        baseVersionId,
        changeVersionId);
    return new TableVersionStamp(domains, orderMillis, versionFingerprint);
  }

  /** Creates a stamp identified by a composite fingerprint and monotonic ordering timestamp. */
  public static TableVersionStamp fingerprintOnly(long orderMillis, String versionFingerprint) {
    Preconditions.checkArgument(orderMillis >= 0L, "orderMillis must be >= 0, got %s", orderMillis);
    Preconditions.checkArgument(
        versionFingerprint != null && !versionFingerprint.trim().isEmpty(),
        "versionFingerprint must not be blank");
    return new TableVersionStamp(Collections.emptyMap(), orderMillis, versionFingerprint);
  }

  /** Creates a {@link TableVersionStamp} from explicit domain map, order time, and fingerprint. */
  public static TableVersionStamp of(
      @Nullable Map<String, Long> domainVersions,
      long retentionOrderMillis,
      @Nullable String versionFingerprint) {
    return new TableVersionStamp(domainVersions, retentionOrderMillis, versionFingerprint);
  }

  /**
   * Adapts a {@link TableSnapshot} into a {@link TableVersionStamp}, extracting structured domain
   * versions from {@link DomainVersionedSnapshot} or legacy {@code MixedSnapshot} ({@code
   * getBaseSnapshotId}/{@code getChangeSnapshotId}) before falling back to numeric or composite
   * {@code id()} parsing.
   */
  public static TableVersionStamp fromSnapshot(@Nullable TableSnapshot snapshot) {
    if (snapshot == null) {
      return EMPTY;
    }
    long orderMillis = Math.max(0L, snapshot.commitTime());
    String fingerprint = normalizeFingerprint(snapshot.id());

    if (snapshot instanceof DomainVersionedSnapshot) {
      Map<String, Long> explicitDomains = ((DomainVersionedSnapshot) snapshot).domainVersions();
      if (explicitDomains != null && !explicitDomains.isEmpty()) {
        return new TableVersionStamp(explicitDomains, orderMillis, fingerprint);
      }
    }

    MixedSnapshotAccessor mixedAccessor = MIXED_SNAPSHOT_ACCESSORS.get(snapshot.getClass());
    if (mixedAccessor.isSupported()) {
      Long baseId = mixedAccessor.readBaseSnapshotId(snapshot);
      Long changeId = mixedAccessor.readChangeSnapshotId(snapshot);
      if (baseId != null && changeId != null && (baseId >= 0L || changeId >= 0L)) {
        return dualDomain(baseId, changeId, orderMillis, fingerprint);
      }
    }

    if (fingerprint == null) {
      return new TableVersionStamp(Collections.emptyMap(), orderMillis, null);
    }
    try {
      long numericId = Long.parseLong(fingerprint);
      if (numericId >= 0L) {
        return singleDomain(numericId, orderMillis, fingerprint);
      }
    } catch (NumberFormatException ignored) {
      // Composite non-numeric IDs without dual-domain accessors track fingerprint + commitTime.
    }
    return fingerprintOnly(orderMillis, fingerprint);
  }

  private static Map<String, Long> immutableDomains(@Nullable Map<String, Long> source) {
    if (source == null || source.isEmpty()) {
      return Collections.emptyMap();
    }
    Map<String, Long> copy = new LinkedHashMap<>(source.size());
    source.forEach(
        (domain, versionId) -> {
          Preconditions.checkArgument(
              domain != null && !domain.trim().isEmpty(), "version domain must not be blank");
          Objects.requireNonNull(versionId, "domain versionId must not be null");
          Preconditions.checkArgument(
              versionId >= 0L, "domain '%s' versionId must be >= 0, got %s", domain, versionId);
          String normalized = domain.trim();
          Preconditions.checkArgument(
              copy.putIfAbsent(normalized, versionId) == null,
              "Duplicate version domain '%s'",
              normalized);
        });
    return Collections.unmodifiableMap(copy);
  }

  @Nullable
  private static String normalizeFingerprint(@Nullable String fingerprint) {
    if (fingerprint == null) {
      return null;
    }
    String trimmed = fingerprint.trim();
    return trimmed.isEmpty() ? null : trimmed;
  }

  @JsonProperty("domainVersions")
  public Map<String, Long> getDomainVersions() {
    return domainVersions;
  }

  /** Returns the exact version identifier for the given domain, if present. */
  public Optional<Long> versionOf(String domain) {
    Preconditions.checkArgument(
        domain != null && !domain.trim().isEmpty(), "version domain must not be blank");
    return Optional.ofNullable(domainVersions.get(domain.trim()));
  }

  @JsonProperty("retentionOrderMillis")
  public long getRetentionOrderMillis() {
    return retentionOrderMillis;
  }

  @Nullable
  @JsonProperty("versionFingerprint")
  public String getVersionFingerprint() {
    return versionFingerprint;
  }

  @JsonIgnore
  public boolean isEmpty() {
    return domainVersions.isEmpty() && versionFingerprint == null && retentionOrderMillis < 0L;
  }

  /**
   * Fail-closed domain agreement check comparing two version stamps.
   *
   * <ul>
   *   <li>Empty stamps only agree with another empty stamp;
   *   <li>When both carry structured {@code domainVersions}, their normalized domain maps must be
   *       identical (single-domain {@code "default"} equates to single-domain {@code "base"} only
   *       when {@code size() == 1}; multi-domain {@code "change"} is never optional);
   *   <li>When either lacks structured domains, both must carry equal non-null {@code
   *       versionFingerprint}s.
   * </ul>
   */
  public boolean agreesWith(TableVersionStamp other) {
    Objects.requireNonNull(other, "other stamp must not be null");
    if (isEmpty() || other.isEmpty()) {
      return isEmpty() && other.isEmpty();
    }
    boolean thisHasDomains = !domainVersions.isEmpty();
    boolean otherHasDomains = !other.domainVersions.isEmpty();
    if (thisHasDomains && otherHasDomains) {
      return normalizeDomainsForComparison(domainVersions)
          .equals(normalizeDomainsForComparison(other.domainVersions));
    }
    return versionFingerprint != null && versionFingerprint.equals(other.versionFingerprint);
  }

  private static Map<String, Long> normalizeDomainsForComparison(Map<String, Long> domains) {
    if (domains.size() == 1) {
      Long defaultVersion = domains.get(DEFAULT_DOMAIN);
      if (defaultVersion != null) {
        return Collections.singletonMap(BASE_DOMAIN, defaultVersion);
      }
    }
    return domains;
  }

  private static final class MixedSnapshotAccessor {
    private static final MixedSnapshotAccessor UNSUPPORTED = new MixedSnapshotAccessor(null, null);

    @Nullable private final Method baseIdMethod;
    @Nullable private final Method changeIdMethod;

    private MixedSnapshotAccessor(@Nullable Method baseIdMethod, @Nullable Method changeIdMethod) {
      this.baseIdMethod = baseIdMethod;
      this.changeIdMethod = changeIdMethod;
    }

    private static MixedSnapshotAccessor resolve(Class<?> type) {
      Method base = findSnapshotIdGetter(type, "getBaseSnapshotId");
      Method change = findSnapshotIdGetter(type, "getChangeSnapshotId");
      if (base == null || change == null) {
        return UNSUPPORTED;
      }
      return new MixedSnapshotAccessor(base, change);
    }

    @Nullable
    private static Method findSnapshotIdGetter(Class<?> type, String methodName) {
      try {
        Method method = type.getMethod(methodName);
        Class<?> returnType = method.getReturnType();
        if (returnType != long.class && returnType != Long.class) {
          return null;
        }
        return method;
      } catch (NoSuchMethodException | SecurityException ignored) {
        return null;
      }
    }

    private boolean isSupported() {
      return baseIdMethod != null && changeIdMethod != null;
    }

    @Nullable
    private Long readBaseSnapshotId(TableSnapshot snapshot) {
      return invokeLongGetter(baseIdMethod, snapshot);
    }

    @Nullable
    private Long readChangeSnapshotId(TableSnapshot snapshot) {
      return invokeLongGetter(changeIdMethod, snapshot);
    }

    @Nullable
    private static Long invokeLongGetter(Method method, TableSnapshot snapshot) {
      try {
        Object value;
        try {
          value = method.invoke(snapshot);
        } catch (IllegalAccessException inaccessible) {
          method.setAccessible(true);
          value = method.invoke(snapshot);
        }
        return value instanceof Number ? ((Number) value).longValue() : -1L;
      } catch (IllegalAccessException | SecurityException inaccessible) {
        return null;
      } catch (InvocationTargetException ex) {
        throw new IllegalStateException(
            "Failed to inspect dual-domain snapshot getter "
                + method.getName()
                + " on "
                + snapshot.getClass().getName(),
            ex);
      }
    }
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) {
      return true;
    }
    if (!(o instanceof TableVersionStamp)) {
      return false;
    }
    TableVersionStamp that = (TableVersionStamp) o;
    return retentionOrderMillis == that.retentionOrderMillis
        && domainVersions.equals(that.domainVersions)
        && Objects.equals(versionFingerprint, that.versionFingerprint);
  }

  @Override
  public int hashCode() {
    return Objects.hash(domainVersions, retentionOrderMillis, versionFingerprint);
  }

  @Override
  public String toString() {
    return "TableVersionStamp{"
        + "domainVersions="
        + domainVersions
        + ", retentionOrderMillis="
        + retentionOrderMillis
        + ", versionFingerprint='"
        + versionFingerprint
        + '\''
        + '}';
  }
}
