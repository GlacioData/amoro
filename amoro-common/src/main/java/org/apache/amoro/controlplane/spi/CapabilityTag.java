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

import org.apache.amoro.shade.guava32.com.google.common.base.Preconditions;
import org.apache.amoro.shade.guava32.com.google.common.collect.ImmutableMap;
import org.apache.amoro.shade.jackson2.com.fasterxml.jackson.annotation.JsonCreator;
import org.apache.amoro.shade.jackson2.com.fasterxml.jackson.annotation.JsonValue;

import javax.annotation.Nullable;

import java.io.Serializable;
import java.util.Collection;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

/**
 * Immutable, normalized lowercase hardware/runtime capability label used to route heterogeneous
 * optimizing tasks (such as GPU vector index construction) to compatible optimizer pools without
 * altering the Thrift wire protocol.
 */
public final class CapabilityTag implements Comparable<CapabilityTag>, Serializable {

  private static final long serialVersionUID = 1L;
  private static final int MAX_LENGTH = 64;
  private static final Pattern VALID_TAG_PATTERN = Pattern.compile("^[a-z0-9][a-z0-9.-]{0,63}$");

  /** Default general-purpose CPU capability tag assumed for all legacy optimizers and tasks. */
  public static final CapabilityTag CPU_GENERAL = new CapabilityTag("cpu-general");

  /** High-memory execution node capability tag. */
  public static final CapabilityTag HIGH_MEM = new CapabilityTag("high-mem");

  /** Local RocksDB / NVMe spill disk capability tag. */
  public static final CapabilityTag ROCKSDB_DISK = new CapabilityTag("rocksdb-disk");

  /** GPU / vector acceleration capability tag (e.g., Lance IVF_PQ / HNSW index builds). */
  public static final CapabilityTag GPU_VECTOR = new CapabilityTag("gpu-vector");

  /** Native SIMD instruction acceleration capability tag. */
  public static final CapabilityTag SIMD_NATIVE = new CapabilityTag("simd-native");

  private static final Map<String, CapabilityTag> BUILTINS =
      ImmutableMap.of(
          CPU_GENERAL.value, CPU_GENERAL,
          HIGH_MEM.value, HIGH_MEM,
          ROCKSDB_DISK.value, ROCKSDB_DISK,
          GPU_VECTOR.value, GPU_VECTOR,
          SIMD_NATIVE.value, SIMD_NATIVE);

  private final String value;

  private CapabilityTag(String normalizedValue) {
    this.value = normalizedValue;
  }

  /**
   * Normalizes and returns a {@link CapabilityTag}, reusing built-in singleton constants when
   * matched. Underscores are normalized to hyphens and letters are lowercased under {@link
   * Locale#ROOT}.
   */
  @JsonCreator
  public static CapabilityTag of(String raw) {
    Preconditions.checkArgument(
        raw != null && !raw.trim().isEmpty(), "CapabilityTag must not be null or blank");
    String normalized = raw.trim().toLowerCase(Locale.ROOT).replace('_', '-');
    Preconditions.checkArgument(
        normalized.length() <= MAX_LENGTH && VALID_TAG_PATTERN.matcher(normalized).matches(),
        "Invalid CapabilityTag '%s' (normalized '%s'): must match %s",
        raw,
        normalized,
        VALID_TAG_PATTERN.pattern());
    CapabilityTag builtin = BUILTINS.get(normalized);
    return builtin != null ? builtin : new CapabilityTag(normalized);
  }

  /**
   * Parses a comma-separated capability list, normalizing every token. Returns {@code
   * {CPU_GENERAL}} when {@code csv} is {@code null}, blank, or yields no non-empty tokens so legacy
   * optimizers remain 100% compatible during rolling upgrades.
   */
  public static Set<CapabilityTag> parseSet(@Nullable String csv) {
    if (csv == null || csv.trim().isEmpty()) {
      return Collections.singleton(CPU_GENERAL);
    }
    String[] parts = csv.split(",");
    Set<CapabilityTag> tags = new LinkedHashSet<>(parts.length);
    for (String part : parts) {
      String trimmed = part.trim();
      if (!trimmed.isEmpty()) {
        tags.add(of(trimmed));
      }
    }
    if (tags.isEmpty()) {
      return Collections.singleton(CPU_GENERAL);
    }
    return Collections.unmodifiableSet(tags);
  }

  /**
   * Serializes a collection of capability tags into a deduplicated, lexicographically sorted
   * canonical comma-separated string.
   */
  public static String formatSet(@Nullable Collection<CapabilityTag> tags) {
    if (tags == null || tags.isEmpty()) {
      return CPU_GENERAL.value;
    }
    return tags.stream()
        .map(tag -> Objects.requireNonNull(tag, "CapabilityTag element must not be null"))
        .map(CapabilityTag::value)
        .distinct()
        .sorted()
        .collect(Collectors.joining(","));
  }

  /** Returns the canonical normalized lowercase tag string. */
  @JsonValue
  public String value() {
    return value;
  }

  @Override
  public int compareTo(CapabilityTag other) {
    return this.value.compareTo(other.value);
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) {
      return true;
    }
    if (!(o instanceof CapabilityTag)) {
      return false;
    }
    CapabilityTag that = (CapabilityTag) o;
    return value.equals(that.value);
  }

  @Override
  public int hashCode() {
    return value.hashCode();
  }

  @Override
  public String toString() {
    return value;
  }
}
