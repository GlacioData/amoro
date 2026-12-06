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

import javax.annotation.Nullable;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/** Package-private defensive copy and VersionPin query utilities shared by context objects. */
final class SpiContextSupport {

  private SpiContextSupport() {}

  static void copyProperties(
      @Nullable Map<String, String> source, Map<String, String> destination) {
    destination.clear();
    if (source != null) {
      source.forEach(
          (k, v) ->
              destination.put(
                  Objects.requireNonNull(k, "property key must not be null"),
                  Objects.requireNonNull(v, "property value must not be null")));
    }
  }

  static Map<String, String> immutableProperties(Map<String, String> source) {
    if (source.isEmpty()) {
      return Collections.emptyMap();
    }
    return Collections.unmodifiableMap(new LinkedHashMap<>(source));
  }

  static void copyPins(@Nullable Collection<VersionPin> source, List<VersionPin> destination) {
    destination.clear();
    if (source != null) {
      for (VersionPin pin : source) {
        destination.add(Objects.requireNonNull(pin, "active VersionPin must not be null"));
      }
    }
  }

  static List<VersionPin> immutablePins(List<VersionPin> source) {
    if (source.isEmpty()) {
      return Collections.emptyList();
    }
    return Collections.unmodifiableList(new ArrayList<>(source));
  }

  static Set<Long> pinnedVersionIds(List<VersionPin> activePins, String domain) {
    String normalizedDomain = normalizeDomain(domain);
    if (activePins.isEmpty()) {
      return Collections.emptySet();
    }
    Set<Long> versionIds = new LinkedHashSet<>();
    for (VersionPin pin : activePins) {
      if (normalizedDomain.equals(pin.getVersionDomain())) {
        versionIds.add(pin.getPinnedVersionId());
      }
    }
    return versionIds.isEmpty() ? Collections.emptySet() : Collections.unmodifiableSet(versionIds);
  }

  static long minRetentionOrderMillis(List<VersionPin> activePins, String domain) {
    String normalizedDomain = normalizeDomain(domain);
    long minOrder = Long.MAX_VALUE;
    for (VersionPin pin : activePins) {
      if (normalizedDomain.equals(pin.getVersionDomain())) {
        minOrder = Math.min(minOrder, pin.getRetentionOrderMillis());
      }
    }
    return minOrder;
  }

  private static String normalizeDomain(String domain) {
    Preconditions.checkArgument(
        domain != null && !domain.trim().isEmpty(), "versionDomain must not be blank");
    return domain.trim();
  }
}
