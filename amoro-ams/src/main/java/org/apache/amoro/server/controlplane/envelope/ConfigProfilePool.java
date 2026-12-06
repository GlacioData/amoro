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

package org.apache.amoro.server.controlplane.envelope;

import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;

/** Shared immutable configuration snapshots. Each intern must be paired with one release. */
public final class ConfigProfilePool {
  private final Map<Map<String, String>, Profile> byProperties = new HashMap<>();
  private final Map<Integer, Profile> byId = new HashMap<>();
  private int lastId;

  public synchronized int intern(Map<String, String> properties) {
    Objects.requireNonNull(properties, "properties");
    if (properties.isEmpty()) {
      return 0;
    }

    Profile profile = byProperties.get(properties);
    if (profile == null) {
      if (lastId == Integer.MAX_VALUE) {
        throw new IllegalStateException("Config profile IDs exhausted");
      }
      Map<String, String> snapshot = Collections.unmodifiableSortedMap(new TreeMap<>(properties));
      profile = new Profile(++lastId, snapshot);
      byProperties.put(snapshot, profile);
      byId.put(profile.id, profile);
    }

    profile.references++;
    return profile.id;
  }

  /** Resolves a profile while the caller owns a reference to it. */
  public synchronized Map<String, String> resolve(int profileId) {
    return profileId == 0 ? Collections.emptyMap() : requireProfile(profileId).properties;
  }

  /** Reclaims the profile on last release. IDs are never reused. */
  public synchronized void release(int profileId) {
    if (profileId == 0) {
      return;
    }

    Profile profile = requireProfile(profileId);
    if (--profile.references == 0) {
      byProperties.remove(profile.properties);
      byId.remove(profileId);
    }
  }

  public synchronized int uniqueProfileCount() {
    return byId.size();
  }

  private Profile requireProfile(int id) {
    Profile profile = byId.get(id);
    if (profile == null) {
      throw new IllegalArgumentException("Unknown config profile " + id);
    }
    return profile;
  }

  private static final class Profile {
    private final int id;
    private final Map<String, String> properties;
    private long references;

    private Profile(int id, Map<String, String> properties) {
      this.id = id;
      this.properties = properties;
    }
  }
}
