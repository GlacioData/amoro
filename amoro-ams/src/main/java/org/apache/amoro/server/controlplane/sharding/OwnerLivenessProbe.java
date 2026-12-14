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

package org.apache.amoro.server.controlplane.sharding;

import org.apache.amoro.server.BucketAssignStore;
import org.apache.amoro.server.ha.DataBaseHighAvailabilityContainer;
import org.apache.amoro.server.ha.HighAvailabilityContainer;

import javax.annotation.Nullable;

/** Owner evidence independent of leadership. Expiry alone never proves worker exit. */
@FunctionalInterface
public interface OwnerLivenessProbe {
  enum OwnerLiveness {
    ALIVE,
    EXPIRED,
    UNKNOWN
  }

  final class Observation {
    private final OwnerLiveness liveness;
    private final long observedLeaseExpiryMs;
    @Nullable private final String reason;

    public Observation(
        OwnerLiveness liveness, long observedLeaseExpiryMs, @Nullable String reason) {
      this.liveness = liveness;
      this.observedLeaseExpiryMs = observedLeaseExpiryMs;
      this.reason = reason;
    }

    public static Observation unknown(String reason) {
      return new Observation(OwnerLiveness.UNKNOWN, 0L, reason);
    }

    public OwnerLiveness getLiveness() {
      return liveness;
    }

    public long getObservedLeaseExpiryMs() {
      return observedLeaseExpiryMs;
    }

    @Nullable
    public String getReason() {
      return reason;
    }
  }

  Observation probeOwner(String ownerNodeKey, long observedLeaseExpiryMs, long nowMillis);

  default long currentLocalLeaseExpiryMs() {
    return 0L;
  }

  /** Reuse the factory-created store. DB HA also heartbeats in single-leader mode. */
  static OwnerLivenessProbe create(
      @Nullable HighAvailabilityContainer ha, @Nullable BucketAssignStore store) {
    if (ha instanceof DataBaseHighAvailabilityContainer) {
      return ((DataBaseHighAvailabilityContainer) ha).ownerLivenessProbe();
    }
    if (store instanceof OwnerLivenessProbe) {
      return (OwnerLivenessProbe) store;
    }
    return (owner, expiry, now) -> Observation.unknown("No HA node registration");
  }
}
