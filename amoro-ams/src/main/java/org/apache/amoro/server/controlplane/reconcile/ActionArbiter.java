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

package org.apache.amoro.server.controlplane.reconcile;

import org.apache.amoro.api.BlockableOperation;
import org.apache.amoro.controlplane.spi.ActionConflictPolicy;
import org.apache.amoro.controlplane.spi.ActionDescriptor;
import org.apache.amoro.controlplane.spi.TableActionClass;
import org.apache.amoro.controlplane.spi.VersionPin;
import org.apache.amoro.server.controlplane.persistence.ActionLaneEntry;
import org.apache.amoro.server.table.blocker.TableBlocker;

import java.util.Collection;
import java.util.Comparator;
import java.util.Optional;

/** Applies the same admission rules to every format, with additional plugin conflict rules. */
public final class ActionArbiter {
  private static final Comparator<ActionDescriptor> SCHEDULING_ORDER =
      Comparator.comparingInt((ActionDescriptor action) -> action.getUrgency().weight())
          .reversed()
          .thenComparingInt(ActionDescriptor::getPriorityOrder)
          .thenComparingLong(ActionDescriptor::getCreatedAtMillis)
          .thenComparing(ActionDescriptor::getActionName)
          .thenComparing(ActionDescriptor.admissionComparator());

  private final ActionConflictPolicy policy;

  public ActionArbiter(ActionConflictPolicy formatPolicy) {
    this.policy = ActionConflictPolicy.defaultBaseline().andThen(formatPolicy);
  }

  public enum RejectionReason {
    NONE,
    BLOCKED_BY_LEASE,
    BLOCKED_BY_PINS,
    ACTIVE_CONFLICT
  }

  public Optional<ActionDescriptor> selectNextRunnable(
      Collection<ActionDescriptor> candidates,
      Collection<ActionLaneEntry> lanes,
      Collection<TableBlocker> blockers,
      Collection<VersionPin> pins,
      long now) {
    return candidates.stream()
        .filter(
            candidate ->
                rejectionReason(candidate, lanes, blockers, pins, now) == RejectionReason.NONE)
        .min(SCHEDULING_ORDER);
  }

  public RejectionReason rejectionReason(
      ActionDescriptor candidate,
      Collection<ActionLaneEntry> lanes,
      Collection<TableBlocker> blockers,
      Collection<VersionPin> pins,
      long now) {
    if (candidate.getActionClass().isOptimizingLane() && hasOptimizeBlocker(blockers, now)) {
      return RejectionReason.BLOCKED_BY_LEASE;
    }
    if (isBlockedByPins(candidate, pins)) {
      return RejectionReason.BLOCKED_BY_PINS;
    }
    for (ActionLaneEntry lane : lanes) {
      ActionDescriptor active =
          ActionDescriptor.builder(lane.getActionClass(), lane.getActionName(), lane.getUrgency())
              .scopeKey(lane.getScopeKey())
              .createdAtMillis(lane.getCreatedAt())
              .build();
      if (policy.conflictsWith(active, candidate)) {
        return RejectionReason.ACTIVE_CONFLICT;
      }
    }
    return RejectionReason.NONE;
  }

  public boolean isBlockedByPins(ActionDescriptor candidate, Collection<VersionPin> pins) {
    TableActionClass actionClass = candidate.getActionClass();
    return !pins.isEmpty()
        && (actionClass == TableActionClass.EXPIRE_VERSIONS
            || actionClass == TableActionClass.RECLAIM_STORAGE);
  }

  public static boolean hasOptimizeBlocker(Collection<TableBlocker> blockers, long now) {
    return blockers.stream()
        .anyMatch(
            blocker ->
                blocker.getExpirationTime() > now
                    && TableBlocker.conflict(BlockableOperation.OPTIMIZE, blocker));
  }
}
