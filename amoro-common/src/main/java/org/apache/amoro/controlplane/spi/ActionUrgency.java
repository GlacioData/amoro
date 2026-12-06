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

import org.apache.amoro.shade.jackson2.com.fasterxml.jackson.annotation.JsonFormat;

import java.util.Comparator;
import java.util.Objects;

/**
 * Deterministic partial-order urgency weights governing admission arbitration when multiple
 * governance actions compete on the same table.
 */
@JsonFormat(shape = JsonFormat.Shape.STRING)
public enum ActionUrgency {
  /** Emergency capacity recovery or metadata corruption remediation. */
  EMERGENCY(100),

  /** Critical blocker lease preemption or immediate drain trigger. */
  CRITICAL_BLOCKER(90),

  /** Normal data compaction / fragment rewrite optimizing actions. */
  REWRITE(70),

  /** Vector, scalar, or lookup index build and refresh actions. */
  INDEX(60),

  /** Scheduled metadata sync, tag creation, and standard snapshot expiration. */
  NORMAL_MAINTENANCE(40),

  /** Low-priority orphan file / storage garbage collection. */
  LOW_GC(20);

  private static final Comparator<ActionUrgency> DESCENDING_COMPARATOR =
      Comparator.comparingInt(ActionUrgency::weight)
          .reversed()
          .thenComparingInt(ActionUrgency::ordinal);

  private final int weight;

  ActionUrgency(int weight) {
    this.weight = weight;
  }

  /** Returns the numeric priority weight (higher weight wins admission). */
  public int weight() {
    return weight;
  }

  /** Returns {@code true} if this urgency strictly outranks {@code other}. */
  public boolean isHigherThan(ActionUrgency other) {
    Objects.requireNonNull(other, "other urgency must not be null");
    return this.weight > other.weight;
  }

  /**
   * Returns a deterministic comparator ordering urgencies from highest priority ({@link
   * #EMERGENCY}) to lowest ({@link #LOW_GC}).
   */
  public static Comparator<ActionUrgency> comparator() {
    return DESCENDING_COMPARATOR;
  }
}
