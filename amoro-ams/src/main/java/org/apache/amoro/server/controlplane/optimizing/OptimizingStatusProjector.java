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

import org.apache.amoro.optimizing.OptimizingType;
import org.apache.amoro.server.controlplane.envelope.ControlPhase;
import org.apache.amoro.server.optimizing.OptimizingStatus;

/** Read-only projection of the durable optimizing phase. A null type represents NONE. */
public final class OptimizingStatusProjector {
  private OptimizingStatusProjector() {}

  public static OptimizingStatus project(
      ControlPhase phase, OptimizingType optimizingType, int pendingUrgency) {
    switch (phase) {
      case IDLE:
      case EVALUATING:
        return pendingUrgency > 0 ? OptimizingStatus.PENDING : OptimizingStatus.IDLE;
      case PLANNING:
        return OptimizingStatus.PLANNING;
      case EXECUTING:
      case DRAINING:
        return optimizingType == null
            ? OptimizingStatus.IDLE
            : OptimizingStatus.ofOptimizingType(optimizingType);
      case COMMITTING:
      case RECONCILING_COMMIT:
        return OptimizingStatus.COMMITTING;
      default:
        throw new IllegalArgumentException("Unknown control phase: " + phase);
    }
  }
}
