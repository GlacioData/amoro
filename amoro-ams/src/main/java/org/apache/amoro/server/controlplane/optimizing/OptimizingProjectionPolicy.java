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

import org.apache.amoro.controlplane.spi.TableActionClass;

import javax.annotation.Nullable;

import java.util.function.Predicate;

/**
 * Stateless projection gate enforcing zero optimizing-state pollution across all execution
 * channels.
 *
 * <p>Decisions depend solely on {@link TableActionClass#isOptimizingLane()} and are independent of
 * execution mode, ensuring non-optimizing maintenance never mutates optimizing status, pending
 * summaries, optimizing watermarks, or user-visible task quotas even when running on optimizer
 * tasks.
 */
public final class OptimizingProjectionPolicy {
  private static final OptimizingProjectionPolicy INSTANCE = new OptimizingProjectionPolicy();
  private static final Predicate<TableActionClass> QUOTA_POLICY =
      OptimizingProjectionPolicy::allowUserVisibleQuotaPublication;

  private OptimizingProjectionPolicy() {}

  /** Returns the singleton stateless projection policy instance. */
  public static OptimizingProjectionPolicy instance() {
    return INSTANCE;
  }

  /** Returns {@code true} iff the transition source action may project optimizing status. */
  public static boolean allowStatusProjection(@Nullable TableActionClass transitionActionClass) {
    return isOptimizingLane(transitionActionClass);
  }

  /**
   * Returns {@code true} iff the transition source action may update pending optimizing input,
   * summary counts, and optimizing metrics.
   */
  public static boolean allowPendingAndMetricsUpdate(
      @Nullable TableActionClass transitionActionClass) {
    return isOptimizingLane(transitionActionClass);
  }

  /** Returns {@code true} iff the transition source action may advance optimizing watermarks. */
  public static boolean allowOptimizingWatermarkUpdate(
      @Nullable TableActionClass transitionActionClass) {
    return isOptimizingLane(transitionActionClass);
  }

  /**
   * Returns {@code true} iff task attempts for the action may be published to user-visible task
   * quota storage and runtime windows.
   */
  public static boolean allowUserVisibleQuotaPublication(
      @Nullable TableActionClass transitionActionClass) {
    return isOptimizingLane(transitionActionClass);
  }

  /** Returns the quota-projection predicate for {@link OptimizingGroupCoordinator}. */
  public static Predicate<TableActionClass> quotaPolicy() {
    return QUOTA_POLICY;
  }

  private static boolean isOptimizingLane(@Nullable TableActionClass transitionActionClass) {
    return transitionActionClass != null && transitionActionClass.isOptimizingLane();
  }
}
