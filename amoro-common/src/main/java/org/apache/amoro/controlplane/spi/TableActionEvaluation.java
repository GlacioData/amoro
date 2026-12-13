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

import org.apache.amoro.optimizing.FormatTableAnalysis;
import org.apache.amoro.optimizing.PendingInputResult;
import org.apache.amoro.shade.guava32.com.google.common.base.Preconditions;
import org.apache.amoro.table.FormatPendingInput;

import javax.annotation.Nullable;

import java.util.Objects;

/**
 * Immutable outcome returned by {@link FormatLifecyclePlugin#evaluate(ActionEvalContext)}.
 *
 * <p>Captures whether an action needs planning, the observed {@link TableVersionStamp}, the {@link
 * TableVersionStamp} to pin prior to planning, an optional retry delay for transient indeterminacy
 * or version-pin deferral, and optional reusable {@link FormatTableAnalysis} facts.
 */
public final class TableActionEvaluation {

  /** Sentinel indicating an absent version identifier in single-version helpers. */
  public static final long NO_VERSION_ID = -1L;

  private final boolean necessary;
  private final TableVersionStamp observedVersion;
  private final TableVersionStamp pinVersion;
  @Nullable private final ActionDescriptor descriptor;
  private final long nextCheckDelayMillis;
  private final boolean retryable;
  @Nullable private final FormatTableAnalysis reusableAnalysis;
  @Nullable private final ExecutionRequirement executionRequirement;
  private final int pendingFileCount;
  private final long pendingFileSize;

  private TableActionEvaluation(
      boolean necessary,
      TableVersionStamp observedVersion,
      TableVersionStamp pinVersion,
      @Nullable ActionDescriptor descriptor,
      long nextCheckDelayMillis,
      boolean retryable,
      @Nullable FormatTableAnalysis reusableAnalysis,
      @Nullable ExecutionRequirement executionRequirement) {
    this(
        necessary,
        observedVersion,
        pinVersion,
        descriptor,
        nextCheckDelayMillis,
        retryable,
        reusableAnalysis,
        executionRequirement,
        -1,
        0);
  }

  private TableActionEvaluation(
      boolean necessary,
      TableVersionStamp observedVersion,
      TableVersionStamp pinVersion,
      @Nullable ActionDescriptor descriptor,
      long nextCheckDelayMillis,
      boolean retryable,
      @Nullable FormatTableAnalysis reusableAnalysis,
      @Nullable ExecutionRequirement executionRequirement,
      int pendingFileCount,
      long pendingFileSize) {
    this.pendingFileCount = pendingFileCount;
    this.pendingFileSize = pendingFileSize;
    this.observedVersion =
        Objects.requireNonNull(observedVersion, "observedVersion must not be null");
    this.pinVersion = Objects.requireNonNull(pinVersion, "pinVersion must not be null");
    Preconditions.checkArgument(
        nextCheckDelayMillis >= 0L,
        "nextCheckDelayMillis must be >= 0, got %s",
        nextCheckDelayMillis);
    if (necessary) {
      Preconditions.checkArgument(
          descriptor != null, "Necessary evaluation requires a non-null ActionDescriptor");
      Preconditions.checkArgument(!retryable, "Necessary evaluation must not be marked retryable");
      if (descriptor.getActionClass().isOptimizingLane()) {
        Preconditions.checkArgument(
            !pinVersion.isEmpty(), "Optimizing lane evaluation requires a non-empty pinVersion");
      }
      if (executionRequirement != null
          && executionRequirement.getMode() == ExecutionMode.OPTIMIZER_TASKS) {
        Preconditions.checkArgument(
            Objects.equals(
                descriptor.getRequiredCapability(), executionRequirement.getRequiredCapability()),
            "OPTIMIZER_TASKS ExecutionRequirement capability %s must match ActionDescriptor capability %s",
            executionRequirement.getRequiredCapability(),
            descriptor.getRequiredCapability());
      }
    } else {
      Preconditions.checkArgument(
          descriptor == null, "Unnecessary evaluation must not carry an ActionDescriptor");
      Preconditions.checkArgument(
          pinVersion.isEmpty(), "Unnecessary evaluation must not carry a pinVersion");
      Preconditions.checkArgument(
          executionRequirement == null,
          "Unnecessary evaluation must not carry an ExecutionRequirement");
      if (retryable) {
        Preconditions.checkArgument(
            nextCheckDelayMillis > 0L,
            "Retryable evaluation requires positive nextCheckDelayMillis, got %s",
            nextCheckDelayMillis);
      }
    }
    this.necessary = necessary;
    this.descriptor = descriptor;
    this.nextCheckDelayMillis = nextCheckDelayMillis;
    this.retryable = retryable;
    this.reusableAnalysis = reusableAnalysis;
    this.executionRequirement = executionRequirement;
  }

  /** Returns an evaluation indicating no action is needed at the observed table version. */
  public static TableActionEvaluation notNecessary(TableVersionStamp observedVersion) {
    return notNecessary(observedVersion, 0L, null);
  }

  /**
   * Returns an evaluation indicating no action is needed right now, scheduling the next check after
   * {@code nextCheckDelayMillis} (0 indicates steady adaptive backoff).
   */
  public static TableActionEvaluation notNecessary(
      TableVersionStamp observedVersion, long nextCheckDelayMillis) {
    return notNecessary(observedVersion, nextCheckDelayMillis, null);
  }

  /**
   * Returns an unnecessary evaluation while preserving {@link FormatTableAnalysis} health facts for
   * downstream metric/health publication.
   */
  public static TableActionEvaluation notNecessary(
      TableVersionStamp observedVersion,
      long nextCheckDelayMillis,
      @Nullable FormatTableAnalysis reusableAnalysis) {
    return new TableActionEvaluation(
        false,
        observedVersion,
        TableVersionStamp.empty(),
        null,
        nextCheckDelayMillis,
        false,
        reusableAnalysis,
        null);
  }

  /** Returns a necessary evaluation pinning {@code pinVersion} for the described action. */
  public static TableActionEvaluation necessary(
      ActionDescriptor descriptor,
      TableVersionStamp observedVersion,
      TableVersionStamp pinVersion) {
    return necessary(descriptor, observedVersion, pinVersion, null);
  }

  /**
   * Returns a necessary evaluation carrying reusable {@link FormatTableAnalysis} facts into {@code
   * PLANNING}.
   */
  public static TableActionEvaluation necessary(
      ActionDescriptor descriptor,
      TableVersionStamp observedVersion,
      TableVersionStamp pinVersion,
      @Nullable FormatTableAnalysis reusableAnalysis) {
    Objects.requireNonNull(descriptor, "descriptor must not be null");
    return new TableActionEvaluation(
        true,
        observedVersion,
        pinVersion,
        descriptor,
        0L,
        false,
        reusableAnalysis,
        defaultExecutionRequirement(descriptor));
  }

  /**
   * Returns a necessary evaluation pinning {@code pinVersion} and declaring the explicit {@link
   * ExecutionRequirement} needed by arbitration before planning.
   */
  public static TableActionEvaluation necessaryWithRequirement(
      ActionDescriptor descriptor,
      TableVersionStamp observedVersion,
      TableVersionStamp pinVersion,
      ExecutionRequirement executionRequirement) {
    return necessary(descriptor, observedVersion, pinVersion, null, executionRequirement);
  }

  /**
   * Returns a necessary evaluation carrying reusable {@link FormatTableAnalysis} facts and an
   * explicit {@link ExecutionRequirement} into arbitration and {@code PLANNING}.
   */
  public static TableActionEvaluation necessary(
      ActionDescriptor descriptor,
      TableVersionStamp observedVersion,
      TableVersionStamp pinVersion,
      @Nullable FormatTableAnalysis reusableAnalysis,
      ExecutionRequirement executionRequirement) {
    Objects.requireNonNull(descriptor, "descriptor must not be null");
    Objects.requireNonNull(executionRequirement, "executionRequirement must not be null");
    return new TableActionEvaluation(
        true,
        observedVersion,
        pinVersion,
        descriptor,
        0L,
        false,
        reusableAnalysis,
        executionRequirement);
  }

  @Nullable
  private static ExecutionRequirement defaultExecutionRequirement(ActionDescriptor descriptor) {
    return descriptor.getActionClass().isOptimizingLane()
        ? ExecutionRequirement.optimizerTasks(descriptor.getRequiredCapability())
        : null;
  }

  /**
   * Returns an inconclusive or deferred evaluation requesting a re-evaluation retry after {@code
   * nextCheckDelayMillis}.
   */
  public static TableActionEvaluation retryAfter(
      TableVersionStamp observedVersion, long nextCheckDelayMillis) {
    return retryAfter(observedVersion, nextCheckDelayMillis, null);
  }

  /**
   * Returns an inconclusive or deferred evaluation requesting a retry while retaining any completed
   * {@link FormatTableAnalysis}.
   */
  public static TableActionEvaluation retryAfter(
      TableVersionStamp observedVersion,
      long nextCheckDelayMillis,
      @Nullable FormatTableAnalysis reusableAnalysis) {
    return new TableActionEvaluation(
        false,
        observedVersion,
        TableVersionStamp.empty(),
        null,
        nextCheckDelayMillis,
        true,
        reusableAnalysis,
        null);
  }

  /** Resolves a version-triggered candidate using the format's actual optimizing input. */
  public TableActionEvaluation confirmDemand(PendingInputResult result, long evaluateTimeMillis) {
    Objects.requireNonNull(result, "result must not be null");
    FormatTableAnalysis analysis = result.tableAnalysis().orElse(null);
    if (result.optimizingNecessary()) {
      Preconditions.checkArgument(
          necessary && descriptor != null,
          "Cannot confirm optimizing demand on a non-necessary evaluation");
      FormatPendingInput input = result.optimizingPendingInput();
      if (input == null) {
        return new TableActionEvaluation(
            true,
            observedVersion,
            pinVersion,
            descriptor,
            0L,
            false,
            analysis,
            executionRequirement,
            -1,
            0L);
      }
      return new TableActionEvaluation(
          true,
          observedVersion,
          pinVersion,
          descriptor,
          0L,
          false,
          analysis,
          executionRequirement,
          input.getTotalFileCount(),
          input.getTotalFileSize());
    }
    long next = result.nextEvaluationTime();
    long delay = next > 0 ? Math.max(1, next - evaluateTimeMillis) : 0;
    return result.planningRetry()
        ? retryAfter(observedVersion, Math.max(1, delay), analysis)
        : notNecessary(observedVersion, delay, analysis);
  }

  public int getPendingFileCount() {
    return pendingFileCount < 0 && reusableAnalysis != null
        ? reusableAnalysis.pendingInput().getTotalFileCount()
        : pendingFileCount;
  }

  public long getPendingFileSize() {
    return pendingFileCount < 0 && reusableAnalysis != null
        ? reusableAnalysis.pendingInput().getTotalFileSize()
        : pendingFileSize;
  }

  public boolean isNecessary() {
    return necessary;
  }

  public TableVersionStamp getObservedVersion() {
    return observedVersion;
  }

  public TableVersionStamp getPinVersion() {
    return pinVersion;
  }

  public boolean hasVersionPin() {
    return !pinVersion.isEmpty();
  }

  @Nullable
  public ActionDescriptor getDescriptor() {
    return descriptor;
  }

  public long getNextCheckDelayMillis() {
    return nextCheckDelayMillis;
  }

  public boolean isRetryable() {
    return retryable;
  }

  @Nullable
  public FormatTableAnalysis getReusableAnalysis() {
    return reusableAnalysis;
  }

  @Nullable
  public ExecutionRequirement getExecutionRequirement() {
    return executionRequirement;
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) {
      return true;
    }
    if (!(o instanceof TableActionEvaluation)) {
      return false;
    }
    TableActionEvaluation that = (TableActionEvaluation) o;
    return necessary == that.necessary
        && nextCheckDelayMillis == that.nextCheckDelayMillis
        && retryable == that.retryable
        && observedVersion.equals(that.observedVersion)
        && pinVersion.equals(that.pinVersion)
        && Objects.equals(descriptor, that.descriptor)
        && pendingFileCount == that.pendingFileCount
        && pendingFileSize == that.pendingFileSize
        && Objects.equals(reusableAnalysis, that.reusableAnalysis)
        && Objects.equals(executionRequirement, that.executionRequirement);
  }

  @Override
  public int hashCode() {
    return Objects.hash(
        necessary,
        observedVersion,
        pinVersion,
        descriptor,
        nextCheckDelayMillis,
        retryable,
        reusableAnalysis,
        executionRequirement,
        pendingFileCount,
        pendingFileSize);
  }

  @Override
  public String toString() {
    return "TableActionEvaluation{"
        + "necessary="
        + necessary
        + ", observedVersion="
        + observedVersion
        + ", pinVersion="
        + pinVersion
        + ", descriptor="
        + descriptor
        + ", executionRequirement="
        + executionRequirement
        + ", nextCheckDelayMillis="
        + nextCheckDelayMillis
        + ", retryable="
        + retryable
        + '}';
  }
}
