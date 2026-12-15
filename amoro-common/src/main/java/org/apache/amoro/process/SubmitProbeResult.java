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

package org.apache.amoro.process;

import org.apache.amoro.shade.jackson2.com.fasterxml.jackson.annotation.JsonFormat;

import javax.annotation.Nullable;

import java.util.Objects;
import java.util.Optional;

/** Evidence returned by a read-only lookup of a submit intent. */
public final class SubmitProbeResult {
  /** Only DEFINITELY_NOT_SUBMITTED proves that the engine did not accept the attempt. */
  @JsonFormat(shape = JsonFormat.Shape.STRING)
  public enum Outcome {
    FOUND,
    DEFINITELY_NOT_SUBMITTED,
    UNKNOWN
  }

  private static final SubmitProbeResult NOT_SUBMITTED =
      new SubmitProbeResult(Outcome.DEFINITELY_NOT_SUBMITTED, null, null);
  private static final SubmitProbeResult UNKNOWN =
      new SubmitProbeResult(Outcome.UNKNOWN, null, null);

  private final Outcome outcome;
  @Nullable private final String externalProcessId;
  @Nullable private final ProcessStatusInfo statusInfo;

  private SubmitProbeResult(
      Outcome outcome, @Nullable String externalProcessId, @Nullable ProcessStatusInfo statusInfo) {
    this.outcome = outcome;
    this.externalProcessId = externalProcessId;
    this.statusInfo = statusInfo;
  }

  public static SubmitProbeResult found(String externalProcessId) {
    return found(externalProcessId, null);
  }

  public static SubmitProbeResult found(
      String externalProcessId, @Nullable ProcessStatusInfo statusInfo) {
    String id = ExternalProcessIds.normalize(externalProcessId);
    if (id == null) {
      throw new IllegalArgumentException("A found submit intent requires an external process ID");
    }
    return new SubmitProbeResult(Outcome.FOUND, id, statusInfo);
  }

  public static SubmitProbeResult definitelyNotSubmitted() {
    return NOT_SUBMITTED;
  }

  public static SubmitProbeResult unknown() {
    return UNKNOWN;
  }

  public Outcome getOutcome() {
    return outcome;
  }

  @Nullable
  public String getExternalProcessId() {
    return externalProcessId;
  }

  public Optional<ProcessStatusInfo> getStatusInfo() {
    return Optional.ofNullable(statusInfo);
  }

  public boolean isFound() {
    return outcome == Outcome.FOUND;
  }

  public boolean isDefinitelyNotSubmitted() {
    return outcome == Outcome.DEFINITELY_NOT_SUBMITTED;
  }

  public boolean isUnknown() {
    return outcome == Outcome.UNKNOWN;
  }

  @Override
  public boolean equals(Object other) {
    if (this == other) {
      return true;
    }
    if (!(other instanceof SubmitProbeResult)) {
      return false;
    }
    SubmitProbeResult that = (SubmitProbeResult) other;
    return outcome == that.outcome
        && Objects.equals(externalProcessId, that.externalProcessId)
        && Objects.equals(statusInfo, that.statusInfo);
  }

  @Override
  public int hashCode() {
    return Objects.hash(outcome, externalProcessId, statusInfo);
  }

  @Override
  public String toString() {
    return "SubmitProbeResult{outcome="
        + outcome
        + ", externalProcessId="
        + externalProcessId
        + ", statusInfo="
        + statusInfo
        + '}';
  }
}
