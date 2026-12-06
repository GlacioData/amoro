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

package org.apache.amoro.formats.iceberg.controlplane;

import org.apache.amoro.controlplane.spi.CommitPublicationProbe.ProbeOutcome;
import org.apache.amoro.controlplane.spi.TableVersionStamp;

import java.util.Objects;

/**
 * Immutable structured inspection result produced by Iceberg and Mixed-Format publication probes,
 * carrying the tri-state {@link ProbeOutcome}, observed {@link TableVersionStamp}, and human
 * diagnostic detail.
 */
public final class IcebergProbeResult {

  private final ProbeOutcome outcome;
  private final TableVersionStamp observedStamp;
  private final String detail;

  private IcebergProbeResult(ProbeOutcome outcome, TableVersionStamp observedStamp, String detail) {
    this.outcome = Objects.requireNonNull(outcome, "outcome must not be null");
    this.observedStamp = Objects.requireNonNull(observedStamp, "observedStamp must not be null");
    this.detail = Objects.requireNonNull(detail, "detail must not be null");
  }

  /** Creates a {@link ProbeOutcome#PUBLISHED} probe result. */
  public static IcebergProbeResult published(TableVersionStamp observedStamp, String detail) {
    return new IcebergProbeResult(ProbeOutcome.PUBLISHED, observedStamp, detail);
  }

  /** Creates a {@link ProbeOutcome#NOT_PUBLISHED} probe result. */
  public static IcebergProbeResult notPublished(TableVersionStamp observedStamp, String detail) {
    return new IcebergProbeResult(ProbeOutcome.NOT_PUBLISHED, observedStamp, detail);
  }

  /** Creates a fail-closed {@link ProbeOutcome#INDETERMINATE} probe result. */
  public static IcebergProbeResult indeterminate(String detail) {
    return new IcebergProbeResult(ProbeOutcome.INDETERMINATE, TableVersionStamp.empty(), detail);
  }

  public ProbeOutcome getOutcome() {
    return outcome;
  }

  public TableVersionStamp getObservedStamp() {
    return observedStamp;
  }

  public String getDetail() {
    return detail;
  }

  public boolean isPublished() {
    return outcome == ProbeOutcome.PUBLISHED;
  }

  public boolean isNotPublished() {
    return outcome == ProbeOutcome.NOT_PUBLISHED;
  }

  public boolean isIndeterminate() {
    return outcome == ProbeOutcome.INDETERMINATE;
  }
}
