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

package org.apache.amoro.formats.paimon.optimizing.plan;

import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.table.BucketMode;

import javax.annotation.Nullable;

import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * Single-consumption planning scope captured when {@link PaimonAppendFileScanner} proves immediate
 * demand during refresh, eliminating a second manifest scan across {@code isNecessary() -> plan()}.
 */
public final class PaimonPreparedAppendScope {

  private final long snapshotId;
  private final BucketMode bucketMode;
  private final long effectiveTaskInputLimit;
  private final boolean limitSensitive;
  @Nullable private final String rewriteFingerprint;
  private final boolean reachMinorInterval;
  private final boolean reachFullInterval;
  private final boolean fullRewriteAllFiles;
  @Nullable private final Map<PaimonAppendUnitKey, PaimonFixedBucketFileWindow> fixedWindows;
  @Nullable private final Map<BinaryRow, List<PaimonFileCandidate>> unawareCandidates;

  private PaimonPreparedAppendScope(
      long snapshotId,
      BucketMode bucketMode,
      long effectiveTaskInputLimit,
      boolean limitSensitive,
      @Nullable String rewriteFingerprint,
      boolean reachMinorInterval,
      boolean reachFullInterval,
      boolean fullRewriteAllFiles,
      @Nullable Map<PaimonAppendUnitKey, PaimonFixedBucketFileWindow> fixedWindows,
      @Nullable Map<BinaryRow, List<PaimonFileCandidate>> unawareCandidates) {
    this.snapshotId = snapshotId;
    this.bucketMode = Objects.requireNonNull(bucketMode, "bucketMode");
    this.effectiveTaskInputLimit = effectiveTaskInputLimit;
    this.limitSensitive = limitSensitive;
    this.rewriteFingerprint = rewriteFingerprint;
    this.reachMinorInterval = reachMinorInterval;
    this.reachFullInterval = reachFullInterval;
    this.fullRewriteAllFiles = fullRewriteAllFiles;
    this.fixedWindows = fixedWindows == null ? null : Collections.unmodifiableMap(fixedWindows);
    this.unawareCandidates =
        unawareCandidates == null ? null : Collections.unmodifiableMap(unawareCandidates);
  }

  static PaimonPreparedAppendScope forFixedBuckets(
      long snapshotId,
      long effectiveTaskInputLimit,
      boolean limitSensitive,
      String rewriteFingerprint,
      boolean reachMinorInterval,
      boolean reachFullInterval,
      boolean fullRewriteAllFiles,
      Map<PaimonAppendUnitKey, PaimonFixedBucketFileWindow> fixedWindows) {
    return new PaimonPreparedAppendScope(
        snapshotId,
        BucketMode.HASH_FIXED,
        effectiveTaskInputLimit,
        limitSensitive,
        Objects.requireNonNull(rewriteFingerprint, "rewriteFingerprint"),
        reachMinorInterval,
        reachFullInterval,
        fullRewriteAllFiles,
        Objects.requireNonNull(fixedWindows, "fixedWindows"),
        null);
  }

  static PaimonPreparedAppendScope forUnawarePartitions(
      long snapshotId,
      long effectiveTaskInputLimit,
      boolean limitSensitive,
      boolean reachMinorInterval,
      boolean reachFullInterval,
      boolean fullRewriteAllFiles,
      Map<BinaryRow, List<PaimonFileCandidate>> unawareCandidates) {
    return new PaimonPreparedAppendScope(
        snapshotId,
        BucketMode.BUCKET_UNAWARE,
        effectiveTaskInputLimit,
        limitSensitive,
        null,
        reachMinorInterval,
        reachFullInterval,
        fullRewriteAllFiles,
        null,
        Objects.requireNonNull(unawareCandidates, "unawareCandidates"));
  }

  boolean matches(
      long expectedSnapshotId,
      BucketMode expectedBucketMode,
      long expectedEffectiveTaskInputLimit,
      @Nullable String expectedRewriteFingerprint,
      boolean expectedReachMinorInterval,
      boolean expectedReachFullInterval,
      boolean expectedFullRewriteAllFiles) {
    return snapshotId == expectedSnapshotId
        && bucketMode == expectedBucketMode
        && (!limitSensitive || effectiveTaskInputLimit == expectedEffectiveTaskInputLimit)
        && Objects.equals(rewriteFingerprint, expectedRewriteFingerprint)
        && reachMinorInterval == expectedReachMinorInterval
        && reachFullInterval == expectedReachFullInterval
        && fullRewriteAllFiles == expectedFullRewriteAllFiles;
  }

  @Nullable
  Map<PaimonAppendUnitKey, PaimonFixedBucketFileWindow> fixedWindows() {
    return fixedWindows;
  }

  @Nullable
  Map<BinaryRow, List<PaimonFileCandidate>> unawareCandidates() {
    return unawareCandidates;
  }
}
