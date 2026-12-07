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

package org.apache.amoro.formats.paimon.optimizing.primary;

import org.apache.amoro.formats.paimon.optimizing.PaimonOptimizingEligibility;
import org.apache.amoro.formats.paimon.optimizing.health.PaimonHealthEvaluationContext;
import org.apache.amoro.formats.paimon.optimizing.primary.PaimonPrimaryKeyBucketScanner.ScanConfig;
import org.apache.amoro.optimizing.FormatTableAnalysis;
import org.apache.amoro.table.health.TableAnalysisKey;
import org.apache.amoro.table.health.TableHealthDetails;
import org.apache.amoro.utils.DigestUtil;
import org.apache.paimon.CoreOptions;
import org.apache.paimon.mergetree.Levels;
import org.apache.paimon.mergetree.compact.EarlyFullCompaction;
import org.apache.paimon.mergetree.compact.ForceUpLevel0Compaction;
import org.apache.paimon.mergetree.compact.OffPeakHours;
import org.apache.paimon.mergetree.compact.UniversalCompaction;
import org.apache.paimon.table.BucketMode;
import org.apache.paimon.table.FileStoreTable;

import javax.annotation.Nullable;

import java.io.File;
import java.net.URL;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.jar.JarFile;

/** Fixed-snapshot summary. No native file metadata or Levels may escape synchronous work. */
public final class PaimonPrimaryKeySnapshotAnalysis implements FormatTableAnalysis {
  private static final boolean VERIFIED_NATIVE = verifyNativeStrategies();
  private final TableAnalysisKey key;
  private final PaimonPrimaryKeyPendingInput pendingInput;
  private final TableHealthDetails healthDetails;
  private final List<BucketFacts> bucketFacts;
  private final int activePartitionCount;
  private final boolean validForPlanning;
  private final boolean reusableCandidates;
  private final boolean candidateDecisionFailed;
  private final String candidateFingerprint;
  @Nullable private final Map<ByteBuffer, Long> partitionWatermarks;
  private final int scanPassCount;
  private final AtomicInteger constructedUnitCount;

  private PaimonPrimaryKeySnapshotAnalysis(
      PaimonPrimaryKeySnapshotWork work,
      PaimonHealthEvaluationContext context,
      boolean retainPlannerFacts) {
    this.key = work.key();
    this.pendingInput = work.pendingInput();
    this.healthDetails = work.healthDetails();
    this.activePartitionCount = work.activePartitionCount();
    this.validForPlanning = retainPlannerFacts && work.validForPlanning();
    this.partitionWatermarks = this.validForPlanning ? work.partitionWatermarks() : null;
    this.scanPassCount = work.scanPassCount();
    this.constructedUnitCount = new AtomicInteger();
    List<BucketFacts> facts = new ArrayList<>(retainPlannerFacts ? work.bucketFacts().size() : 0);
    boolean reusable = false;
    boolean failed = false;
    String fingerprint = null;
    if (validForPlanning && context.bucketMode() != BucketMode.KEY_DYNAMIC) {
      try {
        CoreOptions options =
            PaimonPrimaryKeyOptions.compactionStrategyOptions(context.coreOptions().get());
        fingerprint = candidateFingerprint(options, context.offPeakRatioNow());
        // Only managed, stateless strategies can share the native decision across calls.
        // EarlyFull's interval and GENTLE's counter remain on the fresh native path.
        reusable =
            VERIFIED_NATIVE
                && PaimonOptimizingEligibility.isEligible(context.coreOptions().get().toMap())
                && options.optimizedCompactionInterval() == null
                && (!options.needLookup()
                    || options.lookupCompact() == CoreOptions.LookupCompactMode.RADICAL);
        for (PaimonPrimaryKeySnapshotWork.BucketFacts bucket : work.bucketFacts()) {
          if (bucket.candidate() < 0) {
            failed = true;
            reusable = false;
          }
          facts.add(BucketFacts.fromWork(bucket, bucket.candidate() > 0));
        }
      } catch (RuntimeException failure) {
        // Candidate failure must not replace an independently completed health result.
        failed = true;
        reusable = false;
      }
    }
    // Keep every bucket, including non-candidates and buckets outside diagnostic top-20.
    if (retainPlannerFacts && facts.size() != work.bucketFacts().size()) {
      facts.clear();
      for (PaimonPrimaryKeySnapshotWork.BucketFacts bucket : work.bucketFacts()) {
        facts.add(BucketFacts.fromWork(bucket, false));
      }
    }
    this.bucketFacts = Collections.unmodifiableList(facts);
    this.reusableCandidates = reusable;
    this.candidateDecisionFailed = failed;
    this.candidateFingerprint = fingerprint;
  }

  private PaimonPrimaryKeySnapshotAnalysis(
      PaimonPrimaryKeySnapshotAnalysis source,
      @Nullable Map<ByteBuffer, Long> partitionWatermarks) {
    this.key = source.key;
    this.pendingInput = source.pendingInput;
    this.healthDetails = source.healthDetails;
    this.bucketFacts = source.bucketFacts;
    this.activePartitionCount = source.activePartitionCount;
    this.validForPlanning = source.validForPlanning;
    this.reusableCandidates = source.reusableCandidates;
    this.candidateDecisionFailed = source.candidateDecisionFailed;
    this.candidateFingerprint = source.candidateFingerprint;
    this.partitionWatermarks = partitionWatermarks;
    this.scanPassCount = source.scanPassCount;
    this.constructedUnitCount = source.constructedUnitCount;
  }

  private static boolean verifyNativeStrategies() {
    Set<URL> verified = new HashSet<>();
    for (Class<?> type :
        new Class<?>[] {
          CoreOptions.class,
          Levels.class,
          UniversalCompaction.class,
          EarlyFullCompaction.class,
          ForceUpLevel0Compaction.class,
          OffPeakHours.class
        }) {
      try {
        URL location = type.getProtectionDomain().getCodeSource().getLocation();
        if (!verified.add(location)) {
          continue;
        }
        if (!"file".equals(location.getProtocol())) {
          return false;
        }
        try (JarFile jar = new JarFile(new File(location.toURI()))) {
          if (jar.getManifest() == null
              || !"1.4.2"
                  .equals(
                      jar.getManifest().getMainAttributes().getValue("Implementation-Version"))) {
            return false;
          }
        }
      } catch (Exception unavailableVersion) {
        return false;
      }
    }
    return true;
  }

  public static PaimonPrimaryKeySnapshotAnalysis analyze(
      FileStoreTable table, PaimonHealthEvaluationContext context) {
    return analyze(table, context, true, ScanConfig.DEFAULT);
  }

  public static PaimonPrimaryKeySnapshotAnalysis analyzeHealth(
      FileStoreTable table, PaimonHealthEvaluationContext context) {
    return analyze(table, context, false, ScanConfig.DEFAULT);
  }

  static PaimonPrimaryKeySnapshotAnalysis analyzeForTesting(
      FileStoreTable table,
      PaimonHealthEvaluationContext context,
      boolean retainPlannerFacts,
      ScanConfig scanConfig) {
    return analyze(table, context, retainPlannerFacts, scanConfig);
  }

  private static PaimonPrimaryKeySnapshotAnalysis analyze(
      FileStoreTable table,
      PaimonHealthEvaluationContext context,
      boolean retainPlannerFacts,
      ScanConfig scanConfig) {
    try (PaimonPrimaryKeySnapshotWork work =
        PaimonPrimaryKeySnapshotWork.analyze(
            table,
            context,
            retainPlannerFacts,
            PaimonPrimaryKeySnapshotWork.BucketObserver.NONE,
            scanConfig)) {
      return new PaimonPrimaryKeySnapshotAnalysis(work, context, retainPlannerFacts);
    }
  }

  @Override
  public long estimatedRetainedBytes() {
    return 512L + 1024L * Math.max(bucketFacts.size(), pendingInput.getTotalFileCount());
  }

  @Override
  public TableAnalysisKey key() {
    return key;
  }

  @Override
  public PaimonPrimaryKeyPendingInput pendingInput() {
    return pendingInput;
  }

  @Override
  public TableHealthDetails healthDetails() {
    return healthDetails;
  }

  List<BucketFacts> bucketFacts() {
    return bucketFacts;
  }

  int activePartitionCount() {
    return activePartitionCount;
  }

  public boolean validForPlanning() {
    return validForPlanning;
  }

  @Nullable
  Map<ByteBuffer, Long> partitionWatermarks() {
    return partitionWatermarks;
  }

  PaimonPrimaryKeySnapshotAnalysis withoutPartitionWatermarks() {
    return new PaimonPrimaryKeySnapshotAnalysis(this, null);
  }

  int scanPassCount() {
    return scanPassCount;
  }

  int constructedUnitCount() {
    return constructedUnitCount.get();
  }

  PaimonBucketCompactionUnit createUnit(BucketFacts facts) {
    constructedUnitCount.incrementAndGet();
    return facts.unit();
  }

  boolean reusableCandidates(CoreOptions options, int offPeakRatio) {
    return reusableCandidates
        && candidateFingerprint.equals(candidateFingerprint(options, offPeakRatio));
  }

  private static String candidateFingerprint(CoreOptions options, int offPeakRatio) {
    StringBuilder encoded = new StringBuilder().append(offPeakRatio).append(':');
    new TreeMap<>(options.toMap())
        .forEach(
            (key, value) -> {
              encoded.append(key.length()).append(':').append(key);
              String text = String.valueOf(value);
              encoded.append(text.length()).append(':').append(text);
            });
    return DigestUtil.sha256Hex(encoded.toString());
  }

  boolean candidateDecisionFailed() {
    return candidateDecisionFailed;
  }

  static final class BucketFacts {
    private final byte[] partitionBytes;
    private final int bucket;
    private final long fileCount;
    private final long sortedRunCount;
    private final long fileSize;
    private final long recordCount;
    private final long lastFileCreationTime;
    private final boolean normalCandidate;
    private final boolean allFilesAtMaxLevel;
    private final boolean hasDeletionVectors;

    private BucketFacts(
        byte[] partitionBytes,
        int bucket,
        long fileCount,
        long sortedRunCount,
        long fileSize,
        long recordCount,
        long lastFileCreationTime,
        boolean normalCandidate,
        boolean allFilesAtMaxLevel,
        boolean hasDeletionVectors) {
      this.partitionBytes = partitionBytes;
      this.bucket = bucket;
      this.fileCount = fileCount;
      this.sortedRunCount = sortedRunCount;
      this.fileSize = fileSize;
      this.recordCount = recordCount;
      this.lastFileCreationTime = lastFileCreationTime;
      this.normalCandidate = normalCandidate;
      this.allFilesAtMaxLevel = allFilesAtMaxLevel;
      this.hasDeletionVectors = hasDeletionVectors;
    }

    private static BucketFacts fromWork(
        PaimonPrimaryKeySnapshotWork.BucketFacts source, boolean normalCandidate) {
      return new BucketFacts(
          source.sharedPartitionBytes(),
          source.bucket(),
          source.fileCount(),
          source.sortedRunCount(),
          source.fileSize(),
          source.recordCount(),
          source.lastFileCreationTime(),
          normalCandidate,
          source.allFilesAtMaxLevel,
          source.hasDeletionVectors);
    }

    byte[] partitionBytes() {
      return partitionBytes.clone();
    }

    byte[] partitionBytesView() {
      return partitionBytes;
    }

    int bucket() {
      return bucket;
    }

    /** Lazily instantiates a {@link PaimonBucketCompactionUnit} only for selected candidates. */
    PaimonBucketCompactionUnit unit() {
      return new PaimonBucketCompactionUnit(
          partitionBytes.clone(),
          bucket,
          fileCount,
          sortedRunCount,
          fileSize,
          recordCount,
          lastFileCreationTime);
    }

    boolean normalCandidate() {
      return normalCandidate;
    }

    boolean allFilesAtMaxLevel() {
      return allFilesAtMaxLevel;
    }

    boolean hasDeletionVectors() {
      return hasDeletionVectors;
    }

    long sortedRunCount() {
      return sortedRunCount;
    }

    long fileCount() {
      return fileCount;
    }

    long fileSize() {
      return fileSize;
    }

    long recordCount() {
      return recordCount;
    }

    long lastFileCreationTime() {
      return lastFileCreationTime;
    }
  }
}
