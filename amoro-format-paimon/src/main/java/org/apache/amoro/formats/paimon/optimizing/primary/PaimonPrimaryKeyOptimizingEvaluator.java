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

import static org.apache.paimon.deletionvectors.DeletionVectorsIndexFile.DELETION_VECTORS_INDEX;

import org.apache.amoro.config.OptimizingConfig;
import org.apache.amoro.formats.paimon.optimizing.PaimonOptimizingEligibility;
import org.apache.amoro.formats.paimon.optimizing.health.PaimonHealthEvaluationContext;
import org.apache.amoro.formats.paimon.optimizing.primary.PartitionInternPool.BucketKey;
import org.apache.amoro.formats.paimon.optimizing.primary.PartitionInternPool.PartitionIdentity;
import org.apache.amoro.optimizing.OptimizingType;
import org.apache.paimon.CoreOptions;
import org.apache.paimon.KeyValueFileStore;
import org.apache.paimon.Snapshot;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.index.IndexFileMeta;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.manifest.FileKind;
import org.apache.paimon.manifest.ManifestEntry;
import org.apache.paimon.manifest.PartitionEntry;
import org.apache.paimon.mergetree.Levels;
import org.apache.paimon.mergetree.compact.CompactStrategy;
import org.apache.paimon.mergetree.compact.EarlyFullCompaction;
import org.apache.paimon.mergetree.compact.ForceUpLevel0Compaction;
import org.apache.paimon.mergetree.compact.OffPeakHours;
import org.apache.paimon.mergetree.compact.UniversalCompaction;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.table.AppendOnlyFileStoreTable;
import org.apache.paimon.table.BucketMode;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.source.snapshot.SnapshotReader;
import org.apache.paimon.utils.Pair;
import org.apache.paimon.utils.SerializationUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/** Shared no-side-effect evaluator for Paimon primary-key HASH table optimizing. */
public class PaimonPrimaryKeyOptimizingEvaluator {

  private static final Logger LOG =
      LoggerFactory.getLogger(PaimonPrimaryKeyOptimizingEvaluator.class);

  private static final Comparator<PaimonBucketCompactionUnit> MAJOR_PRIORITY =
      Comparator.comparingLong(PaimonBucketCompactionUnit::getSortedRunCount)
          .reversed()
          .thenComparing(
              Comparator.comparingLong(PaimonBucketCompactionUnit::getFileCount).reversed())
          .thenComparing(
              Comparator.comparingLong(PaimonBucketCompactionUnit::getFileSizeInBytes).reversed())
          .thenComparing(
              (left, right) ->
                  PaimonPrimaryKeySnapshotWork.compareUnsigned(
                      left.getPartitionBytes(), right.getPartitionBytes()))
          .thenComparingInt(PaimonBucketCompactionUnit::getBucket);

  private PaimonPrimaryKeyOptimizingEvaluator() {}

  public static boolean supports(FileStoreTable table) {
    if (!supportsTableShape(table)) {
      return false;
    }
    try {
      return !CoreOptions.fromMap(table.options()).pkClusteringOverride();
    } catch (RuntimeException e) {
      return false;
    }
  }

  public static PaimonPrimaryKeyOptimizingEvaluation evaluate(
      FileStoreTable table,
      String tableName,
      OptimizingConfig optimizingConfig,
      long lastMinorOptimizingTime,
      long lastFullOptimizingTime,
      Predicate partitionFilter,
      long planTime) {
    return evaluate(
        table,
        tableName,
        optimizingConfig,
        lastMinorOptimizingTime,
        lastFullOptimizingTime,
        partitionFilter,
        planTime,
        0L);
  }

  public static PaimonPrimaryKeyOptimizingEvaluation evaluate(
      FileStoreTable table,
      String tableName,
      PaimonHealthEvaluationContext healthContext,
      OptimizingConfig optimizingConfig,
      long lastMinorOptimizingTime,
      long lastFullOptimizingTime,
      Predicate partitionFilter,
      long planTime) {
    return evaluate(
        table,
        tableName,
        healthContext,
        optimizingConfig,
        lastMinorOptimizingTime,
        lastFullOptimizingTime,
        partitionFilter,
        planTime,
        0L);
  }

  public static PaimonPrimaryKeyOptimizingEvaluation evaluate(
      FileStoreTable table,
      String tableName,
      PaimonHealthEvaluationContext healthContext,
      PaimonPrimaryKeySnapshotAnalysis analysis,
      OptimizingConfig optimizingConfig,
      long lastMinorOptimizingTime,
      long lastFullOptimizingTime,
      Predicate partitionFilter,
      long planTime) {
    return evaluate(
        table,
        tableName,
        healthContext,
        analysis,
        optimizingConfig,
        lastMinorOptimizingTime,
        lastFullOptimizingTime,
        partitionFilter,
        planTime,
        0L);
  }

  public static PaimonPrimaryKeyOptimizingEvaluation evaluate(
      FileStoreTable table,
      String tableName,
      OptimizingConfig optimizingConfig,
      long lastMinorOptimizingTime,
      long lastFullOptimizingTime,
      Predicate partitionFilter,
      long planTime,
      long fullRetryNotBefore) {
    if (!supportsTableShape(table)) {
      return PaimonPrimaryKeyOptimizingEvaluation.empty(-1L);
    }

    OptimizingConfig effectiveConfig =
        optimizingConfig == null ? defaultOptimizingConfig() : optimizingConfig;
    if (hasUnsupportedFilter(tableName, effectiveConfig, partitionFilter)) {
      return PaimonPrimaryKeyOptimizingEvaluation.empty(-1L);
    }

    final PaimonPrimaryKeyOptions primaryKeyOptions;
    final CoreOptions coreOptions;
    try {
      primaryKeyOptions = PaimonPrimaryKeyOptions.from(table.options());
      // Derive strategy options once per evaluation; see the configuration helper for the
      // per-instance EarlyFullCompaction timer.
      coreOptions =
          PaimonPrimaryKeyOptions.compactionStrategyOptions(CoreOptions.fromMap(table.options()));
    } catch (RuntimeException e) {
      LOG.warn(
          "Paimon primary-key optimizing options are invalid for table [{}], skip planning.",
          tableName,
          e);
      return PaimonPrimaryKeyOptimizingEvaluation.empty(-1L);
    }
    if (coreOptions.pkClusteringOverride()) {
      LOG.warn(
          "Paimon primary-key table [{}] enables pk-clustering-override; skip primary-key "
              + "self-optimizing planning.",
          tableName);
      return PaimonPrimaryKeyOptimizingEvaluation.empty(-1L);
    }

    final Snapshot targetSnapshot;
    try {
      Optional<Snapshot> latestSnapshot = table.latestSnapshot();
      if (!latestSnapshot.isPresent()) {
        return PaimonPrimaryKeyOptimizingEvaluation.empty(-1L);
      }
      targetSnapshot = latestSnapshot.get();
    } catch (RuntimeException e) {
      LOG.warn(
          "Failed to capture latest snapshot for Paimon primary-key table [{}]; skip planning.",
          tableName,
          e);
      return PaimonPrimaryKeyOptimizingEvaluation.empty(-1L);
    }

    try {
      if (!(table.store() instanceof KeyValueFileStore)) {
        LOG.warn(
            "Paimon primary-key table [{}] does not expose a KeyValueFileStore; skip planning.",
            tableName);
        return PaimonPrimaryKeyOptimizingEvaluation.empty(targetSnapshot.id());
      }
      KeyValueFileStore store = (KeyValueFileStore) table.store();
      SnapshotFiles snapshotFiles = scanSnapshot(table, targetSnapshot);
      List<BucketSummary> allBuckets = new ArrayList<>(snapshotFiles.buckets.size());
      List<PaimonBucketCompactionUnit> normalCandidates = new ArrayList<>();
      List<PaimonBucketCompactionUnit> majorCandidates = new ArrayList<>();
      int stopTrigger = coreOptions.numSortedRunStopTrigger();
      int offPeakRatio = PaimonHealthEvaluationContext.offPeakRatioAt(coreOptions, planTime);

      for (BucketFiles bucketFiles : snapshotFiles.buckets.values()) {
        Levels levels =
            new Levels(store.newKeyComparator(), bucketFiles.files, coreOptions.numLevels());
        long sortedRunCount = levels.numberOfSortedRuns();
        bucketFiles.sortedRunCount = sortedRunCount;
        bucketFiles.allFilesAtMaxLevel =
            PaimonPrimaryKeySnapshotWork.allFilesAtMaxLevel(
                bucketFiles.files, levels.numberOfLevels() - 1);
        BucketSummary summary = bucketFiles.toSummary(sortedRunCount);
        bucketFiles.summary = summary;
        allBuckets.add(summary);
        if (hasNormalCompactionCandidate(coreOptions, levels, offPeakRatio)) {
          PaimonBucketCompactionUnit unit = summary.toUnit();
          normalCandidates.add(unit);
          if (sortedRunCount > stopTrigger) {
            majorCandidates.add(unit);
          }
        }
        if (!(sortedRunCount == 1L
            && bucketFiles.allFilesAtMaxLevel
            && coreOptions.deletionVectorsEnabled())) {
          bucketFiles.files.clear();
        }
      }

      if (!majorCandidates.isEmpty()) {
        clearFiles(snapshotFiles);
        List<PaimonBucketCompactionUnit> selected =
            selectMajorCandidates(
                majorCandidates, allBuckets.size(), primaryKeyOptions.majorMaxBucketRatio());
        return PaimonPrimaryKeyOptimizingEvaluation.of(
            selected, OptimizingType.MAJOR, false, targetSnapshot.id());
      }
      if (!normalCandidates.isEmpty()
          && reachMinorInterval(effectiveConfig, lastMinorOptimizingTime, planTime)) {
        clearFiles(snapshotFiles);
        return PaimonPrimaryKeyOptimizingEvaluation.of(
            normalCandidates, OptimizingType.MINOR, false, targetSnapshot.id());
      }
      List<BucketSummary> fullEligibleBuckets =
          filterStandaloneFullBuckets(
              store,
              targetSnapshot,
              snapshotFiles,
              allBuckets,
              coreOptions,
              primaryKeyOptions,
              effectiveConfig,
              lastFullOptimizingTime,
              planTime,
              fullRetryNotBefore);
      clearFiles(snapshotFiles);
      PaimonPrimaryKeyOptimizingEvaluation full =
          evaluateFullStandalone(
              table,
              tableName,
              snapshotFiles,
              fullEligibleBuckets,
              primaryKeyOptions,
              effectiveConfig,
              lastFullOptimizingTime,
              planTime,
              targetSnapshot.id(),
              fullRetryNotBefore);
      if (!full.necessary()
          && !normalCandidates.isEmpty()
          && effectiveConfig.isEnabled()
          && effectiveConfig.getMinorLeastInterval() >= 0
          && PaimonOptimizingEligibility.isEligible(table.options())
          && !coreOptions.isChainTable()) {
        return full.withNextEvaluationTime(
            nextMinorEvaluationTime(
                lastMinorOptimizingTime, effectiveConfig.getMinorLeastInterval()));
      }
      return full;
    } catch (RuntimeException e) {
      LOG.warn(
          "Failed to evaluate fixed snapshot [{}] for Paimon primary-key table [{}]; skip "
              + "planning without falling back to latest snapshot.",
          targetSnapshot.id(),
          tableName,
          e);
      return PaimonPrimaryKeyOptimizingEvaluation.empty(targetSnapshot.id());
    }
  }

  private static void clearFiles(SnapshotFiles snapshotFiles) {
    for (BucketFiles bucketFiles : snapshotFiles.buckets.values()) {
      bucketFiles.files.clear();
    }
  }

  /**
   * Evaluate health and the existing HASH optimizing decision from one fixed-snapshot analysis.
   * KEY_DYNAMIC deliberately returns health only and never exposes planner units.
   */
  public static PaimonPrimaryKeyOptimizingEvaluation evaluate(
      FileStoreTable table,
      String tableName,
      PaimonHealthEvaluationContext healthContext,
      OptimizingConfig optimizingConfig,
      long lastMinorOptimizingTime,
      long lastFullOptimizingTime,
      Predicate partitionFilter,
      long planTime,
      long fullRetryNotBefore) {
    if (!supportsHealthShape(table)) {
      return PaimonPrimaryKeyOptimizingEvaluation.empty(healthContext.snapshotId());
    }

    PaimonPrimaryKeySnapshotAnalysis analysis =
        PaimonPrimaryKeySnapshotAnalysis.analyze(table, healthContext);
    return evaluate(
        table,
        tableName,
        healthContext,
        analysis,
        optimizingConfig,
        lastMinorOptimizingTime,
        lastFullOptimizingTime,
        partitionFilter,
        planTime,
        fullRetryNotBefore,
        true);
  }

  /** Decide HASH optimizing from reusable facts already scanned for the exact health key. */
  public static PaimonPrimaryKeyOptimizingEvaluation evaluate(
      FileStoreTable table,
      String tableName,
      PaimonHealthEvaluationContext healthContext,
      PaimonPrimaryKeySnapshotAnalysis analysis,
      OptimizingConfig optimizingConfig,
      long lastMinorOptimizingTime,
      long lastFullOptimizingTime,
      Predicate partitionFilter,
      long planTime,
      long fullRetryNotBefore) {
    return evaluate(
        table,
        tableName,
        healthContext,
        analysis,
        optimizingConfig,
        lastMinorOptimizingTime,
        lastFullOptimizingTime,
        partitionFilter,
        planTime,
        fullRetryNotBefore,
        false);
  }

  private static PaimonPrimaryKeyOptimizingEvaluation evaluate(
      FileStoreTable table,
      String tableName,
      PaimonHealthEvaluationContext healthContext,
      PaimonPrimaryKeySnapshotAnalysis analysis,
      OptimizingConfig optimizingConfig,
      long lastMinorOptimizingTime,
      long lastFullOptimizingTime,
      Predicate partitionFilter,
      long planTime,
      long fullRetryNotBefore,
      boolean freshAnalysis) {
    if (!healthContext.key().equals(analysis.key())) {
      throw new IllegalArgumentException(
          "Paimon primary-key analysis key does not match the captured planning context");
    }
    long targetSnapshotId = healthContext.snapshotId();
    if (healthContext.bucketMode() == BucketMode.KEY_DYNAMIC || !analysis.validForPlanning()) {
      return PaimonPrimaryKeyOptimizingEvaluation.healthOnly(targetSnapshotId, analysis);
    }

    OptimizingConfig effectiveConfig =
        optimizingConfig == null ? defaultOptimizingConfig() : optimizingConfig;
    if (hasUnsupportedFilter(tableName, effectiveConfig, partitionFilter)) {
      return PaimonPrimaryKeyOptimizingEvaluation.healthOnly(targetSnapshotId, analysis);
    }

    final PaimonPrimaryKeyOptions primaryKeyOptions;
    final CoreOptions coreOptions;
    try {
      primaryKeyOptions = PaimonPrimaryKeyOptions.from(healthContext.effectiveTableOptions());
      // Reused analysis also creates a new native strategy; a separate copy preserves the health
      // context. See the configuration helper.
      coreOptions =
          PaimonPrimaryKeyOptions.compactionStrategyOptions(healthContext.coreOptions().get());
    } catch (RuntimeException e) {
      LOG.warn(
          "Paimon primary-key optimizing options are invalid for table [{}], skip planning.",
          tableName,
          e);
      return PaimonPrimaryKeyOptimizingEvaluation.healthOnly(targetSnapshotId, analysis);
    }
    if (coreOptions.pkClusteringOverride()) {
      return PaimonPrimaryKeyOptimizingEvaluation.healthOnly(targetSnapshotId, analysis);
    }

    try {
      List<PaimonBucketCompactionUnit> normalCandidates = new ArrayList<>();
      List<PaimonBucketCompactionUnit> majorCandidates = new ArrayList<>();
      int stopTrigger = coreOptions.numSortedRunStopTrigger();
      PaimonPrimaryKeySnapshotAnalysis candidates = analysis;
      if (!freshAnalysis
          && !analysis.reusableCandidates(coreOptions, healthContext.offPeakRatioNow())) {
        candidates = PaimonPrimaryKeySnapshotAnalysis.analyze(table, healthContext);
      }
      if (!candidates.validForPlanning() || candidates.candidateDecisionFailed()) {
        return PaimonPrimaryKeyOptimizingEvaluation.healthOnly(targetSnapshotId, analysis);
      }
      List<PaimonPrimaryKeySnapshotAnalysis.BucketFacts> bucketFacts = candidates.bucketFacts();
      for (PaimonPrimaryKeySnapshotAnalysis.BucketFacts facts : bucketFacts) {
        if (facts.normalCandidate()) {
          PaimonBucketCompactionUnit unit = candidates.createUnit(facts);
          normalCandidates.add(unit);
          if (facts.sortedRunCount() > stopTrigger) {
            majorCandidates.add(unit);
          }
        }
      }

      if (!majorCandidates.isEmpty()) {
        List<PaimonBucketCompactionUnit> selected =
            selectMajorCandidates(
                majorCandidates, bucketFacts.size(), primaryKeyOptions.majorMaxBucketRatio());
        return PaimonPrimaryKeyOptimizingEvaluation.of(
            selected, OptimizingType.MAJOR, false, targetSnapshotId, analysis);
      }
      if (!normalCandidates.isEmpty()
          && reachMinorInterval(effectiveConfig, lastMinorOptimizingTime, planTime)) {
        return PaimonPrimaryKeyOptimizingEvaluation.of(
            normalCandidates, OptimizingType.MINOR, false, targetSnapshotId, analysis);
      }
      PaimonPrimaryKeyOptimizingEvaluation full =
          evaluateFull(
              table,
              tableName,
              healthContext,
              analysis,
              candidates,
              coreOptions,
              primaryKeyOptions,
              effectiveConfig,
              lastFullOptimizingTime,
              planTime,
              targetSnapshotId,
              fullRetryNotBefore);
      if (!full.necessary()
          && !normalCandidates.isEmpty()
          && effectiveConfig.isEnabled()
          && effectiveConfig.getMinorLeastInterval() >= 0
          && PaimonOptimizingEligibility.isEligible(healthContext.effectiveTableOptions())
          && !coreOptions.isChainTable()) {
        return full.withNextEvaluationTime(
            nextMinorEvaluationTime(
                lastMinorOptimizingTime, effectiveConfig.getMinorLeastInterval()));
      }
      return full;
    } catch (RuntimeException e) {
      LOG.warn(
          "Failed to decide optimizing for analyzed Paimon primary-key snapshot [{}] of table "
              + "[{}]; keep health result and skip planning.",
          targetSnapshotId,
          tableName,
          e);
      return PaimonPrimaryKeyOptimizingEvaluation.healthOnly(targetSnapshotId, analysis);
    }
  }

  private static boolean supportsHealthShape(FileStoreTable table) {
    if (table == null || table instanceof AppendOnlyFileStoreTable) {
      return false;
    }
    if (table.primaryKeys() == null || table.primaryKeys().isEmpty()) {
      return false;
    }
    return table.bucketMode() == BucketMode.HASH_FIXED
        || table.bucketMode() == BucketMode.HASH_DYNAMIC
        || table.bucketMode() == BucketMode.KEY_DYNAMIC;
  }

  private static boolean supportsTableShape(FileStoreTable table) {
    if (table == null || table instanceof AppendOnlyFileStoreTable) {
      return false;
    }
    if (table.primaryKeys() == null || table.primaryKeys().isEmpty()) {
      return false;
    }
    return table.bucketMode() == BucketMode.HASH_FIXED
        || table.bucketMode() == BucketMode.HASH_DYNAMIC;
  }

  private static SnapshotFiles scanSnapshot(FileStoreTable table, Snapshot targetSnapshot) {
    SnapshotReader reader = table.newSnapshotReader().withSnapshot(targetSnapshot);
    reader.dropStats();
    SnapshotFiles snapshotFiles = new SnapshotFiles(reader);
    Iterator<ManifestEntry> entries = reader.readFileIterator();
    while (entries.hasNext()) {
      ManifestEntry entry = entries.next();
      if (entry.kind() != FileKind.ADD) {
        continue;
      }
      snapshotFiles.add(entry.partition(), entry.bucket(), entry.file());
    }
    return snapshotFiles;
  }

  static boolean hasNormalCompactionCandidate(
      CoreOptions options, Levels levels, int offPeakRatio) {
    CompactStrategy strategy = createCompactStrategy(options, offPeakRatio);
    for (int pick = 0; pick < 2; pick++) {
      if (strategy.pick(levels.numberOfLevels(), levels.levelSortedRuns()).isPresent()) {
        return true;
      }
    }
    return false;
  }

  private static CompactStrategy createCompactStrategy(CoreOptions options, int offPeakRatio) {
    UniversalCompaction universal =
        new UniversalCompaction(
            options.maxSizeAmplificationPercent(),
            options.sortedRunSizeRatio(),
            options.numSortedRunCompactionTrigger(),
            EarlyFullCompaction.create(options),
            // Freeze this strategy's ratio even if native pick() crosses an hour boundary.
            // Paimon 1.4.2 OffPeakHours.create accepts [0, 24), covering every JVM-local hour:
            // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/mergetree/compact/OffPeakHours.java#L37-L65
            offPeakRatio == 0 ? null : OffPeakHours.create(0, 24, offPeakRatio));
    if (options.needLookup()) {
      Integer compactMaxInterval = null;
      switch (options.lookupCompact()) {
        case GENTLE:
          compactMaxInterval = options.lookupCompactMaxInterval();
          break;
        case RADICAL:
          break;
        default:
          throw new IllegalArgumentException(
              "Unsupported Paimon lookup compact mode: " + options.lookupCompact());
      }
      return new ForceUpLevel0Compaction(universal, compactMaxInterval);
    }
    if (options.compactionForceUpLevel0()) {
      return new ForceUpLevel0Compaction(universal, null);
    }
    return universal;
  }

  static List<PaimonBucketCompactionUnit> selectMajorCandidates(
      List<PaimonBucketCompactionUnit> candidates,
      int activeBucketCount,
      BigDecimal maxBucketRatio) {
    int maximum =
        maxBucketRatio
            .multiply(BigDecimal.valueOf(activeBucketCount))
            .setScale(0, RoundingMode.CEILING)
            .intValueExact();
    List<PaimonBucketCompactionUnit> sorted = new ArrayList<>(candidates);
    sorted.sort(MAJOR_PRIORITY);
    if (sorted.size() > maximum) {
      return new ArrayList<>(sorted.subList(0, maximum));
    }
    return sorted;
  }

  /**
   * Aligns FULL candidate selection with Paimon 1.4.2 {@code CompactStrategy#pickFullCompaction}: a
   * single sorted run already at {@code maxLevel = numLevels - 1} returns {@code Optional.empty()}
   * unless {@code forceRewriteAllFiles} is enabled, {@code recordLevelExpire} is configured, or at
   * least one file in the bucket has a deletion vector.
   *
   * <p>Source:
   * https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/mergetree/compact/CompactStrategy.java#L53-L92
   * https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/mergetree/compact/MergeTreeCompactManager.java#L136-L153
   * https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-api/src/main/java/org/apache/paimon/CoreOptions.java#L3351-L3353
   * https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-api/src/main/java/org/apache/paimon/CoreOptions.java#L3577-L3579
   */
  static boolean mayRewriteMaxLevelRun(CoreOptions options) {
    return Boolean.TRUE.equals(options.forceRewriteAllFiles())
        || options.recordLevelExpireTime() != null;
  }

  static boolean isMaxLevelNoOpFullBucket(
      boolean mayRewriteMaxLevelRun,
      long sortedRunCount,
      boolean allFilesAtMaxLevel,
      boolean hasDeletionVectors) {
    return !mayRewriteMaxLevelRun
        && sortedRunCount == 1L
        && allFilesAtMaxLevel
        && !hasDeletionVectors;
  }

  private static List<BucketSummary> filterStandaloneFullBuckets(
      KeyValueFileStore store,
      Snapshot targetSnapshot,
      SnapshotFiles snapshotFiles,
      List<BucketSummary> allBuckets,
      CoreOptions coreOptions,
      PaimonPrimaryKeyOptions primaryKeyOptions,
      OptimizingConfig optimizingConfig,
      long lastFullOptimizingTime,
      long planTime,
      long fullRetryNotBefore) {
    int fullTriggerInterval = optimizingConfig.getFullTriggerInterval();
    if (allBuckets.isEmpty()
        || planTime < fullRetryNotBefore
        || fullTriggerInterval <= 0
        || planTime - lastFullOptimizingTime < fullTriggerInterval
        || !primaryKeyOptions.partitionIdleTime().isPresent()) {
      return allBuckets;
    }
    if (mayRewriteMaxLevelRun(coreOptions)) {
      return allBuckets;
    }
    boolean hasMaxLevelSingleRun = false;
    for (BucketFiles bucketFiles : snapshotFiles.buckets.values()) {
      if (bucketFiles.sortedRunCount == 1L && bucketFiles.allFilesAtMaxLevel) {
        hasMaxLevelSingleRun = true;
        break;
      }
    }
    if (!hasMaxLevelSingleRun) {
      return allBuckets;
    }
    boolean dvScanFailed = false;
    Map<Pair<BinaryRow, Integer>, List<IndexFileMeta>> deletionVectors = Collections.emptyMap();
    if (coreOptions.deletionVectorsEnabled()) {
      try {
        deletionVectors =
            store
                .newIndexFileHandler()
                .scan(targetSnapshot, DELETION_VECTORS_INDEX, snapshotFiles.pool.partitions());
      } catch (RuntimeException failure) {
        dvScanFailed = true;
      }
    }
    List<BucketSummary> filtered = new ArrayList<>(allBuckets.size());
    for (BucketFiles bucketFiles : snapshotFiles.buckets.values()) {
      boolean hasDeletionVectors =
          coreOptions.deletionVectorsEnabled()
              && (dvScanFailed
                  || PaimonPrimaryKeySnapshotWork.bucketHasDeletionVectors(
                      bucketFiles.files,
                      deletionVectors.getOrDefault(
                          Pair.of(bucketFiles.partition.row, bucketFiles.bucket),
                          Collections.emptyList())));
      if (!isMaxLevelNoOpFullBucket(
          false, bucketFiles.sortedRunCount, bucketFiles.allFilesAtMaxLevel, hasDeletionVectors)) {
        filtered.add(bucketFiles.summary);
      }
    }
    return filtered;
  }

  static PaimonPrimaryKeyOptimizingEvaluation evaluateFull(
      FileStoreTable table,
      String tableName,
      SnapshotFiles snapshotFiles,
      List<PaimonBucketCompactionUnit> allUnits,
      PaimonPrimaryKeyOptions primaryKeyOptions,
      OptimizingConfig optimizingConfig,
      long lastFullOptimizingTime,
      long planTime,
      long targetSnapshotId,
      long fullRetryNotBefore) {
    List<BucketSummary> summaries = new ArrayList<>(allUnits.size());
    for (PaimonBucketCompactionUnit unit : allUnits) {
      summaries.add(
          new BucketSummary(
              unit.getPartitionBytes(),
              unit.getBucket(),
              unit.getFileCount(),
              unit.getSortedRunCount(),
              unit.getFileSizeInBytes(),
              unit.getRecordCount(),
              unit.getLastFileCreationTime()));
    }
    return evaluateFullStandalone(
        table,
        tableName,
        snapshotFiles,
        summaries,
        primaryKeyOptions,
        optimizingConfig,
        lastFullOptimizingTime,
        planTime,
        targetSnapshotId,
        fullRetryNotBefore);
  }

  private static PaimonPrimaryKeyOptimizingEvaluation evaluateFullStandalone(
      FileStoreTable table,
      String tableName,
      SnapshotFiles snapshotFiles,
      List<BucketSummary> allBuckets,
      PaimonPrimaryKeyOptions primaryKeyOptions,
      OptimizingConfig optimizingConfig,
      long lastFullOptimizingTime,
      long planTime,
      long targetSnapshotId,
      long fullRetryNotBefore) {
    int fullTriggerInterval = optimizingConfig.getFullTriggerInterval();
    if (planTime < fullRetryNotBefore
        || fullTriggerInterval <= 0
        || planTime - lastFullOptimizingTime < fullTriggerInterval
        || allBuckets.isEmpty()) {
      return PaimonPrimaryKeyOptimizingEvaluation.empty(targetSnapshotId);
    }
    if (!primaryKeyOptions.partitionIdleTime().isPresent()) {
      LOG.warn(
          "Paimon primary-key table [{}] requires {} for FULL planning, skip planning.",
          tableName,
          PaimonPrimaryKeyOptions.PARTITION_IDLE_TIME);
      return PaimonPrimaryKeyOptimizingEvaluation.empty(targetSnapshotId);
    }

    Duration idleTime = primaryKeyOptions.partitionIdleTime().get();
    Map<ByteBuffer, Long> partitionWatermarks =
        table.partitionKeys().isEmpty()
            ? Collections.emptyMap()
            : loadPartitionWatermarks(snapshotFiles.reader);
    List<PaimonBucketCompactionUnit> fullCandidates = new ArrayList<>();
    for (BucketSummary bucket : allBuckets) {
      long lastCreationTime = bucket.lastFileCreationTime;
      if (!table.partitionKeys().isEmpty()) {
        Long partitionWatermark = partitionWatermarks.get(ByteBuffer.wrap(bucket.partitionBytes));
        if (partitionWatermark == null) {
          throw new IllegalStateException("Missing partition watermark for analyzed bucket");
        }
        lastCreationTime = partitionWatermark;
      }
      if (isIdle(lastCreationTime, idleTime, planTime)) {
        fullCandidates.add(bucket.toUnit());
      }
    }
    if (fullCandidates.isEmpty()) {
      return PaimonPrimaryKeyOptimizingEvaluation.empty(targetSnapshotId);
    }
    return PaimonPrimaryKeyOptimizingEvaluation.of(
        fullCandidates, OptimizingType.FULL, true, targetSnapshotId);
  }

  private static PaimonPrimaryKeyOptimizingEvaluation evaluateFull(
      FileStoreTable table,
      String tableName,
      PaimonHealthEvaluationContext healthContext,
      PaimonPrimaryKeySnapshotAnalysis publishedAnalysis,
      PaimonPrimaryKeySnapshotAnalysis candidateAnalysis,
      CoreOptions coreOptions,
      PaimonPrimaryKeyOptions primaryKeyOptions,
      OptimizingConfig optimizingConfig,
      long lastFullOptimizingTime,
      long planTime,
      long targetSnapshotId,
      long fullRetryNotBefore) {
    List<PaimonPrimaryKeySnapshotAnalysis.BucketFacts> bucketFacts =
        candidateAnalysis.bucketFacts();
    int fullTriggerInterval = optimizingConfig.getFullTriggerInterval();
    if (planTime < fullRetryNotBefore
        || fullTriggerInterval <= 0
        || planTime - lastFullOptimizingTime < fullTriggerInterval
        || bucketFacts.isEmpty()) {
      return PaimonPrimaryKeyOptimizingEvaluation.healthOnly(targetSnapshotId, publishedAnalysis);
    }
    if (!primaryKeyOptions.partitionIdleTime().isPresent()) {
      LOG.warn(
          "Paimon primary-key table [{}] requires {} for FULL planning, skip planning.",
          tableName,
          PaimonPrimaryKeyOptions.PARTITION_IDLE_TIME);
      return PaimonPrimaryKeyOptimizingEvaluation.healthOnly(targetSnapshotId, publishedAnalysis);
    }

    boolean mayRewriteMaxLevelRun = mayRewriteMaxLevelRun(coreOptions);
    List<PaimonPrimaryKeySnapshotAnalysis.BucketFacts> fullEligibleFacts = new ArrayList<>();
    for (PaimonPrimaryKeySnapshotAnalysis.BucketFacts facts : bucketFacts) {
      if (!isMaxLevelNoOpFullBucket(
          mayRewriteMaxLevelRun,
          facts.sortedRunCount(),
          facts.allFilesAtMaxLevel(),
          facts.hasDeletionVectors())) {
        fullEligibleFacts.add(facts);
      }
    }
    if (fullEligibleFacts.isEmpty()) {
      return PaimonPrimaryKeyOptimizingEvaluation.healthOnly(targetSnapshotId, publishedAnalysis);
    }

    Duration idleTime = primaryKeyOptions.partitionIdleTime().get();
    Map<ByteBuffer, Long> partitionWatermarks;
    if (table.partitionKeys().isEmpty()) {
      partitionWatermarks = Collections.emptyMap();
    } else if (candidateAnalysis.partitionWatermarks() != null) {
      partitionWatermarks = candidateAnalysis.partitionWatermarks();
    } else if (publishedAnalysis.partitionWatermarks() != null) {
      partitionWatermarks = publishedAnalysis.partitionWatermarks();
    } else {
      partitionWatermarks =
          loadPartitionWatermarks(
              table.newSnapshotReader().withSnapshot(healthContext.snapshot().get()));
    }

    List<PaimonBucketCompactionUnit> fullCandidates = new ArrayList<>();
    for (PaimonPrimaryKeySnapshotAnalysis.BucketFacts facts : fullEligibleFacts) {
      long lastCreationTime = facts.lastFileCreationTime();
      if (!table.partitionKeys().isEmpty()) {
        Long partitionWatermark =
            partitionWatermarks.get(ByteBuffer.wrap(facts.partitionBytesView()));
        if (partitionWatermark == null) {
          throw new IllegalStateException("Missing partition watermark for analyzed bucket");
        }
        lastCreationTime = partitionWatermark;
      }
      if (isIdle(lastCreationTime, idleTime, planTime)) {
        fullCandidates.add(candidateAnalysis.createUnit(facts));
      }
    }
    if (fullCandidates.isEmpty()) {
      return PaimonPrimaryKeyOptimizingEvaluation.healthOnly(targetSnapshotId, publishedAnalysis);
    }
    return PaimonPrimaryKeyOptimizingEvaluation.of(
        fullCandidates, OptimizingType.FULL, true, targetSnapshotId, publishedAnalysis);
  }

  private static OptimizingConfig defaultOptimizingConfig() {
    return new OptimizingConfig()
        .setEnabled(true)
        .setMinorLeastFileCount(1)
        .setMinorLeastInterval(0)
        .setFullTriggerInterval(-1)
        .setFullRewriteAllFiles(false)
        .setMaxTaskSize(Long.MAX_VALUE);
  }

  private static boolean hasUnsupportedFilter(
      String tableName, OptimizingConfig optimizingConfig, Predicate partitionFilter) {
    if (optimizingConfig.getFilter() != null && !optimizingConfig.getFilter().trim().isEmpty()) {
      LOG.warn(
          "Paimon primary-key table [{}] does not support self-optimizing.filter yet, skip "
              + "planning.",
          tableName);
      return true;
    }
    if (partitionFilter != null) {
      LOG.warn(
          "Paimon primary-key table [{}] does not support partition filter yet, skip planning.",
          tableName);
      return true;
    }
    return false;
  }

  static long nextMinorEvaluationTime(long lastMinorTime, long interval) {
    if (interval < 0) {
      return 0L;
    }
    if (lastMinorTime > Long.MAX_VALUE - interval - 1L) {
      return Long.MAX_VALUE;
    }
    return Math.max(1L, lastMinorTime + interval + 1L);
  }

  private static boolean reachMinorInterval(
      OptimizingConfig optimizingConfig, long lastMinorOptimizingTime, long planTime) {
    return optimizingConfig.getMinorLeastInterval() >= 0
        && planTime - lastMinorOptimizingTime > optimizingConfig.getMinorLeastInterval();
  }

  private static boolean isIdle(long lastFileCreationTime, Duration idleTime, long planTime) {
    long idleMillis = idleTime.toMillis();
    return idleMillis == 0 || planTime - lastFileCreationTime >= idleMillis;
  }

  private static Map<ByteBuffer, Long> loadPartitionWatermarks(SnapshotReader reader) {
    // Paimon 1.4.2 includes DELETE creation times in the PartitionEntry maximum; live files cannot
    // substitute for it:
    // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/manifest/PartitionEntry.java#L85-L129
    Map<ByteBuffer, Long> watermarks = new HashMap<>();
    for (PartitionEntry entry : reader.partitionEntries()) {
      byte[] partitionBytes = SerializationUtils.serializeBinaryRow(entry.partition());
      watermarks.put(ByteBuffer.wrap(partitionBytes), entry.lastFileCreationTime());
    }
    return watermarks;
  }

  static class SnapshotFiles {

    final SnapshotReader reader;
    private final PartitionInternPool pool = new PartitionInternPool();
    private final Map<BucketKey, BucketFiles> buckets = new LinkedHashMap<>();

    SnapshotFiles(SnapshotReader reader) {
      this.reader = reader;
    }

    private void add(BinaryRow partition, int bucket, DataFileMeta file) {
      pool.bucket(buckets, partition, bucket, BucketFiles::new).add(file);
    }
  }

  private static class BucketFiles {

    private final PartitionIdentity partition;
    private final int bucket;
    private final List<DataFileMeta> files = new ArrayList<>();
    private long fileSizeInBytes;
    private long recordCount;
    private long lastFileCreationTime;
    private long sortedRunCount;
    private boolean allFilesAtMaxLevel;
    private BucketSummary summary;

    private BucketFiles(PartitionIdentity partition, int bucket) {
      this.partition = partition;
      this.bucket = bucket;
    }

    private void add(DataFileMeta file) {
      files.add(file);
      fileSizeInBytes += file.fileSize();
      recordCount += file.rowCount();
      lastFileCreationTime = Math.max(lastFileCreationTime, file.creationTimeEpochMillis());
    }

    private BucketSummary toSummary(long sortedRunCount) {
      return new BucketSummary(
          partition.bytes,
          bucket,
          files.size(),
          sortedRunCount,
          fileSizeInBytes,
          recordCount,
          lastFileCreationTime);
    }
  }

  private static final class BucketSummary {
    private final byte[] partitionBytes;
    private final int bucket;
    private final long fileCount;
    private final long sortedRunCount;
    private final long fileSizeInBytes;
    private final long recordCount;
    private final long lastFileCreationTime;

    private BucketSummary(
        byte[] partitionBytes,
        int bucket,
        long fileCount,
        long sortedRunCount,
        long fileSizeInBytes,
        long recordCount,
        long lastFileCreationTime) {
      this.partitionBytes = partitionBytes;
      this.bucket = bucket;
      this.fileCount = fileCount;
      this.sortedRunCount = sortedRunCount;
      this.fileSizeInBytes = fileSizeInBytes;
      this.recordCount = recordCount;
      this.lastFileCreationTime = lastFileCreationTime;
    }

    private PaimonBucketCompactionUnit toUnit() {
      return new PaimonBucketCompactionUnit(
          partitionBytes.clone(),
          bucket,
          fileCount,
          sortedRunCount,
          fileSizeInBytes,
          recordCount,
          lastFileCreationTime);
    }
  }
}
