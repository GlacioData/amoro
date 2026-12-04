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

import static org.apache.paimon.deletionvectors.DeletionVectorsIndexFile.DELETION_VECTORS_INDEX;

import org.apache.amoro.config.OptimizingConfig;
import org.apache.amoro.formats.paimon.PaimonTable;
import org.apache.amoro.formats.paimon.optimizing.PaimonAppendCapabilities;
import org.apache.amoro.formats.paimon.optimizing.PaimonAppendRewriteOptions;
import org.apache.amoro.formats.paimon.optimizing.PaimonFixedBucketTask;
import org.apache.amoro.formats.paimon.optimizing.PaimonPartitionIndexFileHandler;
import org.apache.amoro.formats.paimon.optimizing.health.PaimonAppendHealthEvaluator;
import org.apache.amoro.formats.paimon.optimizing.health.PaimonAppendHealthEvaluator.UnitAccumulator;
import org.apache.amoro.formats.paimon.optimizing.health.PaimonAppendHealthEvaluator.UnitStatistics;
import org.apache.amoro.formats.paimon.optimizing.health.PaimonAppendSnapshotAnalysis;
import org.apache.amoro.formats.paimon.optimizing.health.PaimonAppendSnapshotAnalysis.PlannerFile;
import org.apache.amoro.formats.paimon.optimizing.health.PaimonAppendSnapshotAnalysis.ScanTotals;
import org.apache.amoro.formats.paimon.optimizing.health.PaimonDeletionVectorCounts;
import org.apache.amoro.formats.paimon.optimizing.health.PaimonHealthEvaluationContext;
import org.apache.amoro.formats.paimon.optimizing.health.PaimonHealthStructureCollector;
import org.apache.amoro.optimizing.OptimizationContext;
import org.apache.amoro.optimizing.OptimizingType;
import org.apache.paimon.CoreOptions;
import org.apache.paimon.Snapshot;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.index.DeletionVectorMeta;
import org.apache.paimon.index.IndexFileHandler;
import org.apache.paimon.index.IndexFileMeta;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.manifest.FileEntry.Identifier;
import org.apache.paimon.manifest.FileKind;
import org.apache.paimon.manifest.IndexManifestEntry;
import org.apache.paimon.manifest.ManifestEntry;
import org.apache.paimon.operation.FileStoreScan;
import org.apache.paimon.partition.PartitionPredicate;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.table.AppendOnlyFileStoreTable;
import org.apache.paimon.table.BucketMode;
import org.apache.paimon.table.source.DeletionFile;
import org.apache.paimon.table.source.ScanMode;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.io.IOException;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

public final class PaimonAppendFileScanner {

  private enum ScanPurpose {
    ANALYSIS,
    PLANNING
  }

  private static final Logger LOG = LoggerFactory.getLogger(PaimonAppendFileScanner.class);
  // Keep synchronous planning bounded: three selection rounds, each with at most one proof.
  private static final int MAX_FIXED_WINDOW_ROUNDS = 3;
  private static final long PLANNING_RETRY_DELAY_MS = 5_000L;

  private final AppendOnlyFileStoreTable table;
  private final PaimonHealthEvaluationContext healthContext;
  private final PaimonPlanContext context;
  @Nullable private final Predicate partitionFilter;
  private final IndexFileHandler indexFileHandler;
  private final boolean customIndexFileHandler;
  private int fixedScopeScanCount;
  private int lastTargetedDvSkippedRowCount;
  private int lastTargetedDvDeserializedEntryCount;
  private int unawareDemandPackCheckCount;

  PaimonAppendFileScanner(
      AppendOnlyFileStoreTable table,
      PaimonPlanContext context,
      @Nullable Predicate partitionFilter) {
    this(
        table,
        PaimonHealthEvaluationContext.capture(table, table.fullName(), null),
        context,
        partitionFilter);
  }

  PaimonAppendFileScanner(
      AppendOnlyFileStoreTable table,
      PaimonHealthEvaluationContext healthContext,
      PaimonPlanContext context,
      @Nullable Predicate partitionFilter) {
    this(
        table, healthContext, context, partitionFilter, table.store().newIndexFileHandler(), false);
  }

  PaimonAppendFileScanner(
      AppendOnlyFileStoreTable table,
      PaimonHealthEvaluationContext healthContext,
      PaimonPlanContext context,
      @Nullable Predicate partitionFilter,
      IndexFileHandler indexFileHandler) {
    this(table, healthContext, context, partitionFilter, indexFileHandler, true);
  }

  private PaimonAppendFileScanner(
      AppendOnlyFileStoreTable table,
      PaimonHealthEvaluationContext healthContext,
      PaimonPlanContext context,
      @Nullable Predicate partitionFilter,
      IndexFileHandler indexFileHandler,
      boolean customIndexFileHandler) {
    this.table = table;
    this.healthContext = healthContext;
    this.context = context;
    this.partitionFilter = partitionFilter;
    this.indexFileHandler = indexFileHandler;
    this.customIndexFileHandler = customIndexFileHandler;
  }

  public static PaimonAppendSnapshotAnalysis analyze(
      AppendOnlyFileStoreTable table,
      PaimonHealthEvaluationContext healthContext,
      @Nullable Predicate partitionFilter) {
    return analyze(table, healthContext, null, partitionFilter, true, System.currentTimeMillis());
  }

  public static PaimonAppendSnapshotAnalysis analyze(
      AppendOnlyFileStoreTable table,
      PaimonHealthEvaluationContext healthContext,
      @Nullable OptimizationContext context,
      @Nullable Predicate partitionFilter,
      long now) {
    return analyze(table, healthContext, context, partitionFilter, true, now);
  }

  /** Evaluate historical health without retaining candidates for a future optimizing plan. */
  public static PaimonAppendSnapshotAnalysis analyzeHealth(
      AppendOnlyFileStoreTable table, PaimonHealthEvaluationContext healthContext) {
    return analyze(table, healthContext, null, null, false, System.currentTimeMillis())
        .withoutPlannerFacts();
  }

  private static PaimonAppendSnapshotAnalysis analyze(
      AppendOnlyFileStoreTable table,
      PaimonHealthEvaluationContext healthContext,
      @Nullable OptimizationContext context,
      @Nullable Predicate partitionFilter,
      boolean collectPlannerFacts,
      long now) {
    if (healthContext.configurationError().isPresent()
        || !healthContext.coreOptions().isPresent()) {
      return PaimonAppendSnapshotAnalysis.invalid(
          healthContext, PaimonAppendHealthEvaluator.INVALID_SCORING_CONFIG);
    }
    OptimizingConfig optimizingConfig =
        context == null || context.getOptimizingConfig() == null
            ? new OptimizingConfig()
            : context.getOptimizingConfig();
    PaimonPlanContext planContext =
        buildAnalysisPlanContext(
            healthContext.coreOptions().get(),
            optimizingConfig,
            context == null ? 0L : context.getLastMinorOptimizingTime(),
            context == null ? 0L : context.getLastMajorOptimizingTime(),
            context == null ? 0L : context.getLastFullOptimizingTime(),
            resolveMaxInputSizePerThread(context),
            now);
    return new PaimonAppendFileScanner(table, healthContext, planContext, partitionFilter)
        .scanForAnalysis(collectPlannerFacts)
        .analysis();
  }

  /**
   * Extracts the raw optimizer-group {@code max-input-file-size-per-thread} from {@link
   * OptimizationContext} without coercing {@code 0}/{@code -1} to a synthetic positive cap so
   * {@link PaimonPlanContext#effectiveTaskInputLimit(OptimizingConfig, long)} resolves identical
   * limits on refresh, {@code TableAnalysisKey}, and {@link PaimonOptimizingPlanner}.
   *
   * <p>Source:
   * https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-common/src/main/java/org/apache/paimon/utils/BinPacking.java#L29-L63
   * and
   * https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/append/AppendOnlyCompactionCoordinator.java#L179-L220
   */
  public static long resolveMaxInputSizePerThread(@Nullable OptimizationContext context) {
    return context == null ? 0L : context.getMaxInputSizePerThread();
  }

  public static long resolveEffectiveTaskInputLimit(
      @Nullable OptimizingConfig config, @Nullable OptimizationContext context) {
    return PaimonPlanContext.effectiveTaskInputLimit(config, resolveMaxInputSizePerThread(context));
  }

  private static PaimonPlanContext buildAnalysisPlanContext(
      CoreOptions coreOptions,
      OptimizingConfig optimizingConfig,
      long lastMinor,
      long lastMajor,
      long lastFull,
      long maxInputSizePerThread,
      long planTime) {
    return PaimonPlanContext.forOptions(
        coreOptions,
        optimizingConfig,
        lastMinor,
        lastMajor,
        lastFull,
        1.0D,
        maxInputSizePerThread,
        planTime);
  }

  public static AppendDemandEvaluation evaluateAppendDemand(
      PaimonTable paimonTable,
      PaimonHealthEvaluationContext healthContext,
      PaimonAppendSnapshotAnalysis analysis,
      Map<String, String> tableProperties,
      @Nullable OptimizationContext context,
      long now) {
    AppendOnlyFileStoreTable table = (AppendOnlyFileStoreTable) paimonTable.originalTable();
    if (analysis.snapshot() == null
        || !analysis.plannerFactsAvailable()
        || analysis.plannerFiles().isEmpty()) {
      return AppendDemandEvaluation.none();
    }
    OptimizingConfig config =
        context == null || context.getOptimizingConfig() == null
            ? new OptimizingConfig()
            : context.getOptimizingConfig();
    if (!config.isEnabled()) {
      return AppendDemandEvaluation.none();
    }
    long lastMinor = context == null ? 0L : context.getLastMinorOptimizingTime();
    long lastMajor = context == null ? 0L : context.getLastMajorOptimizingTime();
    long lastFull = context == null ? 0L : context.getLastFullOptimizingTime();
    PaimonPlanContext planContext =
        buildAnalysisPlanContext(
            healthContext.coreOptions().get(),
            config,
            lastMinor,
            lastMajor,
            lastFull,
            resolveMaxInputSizePerThread(context),
            now);
    PaimonAppendRewriteOptions rewriteOptions = null;
    if (table.bucketMode() == BucketMode.HASH_FIXED) {
      try {
        rewriteOptions = PaimonAppendRewriteOptions.from(tableProperties);
        planContext = planContext.withFixedRewriteOptions(rewriteOptions);
      } catch (IllegalArgumentException invalidRewriteOptions) {
        return AppendDemandEvaluation.none();
      }
    }

    try {
      DemandCheck immediate =
          hasDemandAt(
              paimonTable, table, healthContext, analysis, planContext, rewriteOptions, true);
      if (immediate.necessary) {
        return new AppendDemandEvaluation(true, 0L, false, immediate.packChecks);
      }
      if (planContext.reachFullInterval()) {
        return new AppendDemandEvaluation(false, 0L, false, immediate.packChecks);
      }
      long minorDueAt =
          planContext.reachMinorInterval()
              ? 0L
              : saturatedDeadline(lastMinor, config.getMinorLeastInterval());
      long fullDueAt = saturatedDeadline(lastFull, config.getFullTriggerInterval());

      int totalChecks = immediate.packChecks;
      // FULL takes precedence in every unit with problem files. Once FULL is due, a later
      // MINOR deadline cannot change its file selection, so probe that scope only once.
      if (minorDueAt > 0L && (fullDueAt == 0L || minorDueAt < fullDueAt)) {
        DemandCheck minorCheck =
            hasDemandAt(
                paimonTable,
                table,
                healthContext,
                analysis,
                planContext.atTime(minorDueAt, 0L, lastFull),
                rewriteOptions,
                false);
        totalChecks += minorCheck.packChecks;
        if (minorCheck.necessary) {
          return new AppendDemandEvaluation(false, minorDueAt, false, totalChecks);
        }
      }
      if (fullDueAt > 0L) {
        DemandCheck fullCheck =
            hasDemandAt(
                paimonTable,
                table,
                healthContext,
                analysis,
                planContext.atTime(fullDueAt, lastMinor, 0L),
                rewriteOptions,
                false);
        totalChecks += fullCheck.packChecks;
        if (fullCheck.necessary) {
          return new AppendDemandEvaluation(false, fullDueAt, false, totalChecks);
        }
      }
      return new AppendDemandEvaluation(false, 0L, false, totalChecks);
    } catch (RuntimeException failure) {
      if (!(failure instanceof IncompleteScopeException) && !causedByIo(failure)) {
        throw failure;
      }
      // Paimon 1.4.2 wraps Manifest List IOExceptions in RuntimeException. Keep the
      // completed primary analysis and retry planning on a later refresh.
      // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/utils/ObjectsFile.java#L123-L147
      LOG.warn(
          "Unable to read Paimon Append planning scope for table [{}] at snapshot [{}]",
          healthContext.key().getTableId(),
          analysis.snapshot().id(),
          failure);
      return new AppendDemandEvaluation(
          false, saturatedDeadline(now, PLANNING_RETRY_DELAY_MS - 1), true, 0);
    }
  }

  private static boolean causedByIo(RuntimeException failure) {
    for (Throwable cause = failure; cause != null; cause = cause.getCause()) {
      if (cause instanceof IOException) {
        return true;
      }
    }
    return false;
  }

  private static final class DemandCheck {
    private final boolean necessary;
    private final int packChecks;

    private DemandCheck(boolean necessary, int packChecks) {
      this.necessary = necessary;
      this.packChecks = packChecks;
    }
  }

  private static DemandCheck hasDemandAt(
      PaimonTable paimonTable,
      AppendOnlyFileStoreTable table,
      PaimonHealthEvaluationContext healthContext,
      PaimonAppendSnapshotAnalysis analysis,
      PaimonPlanContext planContext,
      @Nullable PaimonAppendRewriteOptions rewriteOptions,
      boolean capturePreparedScope) {
    PaimonAppendFileScanner scanner =
        new PaimonAppendFileScanner(table, healthContext, planContext, null);
    PaimonPartitionEvaluator evaluator = new PaimonPartitionEvaluator(planContext);
    if (rewriteOptions != null) {
      if (!hasFixedTrigger(analysis, planContext, evaluator)) {
        return new DemandCheck(false, 0);
      }
      // Paimon 1.4.2 starts the output sequence at the first input, so an unselected active
      // file can split two candidates. Prove the same exact scope used by fixed planning.
      // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/operation/BaseAppendFileStoreWrite.java#L187-L211
      PaimonFixedBucketTaskPacker packer = new PaimonFixedBucketTaskPacker(planContext);
      PaimonFixedBucketTask.Binding binding = PaimonFixedBucketTask.binding(paimonTable);
      FixedWindowScope windowScope = scanner.fixedBucketWindowScope(analysis);
      Map<PaimonAppendUnitKey, PaimonFixedBucketFileWindow> windows = windowScope.windows;
      boolean hasPublishable =
          windows.values().stream()
              .filter(PaimonFixedBucketFileWindow::safe)
              .anyMatch(
                  window ->
                      packer
                          .publishableTasks(
                              paimonTable,
                              window,
                              evaluator.evaluate(window),
                              analysis.snapshot().id(),
                              rewriteOptions,
                              binding)
                          .findFirst()
                          .isPresent());
      if (hasPublishable && capturePreparedScope) {
        analysis.offerPreparedScope(
            PaimonPreparedAppendScope.forFixedBuckets(
                analysis.snapshot().id(),
                planContext.effectiveTaskInputLimit(),
                windowScope.limitSensitive,
                binding.fingerprint(),
                planContext.reachMinorInterval(),
                planContext.reachFullInterval(),
                planContext.fullRewriteAllFiles(),
                windows));
      } else if (capturePreparedScope) {
        // When no healthy bucket triggers planning, PaimonOptimizingPlanner will not run.
        // Log unsafe bucket windows here so per-bucket rejection reasons remain observable
        // while keeping bucket isolation (BucketedAppendFileStoreWrite.java:94-130).
        // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/operation/BucketedAppendFileStoreWrite.java#L94-L130
        for (PaimonFixedBucketFileWindow window : windows.values()) {
          if (!window.safe()) {
            LOG.warn(
                "Skip unsafe Paimon unit partition={},bucket={},snapshot={},reason={}",
                window.unit().partition(),
                window.unit().bucket(),
                analysis.snapshot().id(),
                window.reason());
          }
        }
      }
      return new DemandCheck(hasPublishable, 0);
    }
    Map<BinaryRow, List<PaimonFileCandidate>> demandCandidates =
        scanner.demandCandidatesFromAnalysis(analysis, true, capturePreparedScope);
    if (demandCandidates.isEmpty()) {
      return new DemandCheck(false, 0);
    }
    // Only hydrated scopes can be offered to the subsequent planner. When capturing is disabled
    // (deadline probes) or candidates are scalar facts (normal MINOR/MAJOR), short-circuit on the
    // first packable partition instead of packing every candidate partition.
    if (!capturePreparedScope || !allCandidatesHydrated(demandCandidates)) {
      boolean hasDemand = scanner.hasAnyPackableUnawarePartition(demandCandidates);
      return new DemandCheck(hasDemand, scanner.unawareDemandPackCheckCount);
    }
    UnawareSelection selection = scanner.selectUnawareTargetPartitions(demandCandidates);
    Map<BinaryRow, List<PaimonFileCandidate>> packablePartitions = selection.partitions;
    boolean hasUnawareDemand = !packablePartitions.isEmpty();
    if (hasUnawareDemand && totalCandidateCount(packablePartitions) <= planContext.fileNumLimit()) {
      analysis.offerPreparedScope(
          PaimonPreparedAppendScope.forUnawarePartitions(
              analysis.snapshot().id(),
              planContext.effectiveTaskInputLimit(),
              selection.limitSensitive,
              planContext.reachMinorInterval(),
              planContext.reachFullInterval(),
              planContext.fullRewriteAllFiles(),
              packablePartitions));
    }
    return new DemandCheck(hasUnawareDemand, scanner.unawareDemandPackCheckCount);
  }

  private static boolean hasFixedTrigger(
      PaimonAppendSnapshotAnalysis analysis,
      PaimonPlanContext planContext,
      PaimonPartitionEvaluator evaluator) {
    Map<PaimonAppendUnitKey, List<PaimonFileCandidate>> candidatesByUnit = new HashMap<>();
    for (PlannerFile fact : analysis.plannerFiles()) {
      BinaryRow partition = fact.partitionView();
      PaimonAppendUnitKey unit = PaimonAppendUnitKey.ofCanonical(partition, fact.bucket());
      candidatesByUnit
          .computeIfAbsent(unit, ignored -> new ArrayList<>())
          .add(PaimonFileCandidate.fromFact(partition, fact, planContext));
    }
    return candidatesByUnit.entrySet().stream()
        .anyMatch(
            entry ->
                evaluator.evaluate(entry.getKey().partitionView(), entry.getValue()).necessary());
  }

  static long saturatedDeadline(long lastOptimizingTime, long interval) {
    if (interval < 0L) {
      return 0L;
    }
    long base = Math.max(0L, lastOptimizingTime);
    if (Long.MAX_VALUE - base <= interval) {
      return Long.MAX_VALUE;
    }
    return base + interval + 1L;
  }

  private static final class IncompleteScopeException extends RuntimeException {
    private IncompleteScopeException() {
      super("Deletion-vector metadata unavailable for Append planning scope");
    }
  }

  public static final class AppendDemandEvaluation {
    private static final AppendDemandEvaluation NONE =
        new AppendDemandEvaluation(false, 0L, false, 0);

    private final boolean necessary;
    private final long nextEvaluationTime;
    private final boolean retryPlanning;
    private final int unawarePackCheckCount;

    private AppendDemandEvaluation(
        boolean necessary,
        long nextEvaluationTime,
        boolean retryPlanning,
        int unawarePackCheckCount) {
      this.necessary = necessary;
      this.nextEvaluationTime = nextEvaluationTime;
      this.retryPlanning = retryPlanning;
      this.unawarePackCheckCount = unawarePackCheckCount;
    }

    public boolean retryPlanning() {
      return retryPlanning;
    }

    public static AppendDemandEvaluation none() {
      return NONE;
    }

    public boolean necessary() {
      return necessary;
    }

    public long nextEvaluationTime() {
      return nextEvaluationTime;
    }

    public int unawarePackCheckCount() {
      return unawarePackCheckCount;
    }
  }

  ScanResult scanForAnalysis(boolean collectPlannerFacts) {
    return scan(ScanPurpose.ANALYSIS, collectPlannerFacts);
  }

  ScanResult scan() {
    return scan(ScanPurpose.PLANNING, true);
  }

  private ScanResult scan(ScanPurpose purpose, boolean collectPlannerFacts) {
    if (healthContext.configurationError().isPresent()
        || !healthContext.coreOptions().isPresent()) {
      PaimonAppendSnapshotAnalysis analysis =
          PaimonAppendSnapshotAnalysis.invalid(
              healthContext, PaimonAppendHealthEvaluator.INVALID_SCORING_CONFIG);
      return new ScanResult(healthContext.snapshotId(), Collections.emptyMap(), analysis);
    }

    Optional<Snapshot> optionalSnapshot = healthContext.snapshot();
    if (!optionalSnapshot.isPresent()) {
      PaimonAppendHealthEvaluator evaluator = evaluator();
      PaimonAppendHealthEvaluator.Result health =
          evaluator.evaluate(Collections.emptyList(), healthContext.activityInput(100));
      PaimonAppendSnapshotAnalysis analysis =
          PaimonAppendSnapshotAnalysis.createForScan(
                  healthContext,
                  health,
                  health,
                  new ScanTotals(),
                  Collections.emptyList(),
                  collectPlannerFacts && planningShapeSupported(),
                  partitionFilter == null,
                  null,
                  0)
              .withStructure(new PaimonHealthStructureCollector(table, healthContext).finish(true));
      return new ScanResult(healthContext.snapshotId(), Collections.emptyMap(), analysis);
    }

    Snapshot snapshot = optionalSnapshot.get();
    try {
      DeletionMetadataLookup deletionMetadataLookup = deletionMetadataLookup(snapshot);
      ScanResult result =
          scanCompleteSnapshot(snapshot, deletionMetadataLookup, collectPlannerFacts, purpose);
      if (purpose == ScanPurpose.PLANNING
          && table.bucketMode() == BucketMode.BUCKET_UNAWARE
          && context.reachFullInterval()
          && context.fullRewriteAllFiles()
          && !result.files().isEmpty()) {
        return new ScanResult(
            result.snapshotId(),
            scanAllFilesInPartitions(snapshot, result.files(), deletionMetadataLookup, false, true),
            result.analysis());
      }
      return result;
    } catch (RuntimeException e) {
      LOG.warn(
          "Failed to scan Paimon APPEND table [{}] at snapshot [{}] for health evaluation.",
          healthContext.key().getTableId(),
          snapshot.id(),
          e);
      PaimonAppendSnapshotAnalysis analysis =
          PaimonAppendSnapshotAnalysis.invalid(
              healthContext, PaimonAppendHealthEvaluator.SNAPSHOT_SCAN_FAILED);
      return new ScanResult(snapshot.id(), Collections.emptyMap(), analysis);
    }
  }

  private DeletionMetadataLookup deletionMetadataLookup(Snapshot snapshot) {
    return healthContext.deletionVectorsEnabled()
        ? DeletionMetadataLookup.load(indexFileHandler, snapshot, table.bucketMode())
        : DeletionMetadataLookup.empty();
  }

  private DeletionMetadataLookup deletionMetadataLookupForPartitions(
      Snapshot snapshot, Collection<BinaryRow> targetPartitions) {
    if (!healthContext.deletionVectorsEnabled() || targetPartitions.isEmpty()) {
      return DeletionMetadataLookup.empty();
    }
    if (!customIndexFileHandler
        && indexFileHandler.getClass() == IndexFileHandler.class
        && table.bucketMode() == BucketMode.BUCKET_UNAWARE) {
      PaimonPartitionIndexFileHandler partitionHandler =
          PaimonPartitionIndexFileHandler.forUnawarePartitions(table, targetPartitions);
      DeletionMetadataLookup lookup =
          DeletionMetadataLookup.load(partitionHandler, snapshot, BucketMode.BUCKET_UNAWARE);
      this.lastTargetedDvSkippedRowCount = partitionHandler.skippedRowCount();
      this.lastTargetedDvDeserializedEntryCount = partitionHandler.deserializedEntryCount();
      return lookup;
    }
    return DeletionMetadataLookup.load(indexFileHandler, snapshot, table.bucketMode());
  }

  private ScanResult scanCompleteSnapshot(
      Snapshot snapshot,
      DeletionMetadataLookup deletionMetadataLookup,
      boolean collectPlannerFacts,
      ScanPurpose purpose) {
    PaimonAppendHealthEvaluator evaluator = evaluator();
    Map<PaimonAppendUnitKey, DualUnitAccumulator> units = new LinkedHashMap<>();
    Map<PaimonAppendUnitKey, Map<String, Long>> bucketedCounts = new HashMap<>();
    Set<PaimonAppendUnitKey> failedDvUnits = new HashSet<>();
    // Refresh consumes only analysis; its planner facts are rebuilt into candidates at plan time.
    boolean collectCandidates = purpose == ScanPurpose.PLANNING;
    Map<BinaryRow, List<PaimonFileCandidate>> candidates =
        collectCandidates ? new LinkedHashMap<>() : Collections.emptyMap();
    List<PlannerFile> plannerFiles = new ArrayList<>();
    PlannerFile.Factory plannerFileFactory = new PlannerFile.Factory();
    ScanTotals totals = new ScanTotals();
    PaimonHealthStructureCollector collector =
        new PaimonHealthStructureCollector(table, healthContext);
    PartitionPredicate plannerPartitionPredicate = plannerPartitionPredicate();
    int candidateCount = 0;
    long eligibleFileCount = 0;
    boolean supported = planningShapeSupported();
    boolean fixed = table.bucketMode() == BucketMode.HASH_FIXED;
    boolean layoutValid = true;
    boolean structuralMetadataValid = true;
    boolean rejectedFixedUnit = false;
    boolean keepFixedMetadata =
        fixed && partitionFilter == null && !context.coreOptions().manifestDeleteFileDropStats();
    // Paimon dropStats replaces value statistics and their column list after reading a manifest.
    // Inspect the actual metadata for fixed planning, even when we only retain scalar facts.
    boolean dropScanStats =
        !(fixed && supported && collectPlannerFacts)
            && (context.coreOptions().manifestDeleteFileDropStats()
                || !collectPlannerFacts
                || (purpose == ScanPurpose.ANALYSIS && !keepFixedMetadata));

    Iterator<ManifestEntry> iterator = addFileIterator(snapshot, null, false, dropScanStats);
    while (iterator.hasNext()) {
      ManifestEntry entry = iterator.next();
      if (entry.kind() != FileKind.ADD) {
        continue;
      }
      BinaryRow partition = plannerFileFactory.ownPartition(entry.partition());
      PaimonAppendUnitKey unitKey = PaimonAppendUnitKey.ofCanonical(partition, entry.bucket());
      DeleteLookup delete =
          deletionMetadata(entry, unitKey, deletionMetadataLookup, bucketedCounts, failedDvUnits);
      DualUnitAccumulator accumulator =
          units.computeIfAbsent(unitKey, ignored -> new DualUnitAccumulator(evaluator));
      long size = entry.file().fileSize();
      long rows = entry.file().rowCount();
      accumulator.health.addFile(size, rows, delete.healthCount);
      accumulator.structural.addFile(size, rows, 0L);
      if (fixed && (size < 0 || rows < 0)) {
        // Keep HASH_FIXED per-bucket planning independent when one bucket contains corrupt
        // negative size/row metadata: UnitAccumulator already invalidates snapshot health
        // (SNAPSHOT_SCAN_FAILED), while PaimonFixedBucketFileWindow isolates only that bucket.
        // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/operation/BucketedAppendFileStoreWrite.java#L94-L130
        structuralMetadataValid = false;
      } else {
        collector.addFile(partition, entry.bucket(), entry.file(), delete.healthCount);
        totals.addFile(
            entry.file(),
            healthContext.smallFileBoundary(),
            healthContext.targetFileSize(),
            delete.healthCount);
      }

      // Paimon ac223f47, manifest/FileEntry.java:49-55 carries the physical bucket layout.
      // A complete health scan still succeeds when this snapshot cannot safely be planned.
      if (fixed
          && (entry.bucket() < 0
              || entry.bucket() >= table.coreOptions().bucket()
              || entry.totalBuckets() != table.coreOptions().bucket())) {
        layoutValid = false;
      }
      // Paimon 1.4.2 IncrementalClusterManager#upgrade writes clustered runs at level > 0, while
      // ordinary BaseAppendFileStoreWrite#compactRewrite / RowDataFileWriter always outputs
      // unsorted DUMMY_LEVEL (0). When clustering.incremental is disabled on a table that still
      // retains level > 0 files, refuse ordinary unaware planning so clustered layouts are not
      // degraded, while keeping health evaluation and AppendOnlySplitGenerator reads intact:
      // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/append/cluster/IncrementalClusterManager.java#L287-L292
      // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/io/RowDataFileWriter.java#L100-L125
      // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/table/source/AppendOnlySplitGenerator.java#L52-L69
      if (!fixed && entry.file().level() > DataFileMeta.DUMMY_LEVEL) {
        if (layoutValid) {
          LOG.info(
              "Paimon unaware-bucket table [{}] snapshot [{}] contains residual clustered file "
                  + "[{}] at level {}; skip ordinary append optimization to preserve clustered "
                  + "layout.",
              healthContext.key().getTableId(),
              snapshot.id(),
              entry.file().fileName(),
              entry.file().level());
        }
        layoutValid = false;
      }
      if (!collectPlannerFacts
          || !supported
          || !layoutValid
          || (plannerPartitionPredicate != null && !plannerPartitionPredicate.test(partition))) {
        continue;
      }
      if (fixed && !accumulator.fixedRewriteRejected) {
        Optional<String> issue = PaimonFixedBucketTask.validateFileMetadata(entry.file());
        if (issue.isPresent()) {
          accumulator.fixedRewriteRejected = true;
          rejectedFixedUnit = true;
          LOG.warn(
              "Skip unsafe Paimon unit table={},partition={},bucket={},snapshot={},reason={}",
              healthContext.key().getTableId(),
              partition,
              entry.bucket(),
              snapshot.id(),
              issue.get());
        }
      }
      PaimonFileCandidate candidate = null;
      boolean problem;
      if (!fixed && collectCandidates) {
        candidate =
            PaimonFileCandidate.from(
                partition, entry.file(), context, delete.deletionFile, delete.dvGroupKey);
        problem = candidate.isProblemFile();
      } else {
        problem =
            !accumulator.fixedRewriteRejected
                && PaimonFileCandidate.isProblemFile(entry.file(), context, delete.deletionFile);
      }
      if (problem) {
        eligibleFileCount++;
        if (fixed) {
          accumulator.fixedPlanningCandidates++;
        }
      }
      if (!problem || candidateCount >= context.fileNumLimit()) {
        // At the limit there is still complete coverage until an actual file is omitted.
        if (keepFixedMetadata) {
          keepFixedMetadata = false;
          plannerFiles.replaceAll(PlannerFile::toScalarFact);
        }
        continue;
      }
      candidateCount++;
      if (!fixed && collectCandidates) {
        candidates.computeIfAbsent(partition, ignored -> new ArrayList<>()).add(candidate);
      }
      // During ScanPurpose.ANALYSIS, BUCKET_UNAWARE always stores scalar facts (file == null),
      // while HASH_FIXED keeps DataFileMeta only when full-snapshot coverage remains intact.
      boolean keepFileMetadata = fixed ? keepFixedMetadata : purpose == ScanPurpose.PLANNING;
      plannerFiles.add(
          plannerFileFactory.create(
              partition,
              entry.bucket(),
              entry.totalBuckets(),
              entry.file(),
              delete.deletionFile,
              delete.dvGroupKey,
              keepFileMetadata));
    }

    totals.setPartitionCount(plannerFileFactory.partitionCount());
    totals.setUnitCount(units.size());
    List<UnitStatistics> statistics = new ArrayList<>(units.size());
    List<UnitStatistics> structuralStatistics = new ArrayList<>(units.size());
    for (DualUnitAccumulator accumulator : units.values()) {
      statistics.add(accumulator.health.snapshot());
      structuralStatistics.add(accumulator.structural.snapshot());
    }
    PaimonAppendHealthEvaluator.Result health =
        deletionMetadataLookup.readFailed
            ? PaimonAppendHealthEvaluator.Result.invalid("DELETE_METADATA_READ_FAILED")
            : evaluator.evaluate(statistics, healthContext.activityInput(0));
    PaimonAppendHealthEvaluator.Result structuralHealth =
        evaluator.evaluate(structuralStatistics, healthContext.activityInput(0));
    boolean plannerFactsAvailable =
        collectPlannerFacts && supported && layoutValid && failedDvUnits.isEmpty();
    int fullSnapshotScanCount = 1;
    if (!plannerFactsAvailable) {
      if (collectCandidates) {
        candidates.clear();
      }
      plannerFiles.clear();
    } else if (rejectedFixedUnit) {
      // A later file can invalidate siblings that already occupied candidate slots. Refill only
      // if the first scan omitted eligible healthy files, preserving the original scan order.
      for (DualUnitAccumulator unit : units.values()) {
        if (unit.fixedRewriteRejected) {
          eligibleFileCount -= unit.fixedPlanningCandidates;
        }
      }
      plannerFiles.removeIf(
          file ->
              units.get(PaimonAppendUnitKey.lookupView(file.partitionView(), file.bucket()))
                  .fixedRewriteRejected);
      if (plannerFiles.size() < context.fileNumLimit() && plannerFiles.size() < eligibleFileCount) {
        refillFixedPlannerFiles(snapshot, units, plannerFileFactory, plannerFiles);
        if (partitionFilter == null) {
          fullSnapshotScanCount++;
        }
      }
    }
    PaimonAppendSnapshotAnalysis analysis =
        PaimonAppendSnapshotAnalysis.createForScan(
                healthContext,
                health,
                structuralMetadataValid ? structuralHealth : null,
                structuralMetadataValid ? totals : new ScanTotals(),
                plannerFiles,
                plannerFactsAvailable,
                partitionFilter == null,
                snapshot,
                fullSnapshotScanCount)
            .withPlannerFilesTruncated(
                plannerFactsAvailable && eligibleFileCount > plannerFiles.size())
            .withStructure(collector.finish(structuralMetadataValid && health.healthScore() >= 0));
    return new ScanResult(snapshot.id(), candidates, analysis);
  }

  private void refillFixedPlannerFiles(
      Snapshot snapshot,
      Map<PaimonAppendUnitKey, DualUnitAccumulator> units,
      PlannerFile.Factory factory,
      List<PlannerFile> plannerFiles) {
    plannerFiles.clear();
    Iterator<ManifestEntry> entries = addFileIterator(snapshot, null, true, true);
    while (plannerFiles.size() < context.fileNumLimit() && entries.hasNext()) {
      ManifestEntry entry = entries.next();
      if (entry.kind() != FileKind.ADD) {
        continue;
      }
      DualUnitAccumulator unit =
          units.get(PaimonAppendUnitKey.lookupView(entry.partition(), entry.bucket()));
      if (unit == null
          || unit.fixedRewriteRejected
          || !PaimonFileCandidate.isProblemFile(entry.file(), context, null)) {
        continue;
      }
      // Fixed rewrite only admits non-DV tables. Full metadata is fetched by the bucket window.
      plannerFiles.add(
          factory.create(
              entry.partition(),
              entry.bucket(),
              entry.totalBuckets(),
              entry.file(),
              null,
              null,
              false));
    }
  }

  private static final class DualUnitAccumulator {
    private final UnitAccumulator health;
    private final UnitAccumulator structural;
    private long fixedPlanningCandidates;
    private boolean fixedRewriteRejected;

    private DualUnitAccumulator(PaimonAppendHealthEvaluator evaluator) {
      this.health = evaluator.newUnitAccumulator();
      this.structural = evaluator.newUnitAccumulator();
    }
  }

  private PaimonAppendHealthEvaluator evaluator() {
    return new PaimonAppendHealthEvaluator(
        healthContext.targetFileSize(), healthContext.smallFileBoundary());
  }

  private boolean planningShapeSupported() {
    return !PaimonAppendCapabilities.appendRejection(table).isPresent();
  }

  @Nullable
  private PartitionPredicate plannerPartitionPredicate() {
    return partitionFilter == null
        ? null
        : PartitionPredicate.fromPredicate(table.schema().logicalPartitionType(), partitionFilter);
  }

  private DeleteLookup deletionMetadata(
      ManifestEntry entry,
      PaimonAppendUnitKey unitKey,
      DeletionMetadataLookup deletionMetadataLookup,
      Map<PaimonAppendUnitKey, Map<String, Long>> bucketedCounts,
      Set<PaimonAppendUnitKey> failedDvUnits) {
    if (!healthContext.deletionVectorsEnabled()) {
      return DeleteLookup.withoutDeletionFile(deleteCountWithoutDeletionVectors(entry.file()));
    }
    if (failedDvUnits.contains(unitKey)) {
      return DeleteLookup.incomplete();
    }

    try {
      if (deletionMetadataLookup.incomplete(unitKey.partitionView())) {
        failedDvUnits.add(unitKey);
        return DeleteLookup.incomplete();
      }
      if (table.bucketMode() == BucketMode.BUCKET_UNAWARE) {
        DeletionFile deletionFile =
            deletionMetadataLookup.unawareDeletionFile(
                unitKey.partitionView(), entry.file().fileName());
        if (deletionFile == null) {
          return DeleteLookup.withDeletionFile(null, 0L);
        }
        return DeleteLookup.withDeletionFile(deletionFile, deletionFile.cardinality());
      }

      Map<String, Long> counts = bucketedCounts.get(unitKey);
      if (counts == null) {
        counts =
            PaimonDeletionVectorCounts.read(
                indexFileHandler,
                unitKey.partitionView(),
                unitKey.bucket(),
                deletionMetadataLookup.bucketedIndexFiles(
                    unitKey.partitionView(), unitKey.bucket()));
        bucketedCounts.put(unitKey, counts);
      }
      return DeleteLookup.withoutDeletionFile(counts.getOrDefault(entry.file().fileName(), 0L));
    } catch (RuntimeException e) {
      deletionMetadataLookup.readFailed = true;
      failedDvUnits.add(unitKey);
      return DeleteLookup.incomplete();
    }
  }

  /**
   * APPEND files created by Paimon record zero materialized deletes, while older metadata may omit
   * the field. Paimon treats that omission as no delete rows for backward-compatible reads.
   *
   * <p>Sources:
   * https://github.com/apache/paimon/blob/release-1.4.2/paimon-core/src/main/java/org/apache/paimon/io/DataFileMeta.java#L96-L125
   * and
   * https://github.com/apache/paimon/blob/release-1.4.2/paimon-core/src/main/java/org/apache/paimon/table/source/MergeTreeSplitGenerator.java#L151-L153
   */
  static long deleteCountWithoutDeletionVectors(org.apache.paimon.io.DataFileMeta file) {
    return file.deleteRowCount().orElse(0L);
  }

  Map<BinaryRow, List<PaimonFileCandidate>> candidatesFromAnalysis(
      PaimonAppendSnapshotAnalysis analysis) {
    return candidatesFromAnalysis(analysis, false);
  }

  Map<BinaryRow, List<PaimonFileCandidate>> planReadyCandidatesFromAnalysis(
      PaimonAppendSnapshotAnalysis analysis) {
    return candidatesFromAnalysis(analysis, true);
  }

  private Map<BinaryRow, List<PaimonFileCandidate>> demandCandidatesFromAnalysis(
      PaimonAppendSnapshotAnalysis analysis,
      boolean retryIncompleteScope,
      boolean retainHydratedFiles) {
    if (table.bucketMode() != BucketMode.BUCKET_UNAWARE) {
      return Collections.emptyMap();
    }
    Map<BinaryRow, List<PaimonFileCandidate>> candidates = scalarCandidatesFromAnalysis(analysis);
    if (candidates.isEmpty()) {
      return Collections.emptyMap();
    }
    if (context.reachFullInterval()
        && context.fullRewriteAllFiles()
        && !(totalCandidateCount(candidates) == analysis.plannerFiles().size()
            && coversAllActiveFiles(analysis)
            && analysis.hasCompleteFileMetadata())) {
      Snapshot snapshot = analysis.snapshot();
      if (snapshot != null) {
        return scanAllFilesInPartitions(
            snapshot,
            candidates,
            deletionMetadataLookupForPartitions(snapshot, candidates.keySet()),
            retryIncompleteScope,
            retainHydratedFiles);
      }
    }
    return candidates;
  }

  private Map<BinaryRow, List<PaimonFileCandidate>> candidatesFromAnalysis(
      PaimonAppendSnapshotAnalysis analysis, boolean onlyPackablePartitions) {
    Map<BinaryRow, List<PaimonFileCandidate>> candidates =
        demandCandidatesFromAnalysis(analysis, false, true);
    if (candidates.isEmpty()) {
      return Collections.emptyMap();
    }
    Map<BinaryRow, List<PaimonFileCandidate>> target =
        onlyPackablePartitions ? selectUnawareTargetPartitions(candidates).partitions : candidates;
    if (target.isEmpty() || allCandidatesHydrated(target)) {
      return target;
    }
    Snapshot snapshot = analysis.snapshot();
    if (snapshot == null) {
      return Collections.emptyMap();
    }
    return hydrateCandidatesInPartitions(snapshot, target);
  }

  private Map<BinaryRow, List<PaimonFileCandidate>> scalarCandidatesFromAnalysis(
      PaimonAppendSnapshotAnalysis analysis) {
    Map<BinaryRow, List<PaimonFileCandidate>> candidates = new LinkedHashMap<>();
    PartitionPredicate plannerPartitionPredicate = plannerPartitionPredicate();
    int count = 0;
    for (PlannerFile fact : analysis.plannerFiles()) {
      if (count >= context.fileNumLimit()) {
        break;
      }
      BinaryRow partition = fact.partitionView();
      if (plannerPartitionPredicate != null && !plannerPartitionPredicate.test(partition)) {
        continue;
      }
      PaimonFileCandidate candidate = PaimonFileCandidate.fromFact(partition, fact, context);
      if (!candidate.isProblemFile()) {
        continue;
      }
      count++;
      candidates.computeIfAbsent(partition, ignored -> new ArrayList<>()).add(candidate);
    }
    return candidates;
  }

  private boolean hasAnyPackableUnawarePartition(
      Map<BinaryRow, List<PaimonFileCandidate>> candidates) {
    PaimonPartitionEvaluator evaluator = new PaimonPartitionEvaluator(context);
    PaimonAppendTaskPacker packer = new PaimonAppendTaskPacker(context);
    for (Map.Entry<BinaryRow, List<PaimonFileCandidate>> entry : candidates.entrySet()) {
      unawareDemandPackCheckCount++;
      if (packer.hasPackableTask(evaluator.evaluate(entry.getKey(), entry.getValue()))) {
        return true;
      }
    }
    return false;
  }

  private UnawareSelection selectUnawareTargetPartitions(
      Map<BinaryRow, List<PaimonFileCandidate>> candidates) {
    PaimonPartitionEvaluator evaluator = new PaimonPartitionEvaluator(context);
    PaimonAppendTaskPacker packer = new PaimonAppendTaskPacker(context);
    Map<BinaryRow, List<PaimonFileCandidate>> selected = new LinkedHashMap<>();
    boolean limitSensitive = false;
    for (Map.Entry<BinaryRow, List<PaimonFileCandidate>> entry : candidates.entrySet()) {
      unawareDemandPackCheckCount++;
      PaimonPartitionEvaluation evaluation = evaluator.evaluate(entry.getKey(), entry.getValue());
      if (evaluation.necessary() && evaluation.optimizingType() != OptimizingType.MINOR) {
        limitSensitive = true;
      }
      if (packer.hasPackableTask(evaluation)) {
        selected.put(entry.getKey(), entry.getValue());
      }
    }
    return new UnawareSelection(selected, limitSensitive);
  }

  private static final class UnawareSelection {
    private final Map<BinaryRow, List<PaimonFileCandidate>> partitions;
    private final boolean limitSensitive;

    private UnawareSelection(
        Map<BinaryRow, List<PaimonFileCandidate>> partitions, boolean limitSensitive) {
      this.partitions = partitions;
      this.limitSensitive = limitSensitive;
    }
  }

  private static boolean allCandidatesHydrated(
      Map<BinaryRow, List<PaimonFileCandidate>> candidates) {
    for (List<PaimonFileCandidate> partitionFiles : candidates.values()) {
      for (PaimonFileCandidate candidate : partitionFiles) {
        if (candidate.file() == null) {
          return false;
        }
      }
    }
    return true;
  }

  private static int totalCandidateCount(Map<BinaryRow, List<PaimonFileCandidate>> candidates) {
    int total = 0;
    for (List<PaimonFileCandidate> partitionFiles : candidates.values()) {
      total += partitionFiles.size();
    }
    return total;
  }

  private Map<BinaryRow, List<PaimonFileCandidate>> hydrateCandidatesInPartitions(
      Snapshot snapshot, Map<BinaryRow, List<PaimonFileCandidate>> selectedByPartition) {
    Set<String> targetFileNames = new HashSet<>();
    Map<Identifier, Deque<HydrationTarget>> targets = new HashMap<>();
    Map<BinaryRow, List<PaimonFileCandidate>> hydrated = new LinkedHashMap<>();
    int remaining = 0;
    for (Map.Entry<BinaryRow, List<PaimonFileCandidate>> entry : selectedByPartition.entrySet()) {
      List<PaimonFileCandidate> files = new ArrayList<>(entry.getValue());
      hydrated.put(entry.getKey().copy(), files);
      for (int i = 0; i < files.size(); i++) {
        PaimonFileCandidate candidate = files.get(i);
        if (candidate.file() == null) {
          targetFileNames.add(candidate.fileName());
          targets
              .computeIfAbsent(candidate.hydrationIdentifier(), ignored -> new ArrayDeque<>(1))
              .addLast(new HydrationTarget(files, i));
          remaining++;
        }
      }
    }

    // Paimon applies the entry filter to both ADD and DELETE reads before buffering the results.
    // The lookup keys remain fixed during parallel reads. Only the consumer updates the slots.
    // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/operation/AbstractFileStoreScan.java#L408-L429
    // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/operation/AbstractFileStoreScan.java#L482-L509
    FileStoreScan scan =
        table
            .store()
            .newScan()
            .withSnapshot(snapshot)
            .withKind(ScanMode.ALL)
            .withPartitionFilter(new ArrayList<>(selectedByPartition.keySet()))
            .withDataFileNameFilter(targetFileNames::contains)
            .withManifestEntryFilter(entry -> targets.containsKey(entry.identifier()));
    if (context.coreOptions().manifestDeleteFileDropStats()) {
      scan.dropStats();
    }
    Iterator<ManifestEntry> iterator = scan.readFileIterator();
    while (iterator.hasNext()) {
      ManifestEntry entry = iterator.next();
      if (entry.kind() != FileKind.ADD) {
        continue;
      }
      if (table.bucketMode() == BucketMode.BUCKET_UNAWARE
          && entry.file().level() > DataFileMeta.DUMMY_LEVEL) {
        return Collections.emptyMap();
      }
      Deque<HydrationTarget> matching = targets.get(entry.identifier());
      HydrationTarget target = matching == null ? null : matching.pollFirst();
      if (target != null) {
        target.files.set(target.index, target.files.get(target.index).withFile(entry.file()));
        remaining--;
      }
    }
    return remaining == 0 ? hydrated : Collections.emptyMap();
  }

  private static final class HydrationTarget {
    private final List<PaimonFileCandidate> files;
    private final int index;

    private HydrationTarget(List<PaimonFileCandidate> files, int index) {
      this.files = files;
      this.index = index;
    }
  }

  private Map<BinaryRow, List<PaimonFileCandidate>> scanAllFilesInPartitions(
      Snapshot snapshot,
      Map<BinaryRow, List<PaimonFileCandidate>> candidateFiles,
      DeletionMetadataLookup deletionMetadataLookup,
      boolean retryIncompleteScope,
      boolean retainHydratedFiles) {
    if (retryIncompleteScope && deletionMetadataLookup.manifestScanFailed) {
      throw new IncompleteScopeException();
    }
    Map<PaimonAppendUnitKey, Map<String, Long>> bucketedCounts = new HashMap<>();
    Set<PaimonAppendUnitKey> failedDvUnits = new HashSet<>();
    Map<BinaryRow, List<PaimonFileCandidate>> allFiles = new LinkedHashMap<>();
    PlannerFile.Factory partitions = new PlannerFile.Factory();
    boolean dropStats = !retainHydratedFiles || context.coreOptions().manifestDeleteFileDropStats();
    Iterator<ManifestEntry> iterator =
        addFileIterator(snapshot, new ArrayList<>(candidateFiles.keySet()), true, dropStats);
    while (iterator.hasNext()) {
      ManifestEntry entry = iterator.next();
      if (entry.kind() != FileKind.ADD) {
        continue;
      }
      if (table.bucketMode() == BucketMode.BUCKET_UNAWARE
          && entry.file().level() > DataFileMeta.DUMMY_LEVEL) {
        return Collections.emptyMap();
      }
      BinaryRow partition = partitions.ownPartition(entry.partition());
      PaimonAppendUnitKey unitKey = PaimonAppendUnitKey.ofCanonical(partition, entry.bucket());
      DeleteLookup delete =
          deletionMetadata(entry, unitKey, deletionMetadataLookup, bucketedCounts, failedDvUnits);
      if (delete.healthCount == null) {
        if (retryIncompleteScope) {
          throw new IncompleteScopeException();
        }
        return Collections.emptyMap();
      }
      PaimonFileCandidate candidate =
          retainHydratedFiles
              ? PaimonFileCandidate.from(
                  partition, entry.file(), context, delete.deletionFile, delete.dvGroupKey)
              : PaimonFileCandidate.fromScalar(
                  partition, entry.file(), context, delete.deletionFile, delete.dvGroupKey);
      allFiles.computeIfAbsent(partition, ignored -> new ArrayList<>()).add(candidate);
    }
    return allFiles;
  }

  Map<PaimonAppendUnitKey, PaimonFixedBucketFileWindow> fixedBucketWindows(
      PaimonAppendSnapshotAnalysis analysis) {
    return fixedBucketWindowScope(analysis).windows;
  }

  private FixedWindowScope fixedBucketWindowScope(PaimonAppendSnapshotAnalysis analysis) {
    if (PaimonAppendCapabilities.fixedBucketRejection(table).isPresent()
        || !analysis.plannerFactsAvailable()
        || analysis.snapshot() == null
        || !healthContext.key().equals(analysis.key())) {
      return FixedWindowScope.EMPTY;
    }
    Map<PaimonAppendUnitKey, Integer> budgets = new LinkedHashMap<>();
    PartitionPredicate filter = plannerPartitionPredicate();
    int remaining = context.fileNumLimit();
    for (PlannerFile file : analysis.plannerFiles()) {
      if (remaining <= 0) {
        break;
      }
      BinaryRow partition = file.partitionView();
      if (filter != null && !filter.test(partition)) {
        continue;
      }
      PaimonAppendUnitKey unit = PaimonAppendUnitKey.ofCanonical(partition, file.bucket());
      budgets.merge(unit, 1, Integer::sum);
      remaining--;
    }
    if (budgets.isEmpty()) {
      return FixedWindowScope.EMPTY;
    }
    // Candidate count only selects units. Spend the remaining existing file-count budget on
    // their active files too, so FULL can include large files instead of capping each bucket
    // at its problem-file count. The sum of window capacities is still fileNumLimit.
    int share = remaining / budgets.size();
    int extra = remaining % budgets.size();
    for (Map.Entry<PaimonAppendUnitKey, Integer> entry : budgets.entrySet()) {
      entry.setValue(entry.getValue() + share + (extra-- > 0 ? 1 : 0));
    }
    Map<PaimonAppendUnitKey, PaimonFixedBucketFileWindow> windows = new LinkedHashMap<>();
    budgets.forEach(
        (unit, budget) -> {
          windows.put(
              unit,
              new PaimonFixedBucketFileWindow(
                  unit,
                  table.coreOptions().bucket(),
                  budget,
                  table.coreOptions().bucketAppendOrdered(),
                  entry -> PaimonFileCandidate.isProblemFile(entry.file(), context, null)));
        });
    Map<PaimonAppendUnitKey, PaimonFixedBucketFileWindow> pending = windows;
    PaimonPartitionEvaluator evaluator = new PaimonPartitionEvaluator(context);
    PaimonFixedBucketTaskPacker packer = new PaimonFixedBucketTaskPacker(context);
    boolean limitSensitive = false;
    for (int round = 0; round < MAX_FIXED_WINDOW_ROUNDS && !pending.isEmpty(); round++) {
      scanFixedWindows(analysis, pending);
      Map<PaimonAppendUnitKey, PaimonFixedBucketFileWindow> next = new LinkedHashMap<>();
      boolean lastRound = round == MAX_FIXED_WINDOW_ROUNDS - 1;
      int exhaustedUnits = 0;
      for (Map.Entry<PaimonAppendUnitKey, PaimonFixedBucketFileWindow> entry : pending.entrySet()) {
        PaimonFixedBucketFileWindow window = entry.getValue();
        if (window.canAdvance()) {
          PaimonPartitionEvaluation evaluation = evaluator.evaluate(window);
          if (evaluation.optimizingType() != OptimizingType.MINOR) {
            limitSensitive = true;
          }
          if (packer.pack(window, evaluation).isEmpty()) {
            if (lastRound) {
              exhaustedUnits++;
            } else {
              next.put(entry.getKey(), window.advance());
            }
          }
        }
      }
      if (exhaustedUnits > 0) {
        LOG.warn(
            "Fixed-bucket candidate search reached {} rounds for {} units of {} at snapshot {}; "
                + "the file-count budget may be too small for this ordered layout",
            MAX_FIXED_WINDOW_ROUNDS,
            exhaustedUnits,
            table.fullName(),
            analysis.snapshot().id());
      }
      windows.putAll(next);
      pending = next;
    }
    return new FixedWindowScope(Collections.unmodifiableMap(windows), limitSensitive);
  }

  private static final class FixedWindowScope {
    private static final FixedWindowScope EMPTY =
        new FixedWindowScope(Collections.emptyMap(), false);

    private final Map<PaimonAppendUnitKey, PaimonFixedBucketFileWindow> windows;
    private final boolean limitSensitive;

    private FixedWindowScope(
        Map<PaimonAppendUnitKey, PaimonFixedBucketFileWindow> windows, boolean limitSensitive) {
      this.windows = windows;
      this.limitSensitive = limitSensitive;
    }
  }

  private void scanFixedWindows(
      PaimonAppendSnapshotAnalysis analysis,
      Map<PaimonAppendUnitKey, PaimonFixedBucketFileWindow> windows) {
    // Paimon ac223f47, BucketedAppendCompactManager.java:204-229 advances its sorted queue.
    // Manifest iteration is not sorted: retry only unproductive units at the same snapshot,
    // with a strictly advancing cursor and unchanged capacity. This trades extra scan I/O
    // for bounded metadata; MAX_FIXED_WINDOW_ROUNDS also bounds synchronous scan work.
    Iterator<ManifestEntry> entries = fixedScopeIterator(analysis, windows);
    while (entries.hasNext()) {
      ManifestEntry entry = entries.next();
      PaimonFixedBucketFileWindow window =
          windows.get(PaimonAppendUnitKey.lookupView(entry.partition(), entry.bucket()));
      if (window != null) {
        window.add(entry);
      }
    }
    windows.values().forEach(PaimonFixedBucketFileWindow::finish);
    Map<PaimonAppendUnitKey, PaimonFixedBucketFileWindow> proofWindows = new LinkedHashMap<>();
    windows.forEach(
        (unit, window) -> {
          if (window.needsScopeProof()) {
            proofWindows.put(unit, window);
          }
        });
    if (!proofWindows.isEmpty()) {
      // Re-scan only the selected units at the SAME snapshot after bounded selection freezes.
      // Omitted metadata stays streaming; complete windows and proven prefixes need no rescan.
      entries = fixedScopeIterator(analysis, proofWindows);
      while (entries.hasNext()) {
        ManifestEntry entry = entries.next();
        PaimonFixedBucketFileWindow window =
            proofWindows.get(PaimonAppendUnitKey.lookupView(entry.partition(), entry.bucket()));
        if (window != null) {
          window.verifyScopeEntry(entry);
        }
      }
      proofWindows.values().forEach(PaimonFixedBucketFileWindow::finishScopeProof);
    }
  }

  private Iterator<ManifestEntry> fixedScopeIterator(
      PaimonAppendSnapshotAnalysis analysis,
      Map<PaimonAppendUnitKey, PaimonFixedBucketFileWindow> windows) {
    // Fixed rewrite payloads require the exact manifest metadata, including retained stats.
    if (!context.coreOptions().manifestDeleteFileDropStats()
        && coversAllActiveFiles(analysis)
        && analysis.hasCompleteFileMetadata()) {
      return analysis.plannerFiles().stream()
          .map(
              file ->
                  ManifestEntry.create(
                      FileKind.ADD,
                      file.partition(),
                      file.bucket(),
                      file.totalBuckets(),
                      file.file()))
          .iterator();
    }
    Set<BinaryRow> partitions = new HashSet<>();
    windows.keySet().forEach(unit -> partitions.add(unit.partition()));
    // Paimon ac223f47, operation/FileStoreScan.java:54-74 accepts one selected-unit predicate
    // and a fixed Snapshot. This is one logical scope scan, not a full scan per bucket; native
    // manifest reads may still inspect other units and are not claimed as physical I/O pruning.
    fixedScopeScanCount++;
    return table
        .store()
        .newScan()
        .withSnapshot(analysis.snapshot())
        .withKind(ScanMode.ALL)
        .withPartitionFilter(new ArrayList<>(partitions))
        .withTotalAwareBucketFilter(
            (partition, bucket, total) ->
                windows.containsKey(PaimonAppendUnitKey.lookupView(partition, bucket)))
        .readFileIterator();
  }

  private static boolean coversAllActiveFiles(PaimonAppendSnapshotAnalysis analysis) {
    return analysis.canReusePlannerFiles(true)
        && analysis.plannerFiles().size() == analysis.fullSnapshotFileCount();
  }

  int fixedScopeScanCount() {
    return fixedScopeScanCount;
  }

  int lastTargetedDvSkippedRowCount() {
    return lastTargetedDvSkippedRowCount;
  }

  int lastTargetedDvDeserializedEntryCount() {
    return lastTargetedDvDeserializedEntryCount;
  }

  private Iterator<ManifestEntry> addFileIterator(
      Snapshot snapshot,
      @Nullable List<BinaryRow> partitions,
      boolean targetedPlannerScan,
      boolean dropStats) {
    FileStoreScan scan = table.store().newScan().withSnapshot(snapshot).withKind(ScanMode.ALL);
    if (partitions != null) {
      scan.withPartitionFilter(partitions);
    } else if (targetedPlannerScan && partitionFilter != null) {
      scan.withPartitionFilter(plannerPartitionPredicate());
    }
    if (dropStats) {
      scan.dropStats();
    }
    return scan.readFileIterator();
  }

  static final class DeletionMetadataLookup {
    private final Map<BinaryRow, Map<String, DeletionFile>> unawareDeletionFiles;
    private final Map<PaimonAppendUnitKey, List<IndexFileMeta>> bucketedIndexFiles;
    private final Set<BinaryRow> incompletePartitions;
    private final boolean manifestScanFailed;
    private boolean readFailed;

    private DeletionMetadataLookup(
        Map<BinaryRow, Map<String, DeletionFile>> unawareDeletionFiles,
        Map<PaimonAppendUnitKey, List<IndexFileMeta>> bucketedIndexFiles,
        Set<BinaryRow> incompletePartitions,
        boolean manifestScanFailed) {
      this.unawareDeletionFiles = unawareDeletionFiles;
      this.bucketedIndexFiles = bucketedIndexFiles;
      this.incompletePartitions = incompletePartitions;
      this.manifestScanFailed = manifestScanFailed;
      this.readFailed = manifestScanFailed;
    }

    private static DeletionMetadataLookup empty() {
      return new DeletionMetadataLookup(
          Collections.emptyMap(), Collections.emptyMap(), Collections.emptySet(), false);
    }

    static DeletionMetadataLookup load(
        IndexFileHandler indexFileHandler, Snapshot snapshot, BucketMode bucketMode) {
      List<IndexManifestEntry> entries;
      try {
        entries = indexFileHandler.scan(snapshot, DELETION_VECTORS_INDEX);
      } catch (RuntimeException e) {
        LOG.warn(
            "Failed to load Paimon deletion-vector manifest at snapshot [{}] for bucket mode [{}].",
            snapshot.id(),
            bucketMode,
            e);
        return new DeletionMetadataLookup(
            Collections.emptyMap(), Collections.emptyMap(), Collections.emptySet(), true);
      }

      Map<BinaryRow, Map<String, DeletionFile>> unawareDeletionFiles = new HashMap<>();
      Map<PaimonAppendUnitKey, List<IndexFileMeta>> bucketedIndexFiles = new HashMap<>();
      Set<BinaryRow> incompletePartitions = new HashSet<>();
      boolean readFailed = false;
      Map<BinaryRow, Set<String>> resolvedFiles = new HashMap<>();
      PlannerFile.Factory partitions = new PlannerFile.Factory();
      for (int i = 0; i < entries.size(); i++) {
        // Match SnapshotReaderImpl: the last range for a data file wins.
        // Keep bucketed index files in native order for PaimonDeletionVectorCounts.
        IndexManifestEntry entry =
            entries.get(bucketMode == BucketMode.BUCKET_UNAWARE ? entries.size() - 1 - i : i);
        BinaryRow partition = partitions.ownPartition(entry.partition());
        if (bucketMode != BucketMode.BUCKET_UNAWARE) {
          bucketedIndexFiles
              .computeIfAbsent(
                  PaimonAppendUnitKey.ofCanonical(partition, entry.bucket()),
                  ignored -> new ArrayList<>())
              .add(entry.indexFile());
          continue;
        }

        LinkedHashMap<String, DeletionVectorMeta> ranges = entry.indexFile().dvRanges();
        if (ranges == null) {
          incompletePartitions.add(partition);
          continue;
        }
        try {
          String deletionFilePath = null;
          Map<String, DeletionFile> partitionFiles =
              unawareDeletionFiles.computeIfAbsent(partition, ignored -> new HashMap<>());
          Set<String> resolved =
              resolvedFiles.computeIfAbsent(partition, ignored -> new HashSet<>());
          for (DeletionVectorMeta range : ranges.values()) {
            if (range == null || range.dataFileName() == null || range.dataFileName().isEmpty()) {
              incompletePartitions.add(partition);
              continue;
            }
            if (!resolved.add(range.dataFileName())) {
              continue;
            }
            if (invalid(range)) {
              incompletePartitions.add(partition);
              continue;
            }
            if (deletionFilePath == null) {
              deletionFilePath = indexFileHandler.filePath(entry).toString();
            }
            partitionFiles.put(
                range.dataFileName(),
                new DeletionFile(
                    deletionFilePath, range.offset(), range.length(), range.cardinality()));
          }
        } catch (RuntimeException e) {
          readFailed = true;
          incompletePartitions.add(partition);
        }
      }
      DeletionMetadataLookup result =
          new DeletionMetadataLookup(
              unawareDeletionFiles, bucketedIndexFiles, incompletePartitions, false);
      result.readFailed = readFailed;
      return result;
    }

    private static boolean invalid(DeletionVectorMeta range) {
      return range == null
          || range.dataFileName() == null
          || range.dataFileName().isEmpty()
          || range.offset() < 0
          || range.length() <= 0
          || range.cardinality() == null
          || range.cardinality() < 0;
    }

    boolean incomplete(BinaryRow partition) {
      return manifestScanFailed || incompletePartitions.contains(partition);
    }

    @Nullable
    DeletionFile unawareDeletionFile(BinaryRow partition, String dataFileName) {
      Map<String, DeletionFile> partitionFiles = unawareDeletionFiles.get(partition);
      return partitionFiles == null ? null : partitionFiles.get(dataFileName);
    }

    List<IndexFileMeta> bucketedIndexFiles(BinaryRow partition, int bucket) {
      return bucketedIndexFiles.getOrDefault(
          PaimonAppendUnitKey.lookupView(partition, bucket), Collections.emptyList());
    }
  }

  static final class ScanResult {
    private final long snapshotId;
    private final Map<BinaryRow, List<PaimonFileCandidate>> files;
    private final PaimonAppendSnapshotAnalysis analysis;

    private ScanResult(
        long snapshotId,
        Map<BinaryRow, List<PaimonFileCandidate>> files,
        PaimonAppendSnapshotAnalysis analysis) {
      this.snapshotId = snapshotId;
      this.files = files;
      this.analysis = analysis;
    }

    long snapshotId() {
      return snapshotId;
    }

    Map<BinaryRow, List<PaimonFileCandidate>> files() {
      return files;
    }

    PaimonAppendSnapshotAnalysis analysis() {
      return analysis;
    }
  }

  private static final class DeleteLookup {
    @Nullable private final DeletionFile deletionFile;
    @Nullable private final String dvGroupKey;
    @Nullable private final Long healthCount;

    private DeleteLookup(
        @Nullable DeletionFile deletionFile,
        @Nullable String dvGroupKey,
        @Nullable Long healthCount) {
      this.deletionFile = deletionFile;
      this.dvGroupKey = dvGroupKey;
      this.healthCount = healthCount;
    }

    private static DeleteLookup withDeletionFile(
        @Nullable DeletionFile deletionFile, @Nullable Long healthCount) {
      return new DeleteLookup(
          deletionFile, deletionFile == null ? null : deletionFile.path(), healthCount);
    }

    private static DeleteLookup withoutDeletionFile(@Nullable Long healthCount) {
      return new DeleteLookup(null, null, healthCount);
    }

    private static DeleteLookup incomplete() {
      return new DeleteLookup(null, null, null);
    }
  }
}
