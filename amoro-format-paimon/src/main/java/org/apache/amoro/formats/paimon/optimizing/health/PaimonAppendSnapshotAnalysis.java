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

package org.apache.amoro.formats.paimon.optimizing.health;

import org.apache.amoro.formats.paimon.optimizing.PaimonPendingInput;
import org.apache.amoro.formats.paimon.optimizing.plan.PaimonPreparedAppendScope;
import org.apache.amoro.optimizing.FormatTableAnalysis;
import org.apache.amoro.table.health.TableAnalysisKey;
import org.apache.amoro.table.health.TableHealthComponent;
import org.apache.amoro.table.health.TableHealthDetails;
import org.apache.amoro.table.health.TableHealthStructure;
import org.apache.paimon.Snapshot;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.table.source.DeletionFile;

import javax.annotation.Nullable;

import java.lang.ref.SoftReference;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.TreeSet;
import java.util.concurrent.atomic.AtomicReference;

/** Immutable result of one complete scan of a fixed APPEND snapshot. */
public final class PaimonAppendSnapshotAnalysis implements FormatTableAnalysis {

  private final TableAnalysisKey key;
  private final PaimonPendingInput pendingInput;
  private final TableHealthDetails healthDetails;
  private final List<PlannerFile> plannerFiles;
  private final boolean plannerFactsAvailable;
  private final boolean plannerFilesTruncated;
  private final boolean plannerFilesUnfiltered;
  @Nullable private final Snapshot snapshot;
  private final long fullSnapshotFileCount;
  private final int fullSnapshotScanCount;
  // Softly retain the one-shot prepared scope so immediate refresh->plan handoffs skip a second
  // manifest scan while prolonged PENDING queue backlogs release DataFileMeta/SimpleStats before
  // heap exhaustion.
  private final AtomicReference<SoftReference<PaimonPreparedAppendScope>> preparedDemandScope;

  private PaimonAppendSnapshotAnalysis(
      TableAnalysisKey key,
      PaimonPendingInput pendingInput,
      TableHealthDetails healthDetails,
      List<PlannerFile> plannerFiles,
      boolean plannerFactsAvailable,
      boolean plannerFilesTruncated,
      @Nullable Snapshot snapshot,
      long fullSnapshotFileCount,
      int fullSnapshotScanCount) {
    this(
        key,
        pendingInput,
        healthDetails,
        plannerFiles,
        plannerFactsAvailable,
        plannerFilesTruncated,
        false,
        snapshot,
        fullSnapshotFileCount,
        fullSnapshotScanCount);
  }

  private PaimonAppendSnapshotAnalysis(
      TableAnalysisKey key,
      PaimonPendingInput pendingInput,
      TableHealthDetails healthDetails,
      List<PlannerFile> plannerFiles,
      boolean plannerFactsAvailable,
      boolean plannerFilesTruncated,
      boolean plannerFilesUnfiltered,
      @Nullable Snapshot snapshot,
      long fullSnapshotFileCount,
      int fullSnapshotScanCount) {
    this.key = Objects.requireNonNull(key, "Analysis key must not be null");
    this.pendingInput = Objects.requireNonNull(pendingInput, "Pending input must not be null");
    this.healthDetails = Objects.requireNonNull(healthDetails, "Health details must not be null");
    this.plannerFiles = Collections.unmodifiableList(new ArrayList<>(plannerFiles));
    this.plannerFactsAvailable = plannerFactsAvailable;
    this.plannerFilesTruncated = plannerFilesTruncated;
    this.plannerFilesUnfiltered = plannerFilesUnfiltered;
    this.snapshot = snapshot;
    this.fullSnapshotFileCount = fullSnapshotFileCount;
    this.fullSnapshotScanCount = fullSnapshotScanCount;
    this.preparedDemandScope = new AtomicReference<>();
  }

  private PaimonAppendSnapshotAnalysis(
      PaimonAppendSnapshotAnalysis source,
      TableHealthDetails healthDetails,
      boolean plannerFilesTruncated,
      AtomicReference<SoftReference<PaimonPreparedAppendScope>> preparedDemandScope) {
    this.key = source.key;
    this.pendingInput = source.pendingInput;
    this.healthDetails = healthDetails;
    // The source already owns a defensive, unmodifiable snapshot of the file references.
    this.plannerFiles = source.plannerFiles;
    this.plannerFactsAvailable = source.plannerFactsAvailable;
    this.plannerFilesUnfiltered = source.plannerFilesUnfiltered;
    this.plannerFilesTruncated = plannerFilesTruncated;
    this.snapshot = source.snapshot;
    this.fullSnapshotFileCount = source.fullSnapshotFileCount;
    this.fullSnapshotScanCount = source.fullSnapshotScanCount;
    this.preparedDemandScope = preparedDemandScope;
  }

  /** Historical diagnostics must not retain a snapshot or files for planner reuse. */
  public PaimonAppendSnapshotAnalysis withoutPlannerFacts() {
    return new PaimonAppendSnapshotAnalysis(
        key,
        pendingInput,
        healthDetails,
        Collections.emptyList(),
        false,
        false,
        null,
        fullSnapshotFileCount,
        fullSnapshotScanCount);
  }

  public PaimonAppendSnapshotAnalysis withStructure(TableHealthStructure structure) {
    return new PaimonAppendSnapshotAnalysis(
        this,
        healthDetails.withStructure(structure),
        plannerFilesTruncated,
        this.preparedDemandScope);
  }

  public PaimonAppendSnapshotAnalysis withPlannerFilesTruncated(boolean truncated) {
    return new PaimonAppendSnapshotAnalysis(
        this,
        healthDetails,
        truncated,
        truncated == plannerFilesTruncated ? this.preparedDemandScope : new AtomicReference<>());
  }

  /** Create facts without a partition-coverage guarantee; cross-call reuse requires one. */
  public static PaimonAppendSnapshotAnalysis create(
      PaimonHealthEvaluationContext context,
      PaimonAppendHealthEvaluator.Result result,
      PaimonAppendHealthEvaluator.Result structuralResult,
      ScanTotals totals,
      List<PlannerFile> plannerFiles,
      boolean plannerFactsAvailable,
      @Nullable Snapshot snapshot,
      int fullSnapshotScanCount) {
    return createForScan(
        context,
        result,
        structuralResult,
        totals,
        plannerFiles,
        plannerFactsAvailable,
        false,
        snapshot,
        fullSnapshotScanCount);
  }

  /**
   * Create an analysis after exhausting the fixed-snapshot iterator. The coverage flag describes
   * candidate collection, not the health scan, which always covers the entire snapshot.
   */
  public static PaimonAppendSnapshotAnalysis createForScan(
      PaimonHealthEvaluationContext context,
      PaimonAppendHealthEvaluator.Result result,
      PaimonAppendHealthEvaluator.Result structuralResult,
      ScanTotals totals,
      List<PlannerFile> plannerFiles,
      boolean plannerFactsAvailable,
      boolean plannerFilesUnfiltered,
      @Nullable Snapshot snapshot,
      int fullSnapshotScanCount) {
    Objects.requireNonNull(context, "Health context must not be null");
    Objects.requireNonNull(result, "Health result must not be null");
    Objects.requireNonNull(totals, "Scan totals must not be null");

    PaimonPendingInput pendingInput =
        new PaimonPendingInput(
            safeInt(totals.totalFileCount),
            totals.totalFileSize,
            totals.totalRecordCount,
            safeInt(totals.smallFileCount),
            totals.smallFileSize,
            safeInt(totals.partitionCount),
            safeInt(totals.fileWithDeleteCount),
            totals.deleteRecordCount,
            result.healthScore());
    return new PaimonAppendSnapshotAnalysis(
        context.key(),
        pendingInput,
        details(context, result, structuralResult, totals),
        plannerFiles,
        plannerFactsAvailable,
        false,
        plannerFilesUnfiltered,
        snapshot,
        totals.totalFileCount,
        fullSnapshotScanCount);
  }

  /** Create a bounded invalid result when no safe snapshot scan can be performed. */
  public static PaimonAppendSnapshotAnalysis invalid(
      PaimonHealthEvaluationContext context, String reasonCode) {
    PaimonPendingInput pendingInput = new PaimonPendingInput();
    return new PaimonAppendSnapshotAnalysis(
        context.key(),
        pendingInput,
        details(context, null, null, new ScanTotals(), Collections.singletonList(reasonCode)),
        Collections.emptyList(),
        false,
        false,
        context.snapshot().orElse(null),
        -1L,
        0);
  }

  private static TableHealthDetails details(
      PaimonHealthEvaluationContext context,
      @Nullable PaimonAppendHealthEvaluator.Result result,
      @Nullable PaimonAppendHealthEvaluator.Result structuralResult,
      ScanTotals totals) {
    return details(
        context,
        result,
        structuralResult,
        totals,
        result == null ? Collections.emptyList() : result.reasonCodes());
  }

  private static TableHealthDetails details(
      PaimonHealthEvaluationContext context,
      @Nullable PaimonAppendHealthEvaluator.Result result,
      @Nullable PaimonAppendHealthEvaluator.Result structuralResult,
      ScanTotals totals,
      List<String> reasonCodes) {
    int fileScore = structuralResult == null ? -1 : structuralResult.fileScore();
    int deleteScore = result == null ? -1 : result.deleteScore();
    List<TableHealthComponent> components =
        Arrays.asList(
            component("FILE_ORGANIZATION", fileScore, null, "MIN"),
            component("MATERIALIZED_DELETE", deleteScore, null, "MIN"),
            component("SNAPSHOT_ACTIVITY", -1, null, "CONTEXT"));

    boolean structuralFactsAvailable = structuralResult != null;
    LinkedHashMap<String, String> metrics = new LinkedHashMap<>();
    metrics.put("bucketMode", context.bucketMode().name());
    metrics.put(
        "activePartitionCount", structuralFactsAvailable ? number(totals.partitionCount) : "N/A");
    metrics.put("effectiveUnitCount", structuralFactsAvailable ? number(totals.unitCount) : "N/A");
    metrics.put("totalFileCount", structuralFactsAvailable ? number(totals.totalFileCount) : "N/A");
    metrics.put("totalFileSize", structuralFactsAvailable ? number(totals.totalFileSize) : "N/A");
    metrics.put(
        "averageFileSize",
        structuralFactsAvailable
            ? number(totals.totalFileCount == 0 ? 0 : totals.totalFileSize / totals.totalFileCount)
            : "N/A");
    metrics.put("targetFileSize", positive(context.targetFileSize()));
    metrics.put("smallFileBoundary", nonNegative(context.smallFileBoundary()));
    metrics.put("smallFileCount", structuralFactsAvailable ? number(totals.smallFileCount) : "N/A");
    metrics.put("smallFileSize", structuralFactsAvailable ? number(totals.smallFileSize) : "N/A");
    metrics.put(
        "undersizedFileCount",
        structuralFactsAvailable ? number(totals.undersizedFileCount) : "N/A");
    metrics.put(
        "undersizedFileSize", structuralFactsAvailable ? number(totals.undersizedFileSize) : "N/A");
    metrics.put(
        "reducibleFileCount",
        structuralResult == null ? "N/A" : number(structuralResult.reducibleFileCount()));
    metrics.put(
        "expectedOutputFileCount",
        structuralResult == null ? "N/A" : number(structuralResult.expectedOutputFileCount()));
    metrics.put(
        "totalRecordCount", structuralFactsAvailable ? number(totals.totalRecordCount) : "N/A");
    metrics.put(
        "deleteRecordCount",
        structuralFactsAvailable && totals.deleteMetadataComplete
            ? number(totals.deleteRecordCount)
            : "N/A");
    metrics.put(
        "latestSnapshotTimeMillis",
        context.snapshotTimeMillis() > 0 ? number(context.snapshotTimeMillis()) : "N/A");
    metrics.put(
        "baselineSnapshotId", positive(context.key().getSuccessfulOptimizationBaselineId()));
    metrics.put(
        "baselineSnapshotTimeMillis",
        positive(context.key().getSuccessfulOptimizationBaselineTimeMillis()));
    metrics.put("timeThresholdMillis", "N/A");
    if (result != null && result.activity() != null) {
      metrics.put("newSnapshotCount", available(result.activity().newSnapshotCount()));
      metrics.put("snapshotTimeDistanceMillis", "N/A");
      metrics.put(
          "snapshotPressure",
          result.activity().baselineAvailable()
              ? Double.toString(result.activity().snapshotPressure())
              : "N/A");
      metrics.put("timePressure", "N/A");
      metrics.put(
          "activityPressure",
          result.activity().baselineAvailable()
              ? Double.toString(result.activity().activityPressure())
              : "N/A");
    } else {
      metrics.put("newSnapshotCount", "N/A");
      metrics.put("snapshotTimeDistanceMillis", "N/A");
      metrics.put("snapshotPressure", "N/A");
      metrics.put("timePressure", "N/A");
      metrics.put("activityPressure", "N/A");
    }

    TableAnalysisKey key = context.key();
    return new TableHealthDetails(
        context.formulaVersion(),
        nullableId(key.getSnapshotId()),
        null,
        nullableId(key.getSchemaId()),
        context.scoringConfigFingerprint(),
        key.encoded(),
        components,
        metrics,
        new ArrayList<>(new TreeSet<>(reasonCodes)));
  }

  private static TableHealthComponent component(
      String code, int score, @Nullable Integer weight, String combination) {
    return new TableHealthComponent(code, score, weight, combination, Collections.emptyMap());
  }

  private static Long nullableId(long id) {
    return id < 0 ? null : id;
  }

  private static String number(long value) {
    return Long.toString(value);
  }

  private static String available(long value) {
    return value < 0 ? "N/A" : number(value);
  }

  private static String positive(long value) {
    return value <= 0 ? "N/A" : number(value);
  }

  private static String nonNegative(long value) {
    return value < 0 ? "N/A" : number(value);
  }

  static int safeInt(long value) {
    if (value < 0) {
      throw new IllegalArgumentException("Paimon pending count must not be negative");
    }
    return value > Integer.MAX_VALUE ? Integer.MAX_VALUE : (int) value;
  }

  @Override
  public TableAnalysisKey key() {
    return key;
  }

  @Override
  public PaimonPendingInput pendingInput() {
    return pendingInput;
  }

  @Override
  public TableHealthDetails healthDetails() {
    return healthDetails;
  }

  public List<PlannerFile> plannerFiles() {
    return plannerFiles;
  }

  /** Only the fixed-bucket exact-window shortcut requires every fact to carry native metadata. */
  public boolean hasCompleteFileMetadata() {
    return plannerFiles.stream().allMatch(fact -> fact.file() != null);
  }

  public void offerPreparedScope(@Nullable PaimonPreparedAppendScope scope) {
    if (plannerFactsAvailable && snapshot != null) {
      preparedDemandScope.set(scope == null ? null : new SoftReference<>(scope));
    }
  }

  @Nullable
  public PaimonPreparedAppendScope consumePreparedScope() {
    SoftReference<PaimonPreparedAppendScope> ref = preparedDemandScope.getAndSet(null);
    return ref == null ? null : ref.get();
  }

  public boolean plannerFactsAvailable() {
    return plannerFactsAvailable;
  }

  /**
   * Whether these facts cover a subsequent planner's partition selection. Filtered or unknown
   * sources require a new scan; truncating before applying a new filter is not equivalent to
   * filtering before the file-count limit. No mutable native predicate is retained here.
   */
  public boolean canReusePlannerFiles(boolean partitionFiltered) {
    return plannerFactsAvailable
        && plannerFilesUnfiltered
        && (!partitionFiltered || !plannerFilesTruncated);
  }

  /** Candidate truncation is not a failed or partial health scan. */
  public boolean plannerFilesTruncated() {
    return plannerFilesTruncated;
  }

  @Nullable
  public Snapshot snapshot() {
    return snapshot;
  }

  public long fullSnapshotFileCount() {
    return fullSnapshotFileCount;
  }

  public int fullSnapshotScanCount() {
    return fullSnapshotScanCount;
  }

  /** Primitive full-snapshot aggregates retained independently from formula validity. */
  public static final class ScanTotals {
    private long totalFileCount;
    private long totalFileSize;
    private long totalRecordCount;
    private long smallFileCount;
    private long smallFileSize;
    private long undersizedFileCount;
    private long undersizedFileSize;
    private long partitionCount;
    private long unitCount;
    private long fileWithDeleteCount;
    private long deleteRecordCount;
    private boolean deleteMetadataComplete = true;

    public void addFile(
        DataFileMeta file,
        long smallFileBoundary,
        long targetFileSize,
        @Nullable Long deleteCount) {
      if (file.fileSize() < 0 || file.rowCount() < 0) {
        throw new IllegalArgumentException("Paimon data file contains negative structural facts");
      }
      totalFileCount = Math.addExact(totalFileCount, 1L);
      totalFileSize = Math.addExact(totalFileSize, file.fileSize());
      totalRecordCount = Math.addExact(totalRecordCount, file.rowCount());
      if (file.fileSize() < smallFileBoundary) {
        smallFileCount = Math.addExact(smallFileCount, 1L);
        smallFileSize = Math.addExact(smallFileSize, file.fileSize());
      } else if (file.fileSize() < targetFileSize) {
        undersizedFileCount = Math.addExact(undersizedFileCount, 1L);
        undersizedFileSize = Math.addExact(undersizedFileSize, file.fileSize());
      }
      if (deleteCount == null || deleteCount < 0 || deleteCount > file.rowCount()) {
        deleteMetadataComplete = false;
      } else if (deleteCount > 0) {
        fileWithDeleteCount = Math.addExact(fileWithDeleteCount, 1L);
        deleteRecordCount = Math.addExact(deleteRecordCount, deleteCount);
      }
    }

    boolean deleteMetadataComplete() {
      return deleteMetadataComplete;
    }

    long deleteRecordCount() {
      return deleteRecordCount;
    }

    public void setPartitionCount(long partitionCount) {
      requireNonNegative(partitionCount, "Partition count");
      this.partitionCount = partitionCount;
    }

    public void setUnitCount(long unitCount) {
      requireNonNegative(unitCount, "Unit count");
      this.unitCount = unitCount;
    }

    private static void requireNonNegative(long value, String name) {
      if (value < 0) {
        throw new IllegalArgumentException(name + " must not be negative");
      }
    }
  }

  /** Bounded immutable file fact used to reconstruct the existing planner candidate. */
  public static final class PlannerFile {
    private final BinaryRow partition;
    private final int bucket;
    private final int totalBuckets;
    private final int level;
    @Nullable private final DataFileMeta file;
    private final String fileName;
    @Nullable private final String externalPath;
    private final List<String> extraFiles;
    private final int embeddedIndexLength;
    private final int embeddedIndexHash;
    private final long fileSize;
    private final long rowCount;
    @Nullable private final Long deleteRowCount;
    private final long creationTimeEpochMillis;
    @Nullable private final DeletionFile deletionFile;
    @Nullable private final String dvGroupKey;

    /** One factory owns all deduplicated partition copies for one scan. */
    public static final class Factory {
      private final Map<BinaryRow, BinaryRow> partitions = new HashMap<>();

      /** Returns a scan-owned immutable row that internal callers must treat as read-only. */
      public BinaryRow ownPartition(BinaryRow partition) {
        BinaryRow existing = partitions.get(partition);
        if (existing != null) {
          return existing;
        }
        BinaryRow owned = partition.copy();
        partitions.put(owned, owned);
        return owned;
      }

      public int partitionCount() {
        return partitions.size();
      }

      public PlannerFile create(
          BinaryRow partition,
          int bucket,
          int totalBuckets,
          DataFileMeta file,
          @Nullable DeletionFile deletionFile,
          @Nullable String dvGroupKey) {
        return create(partition, bucket, totalBuckets, file, deletionFile, dvGroupKey, true);
      }

      public PlannerFile create(
          BinaryRow partition,
          int bucket,
          int totalBuckets,
          DataFileMeta file,
          @Nullable DeletionFile deletionFile,
          @Nullable String dvGroupKey,
          boolean keepMetadata) {
        Objects.requireNonNull(file, "Data file must not be null");
        java.util.Optional<Long> deleteRows = file.deleteRowCount();
        byte[] embeddedIndex = file.embeddedIndex();
        return new PlannerFile(
            ownPartition(partition),
            bucket,
            totalBuckets,
            file.level(),
            keepMetadata ? file : null,
            file.fileName(),
            file.externalPath().orElse(null),
            immutableExtraFiles(file.extraFiles()),
            embeddedIndex == null ? -1 : embeddedIndex.length,
            embeddedIndex == null ? 0 : Arrays.hashCode(embeddedIndex),
            file.fileSize(),
            file.rowCount(),
            deleteRows == null ? null : deleteRows.orElse(null),
            file.creationTimeEpochMillis(),
            deletionFile,
            dvGroupKey);
      }
    }

    private static List<String> immutableExtraFiles(@Nullable List<String> extraFiles) {
      if (extraFiles == null || extraFiles.isEmpty()) {
        return Collections.emptyList();
      }
      return Collections.unmodifiableList(new ArrayList<>(extraFiles));
    }

    private PlannerFile(
        BinaryRow partition,
        int bucket,
        int totalBuckets,
        int level,
        @Nullable DataFileMeta file,
        @Nullable String fileName,
        @Nullable String externalPath,
        List<String> extraFiles,
        int embeddedIndexLength,
        int embeddedIndexHash,
        long fileSize,
        long rowCount,
        @Nullable Long deleteRowCount,
        long creationTimeEpochMillis,
        @Nullable DeletionFile deletionFile,
        @Nullable String dvGroupKey) {
      this.partition = partition;
      this.bucket = bucket;
      this.totalBuckets = totalBuckets;
      this.level = level;
      this.file = file;
      this.fileName =
          file == null
              ? Objects.requireNonNull(fileName, "fileName")
              : (fileName == null ? "" : fileName);
      this.externalPath = externalPath;
      this.extraFiles = extraFiles;
      this.embeddedIndexLength = embeddedIndexLength;
      this.embeddedIndexHash = embeddedIndexHash;
      this.fileSize = fileSize;
      this.rowCount = rowCount;
      this.deleteRowCount = deleteRowCount;
      this.creationTimeEpochMillis = creationTimeEpochMillis;
      this.deletionFile = deletionFile;
      this.dvGroupKey = dvGroupKey;
    }

    public PlannerFile(
        BinaryRow partition,
        DataFileMeta file,
        @Nullable DeletionFile deletionFile,
        @Nullable String dvGroupKey) {
      this(partition, 0, -1, file, deletionFile, dvGroupKey);
    }

    public PlannerFile(
        BinaryRow partition,
        int bucket,
        int totalBuckets,
        DataFileMeta file,
        @Nullable DeletionFile deletionFile,
        @Nullable String dvGroupKey) {
      this(
          partition.copy(),
          bucket,
          totalBuckets,
          Objects.requireNonNull(file, "Data file must not be null").level(),
          file,
          file.fileName(),
          file.externalPath().orElse(null),
          immutableExtraFiles(file.extraFiles()),
          file.embeddedIndex() == null ? -1 : file.embeddedIndex().length,
          file.embeddedIndex() == null ? 0 : Arrays.hashCode(file.embeddedIndex()),
          file.fileSize(),
          file.rowCount(),
          file.deleteRowCount() == null ? null : file.deleteRowCount().orElse(null),
          file.creationTimeEpochMillis(),
          deletionFile,
          dvGroupKey);
    }

    public PlannerFile toScalarFact() {
      return file == null
          ? this
          : new PlannerFile(
              partition,
              bucket,
              totalBuckets,
              level,
              null,
              fileName,
              externalPath,
              extraFiles,
              embeddedIndexLength,
              embeddedIndexHash,
              fileSize,
              rowCount,
              deleteRowCount,
              creationTimeEpochMillis,
              deletionFile,
              dvGroupKey);
    }

    public BinaryRow partition() {
      return partition.copy();
    }

    /** Internal read-only view of the immutable partition row owned by this fact. */
    public BinaryRow partitionView() {
      return partition;
    }

    public int bucket() {
      return bucket;
    }

    public int totalBuckets() {
      return totalBuckets;
    }

    public int level() {
      return level;
    }

    @Nullable
    public DataFileMeta file() {
      return file;
    }

    public String fileName() {
      return fileName;
    }

    @Nullable
    public String externalPath() {
      return externalPath;
    }

    public List<String> extraFiles() {
      return extraFiles;
    }

    public int embeddedIndexLength() {
      return embeddedIndexLength;
    }

    public int embeddedIndexHash() {
      return embeddedIndexHash;
    }

    public long fileSize() {
      return fileSize;
    }

    public long rowCount() {
      return rowCount;
    }

    @Nullable
    public Long deleteRowCount() {
      return deleteRowCount;
    }

    public long creationTimeEpochMillis() {
      return creationTimeEpochMillis;
    }

    public DeletionFile deletionFile() {
      return deletionFile;
    }

    public String dvGroupKey() {
      return dvGroupKey;
    }
  }
}
