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

import org.apache.amoro.formats.paimon.optimizing.primary.PaimonPrimaryKeySnapshotWork.MutableBucket;
import org.apache.amoro.formats.paimon.optimizing.primary.PartitionInternPool.BucketKey;
import org.apache.amoro.formats.paimon.optimizing.primary.PartitionInternPool.PartitionIdentity;
import org.apache.paimon.Snapshot;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.InternalArray;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.manifest.FileEntry;
import org.apache.paimon.manifest.FileKind;
import org.apache.paimon.manifest.ManifestEntry;
import org.apache.paimon.manifest.ManifestFileMeta;
import org.apache.paimon.manifest.PartitionEntry;
import org.apache.paimon.operation.FileStoreScan;
import org.apache.paimon.operation.ManifestsReader;
import org.apache.paimon.partition.PartitionPredicate;
import org.apache.paimon.stats.SimpleStats;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.source.ScanMode;
import org.apache.paimon.table.source.snapshot.SnapshotReader;
import org.apache.paimon.table.source.snapshot.SnapshotReaderImpl;
import org.apache.paimon.types.RowType;

import javax.annotation.Nullable;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Adaptive fixed-snapshot bucket scanner for primary-key tables.
 *
 * <p>Uses {@link ManifestsReader#read(Snapshot, ScanMode)} ({@code filteredManifests}) to estimate
 * manifest entry count and cross-partition overlap with zero manifest-file I/O:
 *
 * <ul>
 *   <li>Unpartitioned tables, {@code sum(numAddedFiles + numDeletedFiles) <=
 *       manifestEntryThreshold} (default {@code 200,000}), or snapshots whose manifests heavily
 *       overlap across partition batches execute strictly one sequential pass over {@code
 *       filteredManifests} via {@link FileStoreScan#readFileIterator(List)} without re-reading
 *       {@code manifest-list}. When {@code numDeletedFiles == 0} across all manifests, {@code ADD}
 *       entries append directly to {@link MutableBucket} without per-file merge maps; when {@code
 *       DELETE} entries exist, {@code ADD}/{@code DELETE} entries merge chronologically while
 *       preserving {@code DELETE} creation-time watermarks (matching {@link PartitionEntry}).
 *   <li>Partitioned tables exceeding the threshold with prunable manifest partition stats sort
 *       active {@link PartitionEntry}s by unsigned serialized partition bytes and scan in {@code <=
 *       maxBatchActiveFiles} (default {@code 50,000}) batches so peak retained {@link DataFileMeta}
 *       count stays bounded while bucket order and health scores remain 100% identical to
 *       single-pass scanning.
 * </ul>
 *
 * <p>Paimon 1.4.2 sources:
 *
 * <ul>
 *   <li><a
 *       href="https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/operation/AbstractFileStoreScan.java#L238-L265">AbstractFileStoreScan.java#L238-L265</a>
 *   <li><a
 *       href="https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/operation/AbstractFileStoreScan.java#L365-L435">AbstractFileStoreScan.java#L365-L435</a>
 *   <li><a
 *       href="https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/manifest/FileEntry.java#L92-L135">FileEntry.java#L92-L135</a>
 *   <li><a
 *       href="https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/manifest/PartitionEntry.java#L85-L129">PartitionEntry.java#L85-L129</a>
 * </ul>
 */
final class PaimonPrimaryKeyBucketScanner {

  static final long DEFAULT_MANIFEST_ENTRY_THRESHOLD = 200_000L;
  static final long DEFAULT_MAX_BATCH_ACTIVE_FILES = 50_000L;
  static final double DEFAULT_MAX_BATCH_MANIFEST_READ_AMPLIFICATION = 2.0D;
  private static final int MAX_OVERLAP_SAMPLE_ENDPOINTS = 64;

  private PaimonPrimaryKeyBucketScanner() {}

  interface BatchConsumer {
    void acceptBatch(List<MutableBucket> orderedBuckets, Set<BinaryRow> snapshotActivePartitions);
  }

  static final class ScanConfig {
    static final ScanConfig DEFAULT =
        new ScanConfig(
            DEFAULT_MANIFEST_ENTRY_THRESHOLD,
            DEFAULT_MAX_BATCH_ACTIVE_FILES,
            DEFAULT_MAX_BATCH_MANIFEST_READ_AMPLIFICATION);

    final long manifestEntryThreshold;
    final long maxBatchActiveFiles;
    final double maxBatchManifestReadAmplification;

    ScanConfig(long manifestEntryThreshold, long maxBatchActiveFiles) {
      this(
          manifestEntryThreshold,
          maxBatchActiveFiles,
          DEFAULT_MAX_BATCH_MANIFEST_READ_AMPLIFICATION);
    }

    ScanConfig(
        long manifestEntryThreshold,
        long maxBatchActiveFiles,
        double maxBatchManifestReadAmplification) {
      if (manifestEntryThreshold < 0
          || maxBatchActiveFiles < 1
          || Double.isNaN(maxBatchManifestReadAmplification)
          || maxBatchManifestReadAmplification < 1.0D) {
        throw new IllegalArgumentException(
            "Invalid primary-key scan config: threshold="
                + manifestEntryThreshold
                + ", maxBatchActiveFiles="
                + maxBatchActiveFiles
                + ", maxBatchManifestReadAmplification="
                + maxBatchManifestReadAmplification);
      }
      this.manifestEntryThreshold = manifestEntryThreshold;
      this.maxBatchActiveFiles = maxBatchActiveFiles;
      this.maxBatchManifestReadAmplification = maxBatchManifestReadAmplification;
    }
  }

  static final class ScanOutcome {
    final int activePartitionCount;
    @Nullable final Map<ByteBuffer, Long> partitionWatermarks;
    final int scanPassCount;
    final boolean usedDeleteMergeIndex;

    private ScanOutcome(
        int activePartitionCount,
        @Nullable Map<ByteBuffer, Long> partitionWatermarks,
        int scanPassCount,
        boolean usedDeleteMergeIndex) {
      this.activePartitionCount = activePartitionCount;
      this.partitionWatermarks = partitionWatermarks;
      this.scanPassCount = scanPassCount;
      this.usedDeleteMergeIndex = usedDeleteMergeIndex;
    }
  }

  static ScanOutcome scanBuckets(
      FileStoreTable table, Snapshot snapshot, ScanConfig config, BatchConsumer consumer) {
    SnapshotReader reader = table.newSnapshotReader().withSnapshot(snapshot);
    ManifestsReader manifestsReader = reader.manifestsReader();
    if (manifestsReader == null) {
      // Supports unit tests that inject mocked SnapshotReader instances without ManifestsReader.
      reader.dropStats();
      PartitionInternPool pool = new PartitionInternPool();
      Map<BucketKey, MutableBucket> buckets = new LinkedHashMap<>();
      Iterator<ManifestEntry> entries = reader.readFileIterator();
      while (entries.hasNext()) {
        ManifestEntry entry = entries.next();
        if (entry.kind() != FileKind.ADD) {
          continue;
        }
        pool.bucket(buckets, entry.partition(), entry.bucket(), MutableBucket::new)
            .add(entry.file());
      }
      List<MutableBucket> ordered = sortBuckets(buckets);
      buckets.clear();
      consumer.acceptBatch(ordered, pool.partitions());
      return new ScanOutcome(pool.partitions().size(), null, 1, false);
    }

    List<ManifestFileMeta> filteredManifests =
        manifestsReader.read(snapshot, ScanMode.ALL).filteredManifests;
    long estimatedEntries = 0L;
    long totalAddedFiles = 0L;
    long totalDeletedFiles = 0L;
    boolean hasDeletedEntries = false;
    for (ManifestFileMeta manifest : filteredManifests) {
      long added = Math.max(0L, manifest.numAddedFiles());
      long deleted = Math.max(0L, manifest.numDeletedFiles());
      totalAddedFiles = saturatedAdd(totalAddedFiles, added);
      totalDeletedFiles = saturatedAdd(totalDeletedFiles, deleted);
      estimatedEntries = saturatedAdd(estimatedEntries, saturatedAdd(added, deleted));
      if (deleted > 0L) {
        hasDeletedEntries = true;
      }
    }

    boolean partitioned = !table.partitionKeys().isEmpty();
    if (reader.getClass() != SnapshotReaderImpl.class && !hasDeletedEntries) {
      return scanViaSnapshotReader(reader, partitioned, consumer);
    }
    long estimatedActiveFiles = Math.max(0L, totalAddedFiles - totalDeletedFiles);
    if (!partitioned
        || estimatedEntries <= config.manifestEntryThreshold
        || !shouldAttemptPartitionBatching(
            table, filteredManifests, estimatedActiveFiles, config)) {
      return scanSinglePass(
          table, snapshot, filteredManifests, partitioned, hasDeletedEntries, consumer);
    }
    return scanPartitionBatches(
        table, snapshot, filteredManifests, hasDeletedEntries, config, consumer);
  }

  /**
   * Zero-I/O overlap pre-check using {@link ManifestFileMeta#partitionStats()} before issuing
   * {@code readPartitionEntries()}. When most manifests span wide, overlapping partition ranges,
   * Paimon's min/max manifest pruning cannot isolate partition batches and batching would amplify
   * physical manifest opens across every batch.
   */
  private static boolean shouldAttemptPartitionBatching(
      FileStoreTable table,
      List<ManifestFileMeta> filteredManifests,
      long estimatedActiveFiles,
      ScanConfig config) {
    if (filteredManifests.isEmpty() || estimatedActiveFiles <= config.maxBatchActiveFiles) {
      return false;
    }
    long estimatedBatches = (estimatedActiveFiles - 1L) / config.maxBatchActiveFiles + 1L;
    if (estimatedBatches <= 1L) {
      return false;
    }
    RowType partitionType = table.schema().logicalPartitionType();
    int fieldCount = partitionType.getFieldCount();
    if (fieldCount == 0) {
      return false;
    }

    Set<BinaryRow> distinctEndpoints = new LinkedHashSet<>();
    for (ManifestFileMeta manifest : filteredManifests) {
      if (saturatedAdd(manifest.numAddedFiles(), manifest.numDeletedFiles()) <= 0L) {
        continue;
      }
      SimpleStats stats = manifest.partitionStats();
      if (stats == null) {
        continue;
      }
      BinaryRow min = stats.minValues();
      BinaryRow max = stats.maxValues();
      if (min != null && min.getFieldCount() == fieldCount) {
        distinctEndpoints.add(min.copy());
      }
      if (max != null && max.getFieldCount() == fieldCount) {
        distinctEndpoints.add(max.copy());
      }
    }

    List<PartitionPredicate> endpointPredicates =
        sampleEndpointPredicates(partitionType, distinctEndpoints);
    double readBudget =
        nativeManifestReadBytes(filteredManifests) * config.maxBatchManifestReadAmplification;
    double estimatedReadBytes = partitionPrepassBytes(filteredManifests);
    for (ManifestFileMeta manifest : filteredManifests) {
      if (estimatedReadBytes > readBudget) {
        return false;
      }
      long entryCount = saturatedAdd(manifest.numAddedFiles(), manifest.numDeletedFiles());
      if (entryCount <= 0L) {
        continue;
      }
      if (isSinglePartitionManifest(manifest, entryCount, fieldCount)) {
        estimatedReadBytes += nativeManifestReadBytes(manifest);
        continue;
      }
      SimpleStats stats = manifest.partitionStats();
      if (stats == null
          || endpointPredicates.size() <= 1
          || stats.minValues() == null
          || stats.maxValues() == null
          || stats.minValues().getFieldCount() != fieldCount
          || stats.maxValues().getFieldCount() != fieldCount) {
        estimatedReadBytes += estimatedBatches * nativeManifestReadBytes(manifest);
        continue;
      }
      int matched = 0;
      for (PartitionPredicate predicate : endpointPredicates) {
        if (predicate.test(entryCount, stats.minValues(), stats.maxValues(), stats.nullCounts())) {
          matched++;
        }
      }
      double coverage = (double) matched / endpointPredicates.size();
      estimatedReadBytes +=
          Math.max(1.0D, estimatedBatches * coverage) * nativeManifestReadBytes(manifest);
    }
    return estimatedReadBytes <= readBudget;
  }

  private static double partitionPrepassBytes(List<ManifestFileMeta> manifests) {
    // Paimon 1.4.2 readPartitionEntries reads each manifest once before any batch.
    // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/operation/AbstractFileStoreScan.java#L365-L374
    return manifests.stream().mapToDouble(manifest -> Math.max(1L, manifest.fileSize())).sum();
  }

  private static double nativeManifestReadBytes(List<ManifestFileMeta> manifests) {
    return manifests.stream()
        .mapToDouble(PaimonPrimaryKeyBucketScanner::nativeManifestReadBytes)
        .sum();
  }

  private static double nativeManifestReadBytes(ManifestFileMeta manifest) {
    // Native ALL scans open a mixed manifest in both the DELETE and ADD passes.
    // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/operation/AbstractFileStoreScan.java#L408-L429
    // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/manifest/FileEntry.java#L248-L255
    int passes = (manifest.numAddedFiles() > 0 ? 1 : 0) + (manifest.numDeletedFiles() > 0 ? 1 : 0);
    return (double) Math.max(1L, manifest.fileSize()) * passes;
  }

  private static List<PartitionPredicate> sampleEndpointPredicates(
      RowType partitionType, Set<BinaryRow> distinctEndpoints) {
    if (distinctEndpoints.isEmpty()) {
      return Collections.emptyList();
    }
    List<BinaryRow> endpoints = new ArrayList<>(distinctEndpoints);
    int sampleCount = Math.min(MAX_OVERLAP_SAMPLE_ENDPOINTS, endpoints.size());
    List<PartitionPredicate> predicates = new ArrayList<>(sampleCount);
    if (endpoints.size() <= MAX_OVERLAP_SAMPLE_ENDPOINTS) {
      for (BinaryRow endpoint : endpoints) {
        PartitionPredicate predicate =
            PartitionPredicate.fromMultiple(partitionType, Collections.singleton(endpoint));
        if (predicate != null) {
          predicates.add(predicate);
        }
      }
      return predicates;
    }
    for (int i = 0; i < sampleCount; i++) {
      int index = (int) ((long) i * (endpoints.size() - 1) / (sampleCount - 1));
      PartitionPredicate predicate =
          PartitionPredicate.fromMultiple(
              partitionType, Collections.singleton(endpoints.get(index)));
      if (predicate != null) {
        predicates.add(predicate);
      }
    }
    return predicates;
  }

  private static boolean isSinglePartitionManifest(
      ManifestFileMeta manifest, long entryCount, int fieldCount) {
    SimpleStats stats = manifest.partitionStats();
    if (stats == null) {
      return false;
    }
    BinaryRow min = stats.minValues();
    BinaryRow max = stats.maxValues();
    InternalArray nullCounts = stats.nullCounts();
    if (min == null
        || max == null
        || nullCounts == null
        || min.getFieldCount() != fieldCount
        || max.getFieldCount() != fieldCount
        || nullCounts.size() < fieldCount
        || !min.equals(max)) {
      return false;
    }
    for (int i = 0; i < fieldCount; i++) {
      if (nullCounts.isNullAt(i)) {
        return false;
      }
      long nulls = nullCounts.getLong(i);
      if (nulls != 0L && nulls != entryCount) {
        return false;
      }
    }
    return true;
  }

  private static long saturatedAdd(long left, long right) {
    try {
      return Math.addExact(left, right);
    } catch (ArithmeticException overflow) {
      return Long.MAX_VALUE;
    }
  }

  private static ScanOutcome scanViaSnapshotReader(
      SnapshotReader reader, boolean partitioned, BatchConsumer consumer) {
    reader.dropStats();
    PartitionInternPool pool = new PartitionInternPool();
    Map<BucketKey, MutableBucket> buckets = new LinkedHashMap<>();
    Map<ByteBuffer, Long> watermarks = partitioned ? new HashMap<>() : Collections.emptyMap();
    Iterator<ManifestEntry> entries = reader.readFileIterator();
    while (entries.hasNext()) {
      ManifestEntry entry = entries.next();
      if (entry.kind() != FileKind.ADD) {
        continue;
      }
      MutableBucket bucket =
          pool.bucket(buckets, entry.partition(), entry.bucket(), MutableBucket::new);
      bucket.add(entry.file());
      if (partitioned) {
        watermarks.merge(
            ByteBuffer.wrap(bucket.partitionBytes),
            entry.file().creationTimeEpochMillis(),
            Math::max);
      }
    }
    List<MutableBucket> ordered = sortBuckets(buckets);
    buckets.clear();
    consumer.acceptBatch(ordered, pool.partitions());
    return new ScanOutcome(
        pool.partitions().size(), Collections.unmodifiableMap(watermarks), 1, false);
  }

  private static ScanOutcome scanSinglePass(
      FileStoreTable table,
      Snapshot snapshot,
      List<ManifestFileMeta> filteredManifests,
      boolean partitioned,
      boolean hasDeletedEntries,
      BatchConsumer consumer) {
    return hasDeletedEntries
        ? scanSinglePassWithMerge(table, snapshot, filteredManifests, partitioned, consumer)
        : scanSinglePassAddOnly(table, snapshot, filteredManifests, partitioned, consumer);
  }

  // Paimon ALL already streams ADD directly when no manifest has DELETE entries.
  // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/operation/AbstractFileStoreScan.java#L395-L435
  private static ScanOutcome scanSinglePassAddOnly(
      FileStoreTable table,
      Snapshot snapshot,
      List<ManifestFileMeta> filteredManifests,
      boolean partitioned,
      BatchConsumer consumer) {
    PartitionInternPool pool = new PartitionInternPool();
    Map<BucketKey, MutableBucket> buckets = new LinkedHashMap<>();
    Map<ByteBuffer, Long> activeWatermarks = partitioned ? new HashMap<>() : Collections.emptyMap();

    FileStoreScan rawScan = table.store().newScan().withSnapshot(snapshot).withKind(ScanMode.ALL);
    rawScan.dropStats();
    Iterator<ManifestEntry> entries = rawScan.readFileIterator(filteredManifests);
    while (entries.hasNext()) {
      ManifestEntry entry = entries.next();
      PartitionIdentity partition = pool.intern(entry.partition());
      if (partitioned) {
        activeWatermarks.merge(
            ByteBuffer.wrap(partition.bytes), entry.file().creationTimeEpochMillis(), Math::max);
      }
      pool.bucket(buckets, partition.row, entry.bucket(), MutableBucket::new).add(entry.file());
    }

    List<MutableBucket> ordered = sortBuckets(buckets);
    buckets.clear();
    consumer.acceptBatch(ordered, pool.partitions());
    return new ScanOutcome(
        pool.partitions().size(), Collections.unmodifiableMap(activeWatermarks), 1, false);
  }

  private static ScanOutcome scanSinglePassWithMerge(
      FileStoreTable table,
      Snapshot snapshot,
      List<ManifestFileMeta> filteredManifests,
      boolean partitioned,
      BatchConsumer consumer) {
    PartitionInternPool pool = new PartitionInternPool();
    Map<BucketKey, PendingBucket> pendingBuckets = new LinkedHashMap<>();
    Map<ByteBuffer, Long> rawWatermarks = partitioned ? new HashMap<>() : Collections.emptyMap();

    // Pass ScanMode.DELTA to readFileIterator(filteredManifests) so AbstractFileStoreScan invokes
    // readAndNoMergeFileEntries on the already-resolved ScanMode.ALL manifest list: every manifest
    // file is read strictly once sequentially with dropStats(), and ADD + DELETE entries are merged
    // in chronological order while preserving DELETE creation-time watermarks.
    FileStoreScan rawScan = table.store().newScan().withSnapshot(snapshot).withKind(ScanMode.DELTA);
    rawScan.dropStats();
    Iterator<ManifestEntry> entries = rawScan.readFileIterator(filteredManifests);
    while (entries.hasNext()) {
      ManifestEntry entry = entries.next();
      PartitionIdentity partition = pool.intern(entry.partition());
      if (partitioned) {
        rawWatermarks.merge(
            ByteBuffer.wrap(partition.bytes), entry.file().creationTimeEpochMillis(), Math::max);
      }
      pool.bucket(pendingBuckets, partition.row, entry.bucket(), PendingBucket::new).merge(entry);
    }

    List<MutableBucket> ordered = new ArrayList<>(pendingBuckets.size());
    Set<BinaryRow> activePartitions = new HashSet<>();
    Map<ByteBuffer, Long> activeWatermarks = partitioned ? new HashMap<>() : Collections.emptyMap();
    for (PendingBucket pending : pendingBuckets.values()) {
      MutableBucket built = pending.toMutableBucket();
      if (built != null) {
        ordered.add(built);
        if (activePartitions.add(built.partition) && partitioned) {
          ByteBuffer key = ByteBuffer.wrap(built.partitionBytes);
          Long watermark = rawWatermarks.get(key);
          if (watermark != null) {
            activeWatermarks.put(key, watermark);
          }
        }
      }
    }
    pendingBuckets.clear();
    ordered.sort(PaimonPrimaryKeyBucketScanner::compareBuckets);
    consumer.acceptBatch(ordered, activePartitions);
    return new ScanOutcome(
        activePartitions.size(), Collections.unmodifiableMap(activeWatermarks), 1, true);
  }

  private static ScanOutcome scanPartitionBatches(
      FileStoreTable table,
      Snapshot snapshot,
      List<ManifestFileMeta> allManifests,
      boolean hasDeletedEntries,
      ScanConfig config,
      BatchConsumer consumer) {
    List<PartitionEntry> rawPartitions =
        table.store().newScan().withSnapshot(snapshot).readPartitionEntries();
    if (rawPartitions.isEmpty()) {
      consumer.acceptBatch(Collections.emptyList(), Collections.emptySet());
      return new ScanOutcome(0, Collections.emptyMap(), 0, false);
    }

    PartitionInternPool pool = new PartitionInternPool();
    List<OrderedPartition> sortedPartitions = new ArrayList<>(rawPartitions.size());
    Map<ByteBuffer, Long> activeWatermarks = new HashMap<>(rawPartitions.size() * 2);
    for (PartitionEntry entry : rawPartitions) {
      if (entry.fileCount() <= 0) {
        continue;
      }
      PartitionIdentity identity = pool.intern(entry.partition());
      sortedPartitions.add(new OrderedPartition(identity, entry.fileCount()));
      activeWatermarks.put(ByteBuffer.wrap(identity.bytes), entry.lastFileCreationTime());
    }
    sortedPartitions.sort(
        (left, right) ->
            PaimonPrimaryKeySnapshotWork.compareUnsigned(
                left.identity.bytes, right.identity.bytes));

    List<PlannedBatch> plannedBatches = new ArrayList<>();
    double readBudget =
        nativeManifestReadBytes(allManifests) * config.maxBatchManifestReadAmplification;
    double estimatedReadBytes = partitionPrepassBytes(allManifests);
    int index = 0;
    while (index < sortedPartitions.size()) {
      List<BinaryRow> batchRows = new ArrayList<>();
      long batchActiveFiles = 0L;
      while (index < sortedPartitions.size()) {
        OrderedPartition next = sortedPartitions.get(index);
        if (!batchRows.isEmpty()
            && next.activeFiles > config.maxBatchActiveFiles - batchActiveFiles) {
          break;
        }
        batchRows.add(next.identity.row);
        batchActiveFiles = saturatedAdd(batchActiveFiles, next.activeFiles);
        index++;
        if (batchActiveFiles >= config.maxBatchActiveFiles) {
          break;
        }
      }
      FileStoreScan batchScan =
          table
              .store()
              .newScan()
              .withSnapshot(snapshot)
              .withKind(ScanMode.ALL)
              .withPartitionFilter(batchRows);
      batchScan.dropStats();
      PartitionPredicate predicate = batchScan.manifestsReader().partitionFilter();
      List<ManifestFileMeta> batchManifests = new ArrayList<>();
      for (ManifestFileMeta manifest : allManifests) {
        if (matchesPartitionBatch(manifest, predicate)) {
          estimatedReadBytes += nativeManifestReadBytes(manifest);
          if (estimatedReadBytes > readBudget) {
            plannedBatches.clear();
            return scanSinglePass(table, snapshot, allManifests, true, hasDeletedEntries, consumer);
          }
          batchManifests.add(manifest);
        }
      }
      plannedBatches.add(new PlannedBatch(batchScan, batchManifests));
    }

    if (plannedBatches.size() <= 1) {
      plannedBatches.clear();
      return scanSinglePass(table, snapshot, allManifests, true, hasDeletedEntries, consumer);
    }

    Set<BinaryRow> snapshotActivePartitions = pool.partitions();
    int passCount = 0;
    for (PlannedBatch batch : plannedBatches) {
      passCount++;
      Map<BucketKey, MutableBucket> batchBuckets = new LinkedHashMap<>();
      Iterator<ManifestEntry> entries = batch.scan.readFileIterator(batch.manifests);
      while (entries.hasNext()) {
        ManifestEntry entry = entries.next();
        if (entry.kind() != FileKind.ADD) {
          continue;
        }
        pool.bucket(batchBuckets, entry.partition(), entry.bucket(), MutableBucket::new)
            .add(entry.file());
      }
      List<MutableBucket> orderedBatch = sortBuckets(batchBuckets);
      batchBuckets.clear();
      consumer.acceptBatch(orderedBatch, snapshotActivePartitions);
    }

    return new ScanOutcome(
        sortedPartitions.size(), Collections.unmodifiableMap(activeWatermarks), passCount, false);
  }

  private static final class PlannedBatch {
    private final FileStoreScan scan;
    private final List<ManifestFileMeta> manifests;

    private PlannedBatch(FileStoreScan scan, List<ManifestFileMeta> manifests) {
      this.scan = scan;
      this.manifests = manifests;
    }
  }

  private static boolean matchesPartitionBatch(
      ManifestFileMeta manifest, @Nullable PartitionPredicate predicate) {
    if (predicate == null) {
      return true;
    }
    // Mirrors the Paimon 1.4.2 manifest-list partition pruning for an already resolved list.
    // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/operation/ManifestsReader.java#L172-L185
    SimpleStats stats = manifest.partitionStats();
    return predicate.test(
        manifest.numAddedFiles() + manifest.numDeletedFiles(),
        stats.minValues(),
        stats.maxValues(),
        stats.nullCounts());
  }

  private static List<MutableBucket> sortBuckets(Map<BucketKey, MutableBucket> buckets) {
    List<MutableBucket> ordered = new ArrayList<>(buckets.values());
    ordered.sort(PaimonPrimaryKeyBucketScanner::compareBuckets);
    return ordered;
  }

  private static int compareBuckets(MutableBucket left, MutableBucket right) {
    int partitionOrder =
        PaimonPrimaryKeySnapshotWork.compareUnsigned(left.partitionBytes, right.partitionBytes);
    return partitionOrder != 0 ? partitionOrder : Integer.compare(left.bucket, right.bucket);
  }

  private static final class OrderedPartition {
    private final PartitionIdentity identity;
    private final long activeFiles;

    private OrderedPartition(PartitionIdentity identity, long activeFiles) {
      this.identity = identity;
      this.activeFiles = activeFiles;
    }
  }

  private static final class PendingBucket {
    private final PartitionIdentity partition;
    private final int bucket;
    private final Map<FileEntry.Identifier, DataFileMeta> activeFiles = new LinkedHashMap<>();

    private PendingBucket(PartitionIdentity partition, int bucket) {
      this.partition = partition;
      this.bucket = bucket;
    }

    private void merge(ManifestEntry entry) {
      FileEntry.Identifier id = entry.identifier();
      if (entry.kind() == FileKind.ADD) {
        DataFileMeta previous = activeFiles.put(id, entry.file());
        if (previous != null) {
          throw new IllegalStateException(
              "Duplicate ADD manifest entry for file " + id + ": " + previous);
        }
      } else if (entry.kind() == FileKind.DELETE) {
        activeFiles.remove(id);
      } else {
        throw new UnsupportedOperationException("Unknown manifest FileKind: " + entry.kind());
      }
    }

    @Nullable
    private MutableBucket toMutableBucket() {
      if (activeFiles.isEmpty()) {
        return null;
      }
      MutableBucket built = new MutableBucket(partition, bucket, activeFiles.size());
      for (DataFileMeta file : activeFiles.values()) {
        built.add(file);
      }
      activeFiles.clear();
      return built;
    }
  }
}
