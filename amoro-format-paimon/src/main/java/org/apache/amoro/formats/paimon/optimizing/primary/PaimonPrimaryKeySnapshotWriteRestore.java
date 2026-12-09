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

import org.apache.amoro.formats.paimon.optimizing.PaimonPartitionIndexFileHandler;
import org.apache.paimon.CoreOptions;
import org.apache.paimon.FileStore;
import org.apache.paimon.Snapshot;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.index.IndexFileHandler;
import org.apache.paimon.index.IndexFileMeta;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.manifest.ManifestEntry;
import org.apache.paimon.operation.FileStoreScan;
import org.apache.paimon.operation.RestoreFiles;
import org.apache.paimon.operation.WriteRestore;
import org.apache.paimon.table.BucketMode;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.utils.HintFileUtils;
import org.apache.paimon.utils.Pair;
import org.apache.paimon.utils.SerializationUtils;
import org.apache.paimon.utils.SnapshotManager;

import java.io.IOException;
import java.io.UncheckedIOException;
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
import java.util.stream.Stream;

/**
 * Prepares data files and indexes from one execution-time snapshot for all compaction units.
 * Writers consume only validated restore results. Snapshot discovery avoids directory listing on
 * its fast path and lists once for retention gaps or when the probe budget is exhausted. The
 * snapshot remains fixed after preparation.
 *
 * <p>Paimon's default restore resolves the latest filesystem snapshot for every writer restore and
 * restores its data files, hash index, and deletion vectors. See Paimon 1.4.2 {@code
 * FileSystemWriteRestore}:
 * https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/operation/FileSystemWriteRestore.java#L65-L97.
 * However, its latest-snapshot lookup falls back to listing the snapshot directory when the {@code
 * LATEST} hint is missing or stale. See {@code HintFileUtils}:
 * https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/utils/HintFileUtils.java#L43-L55.
 *
 * <p>Amoro already knows the snapshot used by the optimizing plan. This restore treats that ID as a
 * lower bound, consults the {@code LATEST} hint, and probes a bounded number of consecutive paths.
 * Long gaps or expired intervals enumerate the native snapshot directory once. This is valid
 * because Paimon assigns every committed snapshot {@code latestSnapshot.id() + 1}. See {@code
 * FileStoreCommitImpl}:
 * https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/operation/FileStoreCommitImpl.java#L806-L814.
 */
final class PaimonPrimaryKeySnapshotWriteRestore implements WriteRestore {

  private static final int MAX_CONSECUTIVE_SNAPSHOT_PROBES = 32;

  private final SnapshotManager snapshotManager;
  private final IndexFileHandler indexFileHandler;
  private long latestKnownSnapshotId;
  private final Snapshot snapshot;
  private final boolean dynamicIndex;
  private final boolean deletionVectors;
  private final Map<BinaryRow, Map<Integer, RestoreFiles>> prepared = new HashMap<>();
  private final Set<Long> inputSchemaIds = new HashSet<>();

  Set<Long> inputSchemaIds() {
    return Collections.unmodifiableSet(inputSchemaIds);
  }

  long snapshotId() {
    return snapshot.id();
  }

  PaimonPrimaryKeySnapshotWriteRestore(
      FileStoreTable table, long snapshotId, List<PaimonBucketCompactionUnit> units) {
    this(table, snapshotId, units, null);
  }

  PaimonPrimaryKeySnapshotWriteRestore(
      FileStoreTable table,
      long snapshotId,
      List<PaimonBucketCompactionUnit> units,
      PaimonPrimaryKeyManifestCache.ScanLease scanLease) {
    this(table, snapshotId, units, scanLease, null);
  }

  PaimonPrimaryKeySnapshotWriteRestore(
      FileStoreTable table,
      long snapshotId,
      List<PaimonBucketCompactionUnit> units,
      PaimonPrimaryKeyManifestCache.ScanLease scanLease,
      Snapshot validatedFullSnapshot) {
    this.snapshotManager = table.snapshotManager();
    this.latestKnownSnapshotId = snapshotId;
    FileStore<?> store = table.store();
    this.indexFileHandler = store.newIndexFileHandler();
    CoreOptions coreOptions = CoreOptions.fromMap(table.options());
    // The FULL check and native WriteRestore must read the same immutable snapshot.
    // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/operation/AbstractFileStoreWrite.java#L446-L504
    this.snapshot =
        validatedFullSnapshot == null ? latestReachableSnapshot() : validatedFullSnapshot;
    this.dynamicIndex = table.bucketMode() == BucketMode.HASH_DYNAMIC;
    this.deletionVectors = coreOptions.deletionVectorsEnabled();
    // Paimon 1.4.2 AbstractFileStoreWrite#createWriterContainer creates a bucket writer after
    // restore. Prepare data files and deletion vectors for every unit from the same snapshot in a
    // single batched pass before allowing any writer to be created.
    // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/operation/AbstractFileStoreWrite.java#L446-L504
    Map<Pair<BinaryRow, Integer>, List<DataFileMeta>> filesByBucket = new LinkedHashMap<>();
    Map<BinaryRow, BinaryRow> canonicalPartitions = new HashMap<>();
    Set<BinaryRow> targetPartitions = new LinkedHashSet<>();
    Set<Integer> targetBuckets = new HashSet<>();
    if (!units.isEmpty()) {
      int expectedPartitionFields = table.schema().partitionKeys().size();
      for (PaimonBucketCompactionUnit unit : units) {
        if (unit == null || unit.getPartitionBytes() == null || unit.getBucket() < 0) {
          throw new IllegalStateException("Invalid Paimon compaction unit");
        }
        BinaryRow decoded = SerializationUtils.deserializeBinaryRow(unit.getPartitionBytes());
        if (decoded.getFieldCount() != expectedPartitionFields) {
          throw new IllegalStateException("Compaction partition does not match table schema");
        }
        BinaryRow partition = canonicalPartitions.computeIfAbsent(decoded, BinaryRow::copy);
        Pair<BinaryRow, Integer> unitKey = Pair.of(partition, unit.getBucket());
        if (filesByBucket.putIfAbsent(unitKey, new ArrayList<>()) != null) {
          throw new IllegalStateException("Duplicate Paimon compaction bucket unit");
        }
        targetPartitions.add(partition);
        targetBuckets.add(unit.getBucket());
      }
    }

    Map<Pair<BinaryRow, Integer>, Integer> totalBucketsByUnit = new HashMap<>();
    Map<Pair<BinaryRow, Integer>, List<IndexFileMeta>> dvFilesByBucket = Collections.emptyMap();
    if (!filesByBucket.isEmpty()) {
      // Paimon 1.4.2 reads ADD manifests in batches through the iterator, avoiding materializing
      // all ManifestEntry objects in a plan. This restore scan sets no value filter or limit,
      // so KeyValueFileStoreScan's post-plan filtering does not apply.
      // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/operation/AbstractFileStoreScan.java#L390-L433
      List<BinaryRow> partitionList = new ArrayList<>(targetPartitions);
      final Iterator<ManifestEntry> entries;
      if (scanLease == null) {
        FileStoreScan uncachedScan = store.newScan();
        if (coreOptions.manifestDeleteFileDropStats()) {
          uncachedScan.dropStats();
        }
        entries =
            PaimonPrimaryKeyManifestCache.configureScanFilters(
                    uncachedScan,
                    snapshot,
                    partitionList,
                    targetBuckets,
                    filesByBucket.keySet(),
                    false)
                .readFileIterator();
      } else {
        entries =
            scanLease.readFiles(snapshot, partitionList, targetBuckets, filesByBucket.keySet());
      }
      collectDataFiles(entries, filesByBucket, totalBucketsByUnit, inputSchemaIds);

      if (deletionVectors) {
        // Push partition + DELETION_VECTORS_INDEX scalar filters into IndexManifestFile#read when
        // using Paimon's stock IndexFileHandler so non-target partitions' dvRanges and HASH_INDEX
        // entries are skipped at the InternalRow level during a single index-manifest pass.
        if (indexFileHandler.getClass() == IndexFileHandler.class) {
          Map<Pair<BinaryRow, Integer>, List<IndexFileMeta>> filteredDv = new HashMap<>();
          PaimonPartitionIndexFileHandler.forPartitions(table, targetPartitions)
              .forEach(
                  snapshot,
                  DELETION_VECTORS_INDEX,
                  entry -> {
                    Pair<BinaryRow, Integer> unitKey = Pair.of(entry.partition(), entry.bucket());
                    if (filesByBucket.containsKey(unitKey)) {
                      filteredDv
                          .computeIfAbsent(unitKey, ignored -> new ArrayList<>())
                          .add(entry.indexFile());
                    }
                  });
          dvFilesByBucket = filteredDv;
        } else {
          dvFilesByBucket =
              indexFileHandler.scan(snapshot, DELETION_VECTORS_INDEX, targetPartitions);
        }
      }
    }

    // Paimon 1.4.2 DynamicBucketIndexMaintainer only mutates its IntHashSet on notifyNewRecord(),
    // never during compact(), and prepareCommit() returns an empty list when modified == false.
    // Leaving dynamicBucketIndex null skips downloading remote HASH_INDEX files and building
    // million-entry IntHashSets while keeping persisted hash indexes untouched on commit.
    // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/index/DynamicBucketIndexMaintainer.java#L44-L108
    // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/operation/AbstractFileStoreWrite.java#L450-L478
    for (Map.Entry<Pair<BinaryRow, Integer>, List<DataFileMeta>> entry : filesByBucket.entrySet()) {
      Pair<BinaryRow, Integer> unitKey = entry.getKey();
      List<IndexFileMeta> deletionVectorIndexes =
          deletionVectors
              ? Collections.unmodifiableList(
                  new ArrayList<>(dvFilesByBucket.getOrDefault(unitKey, Collections.emptyList())))
              : null;
      RestoreFiles restoreFiles =
          new RestoreFiles(
              snapshot,
              totalBucketsByUnit.get(unitKey),
              Collections.unmodifiableList(entry.getValue()),
              null,
              deletionVectorIndexes);
      prepared
          .computeIfAbsent(unitKey.getKey(), ignored -> new HashMap<>())
          .put(unitKey.getValue(), restoreFiles);
    }
  }

  PaimonPrimaryKeyReadDependency readDependency(FileStoreTable table, String fullTargetIdentity) {
    return fullTargetIdentity != null || PaimonPrimaryKeyReadDependency.required(table)
        ? new PaimonPrimaryKeyReadDependency(table, snapshot.id(), prepared, fullTargetIdentity)
        : null;
  }

  List<IndexFileMeta> restoredDeletionVectorIndexes(BinaryRow partition, int bucket) {
    // Share the prepared snapshot's indexes with the writer and the rewrite fallback.
    // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/operation/AbstractFileStoreWrite.java#L448-L462
    return preparedFiles(partition, bucket).deleteVectorsIndex();
  }

  @Override
  public long latestCommittedIdentifier(String user) {
    // The compaction writer is short-lived and prepares exactly one commit. Returning MIN_VALUE
    // conservatively disables writer cleanup if that ever changes; resolving an identifier here
    // would otherwise require another latest-snapshot lookup for each writer.
    return Long.MIN_VALUE;
  }

  @Override
  public RestoreFiles restoreFiles(
      BinaryRow partition,
      int bucket,
      boolean scanDynamicBucketIndex,
      boolean scanDeleteVectorsIndex) {
    if (scanDynamicBucketIndex != dynamicIndex || scanDeleteVectorsIndex != deletionVectors) {
      throw new IllegalStateException(
          "Writer requested indexes inconsistent with prepared compaction");
    }
    RestoreFiles files = preparedFiles(partition, bucket);
    return new RestoreFiles(
        files.snapshot(),
        files.totalBuckets(),
        new ArrayList<>(files.dataFiles()),
        files.dynamicBucketIndex(),
        files.deleteVectorsIndex() == null ? null : new ArrayList<>(files.deleteVectorsIndex()));
  }

  private RestoreFiles preparedFiles(BinaryRow partition, int bucket) {
    Map<Integer, RestoreFiles> buckets = prepared.get(partition);
    RestoreFiles files = buckets == null ? null : buckets.get(bucket);
    if (files == null) {
      throw new IllegalStateException("Writer requested an unprepared compaction bucket");
    }
    return files;
  }

  // Match Paimon 1.4.2 WriteRestore#extractDataFiles: validate bucket counts per unit and accept
  // an iterator to avoid materializing ManifestEntry lists again.
  // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/operation/WriteRestore.java#L41-L54
  static void collectDataFiles(
      Iterator<ManifestEntry> entries,
      Map<Pair<BinaryRow, Integer>, List<DataFileMeta>> filesByBucket,
      Map<Pair<BinaryRow, Integer>, Integer> totalBucketsByUnit,
      Set<Long> inputSchemaIds) {
    while (entries.hasNext()) {
      ManifestEntry entry = entries.next();
      Pair<BinaryRow, Integer> unitKey = Pair.of(entry.partition(), entry.bucket());
      List<DataFileMeta> bucketFiles = filesByBucket.get(unitKey);
      if (bucketFiles == null) {
        continue;
      }
      Integer existingTotal = totalBucketsByUnit.putIfAbsent(unitKey, entry.totalBuckets());
      if (existingTotal != null && existingTotal != entry.totalBuckets()) {
        throw new IllegalStateException(
            String.format(
                "Bucket data files has different total bucket number, %s vs %s, this should be a bug.",
                existingTotal, entry.totalBuckets()));
      }
      DataFileMeta file = entry.file();
      bucketFiles.add(file);
      inputSchemaIds.add(file.schemaId());
    }
  }

  private synchronized Snapshot latestReachableSnapshot() {
    Long hintedSnapshotId =
        HintFileUtils.readHint(
            snapshotManager.fileIO(), HintFileUtils.LATEST, snapshotManager.snapshotDirectory());
    if (hintedSnapshotId != null
        && hintedSnapshotId > latestKnownSnapshotId
        && snapshotManager.snapshotExists(hintedSnapshotId)) {
      latestKnownSnapshotId = hintedSnapshotId;
    }

    // Keep short gaps on the exact-path fast path. Resolving at execution time is required for
    // correctness:
    // bucketed index manifests replace deletion-vector indexes by bucket identity, so restoring an
    // old planned snapshot can overwrite a concurrent update's deletion vector. See Paimon 1.4.2
    // IndexManifestFileHandler:
    // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/manifest/IndexManifestFileHandler.java#L171-L198.
    for (int probes = 0;
        probes < MAX_CONSECUTIVE_SNAPSHOT_PROBES && latestKnownSnapshotId < Long.MAX_VALUE;
        probes++) {
      if (!snapshotManager.snapshotExists(latestKnownSnapshotId + 1)) {
        return readCurrentOrDiscover();
      }
      latestKnownSnapshotId++;
    }
    if (latestKnownSnapshotId == Long.MAX_VALUE) {
      return readCurrentOrDiscover();
    }

    return discoverLatestSnapshot();
  }

  private Snapshot readCurrentOrDiscover() {
    // An absent successor proves latest only while the current snapshot still exists. Retention
    // may remove the entire interval between the planned lower bound and the live snapshots.
    return snapshotManager.snapshotExists(latestKnownSnapshotId)
        ? snapshotManager.snapshot(latestKnownSnapshotId)
        : discoverLatestSnapshot();
  }

  private Snapshot discoverLatestSnapshot() {
    // Do not use latestSnapshotFromFileSystem here: 1.4.2 HintFileUtils.findLatest accepts a
    // positive expired LATEST if hint+1 is absent. Enumerate once, validate and freeze the maximum;
    // a concurrent expiry or read failure must fail this attempt, never restore an older snapshot.
    // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/utils/SnapshotManager.java#L502-L503
    final long latestId;
    try (Stream<Long> ids = snapshotManager.snapshotIdStream()) {
      latestId = ids.mapToLong(Long::longValue).max().orElse(-1L);
    } catch (IOException e) {
      throw new UncheckedIOException("Failed to enumerate Paimon snapshots for compaction", e);
    }
    if (latestId < Snapshot.FIRST_SNAPSHOT_ID
        || latestId < latestKnownSnapshotId
        || !snapshotManager.snapshotExists(latestId)) {
      throw new IllegalStateException(
          "Paimon snapshot enumeration did not reach a live snapshot at or above "
              + latestKnownSnapshotId
              + "; maximum="
              + latestId);
    }
    Snapshot latest = snapshotManager.snapshot(latestId);
    if (latest.id() != latestId) {
      throw new IllegalStateException(
          "Paimon snapshot contents do not match enumerated id " + latestId);
    }
    return latest;
  }
}
