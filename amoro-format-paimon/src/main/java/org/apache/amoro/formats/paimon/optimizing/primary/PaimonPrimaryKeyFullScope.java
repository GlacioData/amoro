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
import org.apache.paimon.Snapshot;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.index.IndexFileHandler;
import org.apache.paimon.manifest.ManifestEntry;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.utils.Pair;
import org.apache.paimon.utils.SerializationUtils;
import org.apache.paimon.utils.SnapshotManager;

import java.io.FileNotFoundException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.Map;
import java.util.Set;

/** Compares the live data and DV state in the partitions or buckets covered by FULL. */
final class PaimonPrimaryKeyFullScope {
  private final FileStoreTable table;
  private final long targetId;
  private final boolean partitioned;
  private final Set<BinaryRow> partitions = new HashSet<>();
  private final Set<Pair<BinaryRow, Integer>> buckets = new HashSet<>();
  private String targetIdentity;
  private Map<Pair<BinaryRow, Integer>, Set<Pair<Integer, String>>> targetFiles;
  private Map<Pair<BinaryRow, Integer>, Set<String>> targetIndexes;

  PaimonPrimaryKeyFullScope(
      FileStoreTable table,
      long targetId,
      Collection<PaimonBucketCompactionUnit> units,
      String targetIdentity) {
    this.table = table;
    this.targetId = targetId;
    this.partitioned = !table.partitionKeys().isEmpty();
    this.targetIdentity = targetIdentity;
    for (PaimonBucketCompactionUnit unit : units) {
      BinaryRow partition = SerializationUtils.deserializeBinaryRow(unit.getPartitionBytes());
      partitions.add(partition);
      buckets.add(Pair.of(partition, unit.getBucket()));
    }
  }

  String targetIdentity() {
    return targetIdentity;
  }

  boolean isFresh(Snapshot observed) {
    if (observed == null || observed.id() < targetId) {
      return false;
    }
    try {
      Snapshot target = observed.id() == targetId ? observed : readTargetSnapshot();
      String identity = target.toJson();
      if (targetIdentity != null && !targetIdentity.equals(identity)) {
        return false;
      }
      targetIdentity = identity;
      if (observed.id() == targetId) {
        return true;
      }
      if (targetFiles == null) {
        targetFiles = files(target);
        targetIndexes = indexes(target);
      }
      return targetFiles.equals(files(observed)) && targetIndexes.equals(indexes(observed));
    } catch (FileNotFoundException expired) {
      return false;
    }
  }

  private Snapshot readTargetSnapshot() throws FileNotFoundException {
    // Cache entries are keyed by path and can outlive an externally expired or rolled-back ID.
    // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/utils/SnapshotManager.java#L124-L162
    SnapshotManager manager = table.snapshotManager();
    return SnapshotManager.tryFromPath(manager.fileIO(), manager.snapshotPath(targetId));
  }

  private boolean includes(BinaryRow partition, int bucket) {
    return partitioned
        ? partitions.contains(partition)
        : buckets.contains(Pair.of(partition, bucket));
  }

  private Map<Pair<BinaryRow, Integer>, Set<Pair<Integer, String>>> files(Snapshot snapshot) {
    // An ALL scan merges ADD and DELETE entries into the live file set. Keep totalBuckets with
    // each file so a bucket-count change also invalidates the FULL dependency.
    // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/operation/AbstractFileStoreScan.java#L390-L433
    Iterator<ManifestEntry> entries =
        table
            .store()
            .newScan()
            .withSnapshot(snapshot)
            .withPartitionFilter(new ArrayList<>(partitions))
            .withTotalAwareBucketFilter((partition, bucket, total) -> includes(partition, bucket))
            .dropStats()
            .readFileIterator();
    Map<Pair<BinaryRow, Integer>, Set<Pair<Integer, String>>> files = new HashMap<>();
    while (entries.hasNext()) {
      ManifestEntry entry = entries.next();
      files
          .computeIfAbsent(Pair.of(entry.partition(), entry.bucket()), ignored -> new HashSet<>())
          .add(
              Pair.of(
                  entry.totalBuckets(), PaimonPrimaryKeyReadDependency.fileIdentity(entry.file())));
    }
    return files;
  }

  private Map<Pair<BinaryRow, Integer>, Set<String>> indexes(Snapshot snapshot) {
    Map<Pair<BinaryRow, Integer>, Set<String>> indexes = new HashMap<>();
    if (CoreOptions.fromMap(table.options()).deletionVectorsEnabled()) {
      // Snapshot-specific index state includes buckets without live data files.
      // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/index/IndexFileHandler.java#L95-L109
      // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/index/IndexFileHandler.java#L142-L149
      IndexFileHandler handler = table.store().newIndexFileHandler();
      if (handler.getClass() == IndexFileHandler.class) {
        // Apply the scope before deserializing DV ranges, as in the writer restore.
        // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/utils/ObjectsFile.java#L206-L225
        handler =
            partitioned
                ? PaimonPartitionIndexFileHandler.forPartitions(table, partitions)
                : PaimonPartitionIndexFileHandler.forPartitionBuckets(table, buckets);
      }
      handler
          .scan(snapshot, DELETION_VECTORS_INDEX, partitions)
          .forEach(
              (bucket, entries) -> {
                if (includes(bucket.getKey(), bucket.getValue())) {
                  indexes.put(bucket, PaimonPrimaryKeyReadDependency.dvIdentities(entries));
                }
              });
    }
    return indexes;
  }
}
