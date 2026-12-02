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
import org.apache.amoro.formats.paimon.optimizing.health.PaimonDeletionVectorCounts;
import org.apache.amoro.formats.paimon.optimizing.health.PaimonDeletionVectorCounts.Prepared;
import org.apache.amoro.formats.paimon.optimizing.primary.PartitionInternPool.BucketKey;
import org.apache.paimon.Snapshot;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.index.IndexFileHandler;
import org.apache.paimon.index.IndexFileMeta;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.utils.Pair;

import javax.annotation.Nullable;

import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** Fixed-snapshot deletion counts consumed one bucket at a time by the PK analysis. */
final class PaimonPrimaryKeyDeletionVectors {
  private final IndexFileHandler handler;
  private final Map<BucketKey, Prepared> buckets = new HashMap<>();

  @Nullable private final Map<Pair<BinaryRow, Integer>, List<IndexFileMeta>> customFiles;

  PaimonPrimaryKeyDeletionVectors(
      FileStoreTable table, Snapshot snapshot, Set<BinaryRow> activePartitions) {
    handler = table.store().newIndexFileHandler();
    if (handler.getClass() != IndexFileHandler.class) {
      // Respect custom handlers, including their index path and bitmap readers, while copying
      // partition keys defensively in case a custom scanner reuses BinaryRow buffers.
      Map<Pair<BinaryRow, Integer>, List<IndexFileMeta>> scanned =
          handler.scan(snapshot, DELETION_VECTORS_INDEX, activePartitions);
      Map<Pair<BinaryRow, Integer>, List<IndexFileMeta>> copied =
          new HashMap<>(Math.max(16, scanned.size() * 2));
      for (Map.Entry<Pair<BinaryRow, Integer>, List<IndexFileMeta>> entry : scanned.entrySet()) {
        copied.put(
            Pair.of(entry.getKey().getLeft().copy(), entry.getKey().getRight()), entry.getValue());
      }
      customFiles = copied;
      return;
    }
    customFiles = null;
    if (snapshot.indexManifest() != null && !activePartitions.isEmpty()) {
      PaimonPartitionIndexFileHandler.forPartitions(table, activePartitions)
          .forEach(
              snapshot,
              DELETION_VECTORS_INDEX,
              entry ->
                  buckets
                      .computeIfAbsent(
                          new BucketKey(entry.partition(), entry.bucket()),
                          ignored -> new Prepared())
                      .add(entry.indexFile()));
    }
  }

  Map<String, Long> take(BinaryRow partition, int bucket) {
    if (customFiles != null) {
      List<IndexFileMeta> indexes = customFiles.remove(Pair.of(partition, bucket));
      return indexes == null
          ? Collections.emptyMap()
          : PaimonDeletionVectorCounts.read(handler, partition, bucket, indexes);
    }
    Prepared counts = buckets.remove(new BucketKey(partition, bucket));
    return counts == null ? Collections.emptyMap() : counts.resolve(handler, partition, bucket);
  }
}
