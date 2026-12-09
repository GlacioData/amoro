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

import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.deletionvectors.DeletionVector;
import org.apache.paimon.deletionvectors.DeletionVectorsIndexFile;
import org.apache.paimon.index.DeletionVectorMeta;
import org.apache.paimon.index.IndexFileHandler;
import org.apache.paimon.index.IndexFileMeta;
import org.apache.paimon.io.CompactIncrement;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.manifest.FileKind;
import org.apache.paimon.manifest.IndexManifestEntry;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.sink.CommitMessageImpl;
import org.apache.paimon.table.source.DeletionFile;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.stream.Collectors;

/** Repairs a missing native bucket DV increment and owns the replacement files until handoff. */
final class PaimonPrimaryKeyRewriteDvFallback {

  private static final Logger LOG =
      LoggerFactory.getLogger(PaimonPrimaryKeyRewriteDvFallback.class);

  private final List<IndexManifestEntry> writtenIndexes = new ArrayList<>();
  private IndexFileHandler indexHandler;

  void apply(
      FileStoreTable compactTable,
      PaimonPrimaryKeySnapshotWriteRestore restore,
      CommitMessageImpl message) {
    CompactIncrement increment = message.compactIncrement();
    // FileRewriteCompactTask omits the deletion-file supplier. A native DV increment takes
    // precedence.
    // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/mergetree/compact/MergeTreeCompactManager.java#L208-L232
    // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/mergetree/compact/FileRewriteCompactTask.java#L55-L65
    // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/operation/AbstractFileStoreWrite.java#L239-L244
    if (increment.compactBefore().isEmpty()
        || hasDvIndex(increment.newIndexFiles())
        || hasDvIndex(increment.deletedIndexFiles())) {
      return;
    }

    BinaryRow partition = message.partition();
    int bucket = message.bucket();
    List<IndexFileMeta> restored = restore.restoredDeletionVectorIndexes(partition, bucket);
    if (restored.isEmpty()) {
      return;
    }
    Set<String> rewritten =
        increment.compactBefore().stream().map(DataFileMeta::fileName).collect(Collectors.toSet());
    // A level-only upgrade appears in both lists, with the same physical file and its DV.
    // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/mergetree/compact/MergeTreeCompactTask.java#L123-L137
    // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/mergetree/compact/LookupMergeTreeCompactRewriter.java#L132-L136
    increment.compactAfter().forEach(file -> rewritten.remove(file.fileName()));
    // Restored metadata can omit the DV ranges.
    // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/index/IndexFileMeta.java#L132-L134
    if (rewritten.isEmpty()
        || restored.stream()
            .map(IndexFileMeta::dvRanges)
            .filter(Objects::nonNull)
            .noneMatch(ranges -> ranges.keySet().stream().anyMatch(rewritten::contains))) {
      return;
    }

    Map<String, DeletionVector> surviving = new LinkedHashMap<>();
    for (IndexFileMeta index : restored) {
      Map<String, DeletionVectorMeta> dvRanges = index.dvRanges();
      if (dvRanges == null || dvRanges.isEmpty()) {
        continue;
      }
      Map<String, DeletionFile> ranges = new LinkedHashMap<>();
      DeletionVectorsIndexFile dvIndex = null;
      String path = null;
      for (DeletionVectorMeta range : dvRanges.values()) {
        String dataFileName = range.dataFileName();
        if (rewritten.contains(dataFileName)) {
          continue;
        }
        if (dvIndex == null) {
          dvIndex = dvIndex(compactTable, partition, bucket);
          path = dvIndex.path(index).toString();
        }
        // Resolve the native index path and seek only the retained DV ranges.
        // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/table/source/snapshot/SnapshotReaderImpl.java#L686-L703
        // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/deletionvectors/DeletionVectorsIndexFile.java#L104-L127
        ranges.put(
            dataFileName,
            new DeletionFile(path, range.offset(), range.length(), range.cardinality()));
      }
      if (dvIndex != null) {
        surviving.putAll(dvIndex.readDeletionVector(ranges));
      }
    }

    // The COMPACT index DELETE clears the bucket. An ADD alone replaces the bucket's old entry.
    // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/operation/commit/ManifestEntryChanges.java#L108-L129
    // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/operation/FileStoreCommitImpl.java#L342-L358
    // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/operation/FileStoreCommitImpl.java#L945-L946
    // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/manifest/IndexManifestFileHandler.java#L172-L198
    if (surviving.isEmpty()) {
      increment.deletedIndexFiles().addAll(restored);
    } else {
      // The native single-file writer preserves each retained vector's bitmap representation.
      // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/deletionvectors/DeletionVectorsIndexFile.java#L142-L147
      // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/deletionvectors/DeletionFileWriter.java#L55-L59
      IndexFileMeta replacement =
          dvIndex(compactTable, partition, bucket).writeSingleFile(surviving);
      writtenIndexes.add(new IndexManifestEntry(FileKind.ADD, partition, bucket, replacement));
      increment.newIndexFiles().add(replacement);
    }
  }

  private static boolean hasDvIndex(List<IndexFileMeta> indexes) {
    return indexes.stream().anyMatch(index -> DELETION_VECTORS_INDEX.equals(index.indexType()));
  }

  private DeletionVectorsIndexFile dvIndex(
      FileStoreTable compactTable, BinaryRow partition, int bucket) {
    if (indexHandler == null) {
      // Use the native writer's path factories, DV target size and bitmap64 setting.
      // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/AbstractFileStore.java#L232-L239
      // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/index/IndexFileHandler.java#L76-L79
      indexHandler = compactTable.store().newIndexFileHandler();
    }
    return indexHandler.dvIndex(partition, bucket);
  }

  boolean hasWrittenIndexes() {
    return !writtenIndexes.isEmpty();
  }

  void discardIndexes() {
    // Delete only files created by this fallback, using their exact native path.
    // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/index/IndexFileHandler.java#L191-L193
    // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/index/IndexFileHandler.java#L216-L218
    for (IndexManifestEntry index : writtenIndexes) {
      try {
        indexHandler.deleteIndexFile(index);
      } catch (RuntimeException e) {
        LOG.warn(
            "Failed to discard unpublished Paimon DV index {}", index.indexFile().fileName(), e);
      }
    }
    writtenIndexes.clear();
  }
}
