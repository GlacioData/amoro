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

import static org.apache.paimon.deletionvectors.DeletionVectorsIndexFile.DELETION_VECTORS_INDEX;

import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.deletionvectors.DeletionVector;
import org.apache.paimon.deletionvectors.DeletionVectorsIndexFile;
import org.apache.paimon.index.DeletionVectorMeta;
import org.apache.paimon.index.IndexFileHandler;
import org.apache.paimon.index.IndexFileMeta;
import org.apache.paimon.table.source.DeletionFile;

import javax.annotation.Nullable;

import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/** Read-only fixed-snapshot DV counts; metadata counts do not verify bitmap readability. */
public final class PaimonDeletionVectorCounts {
  private PaimonDeletionVectorCounts() {}

  public static Map<String, Long> read(
      IndexFileHandler handler, BinaryRow partition, int bucket, List<IndexFileMeta> files) {
    Map<String, Long> counts = new HashMap<>();
    DeletionVectorsIndexFile index = null;
    Set<String> resolved = new HashSet<>();
    // Paimon 1.4.2 stores nullable cardinalities and projects them without reading bitmaps.
    // Visit newer entries first so overwritten legacy bitmaps never trigger unnecessary reads.
    // Batch only the winning ranges with missing counts from each legacy file.
    // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/table/source/snapshot/SnapshotReaderImpl.java#L686-L704
    // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/deletionvectors/DeletionVectorsIndexFile.java#L98-L143
    for (int i = files.size() - 1; i >= 0; i--) {
      IndexFileMeta file = files.get(i);
      if (file.dvRanges() == null) {
        throw new IllegalArgumentException("Missing deletion-vector ranges");
      }
      Map<String, DeletionFile> missing = new HashMap<>();
      for (DeletionVectorMeta range : file.dvRanges().values()) {
        if (range == null || range.dataFileName() == null || range.dataFileName().isEmpty()) {
          throw new IllegalArgumentException("Invalid deletion-vector file identity");
        }
        if (!resolved.add(range.dataFileName())) {
          continue;
        }
        if (invalidRange(range)) {
          throw new IllegalArgumentException("Invalid deletion-vector metadata");
        }
        if (range.cardinality() != null) {
          counts.put(range.dataFileName(), range.cardinality());
        } else {
          if (index == null) {
            index = handler.dvIndex(partition, bucket);
          }
          missing.put(
              range.dataFileName(),
              new DeletionFile(index.path(file).toString(), range.offset(), range.length(), null));
        }
      }
      if (!missing.isEmpty()) {
        readMissingCounts(index, missing, counts);
      }
    }
    return counts;
  }

  /**
   * Counts for one bucket, populated in manifest order. Only the latest value for each data file
   * survives. Legacy bitmap reads and range failures are deferred to the owning bucket.
   */
  public static final class Prepared {
    private static final Long INVALID_COUNT = -1L;

    private final Map<String, Long> counts = new HashMap<>();
    @Nullable private Map<String, LegacyRange> legacy;
    @Nullable private String invalidEntry;
    private boolean sawInvalidRange;

    public void add(IndexFileMeta file) {
      if (invalidEntry != null) {
        return;
      }
      Map<String, DeletionVectorMeta> ranges = file.dvRanges();
      if (ranges == null) {
        invalidate("Missing deletion-vector ranges");
        return;
      }
      LegacyIndex legacyIndex = null;
      for (DeletionVectorMeta range : ranges.values()) {
        if (range == null || range.dataFileName() == null || range.dataFileName().isEmpty()) {
          invalidate("Invalid deletion-vector file identity");
          return;
        }
        String name = range.dataFileName();
        boolean invalid = invalidRange(range);
        sawInvalidRange |= invalid;
        Long cardinality = range.cardinality();
        if (invalid || cardinality != null) {
          counts.put(name, invalid ? INVALID_COUNT : cardinality);
          if (legacy != null) {
            legacy.remove(name);
            if (legacy.isEmpty()) {
              legacy = null;
            }
          }
        } else {
          counts.remove(name);
          if (legacy == null) {
            legacy = new HashMap<>();
          }
          if (legacyIndex == null) {
            legacyIndex = new LegacyIndex(file.fileName(), file.externalPath());
          }
          legacy.put(name, new LegacyRange(legacyIndex, range.offset(), range.length()));
        }
      }
    }

    private void invalidate(String reason) {
      invalidEntry = reason;
      counts.clear();
      legacy = null;
    }

    public Map<String, Long> resolve(IndexFileHandler handler, BinaryRow partition, int bucket) {
      if (invalidEntry != null) {
        throw new IllegalArgumentException(invalidEntry);
      }
      if (sawInvalidRange && counts.containsValue(INVALID_COUNT)) {
        throw new IllegalArgumentException("Invalid deletion-vector metadata");
      }
      if (legacy != null && !legacy.isEmpty()) {
        DeletionVectorsIndexFile index = handler.dvIndex(partition, bucket);
        Map<LegacyIndex, Map<String, DeletionFile>> byIndex = new HashMap<>();
        for (Map.Entry<String, LegacyRange> entry : legacy.entrySet()) {
          LegacyRange range = entry.getValue();
          Map<String, DeletionFile> missing =
              byIndex.computeIfAbsent(range.index, ignored -> new HashMap<>());
          missing.put(
              entry.getKey(),
              new DeletionFile(range.index.path(index), range.offset, range.length, null));
        }
        for (Map<String, DeletionFile> missing : byIndex.values()) {
          readMissingCounts(index, missing, counts);
        }
      }
      return counts;
    }
  }

  private static final class LegacyIndex {
    private final String fileName;
    @Nullable private final String externalPath;
    @Nullable private String resolvedPath;

    private LegacyIndex(String fileName, @Nullable String externalPath) {
      this.fileName = fileName;
      this.externalPath = externalPath;
    }

    private String path(DeletionVectorsIndexFile index) {
      if (resolvedPath == null) {
        IndexFileMeta location =
            new IndexFileMeta(
                DELETION_VECTORS_INDEX,
                fileName,
                0L,
                0L,
                (LinkedHashMap<String, DeletionVectorMeta>) null,
                externalPath);
        resolvedPath = index.path(location).toString();
      }
      return resolvedPath;
    }
  }

  private static final class LegacyRange {
    private final LegacyIndex index;
    private final int offset;
    private final int length;

    private LegacyRange(LegacyIndex index, int offset, int length) {
      this.index = index;
      this.offset = offset;
      this.length = length;
    }
  }

  private static boolean invalidRange(DeletionVectorMeta range) {
    return range.offset() < 0
        || range.length() <= 0
        || (range.cardinality() != null && range.cardinality() < 0);
  }

  private static void readMissingCounts(
      DeletionVectorsIndexFile index, Map<String, DeletionFile> missing, Map<String, Long> counts) {
    Map<String, DeletionVector> vectors = index.readDeletionVector(missing);
    for (String name : missing.keySet()) {
      counts.put(
          name,
          Objects.requireNonNull(vectors.get(name), "Missing deletion vector").getCardinality());
    }
  }
}
