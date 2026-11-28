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

package org.apache.amoro.formats.paimon.optimizing;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.Snapshot;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.index.IndexFileHandler;
import org.apache.paimon.manifest.IndexManifestEntry;
import org.apache.paimon.manifest.IndexManifestFile;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataTypeRoot;
import org.apache.paimon.utils.Filter;
import org.apache.paimon.utils.IndexFilePathFactories;
import org.apache.paimon.utils.SerializationUtils;
import org.apache.paimon.utils.SnapshotManager;

import javax.annotation.Nullable;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.function.Consumer;

/**
 * Partition-filtered {@link IndexFileHandler} for targeted deletion-vector manifest reads across
 * unaware-bucket and primary-key tables.
 *
 * <p>Paimon 1.4.2 {@code BaseAppendDeleteFileMaintainer.forUnawareAppend} and {@code
 * IndexFileHandler#scan(Snapshot, String, Set)} both delegate to {@code
 * IndexFileHandler#scan(Snapshot, String)}, which reads the entire {@code index-manifest} and
 * deserializes {@code LinkedHashMap<String, DeletionVectorMeta> dvRanges} for every partition and
 * index type before filtering in memory:
 *
 * <ul>
 *   <li><a
 *       href="https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/index/IndexFileHandler.java#L95-L185">IndexFileHandler.java#L95-L185</a>
 *   <li><a
 *       href="https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/deletionvectors/append/BaseAppendDeleteFileMaintainer.java#L60-L82">BaseAppendDeleteFileMaintainer.java#L60-L82</a>
 *   <li><a
 *       href="https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/manifest/IndexManifestEntrySerializer.java#L52-L99">IndexManifestEntrySerializer.java#L52-L99</a>
 *   <li><a
 *       href="https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/utils/ObjectsFile.java#L211-L237">ObjectsFile.java#L211-L237</a>
 * </ul>
 *
 * <p>Because {@code VersionedObjectSerializer} prepends the 4-byte schema version at slot {@code
 * 0}, outer {@link InternalRow} slot {@code 2} holds {@link
 * SerializationUtils#serializeBinaryRow(BinaryRow)} (with its 4-byte field-count prefix) and slot
 * {@code 4} holds {@code indexType}. Evaluating both scalars inside {@code rowFilter} skips {@code
 * IndexManifestEntrySerializer#fromRow} and slot {@code 8} ({@code dvRanges}) deserialization for
 * non-target partitions and non-matching index types.
 */
public final class PaimonPartitionIndexFileHandler extends IndexFileHandler {

  private static final int SUPPORTED_SERIALIZER_VERSION = 1;
  private static final int VERSION_ORDINAL = 0;
  private static final int SCHEMA_PARTITION_INDEX = 1;
  private static final int SCHEMA_INDEX_TYPE_INDEX = 3;
  private static final int PARTITION_BYTES_ORDINAL = SCHEMA_PARTITION_INDEX + 1;
  private static final int INDEX_TYPE_ORDINAL = SCHEMA_INDEX_TYPE_INDEX + 1;

  static {
    verifyIndexManifestSchema();
  }

  private final SnapshotManager snapshotManager;
  private final IndexManifestFile indexManifestFile;
  @Nullable private final BinaryRow singlePartition;
  @Nullable private final byte[] singlePartitionBytes;
  @Nullable private final Set<BinaryRow> targetPartitions;
  @Nullable private final Set<ByteBuffer> targetPartitionBytes;

  private int inspectedRowCount;
  private int skippedRowCount;
  private int deserializedEntryCount;

  private PaimonPartitionIndexFileHandler(
      FileStoreTable table,
      CoreOptions coreOptions,
      IndexManifestFile indexManifestFile,
      @Nullable BinaryRow singlePartition,
      @Nullable byte[] singlePartitionBytes,
      @Nullable Set<BinaryRow> targetPartitions,
      @Nullable Set<ByteBuffer> targetPartitionBytes) {
    super(
        table.fileIO(),
        table.snapshotManager(),
        indexManifestFile,
        new IndexFilePathFactories(table.store().pathFactory()),
        coreOptions.dvIndexFileTargetSize(),
        coreOptions.deletionVectorBitmap64());
    this.snapshotManager = table.snapshotManager();
    this.indexManifestFile = indexManifestFile;
    this.singlePartition = singlePartition;
    this.singlePartitionBytes = singlePartitionBytes;
    this.targetPartitions = targetPartitions;
    this.targetPartitionBytes = targetPartitionBytes;
  }

  private static void verifyIndexManifestSchema() {
    List<DataField> fields = IndexManifestEntry.SCHEMA.getFields();
    if (fields.size() <= SCHEMA_INDEX_TYPE_INDEX) {
      throw new IllegalStateException(
          "Unexpected Paimon IndexManifestEntry.SCHEMA field count: " + fields.size());
    }
    DataField partitionField = fields.get(SCHEMA_PARTITION_INDEX);
    DataField indexTypeField = fields.get(SCHEMA_INDEX_TYPE_INDEX);
    if (!"_PARTITION".equals(partitionField.name())
        || partitionField.type().getTypeRoot() != DataTypeRoot.VARBINARY
        || !"_INDEX_TYPE".equals(indexTypeField.name())
        || indexTypeField.type().getTypeRoot() != DataTypeRoot.VARCHAR) {
      throw new IllegalStateException(
          "Unexpected Paimon IndexManifestEntry.SCHEMA layout: partition="
              + partitionField
              + ", indexType="
              + indexTypeField);
    }
  }

  public static PaimonPartitionIndexFileHandler forPartition(
      FileStoreTable table, BinaryRow targetPartition) {
    Objects.requireNonNull(table, "table");
    BinaryRow copied = Objects.requireNonNull(targetPartition, "targetPartition").copy();
    byte[] encoded = SerializationUtils.serializeBinaryRow(copied);
    // Aligns with AbstractFileStore#newIndexFileHandler:
    // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/AbstractFileStore.java#L234-L242
    IndexManifestFile manifestFile = table.store().indexManifestFileFactory().create();
    return new PaimonPartitionIndexFileHandler(
        table, table.coreOptions(), manifestFile, copied, encoded, null, null);
  }

  public static PaimonPartitionIndexFileHandler forPartitions(
      FileStoreTable table, Collection<BinaryRow> partitions) {
    Objects.requireNonNull(table, "table");
    Objects.requireNonNull(partitions, "partitions");
    if (partitions.size() == 1) {
      return forPartition(table, partitions.iterator().next());
    }
    Set<BinaryRow> copiedPartitions = new HashSet<>(Math.max(16, partitions.size() * 2));
    Set<ByteBuffer> encodedPartitions = new HashSet<>(Math.max(16, partitions.size() * 2));
    for (BinaryRow partition : partitions) {
      BinaryRow copy = Objects.requireNonNull(partition, "partition").copy();
      copiedPartitions.add(copy);
      encodedPartitions.add(ByteBuffer.wrap(SerializationUtils.serializeBinaryRow(copy)));
    }
    IndexManifestFile manifestFile = table.store().indexManifestFileFactory().create();
    return new PaimonPartitionIndexFileHandler(
        table, table.coreOptions(), manifestFile, null, null, copiedPartitions, encodedPartitions);
  }

  public static PaimonPartitionIndexFileHandler forUnawarePartition(
      FileStoreTable table, BinaryRow targetPartition) {
    return forPartition(table, targetPartition);
  }

  public static PaimonPartitionIndexFileHandler forUnawarePartitions(
      FileStoreTable table, Collection<BinaryRow> partitions) {
    return forPartitions(table, partitions);
  }

  @Override
  public List<IndexManifestEntry> scan(@Nullable Snapshot snapshot, String indexType) {
    BinaryString expectedType = BinaryString.fromString(Objects.requireNonNull(indexType));
    return scanFiltered(
        snapshot, expectedType, entry -> indexType.equals(entry.indexFile().indexType()));
  }

  @Override
  public List<IndexManifestEntry> scan(
      @Nullable Snapshot snapshot, Filter<IndexManifestEntry> filter) {
    Objects.requireNonNull(filter, "filter");
    return scanFiltered(snapshot, null, filter);
  }

  /** Visits matching entries in manifest order without retaining a list of deserialized rows. */
  public void forEach(Snapshot snapshot, String indexType, Consumer<IndexManifestEntry> consumer) {
    BinaryString expectedType = BinaryString.fromString(Objects.requireNonNull(indexType));
    scanFiltered(
        snapshot,
        expectedType,
        entry -> {
          if (indexType.equals(entry.indexFile().indexType())) {
            consumer.accept(entry);
          }
          // Paimon's ObjectsFile/ObjectsCache invoke this filter in order and collect only matches.
          return false;
        });
  }

  @Override
  public List<IndexManifestEntry> scanEntries() {
    return scanFiltered(snapshotManager.latestSnapshot(), null, Filter.alwaysTrue());
  }

  @Override
  public List<IndexManifestEntry> readManifest(String indexManifest) {
    return readManifestFiltered(
        Objects.requireNonNull(indexManifest, "indexManifest"), null, Filter.alwaysTrue());
  }

  @Override
  public List<IndexManifestEntry> readManifestWithIOException(String indexManifest)
      throws IOException {
    Objects.requireNonNull(indexManifest, "indexManifest");
    try {
      return readManifestFiltered(indexManifest, null, Filter.alwaysTrue());
    } catch (UncheckedIOException e) {
      throw e.getCause();
    } catch (RuntimeException e) {
      if (e.getCause() instanceof IOException) {
        throw (IOException) e.getCause();
      }
      throw e;
    }
  }

  private List<IndexManifestEntry> scanFiltered(
      @Nullable Snapshot snapshot,
      @Nullable BinaryString expectedType,
      Filter<IndexManifestEntry> callerFilter) {
    if (snapshot == null) {
      return Collections.emptyList();
    }
    String indexManifest = snapshot.indexManifest();
    if (indexManifest == null) {
      return Collections.emptyList();
    }
    return readManifestFiltered(indexManifest, expectedType, callerFilter);
  }

  private List<IndexManifestEntry> readManifestFiltered(
      String indexManifest,
      @Nullable BinaryString expectedType,
      Filter<IndexManifestEntry> callerFilter) {
    if (singlePartition == null && (targetPartitions == null || targetPartitions.isEmpty())) {
      return Collections.emptyList();
    }
    Filter<InternalRow> rowFilter =
        row -> {
          inspectedRowCount++;
          // Delegate unknown serializer versions to IndexManifestEntrySerializer#convertFrom so
          // Paimon's native UnsupportedOperationException is preserved.
          if (row.isNullAt(VERSION_ORDINAL)
              || row.getInt(VERSION_ORDINAL) != SUPPORTED_SERIALIZER_VERSION) {
            deserializedEntryCount++;
            return true;
          }
          if ((expectedType != null
                  && (row.isNullAt(INDEX_TYPE_ORDINAL)
                      || !expectedType.equals(row.getString(INDEX_TYPE_ORDINAL))))
              || row.isNullAt(PARTITION_BYTES_ORDINAL)
              || !matchesPartitionBytes(row.getBinary(PARTITION_BYTES_ORDINAL))) {
            skippedRowCount++;
            return false;
          }
          deserializedEntryCount++;
          return true;
        };
    Filter<IndexManifestEntry> entryFilter =
        entry -> matchesPartition(entry.partition()) && callerFilter.test(entry);
    return indexManifestFile.read(indexManifest, null, rowFilter, entryFilter);
  }

  private boolean matchesPartitionBytes(byte[] candidateBytes) {
    if (singlePartitionBytes != null) {
      return Arrays.equals(singlePartitionBytes, candidateBytes);
    }
    return targetPartitionBytes != null
        && targetPartitionBytes.contains(ByteBuffer.wrap(candidateBytes));
  }

  private boolean matchesPartition(BinaryRow partition) {
    if (singlePartition != null) {
      return singlePartition.equals(partition);
    }
    return targetPartitions != null && targetPartitions.contains(partition);
  }

  public int inspectedRowCount() {
    return inspectedRowCount;
  }

  public int skippedRowCount() {
    return skippedRowCount;
  }

  public int deserializedEntryCount() {
    return deserializedEntryCount;
  }
}
