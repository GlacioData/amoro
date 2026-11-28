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

import static org.apache.amoro.formats.paimon.optimizing.primary.PaimonPrimaryKeyIntervalTestSupport.append;
import static org.apache.amoro.formats.paimon.optimizing.primary.PaimonPrimaryKeyIntervalTestSupport.catalog;
import static org.apache.amoro.formats.paimon.optimizing.primary.PaimonPrimaryKeyIntervalTestSupport.options;
import static org.apache.paimon.deletionvectors.DeletionVectorsIndexFile.DELETION_VECTORS_INDEX;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import org.apache.amoro.formats.paimon.optimizing.PaimonPartitionIndexFileHandler;
import org.apache.paimon.Snapshot;
import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.BinaryRowWriter;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.fs.SeekableInputStream;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.index.HashIndexFile;
import org.apache.paimon.index.IndexFileMeta;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.manifest.FileKind;
import org.apache.paimon.manifest.ManifestEntry;
import org.apache.paimon.manifest.ManifestFileMeta;
import org.apache.paimon.operation.FileStoreScan;
import org.apache.paimon.operation.RestoreFiles;
import org.apache.paimon.operation.WriteRestore;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.table.CatalogEnvironment;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.PrimaryKeyFileStoreTable;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowKind;
import org.apache.paimon.utils.Pair;
import org.apache.paimon.utils.SerializationUtils;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;

/** 使用真实 manifest 对照原生 plan 与生产恢复路径，包含全部文件字段及索引。 */
public class TestPaimonPrimaryKeyRestoreIterator {
  @ParameterizedTest
  @CsvSource({
    "1,false,false,false", "1,false,false,true", "1,false,true,false", "1,false,true,true",
    "1,true,false,false", "1,true,false,true", "1,true,true,false", "1,true,true,true",
    "-1,false,false,false", "-1,false,false,true", "-1,false,true,false", "-1,false,true,true",
    "-1,true,false,false", "-1,true,false,true", "-1,true,true,false", "-1,true,true,true"
  })
  void preparedFilesMatchNativePlan(
      String bucket, boolean dv, boolean drop, boolean partitioned, @TempDir Path warehouse)
      throws Exception {
    try (Catalog catalog = catalog(warehouse)) {
      catalog.createDatabase("db", true);
      Schema.Builder schema =
          Schema.newBuilder()
              .column("p", DataTypes.INT())
              .column("id", DataTypes.INT())
              .column("value", DataTypes.STRING());
      if (partitioned) {
        schema.primaryKey("p", "id").partitionKeys("p");
      } else {
        schema.primaryKey("id");
      }
      Map<String, String> opts = options(false);
      opts.put("bucket", bucket);
      opts.put("deletion-vectors.enabled", String.valueOf(dv));
      opts.put(
          org.apache.paimon.CoreOptions.MANIFEST_DELETE_FILE_DROP_STATS.key(),
          String.valueOf(drop));
      opts.forEach(schema::option);
      Identifier id = Identifier.create("db", "restore");
      catalog.createTable(id, schema.build(), false);
      FileStoreTable table = (FileStoreTable) catalog.getTable(id);
      append(table, row(1), row(2));
      append(table, row(3));
      List<ManifestEntry> initial = table.store().newScan().plan().files();
      BinaryRow partition = initial.get(0).partition().copy();
      // 真实 compact 生成 manifest DELETE，使比较不局限于纯 ADD 快照。
      org.apache.paimon.table.sink.BatchWriteBuilder builder =
          table.copy(Collections.singletonMap("write-only", "false")).newBatchWriteBuilder();
      try (org.apache.paimon.disk.IOManager io =
              org.apache.paimon.disk.IOManager.create(warehouse.toString());
          org.apache.paimon.table.sink.BatchTableWrite writer = builder.newWrite();
          org.apache.paimon.table.sink.BatchTableCommit commit = builder.newCommit()) {
        ((org.apache.paimon.table.sink.InnerTableWrite) writer).withIOManager(io);
        writer.compact(partition, 0, true);
        commit.commit(writer.prepareCommit());
      }
      append(
          table,
          GenericRow.ofKind(
              RowKind.DELETE, 7, 2, org.apache.paimon.data.BinaryString.fromString("value-2")));
      Snapshot snapshot = table.latestSnapshot().get();
      FileStoreScan nativeScan =
          table.store().newScan().withSnapshot(snapshot).withPartitionBucket(partition, 0);
      if (drop) {
        nativeScan.dropStats();
      }
      List<DataFileMeta> expected = new ArrayList<>();
      Integer totalBuckets = WriteRestore.extractDataFiles(nativeScan.plan().files(), expected);
      assertFalse(expected.isEmpty());
      PaimonPrimaryKeySnapshotWriteRestore restore =
          new PaimonPrimaryKeySnapshotWriteRestore(
              table, snapshot.id(), Arrays.asList(unit(partition, 0), unit(partition, 999)));
      RestoreFiles result = restore.restoreFiles(partition, 0, bucket.equals("-1"), dv);
      assertEquals(sorted(expected), sorted(result.dataFiles()));
      assertEquals(totalBuckets, result.totalBuckets());
      assertEquals(snapshot.id(), result.snapshot().id());
      if (bucket.equals("-1")) {
        assertTrue(
            table.store().newIndexFileHandler().scanHashIndex(snapshot, partition, 0).isPresent(),
            "Fixture must contain a persisted HASH_INDEX entry to prove restore skips it");
        assertNull(
            result.dynamicBucketIndex(),
            "Compaction restore must leave dynamicBucketIndex null instead of loading HASH_INDEX");
      }
      if (dv) {
        assertEquals(
            table
                .store()
                .newIndexFileHandler()
                .scan(snapshot, DELETION_VECTORS_INDEX, partition, 0),
            result.deleteVectorsIndex());
      } else {
        assertNull(result.deleteVectorsIndex());
      }
      RestoreFiles empty = restore.restoreFiles(partition, 999, bucket.equals("-1"), dv);
      assertNull(empty.totalBuckets());
      assertNull(empty.dynamicBucketIndex());
      assertEquals(Collections.emptyList(), empty.dataFiles());
      if (dv) {
        assertEquals(Collections.emptyList(), empty.deleteVectorsIndex());
      } else {
        assertNull(empty.deleteVectorsIndex());
      }
      result.dataFiles().clear();
      append(table, row(4));
      RestoreFiles repeated = restore.restoreFiles(partition, 0, bucket.equals("-1"), dv);
      assertEquals(sorted(expected), sorted(repeated.dataFiles()));
      assertEquals(snapshot.id(), repeated.snapshot().id());
      assertThrows(
          IllegalStateException.class,
          () -> restore.restoreFiles(partition, 998, bucket.equals("-1"), dv));
    }
  }

  @Test
  void mismatchedBucketCountsFailLikeNative() {
    ManifestEntry first = mock(ManifestEntry.class);
    ManifestEntry second = mock(ManifestEntry.class);
    when(first.partition()).thenReturn(BinaryRow.EMPTY_ROW);
    when(second.partition()).thenReturn(BinaryRow.EMPTY_ROW);
    when(first.bucket()).thenReturn(0);
    when(second.bucket()).thenReturn(0);
    when(first.totalBuckets()).thenReturn(4);
    when(second.totalBuckets()).thenReturn(8);
    when(first.file()).thenReturn(mock(DataFileMeta.class));
    when(second.file()).thenReturn(mock(DataFileMeta.class));
    List<ManifestEntry> entries = Arrays.asList(first, second);
    RuntimeException expected =
        assertThrows(
            RuntimeException.class,
            () -> WriteRestore.extractDataFiles(entries, new ArrayList<>()));
    org.apache.paimon.utils.Pair<BinaryRow, Integer> unitKey =
        org.apache.paimon.utils.Pair.of(BinaryRow.EMPTY_ROW, 0);
    Map<org.apache.paimon.utils.Pair<BinaryRow, Integer>, List<DataFileMeta>> filesByBucket =
        Collections.singletonMap(unitKey, new ArrayList<>());
    Map<org.apache.paimon.utils.Pair<BinaryRow, Integer>, Integer> totalBuckets =
        new java.util.HashMap<>();
    RuntimeException actual =
        assertThrows(
            IllegalStateException.class,
            () ->
                PaimonPrimaryKeySnapshotWriteRestore.collectDataFiles(
                    entries.iterator(), filesByBucket, totalBuckets, new java.util.HashSet<>()));
    assertEquals(expected.getMessage(), actual.getMessage());

    Map<org.apache.paimon.utils.Pair<BinaryRow, Integer>, Integer> emptyTotals =
        new java.util.HashMap<>();
    PaimonPrimaryKeySnapshotWriteRestore.collectDataFiles(
        Collections.emptyIterator(), filesByBucket, emptyTotals, new java.util.HashSet<>());
    assertNull(emptyTotals.get(unitKey));
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void multiBucketDynamicRestoreBatchesDataAndDvScansAndPreservesHashIndexOnCommit(
      boolean dv, @TempDir Path warehouse) throws Exception {
    try (Catalog catalog = catalog(warehouse)) {
      catalog.createDatabase("db", true);
      Map<String, String> opts = options(false);
      opts.put("bucket", "-1");
      opts.put("dynamic-bucket.target-row-num", "2");
      opts.put("deletion-vectors.enabled", String.valueOf(dv));
      Schema.Builder schema =
          Schema.newBuilder()
              .column("p", DataTypes.INT())
              .column("id", DataTypes.INT())
              .column("value", DataTypes.STRING())
              .primaryKey("p", "id")
              .partitionKeys("p");
      opts.forEach(schema::option);
      Identifier id = Identifier.create("db", "dyn_batch");
      catalog.createTable(id, schema.build(), false);
      FileStoreTable table = (FileStoreTable) catalog.getTable(id);

      writeDynamicBuckets(
          table,
          warehouse,
          Pair.of(0, rowWithPartition(1, 1)),
          Pair.of(0, rowWithPartition(1, 2)),
          Pair.of(1, rowWithPartition(1, 3)),
          Pair.of(1, rowWithPartition(1, 4)),
          Pair.of(0, rowWithPartition(2, 10)),
          Pair.of(0, rowWithPartition(2, 11)),
          Pair.of(1, rowWithPartition(2, 12)),
          Pair.of(1, rowWithPartition(2, 13)));
      writeDynamicBuckets(
          table,
          warehouse,
          Pair.of(
              0, GenericRow.of(1, 2, org.apache.paimon.data.BinaryString.fromString("updated-2"))),
          Pair.of(
              1,
              GenericRow.of(2, 12, org.apache.paimon.data.BinaryString.fromString("updated-12"))));

      Snapshot beforeCompact = table.latestSnapshot().get();
      Set<Pair<BinaryRow, Integer>> realBuckets = new HashSet<>();
      for (ManifestEntry entry :
          table.store().newScan().withSnapshot(beforeCompact).plan().files()) {
        realBuckets.add(Pair.of(entry.partition().copy(), entry.bucket()));
      }
      assertTrue(
          realBuckets.size() >= 4, "Expected at least 4 dynamic buckets across 2 partitions");

      Set<String> hashIndexFilesBefore =
          collectHashIndexFileNames(table, beforeCompact, realBuckets);
      assertFalse(hashIndexFilesBefore.isEmpty(), "Expected HASH_INDEX files before compaction");

      ProbeFileIO probeIo = new ProbeFileIO(hashIndexFilesBefore);
      FileStoreTable probedTable =
          new PrimaryKeyFileStoreTable(
              probeIo, table.location(), table.schema(), CatalogEnvironment.empty());

      List<PaimonBucketCompactionUnit> units = new ArrayList<>();
      for (Pair<BinaryRow, Integer> pair : realBuckets) {
        units.add(unit(pair.getKey(), pair.getValue()));
      }
      BinaryRow p1 = intPartition(1);
      units.add(unit(p1, 999));

      PaimonPrimaryKeySnapshotWriteRestore restore =
          new PaimonPrimaryKeySnapshotWriteRestore(probedTable, beforeCompact.id(), units, null);

      assertEquals(
          0,
          probeIo.hashIndexOpens.get(),
          "Compaction restore must never open remote HASH_INDEX files");
      assertEquals(
          dv ? 1 : 0,
          probeIo.indexManifestOpens.get(),
          "Multi-bucket restore must read index-manifest at most once when DV is enabled and zero times otherwise");
      assertTrue(
          probeIo.manifestListOpens.get() <= 2,
          "Multi-bucket restore must issue 1 batched manifest-list scan instead of per-bucket scans, got "
              + probeIo.manifestListOpens.get());

      for (Pair<BinaryRow, Integer> pair : realBuckets) {
        RestoreFiles restored = restore.restoreFiles(pair.getKey(), pair.getValue(), true, dv);
        assertNull(restored.dynamicBucketIndex());
        assertFalse(restored.dataFiles().isEmpty());
      }
      RestoreFiles emptyBucket = restore.restoreFiles(p1, 999, true, dv);
      assertTrue(emptyBucket.dataFiles().isEmpty());
      assertNull(emptyBucket.totalBuckets());
      assertNull(emptyBucket.dynamicBucketIndex());

      List<PaimonBucketCompactionUnit> duplicateUnits = Arrays.asList(unit(p1, 0), unit(p1, 0));
      assertThrows(
          IllegalStateException.class,
          () ->
              new PaimonPrimaryKeySnapshotWriteRestore(
                  probedTable, beforeCompact.id(), duplicateUnits));

      List<String> expectedMergedRows =
          Arrays.asList(
              "1:1:v-1-1",
              "1:2:updated-2",
              "1:3:v-1-3",
              "1:4:v-1-4",
              "2:10:v-2-10",
              "2:11:v-2-11",
              "2:12:updated-12",
              "2:13:v-2-13");
      org.apache.paimon.table.sink.BatchWriteBuilder writeBuilder =
          table.copy(Collections.singletonMap("write-only", "false")).newBatchWriteBuilder();
      try (org.apache.paimon.disk.IOManager ioManager =
              org.apache.paimon.disk.IOManager.create(warehouse.toString());
          org.apache.paimon.table.sink.BatchTableWrite writer = writeBuilder.newWrite();
          org.apache.paimon.table.sink.BatchTableCommit commit = writeBuilder.newCommit()) {
        org.apache.paimon.table.sink.InnerTableWrite innerWriter =
            (org.apache.paimon.table.sink.InnerTableWrite) writer;
        innerWriter.withIOManager(ioManager);
        innerWriter.withWriteRestore(restore);
        for (Pair<BinaryRow, Integer> pair : realBuckets) {
          writer.compact(pair.getKey(), pair.getValue(), true);
        }
        commit.commit(writer.prepareCommit());
      }

      Snapshot afterCompact = table.latestSnapshot().get();
      assertEquals(beforeCompact.id() + 1, afterCompact.id());
      assertEquals(
          hashIndexFilesBefore,
          collectHashIndexFileNames(table, afterCompact, realBuckets),
          "HASH_DYNAMIC compaction commit must leave existing HASH_INDEX files intact");
      assertEquals(expectedMergedRows, readPartitionedStringRows(table));
    }
  }

  @Test
  void batchedPrepareRejectsMismatchedTotalBucketsWithIllegalStateException(@TempDir Path warehouse)
      throws Exception {
    try (Catalog catalog = catalog(warehouse)) {
      catalog.createDatabase("db", true);
      Map<String, String> opts = options(false);
      opts.put("bucket", "2");
      Schema.Builder schema =
          Schema.newBuilder()
              .column("id", DataTypes.INT())
              .column("value", DataTypes.STRING())
              .primaryKey("id");
      opts.forEach(schema::option);
      Identifier id = Identifier.create("db", "mismatch_total_buckets");
      catalog.createTable(id, schema.build(), false);
      FileStoreTable table = (FileStoreTable) catalog.getTable(id);
      append(
          table,
          GenericRow.of(1, org.apache.paimon.data.BinaryString.fromString("v1")),
          GenericRow.of(2, org.apache.paimon.data.BinaryString.fromString("v2")));
      List<ManifestEntry> existing = table.store().newScan().plan().files();
      DataFileMeta sampleFile = existing.get(0).file();

      List<ManifestFileMeta> badManifests =
          table
              .store()
              .manifestFileFactory()
              .create()
              .write(
                  Arrays.asList(
                      ManifestEntry.create(FileKind.ADD, BinaryRow.EMPTY_ROW, 0, 2, sampleFile),
                      ManifestEntry.create(
                          FileKind.ADD,
                          BinaryRow.EMPTY_ROW,
                          0,
                          4,
                          sampleFile.copy(Collections.emptyList()))));
      Pair<String, Long> base = table.store().manifestListFactory().create().write(badManifests);
      Pair<String, Long> delta =
          table.store().manifestListFactory().create().write(Collections.emptyList());
      Snapshot corruptSnapshot =
          new Snapshot(
              99L,
              table.schema().id(),
              base.getLeft(),
              base.getRight(),
              delta.getLeft(),
              delta.getRight(),
              null,
              null,
              null,
              "test",
              1L,
              Snapshot.CommitKind.APPEND,
              System.currentTimeMillis(),
              2L,
              2L,
              null,
              null,
              null,
              null,
              null);
      table
          .fileIO()
          .overwriteFileUtf8(table.snapshotManager().snapshotPath(99L), corruptSnapshot.toJson());

      assertThrows(
          IllegalStateException.class,
          () ->
              new PaimonPrimaryKeySnapshotWriteRestore(
                  table, 99L, Collections.singletonList(unit(BinaryRow.EMPTY_ROW, 0))));
    }
  }

  @Test
  void partitionedDvRestoreSkipsNonTargetPartitionAndHashIndexRows(@TempDir Path warehouse)
      throws Exception {
    try (Catalog catalog = catalog(warehouse)) {
      catalog.createDatabase("db", true);
      Schema schema =
          Schema.newBuilder()
              .column("p", DataTypes.INT())
              .column("id", DataTypes.INT())
              .column("value", DataTypes.STRING())
              .primaryKey("p", "id")
              .partitionKeys("p")
              .option("bucket", "-1")
              .option("deletion-vectors.enabled", "true")
              .option("write-only", "false")
              .build();
      Identifier id = Identifier.create("db", "dv_partition_filter");
      catalog.createTable(id, schema, false);
      FileStoreTable table = (FileStoreTable) catalog.getTable(id);

      writeDynamicBuckets(
          table,
          warehouse,
          Pair.of(0, rowWithPartition(1, 1)),
          Pair.of(0, rowWithPartition(1, 2)),
          Pair.of(0, rowWithPartition(2, 10)),
          Pair.of(0, rowWithPartition(2, 11)));
      writeDynamicBuckets(
          table,
          warehouse,
          Pair.of(
              0, GenericRow.of(1, 2, org.apache.paimon.data.BinaryString.fromString("updated-2"))),
          Pair.of(
              0,
              GenericRow.of(2, 11, org.apache.paimon.data.BinaryString.fromString("updated-11"))));

      Snapshot snapshot = table.latestSnapshot().get();
      BinaryRow p1 = intPartition(1);
      BinaryRow p2 = intPartition(2);
      assertFalse(
          table
              .store()
              .newIndexFileHandler()
              .scan(snapshot, DELETION_VECTORS_INDEX, p1, 0)
              .isEmpty(),
          "Expected real DV index entry in partition 1");
      assertFalse(
          table
              .store()
              .newIndexFileHandler()
              .scan(snapshot, DELETION_VECTORS_INDEX, p2, 0)
              .isEmpty(),
          "Expected real DV index entry in partition 2");

      PaimonPartitionIndexFileHandler p1Handler =
          PaimonPartitionIndexFileHandler.forPartitions(table, Collections.singleton(p1));
      List<org.apache.paimon.manifest.IndexManifestEntry> p1DvEntries =
          p1Handler.scan(snapshot, DELETION_VECTORS_INDEX);
      assertEquals(1, p1DvEntries.size());
      assertTrue(
          p1Handler.skippedRowCount() >= 3,
          "Expected HASH_INDEX entries and non-target partition DV entry to be skipped at InternalRow level, got "
              + p1Handler.skippedRowCount());
      assertEquals(1, p1Handler.deserializedEntryCount());
      for (org.apache.paimon.manifest.IndexManifestEntry entry :
          p1Handler.readManifest(snapshot.indexManifest())) {
        assertEquals(p1, entry.partition());
      }
      for (org.apache.paimon.manifest.IndexManifestEntry entry :
          p1Handler.readManifestWithIOException(snapshot.indexManifest())) {
        assertEquals(p1, entry.partition());
      }

      Set<String> hashFiles =
          collectHashIndexFileNames(
              table, snapshot, new HashSet<>(Arrays.asList(Pair.of(p1, 0), Pair.of(p2, 0))));
      ProbeFileIO probeIo = new ProbeFileIO(hashFiles);
      FileStoreTable probedTable =
          new PrimaryKeyFileStoreTable(
              probeIo, table.location(), table.schema(), CatalogEnvironment.empty());
      PaimonPrimaryKeySnapshotWriteRestore p1Restore =
          new PaimonPrimaryKeySnapshotWriteRestore(
              probedTable, snapshot.id(), Collections.singletonList(unit(p1, 0)));
      assertEquals(0, probeIo.hashIndexOpens.get());
      assertEquals(1, probeIo.indexManifestOpens.get());
      assertEquals(
          table.store().newIndexFileHandler().scan(snapshot, DELETION_VECTORS_INDEX, p1, 0),
          p1Restore.restoreFiles(p1, 0, true, true).deleteVectorsIndex());
    }
  }

  @SafeVarargs
  private static void writeDynamicBuckets(
      FileStoreTable table, Path ioDir, Pair<Integer, GenericRow>... bucketedRows)
      throws Exception {
    org.apache.paimon.table.sink.BatchWriteBuilder builder = table.newBatchWriteBuilder();
    try (org.apache.paimon.disk.IOManager ioManager =
            org.apache.paimon.disk.IOManager.create(ioDir.toString());
        org.apache.paimon.table.sink.BatchTableWrite write = builder.newWrite();
        org.apache.paimon.table.sink.BatchTableCommit commit = builder.newCommit()) {
      ((org.apache.paimon.table.sink.InnerTableWrite) write).withIOManager(ioManager);
      for (Pair<Integer, GenericRow> item : bucketedRows) {
        write.write(item.getRight(), item.getLeft());
      }
      commit.commit(write.prepareCommit());
    }
  }

  private static List<String> readPartitionedStringRows(FileStoreTable table) throws IOException {
    List<String> rows = new ArrayList<>();
    org.apache.paimon.table.source.ReadBuilder read = table.newReadBuilder();
    try (org.apache.paimon.reader.RecordReader<org.apache.paimon.data.InternalRow> reader =
        read.newRead().createReader(read.newScan().plan())) {
      reader.forEachRemaining(
          row -> rows.add(row.getInt(0) + ":" + row.getInt(1) + ":" + row.getString(2)));
    }
    Collections.sort(rows);
    return rows;
  }

  private static GenericRow rowWithPartition(int p, int id) {
    return GenericRow.of(
        p, id, org.apache.paimon.data.BinaryString.fromString("v-" + p + "-" + id));
  }

  private static BinaryRow intPartition(int p) {
    BinaryRow row = new BinaryRow(1);
    BinaryRowWriter writer = new BinaryRowWriter(row);
    writer.writeInt(0, p);
    writer.complete();
    return row;
  }

  private static Set<String> collectHashIndexFileNames(
      FileStoreTable table, Snapshot snapshot, Set<Pair<BinaryRow, Integer>> buckets) {
    Set<String> names = new HashSet<>();
    for (Pair<BinaryRow, Integer> pair : buckets) {
      table.store().newIndexFileHandler()
          .scan(snapshot, HashIndexFile.HASH_INDEX, pair.getKey(), pair.getValue()).stream()
          .map(IndexFileMeta::fileName)
          .forEach(names::add);
    }
    return names;
  }

  private static final class ProbeFileIO extends LocalFileIO {
    private static final long serialVersionUID = 1L;
    private final Set<String> hashIndexNames;
    private final AtomicInteger hashIndexOpens = new AtomicInteger();
    private final AtomicInteger indexManifestOpens = new AtomicInteger();
    private final AtomicInteger manifestListOpens = new AtomicInteger();

    private ProbeFileIO(Set<String> hashIndexNames) {
      this.hashIndexNames = hashIndexNames;
    }

    @Override
    public SeekableInputStream newInputStream(org.apache.paimon.fs.Path path) throws IOException {
      String name = path.getName();
      if (hashIndexNames.contains(name)) {
        hashIndexOpens.incrementAndGet();
      } else if (name.startsWith("index-manifest-")) {
        indexManifestOpens.incrementAndGet();
      } else if (name.startsWith("manifest-list-")) {
        manifestListOpens.incrementAndGet();
      }
      return super.newInputStream(path);
    }
  }

  private static GenericRow row(int id) {
    return GenericRow.of(7, id, org.apache.paimon.data.BinaryString.fromString("value-" + id));
  }

  private static PaimonBucketCompactionUnit unit(BinaryRow partition, int bucket) {
    return new PaimonBucketCompactionUnit(
        SerializationUtils.serializeBinaryRow(partition), bucket, 1, 1L, 1L, 1L);
  }

  private static List<DataFileMeta> sorted(List<DataFileMeta> files) {
    List<DataFileMeta> copy = new ArrayList<>(files);
    copy.sort(Comparator.comparing(DataFileMeta::fileName));
    return copy;
  }
}
