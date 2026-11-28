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
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.spy;

import org.apache.amoro.config.OptimizingConfig;
import org.apache.amoro.formats.paimon.optimizing.health.PaimonHealthEvaluationContext;
import org.apache.amoro.optimizing.OptimizingType;
import org.apache.paimon.Snapshot;
import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.io.CompactIncrement;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.io.DataIncrement;
import org.apache.paimon.manifest.ManifestEntry;
import org.apache.paimon.manifest.ManifestFileMeta;
import org.apache.paimon.manifest.PartitionEntry;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.stats.SimpleStats;
import org.apache.paimon.table.CatalogEnvironment;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.PrimaryKeyFileStoreTable;
import org.apache.paimon.table.sink.BatchTableCommit;
import org.apache.paimon.table.sink.CommitMessageImpl;
import org.apache.paimon.table.source.ScanMode;
import org.apache.paimon.table.source.snapshot.SnapshotReader;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowKind;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.file.Path;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

/** 主键 manifest 内存修正的独立行为回归；真实数据扫描，仅水位故障使用注入。 */
class TestPaimonPrimaryKeyManifestMemory {

  @ParameterizedTest
  @ValueSource(ints = {1, -1})
  void fullLoadsWatermarksOnlyWhenDueAndKeepsCapturedSnapshot(int buckets, @TempDir Path path)
      throws Exception {
    try (Catalog catalog = catalog(path)) {
      FileStoreTable raw = table(catalog, buckets, true, 100, 200);
      append(raw, row(1));
      WatermarkReads reads = new WatermarkReads(raw);
      PaimonHealthEvaluationContext context = context(reads.table);
      PaimonPrimaryKeySnapshotAnalysis analysis =
          PaimonPrimaryKeySnapshotAnalysis.analyze(reads.table, context);
      assertTrue(analysis.validForPlanning());
      assertEquals(0, reads.calls.get(), "健康分析不应预读 FULL 分区水位");
      long firstPlanTime = context.snapshotTimeMillis() + 10_000L;
      assertFalse(
          evaluate(reads.table, context, analysis, 1000, firstPlanTime, firstPlanTime).necessary());
      assertEquals(0, reads.calls.get());

      append(raw, row(2));
      assertTrue(raw.latestSnapshot().get().id() > context.snapshotId());
      PaimonPrimaryKeyOptimizingEvaluation full =
          evaluate(reads.table, context, analysis, 1000, firstPlanTime, firstPlanTime + 1000L);
      assertTrue(full.necessary());
      assertEquals(OptimizingType.FULL, full.optimizingType());
      assertEquals(context.snapshotId(), full.targetSnapshotId());
      assertEquals(1, full.units().get(0).getFileCount());
      assertEquals(
          0,
          reads.calls.get(),
          "M-08: inline partitionWatermarks from single-pass scan must avoid a second manifest scan");
      assertTrue(
          evaluate(reads.table, context, analysis, 1000, 0, firstPlanTime + 2000L).necessary());
      assertEquals(0, reads.calls.get());

      // Fallback path when analysis has no inline watermarks still pins the captured snapshot.
      PaimonPrimaryKeySnapshotAnalysis withoutInline = analysis.withoutPartitionWatermarks();
      PaimonPrimaryKeyOptimizingEvaluation fallbackFull =
          evaluate(reads.table, context, withoutInline, 1000, firstPlanTime, firstPlanTime + 1000L);
      assertTrue(fallbackFull.necessary());
      assertEquals(context.snapshotId(), reads.snapshotId);
      assertEquals(1, reads.calls.get());
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void disabledFullOrAbsentIdleTimeDoesNotReadWatermarks(boolean disabled, @TempDir Path path)
      throws Exception {
    try (Catalog catalog = catalog(path)) {
      FileStoreTable raw = table(catalog, 1, disabled, 100, 200);
      append(raw, row(1));
      WatermarkReads reads = new WatermarkReads(raw);
      PaimonHealthEvaluationContext context = context(reads.table);
      PaimonPrimaryKeySnapshotAnalysis analysis =
          PaimonPrimaryKeySnapshotAnalysis.analyze(reads.table, context);
      assertFalse(
          evaluate(
                  reads.table,
                  context,
                  analysis,
                  disabled ? -1 : 1000,
                  0,
                  context.snapshotTimeMillis() + 10_000L)
              .necessary());
      assertEquals(0, reads.calls.get());
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void ordinaryCompactionTakesPriorityWithoutWatermarkRead(boolean major, @TempDir Path path)
      throws Exception {
    try (Catalog catalog = catalog(path)) {
      FileStoreTable raw = table(catalog, 1, true, 2, major ? 2 : 10);
      append(raw, row(1));
      append(raw, row(2));
      append(raw, row(3));
      WatermarkReads reads = new WatermarkReads(raw);
      PaimonHealthEvaluationContext context = context(reads.table);
      PaimonPrimaryKeySnapshotAnalysis analysis =
          PaimonPrimaryKeySnapshotAnalysis.analyze(reads.table, context);
      PaimonPrimaryKeyOptimizingEvaluation evaluation =
          evaluate(reads.table, context, analysis, 1000, 0, context.snapshotTimeMillis() + 10_000L);
      assertTrue(evaluation.necessary());
      assertEquals(
          major ? OptimizingType.MAJOR : OptimizingType.MINOR, evaluation.optimizingType());
      assertEquals(0, reads.calls.get());
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void watermarkFailureOrMissingPartitionKeepsHealthAndCanRetry(boolean failure, @TempDir Path path)
      throws Exception {
    try (Catalog catalog = catalog(path)) {
      FileStoreTable raw = table(catalog, 1, true, 100, 200);
      append(raw, row(1));
      WatermarkReads reads = new WatermarkReads(raw);
      PaimonHealthEvaluationContext context = context(reads.table);
      PaimonPrimaryKeySnapshotAnalysis analysis =
          PaimonPrimaryKeySnapshotAnalysis.analyze(reads.table, context)
              .withoutPartitionWatermarks();
      reads.fail = failure;
      reads.missing = !failure;
      long planTime = context.snapshotTimeMillis() + 10_000L;
      PaimonPrimaryKeyOptimizingEvaluation rejected =
          evaluate(reads.table, context, analysis, 1000, 0, planTime);
      assertFalse(rejected.necessary());
      assertEquals(1, reads.calls.get());
      assertEquals(analysis.healthDetails(), rejected.analysis().get().healthDetails());
      assertEquals(context.snapshotId(), rejected.targetSnapshotId());
      reads.fail = false;
      reads.missing = false;
      assertTrue(evaluate(reads.table, context, analysis, 1000, 0, planTime).necessary());
      assertEquals(2, reads.calls.get());
    }
  }

  @ParameterizedTest
  @ValueSource(ints = {1, -1})
  void analysisDropsOnlyValueStatisticsAndPreservesRealHealth(int buckets, @TempDir Path path)
      throws Exception {
    try (Catalog catalog = catalog(path)) {
      FileStoreTable raw = table(catalog, buckets, true, 100, 200);
      append(raw, row(1), row(2));
      append(
          raw,
          GenericRow.ofKind(
              RowKind.DELETE, BinaryString.fromString("p"), 2, BinaryString.fromString("removed")));
      PaimonHealthEvaluationContext context = context(raw);
      Map<String, DataFileMeta> originals = new HashMap<>();
      for (ManifestEntry entry :
          raw.store().newScan().withSnapshot(context.snapshot().get()).plan().files()) {
        originals.put(entry.file().fileName(), entry.file());
      }
      assertTrue(
          originals.values().stream()
              .anyMatch(file -> !file.valueStats().equals(SimpleStats.EMPTY_STATS)));
      assertTrue(
          originals.values().stream().anyMatch(file -> file.deleteRowCount().orElse(0L) > 0L));
      FileStoreTable fullStatsTable = spy(raw);
      doAnswer(
              invocation -> {
                SnapshotReader reader = spy(raw.newSnapshotReader());
                doReturn(reader).when(reader).dropStats();
                return reader;
              })
          .when(fullStatsTable)
          .newSnapshotReader();
      PaimonPrimaryKeySnapshotAnalysis expected =
          PaimonPrimaryKeySnapshotAnalysis.analyze(fullStatsTable, context);
      PaimonPrimaryKeySnapshotAnalysis actual =
          PaimonPrimaryKeySnapshotAnalysis.analyze(raw, context);
      assertTrue(expected.validForPlanning());
      assertEquals(expected.key(), actual.key());
      // Independent scans have different evaluation times but must retain identical facts.
      assertEquals(
          expected.healthDetails().withStructure(null), actual.healthDetails().withStructure(null));
      assertEquals(
          expected.healthDetails().getStructure().getBands(),
          actual.healthDetails().getStructure().getBands());
      assertEquals(
          expected.healthDetails().getStructure().getProblems(),
          actual.healthDetails().getStructure().getProblems());
      assertEquals(
          expected.healthDetails().getStructure().getTotalUnits(),
          actual.healthDetails().getStructure().getTotalUnits());
      java.util.concurrent.atomic.AtomicInteger inspected =
          new java.util.concurrent.atomic.AtomicInteger();
      try (PaimonPrimaryKeySnapshotWork work =
          PaimonPrimaryKeySnapshotWork.analyze(
              raw,
              context,
              true,
              new PaimonPrimaryKeySnapshotWork.BucketObserver() {
                @Override
                public void validated(
                    int bucket,
                    List<DataFileMeta> files,
                    org.apache.paimon.mergetree.Levels levels) {
                  for (DataFileMeta file : files) {
                    assertEquals(originals.get(file.fileName()).copyWithoutStats(), file);
                    assertEquals(SimpleStats.EMPTY_STATS, file.valueStats());
                    assertTrue(file.valueStatsCols().isEmpty());
                    inspected.incrementAndGet();
                  }
                }
              })) {
        assertEquals(originals.size(), inspected.get());
        assertTrue(work.validForPlanning());
      }
    }
  }

  @Test
  void pinnedFullHonorsJsonRemovalAndActualManifestAvailability(@TempDir Path path)
      throws Exception {
    try (Catalog catalog = catalog(path)) {
      FileStoreTable raw = table(catalog, 1, true, 100, 200);
      append(raw, row(1));
      PaimonHealthEvaluationContext context = context(raw);
      Snapshot pinned = context.snapshot().get();
      PaimonPrimaryKeySnapshotAnalysis analysis =
          PaimonPrimaryKeySnapshotAnalysis.analyze(raw, context);
      long planTime = context.snapshotTimeMillis() + 10_000L;
      assertTrue(evaluate(raw, context, analysis, 1000, 0, planTime).necessary());
      List<ManifestFileMeta> manifests =
          raw.store().newScan().manifestsReader().read(pinned, ScanMode.ALL).filteredManifests;
      assertFalse(manifests.isEmpty());
      raw.snapshotManager().deleteSnapshot(pinned.id());
      assertFalse(raw.snapshotManager().snapshotExists(pinned.id()));
      assertTrue(
          evaluate(raw, context, analysis, 1000, 0, planTime).necessary(),
          "固定 Snapshot 对象不依赖 JSON 仍存在");

      raw.store().manifestFileFactory().create().delete(manifests.get(0).fileName());
      assertFalse(raw.store().manifestFileFactory().create().exists(manifests.get(0).fileName()));
      assertTrue(raw.store().manifestFileFactory().isCacheEnabled());
      assertTrue(
          evaluate(raw, context, analysis, 1000, 0, planTime).necessary(),
          "沿用已读热的原生 manifest 缓存，不附加存在性拒绝");
      FileStoreTable uncached =
          new PrimaryKeyFileStoreTable(
              raw.fileIO(), raw.location(), raw.schema(), CatalogEnvironment.empty());
      assertFalse(uncached.store().manifestFileFactory().isCacheEnabled());
      assertThrows(
          RuntimeException.class,
          () -> uncached.newSnapshotReader().withSnapshot(pinned).partitionEntries());
      // Inline watermarks allow FULL evaluation without re-reading deleted manifest files.
      assertTrue(evaluate(uncached, context, analysis, 1000, 0, planTime).necessary());
      // Without inline watermarks, uncached fallback fails closed and preserves health details.
      PaimonPrimaryKeyOptimizingEvaluation rejected =
          evaluate(uncached, context, analysis.withoutPartitionWatermarks(), 1000, 0, planTime);
      assertFalse(rejected.necessary());
      assertEquals(context.snapshotId(), rejected.targetSnapshotId());
      assertEquals(analysis.healthDetails(), rejected.analysis().get().healthDetails());
    }
  }

  @Test
  void nativeDeleteWatermarkPreventsPrematureFull(@TempDir Path path) throws Exception {
    try (Catalog catalog = catalog(path)) {
      FileStoreTable raw = table(catalog, 1, true, 100, 200);
      append(raw, row(1));
      ManifestEntry old = raw.store().newScan().plan().files().get(0);
      long deadline = System.nanoTime() + java.util.concurrent.TimeUnit.SECONDS.toNanos(5);
      while (System.currentTimeMillis() <= old.file().creationTimeEpochMillis()
          && System.nanoTime() < deadline) {
        Thread.sleep(1);
      }
      assertTrue(System.currentTimeMillis() > old.file().creationTimeEpochMillis(), "等待毫秒时钟前进超时");
      append(raw, row(2));
      ManifestEntry recent =
          raw.store().newScan().plan().files().stream()
              .filter(entry -> !entry.file().fileName().equals(old.file().fileName()))
              .findFirst()
              .get();
      assertTrue(
          recent.file().creationTimeEpochMillis() > old.file().creationTimeEpochMillis(),
          "两个真实文件必须具有不同创建时间才能构成反例");
      // 原生文件级删除构造真正的 DELETE manifest；不模拟 partitionEntries 返回值。
      try (BatchTableCommit commit = raw.newBatchWriteBuilder().newCommit()) {
        commit.commit(
            Collections.singletonList(
                new CommitMessageImpl(
                    recent.partition(),
                    recent.bucket(),
                    recent.totalBuckets(),
                    DataIncrement.emptyIncrement(),
                    new CompactIncrement(
                        Collections.singletonList(recent.file()),
                        Collections.emptyList(),
                        Collections.emptyList()))));
      }
      PaimonHealthEvaluationContext context = context(raw);
      List<ManifestEntry> live =
          raw.store().newScan().withSnapshot(context.snapshot().get()).plan().files();
      assertEquals(1, live.size());
      assertEquals(old.file().fileName(), live.get(0).file().fileName());
      List<PartitionEntry> watermarks =
          raw.newSnapshotReader().withSnapshot(context.snapshot().get()).partitionEntries();
      assertEquals(1, watermarks.size());
      long watermark = watermarks.get(0).lastFileCreationTime();
      long liveMax = live.get(0).file().creationTimeEpochMillis();
      assertEquals(recent.file().creationTimeEpochMillis(), watermark);
      assertTrue(watermark - liveMax >= 1L);
      PaimonPrimaryKeySnapshotAnalysis analysis =
          PaimonPrimaryKeySnapshotAnalysis.analyze(raw, context);
      assertTrue(analysis.validForPlanning());
      assertEquals(liveMax, analysis.bucketFacts().get(0).unit().getLastFileCreationTime());
      assertFalse(
          evaluate(raw, context, analysis, 1, 0, watermark).necessary(),
          "live max 已满足 1 ms 空闲，但原生 DELETE 水位尚未满足，不能选 FULL");
      assertEquals(
          OptimizingType.FULL,
          evaluate(raw, context, analysis, 1, 0, watermark + 1L).optimizingType());
      assertTrue(evaluate(raw, context, analysis, 1, 0, watermark + 1L).necessary());
    }
  }

  @Test
  void adaptiveThresholdBatchScanMatchesSinglePassOrderScoresAndOversizedPartition(
      @TempDir Path path) throws Exception {
    try (Catalog catalog = catalog(path)) {
      FileStoreTable raw = table(catalog, 2, true, 2, 5);
      // Write multiple commits across 4 partitions; partition "p1" has 3 active files (> batch
      // budget 2) so it must execute as its own standalone oversized single-partition batch.
      append(raw, GenericRow.of(BinaryString.fromString("p3"), 1, BinaryString.fromString("v1")));
      append(raw, GenericRow.of(BinaryString.fromString("p1"), 1, BinaryString.fromString("v1")));
      append(raw, GenericRow.of(BinaryString.fromString("p1"), 2, BinaryString.fromString("v2")));
      append(raw, GenericRow.of(BinaryString.fromString("p1"), 3, BinaryString.fromString("v3")));
      append(raw, GenericRow.of(BinaryString.fromString("p0"), 1, BinaryString.fromString("v1")));
      append(raw, GenericRow.of(BinaryString.fromString("p2"), 1, BinaryString.fromString("v1")));
      append(raw, GenericRow.of(BinaryString.fromString("p2"), 2, BinaryString.fromString("v2")));

      PaimonHealthEvaluationContext context = context(raw);
      PaimonPrimaryKeySnapshotAnalysis singlePass =
          PaimonPrimaryKeySnapshotAnalysis.analyzeForTesting(
              raw, context, true, new PaimonPrimaryKeyBucketScanner.ScanConfig(200_000L, 50_000L));
      PaimonPrimaryKeySnapshotAnalysis batched =
          PaimonPrimaryKeySnapshotAnalysis.analyzeForTesting(
              raw, context, true, new PaimonPrimaryKeyBucketScanner.ScanConfig(4L, 2L));

      assertEquals(1, singlePass.scanPassCount());
      assertTrue(batched.scanPassCount() >= 3);
      assertEquals(singlePass.activePartitionCount(), batched.activePartitionCount());
      assertEquals(singlePass.partitionWatermarks(), batched.partitionWatermarks());
      assertEquals(
          singlePass.healthDetails().withStructure(null),
          batched.healthDetails().withStructure(null));
      assertEquals(
          singlePass.healthDetails().getStructure().getBands(),
          batched.healthDetails().getStructure().getBands());
      assertEquals(
          singlePass.healthDetails().getStructure().getProblems(),
          batched.healthDetails().getStructure().getProblems());
      assertEquals(singlePass.bucketFacts().size(), batched.bucketFacts().size());
      for (int i = 0; i < singlePass.bucketFacts().size(); i++) {
        PaimonPrimaryKeySnapshotAnalysis.BucketFacts left = singlePass.bucketFacts().get(i);
        PaimonPrimaryKeySnapshotAnalysis.BucketFacts right = batched.bucketFacts().get(i);
        org.junit.jupiter.api.Assertions.assertArrayEquals(
            left.partitionBytes(), right.partitionBytes());
        assertEquals(left.bucket(), right.bucket());
        assertEquals(left.sortedRunCount(), right.sortedRunCount());
        assertEquals(left.fileCount(), right.fileCount());
        assertEquals(left.fileSize(), right.fileSize());
        assertEquals(left.normalCandidate(), right.normalCandidate());
      }
    }
  }

  @ParameterizedTest
  @ValueSource(ints = {2, -1})
  void adaptiveBatchScanOpensDeletionVectorIndexManifestAtMostOncePerSnapshot(
      int buckets, @TempDir Path path) throws Exception {
    try (Catalog catalog = catalog(path)) {
      catalog.createDatabase("db", true);
      Identifier id = Identifier.create("db", "dv_batched_" + (buckets < 0 ? "dyn" : "fixed"));
      catalog.createTable(
          id,
          Schema.newBuilder()
              .column("part", DataTypes.STRING())
              .column("id", DataTypes.INT())
              .column("value", DataTypes.STRING())
              .partitionKeys("part")
              .primaryKey("part", "id")
              .option("bucket", String.valueOf(buckets))
              .option("deletion-vectors.enabled", "true")
              .option("self-optimizing.enabled", "true")
              .option("num-sorted-run.compaction-trigger", "2")
              .option("num-sorted-run.stop-trigger", "5")
              .build(),
          false);
      FileStoreTable raw = (FileStoreTable) catalog.getTable(id);

      // Write base rows, deletes, and extra L0 files per partition separately so each manifest is
      // partition-scoped (realistic partitioned layout where adaptive multi-batch scanning runs)
      // while still producing real DELETION_VECTORS_INDEX entries across all 3 partitions.
      Path ioDir = path.resolve("io-" + (buckets < 0 ? "dyn" : "fixed"));
      java.nio.file.Files.createDirectories(ioDir);
      FileStoreTable writeOnlyView = raw.copy(Collections.singletonMap("write-only", "true"));
      for (String p : new String[] {"p0", "p1", "p2"}) {
        writeWithIoManager(
            raw,
            ioDir,
            GenericRow.of(BinaryString.fromString(p), 1, BinaryString.fromString("v1")),
            GenericRow.of(BinaryString.fromString(p), 2, BinaryString.fromString("v2")));
        writeWithIoManager(
            raw,
            ioDir,
            GenericRow.ofKind(
                RowKind.DELETE, BinaryString.fromString(p), 1, BinaryString.fromString("v1")));
        append(
            writeOnlyView,
            GenericRow.of(BinaryString.fromString(p), 3, BinaryString.fromString("v3")));
      }

      Snapshot latest = raw.latestSnapshot().orElseThrow(IllegalStateException::new);
      org.junit.jupiter.api.Assertions.assertNotNull(
          latest.indexManifest(), "Expected real index-manifest on DV-enabled PK table");

      AtomicInteger indexManifestOpens = new AtomicInteger();
      org.apache.paimon.fs.FileIO baseIo = raw.fileIO();
      org.apache.paimon.fs.FileIO countingIo =
          new org.apache.paimon.fs.FileIO() {
            private static final long serialVersionUID = 1L;

            @Override
            public boolean isObjectStore() {
              return baseIo.isObjectStore();
            }

            @Override
            public void configure(org.apache.paimon.catalog.CatalogContext context) {
              baseIo.configure(context);
            }

            @Override
            public org.apache.paimon.fs.SeekableInputStream newInputStream(
                org.apache.paimon.fs.Path file) throws java.io.IOException {
              if (file.getName().startsWith("index-manifest-")) {
                indexManifestOpens.incrementAndGet();
              }
              return baseIo.newInputStream(file);
            }

            @Override
            public org.apache.paimon.fs.PositionOutputStream newOutputStream(
                org.apache.paimon.fs.Path file, boolean overwrite) throws java.io.IOException {
              return baseIo.newOutputStream(file, overwrite);
            }

            @Override
            public org.apache.paimon.fs.FileStatus getFileStatus(org.apache.paimon.fs.Path file)
                throws java.io.IOException {
              return baseIo.getFileStatus(file);
            }

            @Override
            public org.apache.paimon.fs.FileStatus[] listStatus(org.apache.paimon.fs.Path file)
                throws java.io.IOException {
              return baseIo.listStatus(file);
            }

            @Override
            public boolean exists(org.apache.paimon.fs.Path file) throws java.io.IOException {
              return baseIo.exists(file);
            }

            @Override
            public boolean delete(org.apache.paimon.fs.Path file, boolean recursive)
                throws java.io.IOException {
              return baseIo.delete(file, recursive);
            }

            @Override
            public boolean mkdirs(org.apache.paimon.fs.Path file) throws java.io.IOException {
              return baseIo.mkdirs(file);
            }

            @Override
            public boolean rename(org.apache.paimon.fs.Path src, org.apache.paimon.fs.Path dst)
                throws java.io.IOException {
              return baseIo.rename(src, dst);
            }
          };

      // Use uncached PrimaryKeyFileStoreTable so every index-manifest read hits FileIO directly.
      FileStoreTable uncachedCounting =
          new PrimaryKeyFileStoreTable(
              countingIo, raw.location(), raw.schema(), CatalogEnvironment.empty());
      assertFalse(uncachedCounting.store().manifestFileFactory().isCacheEnabled());
      PaimonHealthEvaluationContext context = context(uncachedCounting);

      indexManifestOpens.set(0);
      PaimonPrimaryKeySnapshotAnalysis singlePass =
          PaimonPrimaryKeySnapshotAnalysis.analyzeForTesting(
              uncachedCounting,
              context,
              true,
              new PaimonPrimaryKeyBucketScanner.ScanConfig(200_000L, 50_000L));
      assertEquals(1, singlePass.scanPassCount());
      assertEquals(
          1, indexManifestOpens.get(), "Single-pass DV PK scan must open index-manifest once");

      indexManifestOpens.set(0);
      PaimonPrimaryKeySnapshotAnalysis batched =
          PaimonPrimaryKeySnapshotAnalysis.analyzeForTesting(
              uncachedCounting,
              context,
              true,
              new PaimonPrimaryKeyBucketScanner.ScanConfig(1L, 1L));
      assertTrue(batched.scanPassCount() >= 3, "Expected >= 3 partition batches");
      assertEquals(
          1,
          indexManifestOpens.get(),
          "Multi-batch DV PK scan must open index-manifest once per snapshot, not once per batch");

      assertTrue(
          Long.parseLong(singlePass.healthDetails().getMetrics().get("deletionVectorRecordCount"))
              >= 3L);
      assertEquals(
          singlePass.healthDetails().withStructure(null),
          batched.healthDetails().withStructure(null));
      assertEquals(
          singlePass.healthDetails().getStructure().getBands(),
          batched.healthDetails().getStructure().getBands());
      assertEquals(
          singlePass.healthDetails().getStructure().getProblems(),
          batched.healthDetails().getStructure().getProblems());
      assertEquals(singlePass.bucketFacts().size(), batched.bucketFacts().size());
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void highOverlapCrossPartitionManifestsStaySinglePassWithoutReadAmplification(
      boolean sizeSkewed, @TempDir Path path) throws Exception {
    int partitions = 8;
    int manifestCount = sizeSkewed ? partitions + 1 : 6;
    int filesPerPartitionPerManifest = 10;
    long expectedFiles =
        (long) partitions * 6 * filesPerPartitionPerManifest + (sizeSkewed ? partitions : 0);
    try (Catalog catalog = catalog(path)) {
      catalog.createDatabase("db", true);
      Identifier id = Identifier.create("db", "pk_high_overlap");
      catalog.createTable(
          id,
          Schema.newBuilder()
              .column("p", DataTypes.INT())
              .column("k", DataTypes.INT())
              .partitionKeys("p")
              .primaryKey("p", "k")
              .option("bucket", "1")
              .option("manifest.target-file-size", "64 mb")
              .build(),
          false);
      FileStoreTable source = (FileStoreTable) catalog.getTable(id);
      java.util.List<ManifestFileMeta> manifests = new java.util.ArrayList<>();
      int sequence = 0;
      for (int m = 0; m < manifestCount; m++) {
        java.util.List<ManifestEntry> entries = new java.util.ArrayList<>();
        for (int p = 0; p < partitions; p++) {
          if (sizeSkewed && m > 0 && p != m - 1) {
            continue;
          }
          org.apache.paimon.data.BinaryRow partRow = new org.apache.paimon.data.BinaryRow(1);
          org.apache.paimon.data.BinaryRowWriter writer =
              new org.apache.paimon.data.BinaryRowWriter(partRow);
          writer.writeInt(0, p);
          writer.complete();
          int entriesInPartition =
              sizeSkewed
                  ? (m == 0 ? 6 * filesPerPartitionPerManifest : 1)
                  : filesPerPartitionPerManifest;
          for (int i = 0; i < entriesInPartition; i++) {
            sequence++;
            DataFileMeta meta =
                DataFileMeta.create(
                    "file-" + sequence + ".parquet",
                    1024L,
                    1L,
                    org.apache.paimon.data.BinaryRow.EMPTY_ROW,
                    org.apache.paimon.data.BinaryRow.EMPTY_ROW,
                    SimpleStats.EMPTY_STATS,
                    SimpleStats.EMPTY_STATS,
                    sequence,
                    sequence,
                    0L,
                    0,
                    0L,
                    null,
                    org.apache.paimon.manifest.FileSource.APPEND,
                    null,
                    null,
                    null);
            entries.add(
                ManifestEntry.create(org.apache.paimon.manifest.FileKind.ADD, partRow, 0, 1, meta));
          }
        }
        manifests.addAll(source.store().manifestFileFactory().create().write(entries));
      }
      assertEquals(manifestCount, manifests.size());
      org.apache.paimon.manifest.ManifestList list = source.store().manifestListFactory().create();
      org.apache.paimon.utils.Pair<String, Long> base = list.write(Collections.emptyList());
      org.apache.paimon.utils.Pair<String, Long> delta = list.write(manifests);
      Snapshot snapshot =
          new Snapshot(
              1L,
              0L,
              base.getLeft(),
              base.getRight(),
              delta.getLeft(),
              delta.getRight(),
              null,
              null,
              null,
              "probe",
              1L,
              Snapshot.CommitKind.APPEND,
              0L,
              expectedFiles,
              expectedFiles,
              null,
              null,
              null,
              Collections.emptyMap(),
              null);

      AtomicInteger dataManifestOpens = new AtomicInteger();
      org.apache.paimon.fs.FileIO baseIo = source.fileIO();
      org.apache.paimon.fs.FileIO countingIo =
          new org.apache.paimon.fs.FileIO() {
            private static final long serialVersionUID = 1L;

            @Override
            public boolean isObjectStore() {
              return baseIo.isObjectStore();
            }

            @Override
            public void configure(org.apache.paimon.catalog.CatalogContext context) {
              baseIo.configure(context);
            }

            @Override
            public org.apache.paimon.fs.SeekableInputStream newInputStream(
                org.apache.paimon.fs.Path file) throws java.io.IOException {
              String name = file.getName();
              if (name.startsWith("manifest-") && !name.startsWith("manifest-list-")) {
                dataManifestOpens.incrementAndGet();
              }
              return baseIo.newInputStream(file);
            }

            @Override
            public org.apache.paimon.fs.PositionOutputStream newOutputStream(
                org.apache.paimon.fs.Path file, boolean overwrite) throws java.io.IOException {
              return baseIo.newOutputStream(file, overwrite);
            }

            @Override
            public org.apache.paimon.fs.FileStatus getFileStatus(org.apache.paimon.fs.Path file)
                throws java.io.IOException {
              return baseIo.getFileStatus(file);
            }

            @Override
            public org.apache.paimon.fs.FileStatus[] listStatus(org.apache.paimon.fs.Path file)
                throws java.io.IOException {
              return baseIo.listStatus(file);
            }

            @Override
            public boolean exists(org.apache.paimon.fs.Path file) throws java.io.IOException {
              return baseIo.exists(file);
            }

            @Override
            public boolean delete(org.apache.paimon.fs.Path file, boolean recursive)
                throws java.io.IOException {
              return baseIo.delete(file, recursive);
            }

            @Override
            public boolean mkdirs(org.apache.paimon.fs.Path file) throws java.io.IOException {
              return baseIo.mkdirs(file);
            }

            @Override
            public boolean rename(org.apache.paimon.fs.Path src, org.apache.paimon.fs.Path dst)
                throws java.io.IOException {
              return baseIo.rename(src, dst);
            }
          };

      FileStoreTable table =
          new PrimaryKeyFileStoreTable(
              countingIo, source.location(), source.schema(), CatalogEnvironment.empty());
      AtomicInteger scannedFiles = new AtomicInteger();
      PaimonPrimaryKeyBucketScanner.ScanOutcome outcome =
          PaimonPrimaryKeyBucketScanner.scanBuckets(
              table,
              snapshot,
              new PaimonPrimaryKeyBucketScanner.ScanConfig(100L, 80L),
              (buckets, active) -> {
                for (PaimonPrimaryKeySnapshotWork.MutableBucket bucket : buckets) {
                  scannedFiles.addAndGet(bucket.files.size());
                }
              });

      assertEquals(expectedFiles, scannedFiles.get());
      assertEquals(partitions, outcome.activePartitionCount);
      assertEquals(
          1,
          outcome.scanPassCount,
          "Cross-partition overlapping manifests must stay on single-pass instead of amplifying I/O across partition batches");
      assertEquals(
          manifestCount,
          dataManifestOpens.get(),
          "Physical data manifest opens must remain 1x without readPartitionEntries + per-batch amplification");
      assertFalse(
          outcome.usedDeleteMergeIndex,
          "ADD-only single-pass fallback must bypass PendingBucket delete merge index");
    }
  }

  @Test
  void addOnlySinglePassBypassesDeleteMergeIndexWhileDeleteManifestUsesMerge(@TempDir Path path)
      throws Exception {
    try (Catalog catalog = catalog(path)) {
      FileStoreTable raw = table(catalog, 2, true, 100, 200);
      append(raw, row(1));
      append(raw, row(2));

      Snapshot addOnlySnap = raw.latestSnapshot().orElseThrow(IllegalStateException::new);
      AtomicInteger addOnlyFiles = new AtomicInteger();
      PaimonPrimaryKeyBucketScanner.ScanOutcome addOnlyOutcome =
          PaimonPrimaryKeyBucketScanner.scanBuckets(
              raw,
              addOnlySnap,
              PaimonPrimaryKeyBucketScanner.ScanConfig.DEFAULT,
              (buckets, active) -> {
                for (PaimonPrimaryKeySnapshotWork.MutableBucket bucket : buckets) {
                  addOnlyFiles.addAndGet(bucket.files.size());
                }
              });
      assertEquals(2, addOnlyFiles.get());
      assertEquals(1, addOnlyOutcome.scanPassCount);
      assertFalse(
          addOnlyOutcome.usedDeleteMergeIndex,
          "Snapshot with numDeletedFiles == 0 must stream ADD entries directly without PendingBucket merge map");

      ManifestEntry toDelete =
          raw.store().newScan().withSnapshot(addOnlySnap).plan().files().get(0);
      try (BatchTableCommit commit = raw.newBatchWriteBuilder().newCommit()) {
        commit.commit(
            Collections.singletonList(
                new CommitMessageImpl(
                    toDelete.partition(),
                    toDelete.bucket(),
                    toDelete.totalBuckets(),
                    DataIncrement.emptyIncrement(),
                    new CompactIncrement(
                        Collections.singletonList(toDelete.file()),
                        Collections.emptyList(),
                        Collections.emptyList()))));
      }

      Snapshot withDeleteSnap = raw.latestSnapshot().orElseThrow(IllegalStateException::new);
      AtomicInteger afterDeleteFiles = new AtomicInteger();
      PaimonPrimaryKeyBucketScanner.ScanOutcome deleteOutcome =
          PaimonPrimaryKeyBucketScanner.scanBuckets(
              raw,
              withDeleteSnap,
              PaimonPrimaryKeyBucketScanner.ScanConfig.DEFAULT,
              (buckets, active) -> {
                for (PaimonPrimaryKeySnapshotWork.MutableBucket bucket : buckets) {
                  afterDeleteFiles.addAndGet(bucket.files.size());
                }
              });
      assertEquals(1, afterDeleteFiles.get());
      assertEquals(1, deleteOutcome.scanPassCount);
      assertTrue(
          deleteOutcome.usedDeleteMergeIndex,
          "Snapshot with DELETE manifest entries must use PendingBucket merge index");
    }
  }

  private static void writeWithIoManager(FileStoreTable table, Path ioDir, GenericRow... rows)
      throws Exception {
    org.apache.paimon.table.sink.BatchWriteBuilder builder = table.newBatchWriteBuilder();
    try (org.apache.paimon.disk.IOManager ioManager =
            org.apache.paimon.disk.IOManager.create(ioDir.toString());
        org.apache.paimon.table.sink.BatchTableWrite write =
            builder.newWrite().withIOManager(ioManager);
        BatchTableCommit commit = builder.newCommit()) {
      for (GenericRow row : rows) {
        if (table.bucketMode() == org.apache.paimon.table.BucketMode.HASH_DYNAMIC) {
          write.write(row, 0);
        } else {
          write.write(row);
        }
      }
      commit.commit(write.prepareCommit());
    }
  }

  private static PaimonHealthEvaluationContext context(FileStoreTable table) {
    return PaimonHealthEvaluationContext.capture(table, "memory-test", null);
  }

  private static PaimonPrimaryKeyOptimizingEvaluation evaluate(
      FileStoreTable table,
      PaimonHealthEvaluationContext context,
      PaimonPrimaryKeySnapshotAnalysis analysis,
      int fullInterval,
      long lastFull,
      long planTime) {
    OptimizingConfig config =
        new OptimizingConfig()
            .setEnabled(true)
            .setMinorLeastFileCount(1)
            .setMinorLeastInterval(0)
            .setFullTriggerInterval(fullInterval)
            .setMaxTaskSize(Long.MAX_VALUE);
    return PaimonPrimaryKeyOptimizingEvaluator.evaluate(
        table, "memory-test", context, analysis, config, 0L, lastFull, null, planTime);
  }

  private static GenericRow row(int key) {
    return GenericRow.of(
        BinaryString.fromString("p"), key, BinaryString.fromString("value-" + key));
  }

  private static FileStoreTable table(
      Catalog catalog, int buckets, boolean idle, int trigger, int stopTrigger) throws Exception {
    catalog.createDatabase("db", true);
    Schema.Builder schema =
        Schema.newBuilder()
            .column("part", DataTypes.STRING())
            .column("id", DataTypes.INT())
            .column("value", DataTypes.STRING())
            .partitionKeys("part")
            .primaryKey("part", "id")
            .option("bucket", String.valueOf(buckets))
            .option("write-only", "true")
            .option("self-optimizing.enabled", "true")
            .option("num-sorted-run.compaction-trigger", String.valueOf(trigger))
            .option("num-sorted-run.stop-trigger", String.valueOf(stopTrigger));
    if (idle) {
      schema.option(PaimonPrimaryKeyOptions.PARTITION_IDLE_TIME, "1 ms");
    }
    Identifier id = Identifier.create("db", "memory");
    catalog.createTable(id, schema.build(), false);
    return (FileStoreTable) catalog.getTable(id);
  }

  private static final class WatermarkReads {
    private final FileStoreTable table;
    private final AtomicInteger calls = new AtomicInteger();
    private long snapshotId = -1L;
    private boolean fail;
    private boolean missing;

    private WatermarkReads(FileStoreTable raw) {
      table = spy(raw);
      doAnswer(
              invocation -> {
                SnapshotReader reader = spy(raw.newSnapshotReader());
                doAnswer(
                        pin -> {
                          snapshotId = ((Snapshot) pin.getArgument(0)).id();
                          return pin.callRealMethod();
                        })
                    .when(reader)
                    .withSnapshot(any(Snapshot.class));
                doAnswer(
                        read -> {
                          calls.incrementAndGet();
                          if (fail) {
                            throw new IllegalStateException("Injected partition watermark failure");
                          }
                          return missing ? Collections.emptyList() : read.callRealMethod();
                        })
                    .when(reader)
                    .partitionEntries();
                return reader;
              })
          .when(table)
          .newSnapshotReader();
    }
  }
}
