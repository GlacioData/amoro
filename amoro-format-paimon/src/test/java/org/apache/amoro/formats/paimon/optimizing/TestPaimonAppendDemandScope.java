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

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import org.apache.amoro.config.OptimizingConfig;
import org.apache.amoro.formats.paimon.PaimonTable;
import org.apache.amoro.formats.paimon.optimizing.health.PaimonAppendHealthEvaluator;
import org.apache.amoro.formats.paimon.optimizing.health.PaimonAppendSnapshotAnalysis;
import org.apache.amoro.formats.paimon.optimizing.health.PaimonAppendSnapshotAnalysis.PlannerFile;
import org.apache.amoro.formats.paimon.optimizing.health.PaimonAppendSnapshotAnalysis.ScanTotals;
import org.apache.amoro.formats.paimon.optimizing.health.PaimonHealthEvaluationContext;
import org.apache.amoro.formats.paimon.optimizing.plan.PaimonAppendFileScanner;
import org.apache.amoro.formats.paimon.optimizing.plan.PaimonOptimizingPlanner;
import org.apache.amoro.optimizing.OptimizationContext;
import org.apache.amoro.table.TableIdentifier;
import org.apache.paimon.AppendOnlyFileStore;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.stats.SimpleStats;
import org.apache.paimon.table.AppendOnlyFileStoreTable;
import org.apache.paimon.table.sink.BatchTableCommit;
import org.apache.paimon.table.sink.BatchTableWrite;
import org.apache.paimon.table.sink.BatchWriteBuilder;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.file.Path;
import java.util.Arrays;
import java.util.Base64;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;

class TestPaimonAppendDemandScope {
  @Test
  void missingManifestAfterSuccessfulPrimaryScanRequestsRetry(@TempDir Path warehouse)
      throws Exception {
    Map<String, String> options = options();
    try (PaimonFixedBucketTestSupport fixture =
        new PaimonFixedBucketTestSupport(warehouse, false, true, options)) {
      AppendOnlyFileStoreTable table = fixture.table;
      append(table, 1, "small");
      append(table, 2, largePayload());

      long now = 10_000L;
      OptimizationContext runtime =
          runtime(
              new OptimizingConfig()
                  .setEnabled(true)
                  .setMinorLeastInterval(-1)
                  .setFullTriggerInterval(0),
              0L,
              0L);
      PaimonHealthEvaluationContext health =
          PaimonHealthEvaluationContext.captureAt(
              table, table.fullName(), runtime, table.options(), now);
      PaimonAppendSnapshotAnalysis analysis =
          PaimonAppendFileScanner.analyze(table, health, runtime, null, now);
      assertTrue(analysis.plannerFactsAvailable());
      assertEquals(2L, analysis.fullSnapshotFileCount());
      assertEquals(1, analysis.plannerFiles().size());
      assertTrue(analysis.pendingInput().getHealthScore() >= 0);

      org.apache.paimon.fs.Path deltaList =
          table
              .store()
              .pathFactory()
              .manifestListFactory()
              .toPath(analysis.snapshot().deltaManifestList());
      table.setManifestCache(null);
      assertTrue(table.fileIO().delete(deltaList, false));
      PaimonAppendFileScanner.AppendDemandEvaluation demand =
          PaimonAppendFileScanner.evaluateAppendDemand(
              wrap(table), health, analysis, table.options(), runtime, now);
      assertTrue(demand.retryPlanning());
      assertFalse(demand.necessary());
      assertEquals(now + 5_000L, demand.nextEvaluationTime());
      assertTrue(analysis.pendingInput().getHealthScore() >= 0);
    }
  }

  @Test
  void fullBeforeMinorProbesTheScopeOnce(@TempDir Path warehouse) throws Exception {
    Map<String, String> options = options();
    options.put(PaimonAppendRewriteOptions.AMORO_FULL_REWRITE, "false");
    try (PaimonFixedBucketTestSupport fixture =
        new PaimonFixedBucketTestSupport(warehouse, false, true, options)) {
      append(fixture.table, 1, "small");
      append(fixture.table, 2, largePayload());
      append(fixture.table, 3, "small");
      AppendOnlyFileStoreTable table = spy(fixture.table);
      AppendOnlyFileStore store = spy(fixture.table.store());
      doReturn(store).when(table).store();
      long now = 10_000L;
      OptimizationContext runtime =
          runtime(
              new OptimizingConfig()
                  .setEnabled(true)
                  .setMinorLeastInterval(1_000)
                  .setFullTriggerInterval(500),
              now,
              now);
      PaimonHealthEvaluationContext health =
          PaimonHealthEvaluationContext.captureAt(
              table, table.fullName(), runtime, table.options(), now);
      PaimonAppendSnapshotAnalysis analysis =
          PaimonAppendFileScanner.analyze(table, health, runtime, null, now);
      assertEquals(3L, analysis.fullSnapshotFileCount());
      assertEquals(2, analysis.plannerFiles().size());
      clearInvocations(store);
      PaimonAppendFileScanner.AppendDemandEvaluation demand =
          PaimonAppendFileScanner.evaluateAppendDemand(
              wrap(table), health, analysis, table.options(), runtime, now);
      assertFalse(demand.necessary());
      assertEquals(0L, demand.nextEvaluationTime());
      verify(store, times(1)).newScan();
    }
  }

  @Test
  void fixedAdmissionRejectsAnUnpublishableOrderedGroup(@TempDir Path warehouse) throws Exception {
    try (PaimonFixedBucketTestSupport fixture =
        new PaimonFixedBucketTestSupport(warehouse, false, true, options())) {
      AppendOnlyFileStoreTable table = fixture.table;
      append(table, 1, "snapshot");
      PaimonTable amoroTable = wrap(table);
      OptimizingConfig config =
          new OptimizingConfig()
              .setEnabled(true)
              .setMinorLeastInterval(-1)
              .setFullTriggerInterval(0);
      OptimizationContext runtime = runtime(config, 0L, 0L);
      long now = System.currentTimeMillis();
      PaimonHealthEvaluationContext health =
          PaimonHealthEvaluationContext.captureAt(
              table, amoroTable.id().toString(), runtime, table.options(), now);
      List<DataFileMeta> files =
          Arrays.asList(file(0, null), file(1, new byte[8 * 1024 * 1024 + 1]));
      ScanTotals totals = new ScanTotals();
      files.forEach(file -> totals.addFile(file, 16 * 1024, 32 * 1024, 0L));
      PaimonAppendSnapshotAnalysis analysis =
          PaimonAppendSnapshotAnalysis.createForScan(
              health,
              PaimonAppendHealthEvaluator.Result.invalid("TEST"),
              null,
              totals,
              Arrays.asList(
                  new PlannerFile(BinaryRow.EMPTY_ROW, 0, 2, files.get(0), null, null),
                  new PlannerFile(BinaryRow.EMPTY_ROW, 0, 2, files.get(1), null, null)),
              true,
              true,
              health.snapshot().get(),
              1);

      PaimonAppendFileScanner.AppendDemandEvaluation demand =
          PaimonAppendFileScanner.evaluateAppendDemand(
              amoroTable, health, analysis, table.options(), runtime, now);
      assertFalse(demand.necessary());
      assertFalse(demand.retryPlanning());
      PaimonOptimizingPlanner planner =
          new PaimonOptimizingPlanner(
              amoroTable,
              1L,
              1L,
              1.0D,
              Long.MAX_VALUE,
              config,
              0L,
              0L,
              0L,
              null,
              runtime,
              analysis);
      assertFalse(planner.isNecessary());
      assertSame(analysis, planner.tableAnalysis().get());
    }
  }

  @Test
  void threadInputLimitSuppressesUnpackableDemandAndKeepsPlannerKeyParity(@TempDir Path warehouse)
      throws Exception {
    Map<String, String> options = new HashMap<>();
    options.put("target-file-size", "512 kb");
    options.put("compaction.small-file-ratio", "0.2");
    options.put("compaction.min.file-num", "2");
    options.put("source.split.open-file-cost", "10 b");
    options.put(PaimonOptimizingEligibility.SELF_OPTIMIZING_ENABLED, "true");
    try (PaimonFixedBucketTestSupport fixture =
        new PaimonFixedBucketTestSupport(warehouse, false, true, options)) {
      // Write 3 under-sized files (~175 KB each): > smallFileBoundary (~102 KB), < target (512 KB)
      append(fixture.table, 1, largePayload());
      append(fixture.table, 2, largePayload());
      append(fixture.table, 3, largePayload());

      AppendOnlyFileStoreTable table = fixture.table;
      PaimonTable amoroTable = wrap(table);
      OptimizingConfig config =
          new OptimizingConfig()
              .setEnabled(true)
              .setMaxTaskSize(2L * 1024 * 1024)
              .setMinorLeastInterval(-1)
              .setFullTriggerInterval(0);

      long now = 20_000L;
      long restrictiveThreadLimit = 120L * 1024;
      OptimizationContext restrictedRuntime = runtime(config, 0L, 0L);
      when(restrictedRuntime.getMaxInputSizePerThread()).thenReturn(restrictiveThreadLimit);

      PaimonHealthEvaluationContext restrictedHealth =
          PaimonHealthEvaluationContext.captureAt(
              table, amoroTable.id().toString(), restrictedRuntime, table.options(), now);
      PaimonAppendSnapshotAnalysis restrictedAnalysis =
          PaimonAppendFileScanner.analyze(table, restrictedHealth, restrictedRuntime, null, now);
      PaimonAppendFileScanner.AppendDemandEvaluation restrictedDemand =
          PaimonAppendFileScanner.evaluateAppendDemand(
              amoroTable,
              restrictedHealth,
              restrictedAnalysis,
              table.options(),
              restrictedRuntime,
              now);
      assertFalse(
          restrictedDemand.necessary(),
          "Refresh demand must stay false when files exceed OptimizerGroup maxInputSizePerThread");

      PaimonOptimizingPlanner restrictedPlanner =
          new PaimonOptimizingPlanner(
              amoroTable,
              1L,
              1L,
              1.0D,
              restrictiveThreadLimit,
              config,
              0L,
              0L,
              0L,
              null,
              restrictedRuntime,
              restrictedAnalysis);
      assertFalse(restrictedPlanner.isNecessary());
      assertSame(restrictedAnalysis, restrictedPlanner.tableAnalysis().get());

      // Raising OptimizerGroup maxInputSizePerThread must flip TableAnalysisKey (not health digest)
      long permissiveThreadLimit = 1024L * 1024;
      OptimizationContext permissiveRuntime = runtime(config, 0L, 0L);
      when(permissiveRuntime.getMaxInputSizePerThread()).thenReturn(permissiveThreadLimit);
      PaimonHealthEvaluationContext permissiveHealth =
          PaimonHealthEvaluationContext.captureAt(
              table, amoroTable.id().toString(), permissiveRuntime, table.options(), now);
      assertNotEquals(restrictedHealth.key(), permissiveHealth.key());
      assertTrue(
          new org.apache.amoro.formats.paimon.optimizing.health.PaimonHealthSupport()
              .sameInput(permissiveHealth.key(), restrictedAnalysis.healthDetails()));

      PaimonAppendSnapshotAnalysis permissiveAnalysis =
          PaimonAppendFileScanner.analyze(table, permissiveHealth, permissiveRuntime, null, now);
      PaimonAppendFileScanner.AppendDemandEvaluation permissiveDemand =
          PaimonAppendFileScanner.evaluateAppendDemand(
              amoroTable,
              permissiveHealth,
              permissiveAnalysis,
              table.options(),
              permissiveRuntime,
              now);
      assertTrue(permissiveDemand.necessary());

      PaimonOptimizingPlanner permissivePlanner =
          new PaimonOptimizingPlanner(
              amoroTable,
              1L,
              2L,
              1.0D,
              permissiveThreadLimit,
              config,
              0L,
              0L,
              0L,
              null,
              permissiveRuntime,
              permissiveAnalysis);
      assertTrue(permissivePlanner.isNecessary());
      assertSame(permissiveAnalysis, permissivePlanner.tableAnalysis().get());

      // When both maxTaskSize and maxInputSizePerThread are explicitly <= 0, refresh, analysis key,
      // and planner must resolve to the same 512 MiB fallback without cache-key mismatch.
      OptimizingConfig uncappedTableConfig =
          new OptimizingConfig()
              .setEnabled(true)
              .setMaxTaskSize(-1L)
              .setMinorLeastInterval(-1)
              .setFullTriggerInterval(0);
      OptimizationContext zeroGroupRuntime = runtime(uncappedTableConfig, 0L, 0L);
      when(zeroGroupRuntime.getMaxInputSizePerThread()).thenReturn(-1L);
      PaimonHealthEvaluationContext zeroHealth =
          PaimonHealthEvaluationContext.captureAt(
              table, amoroTable.id().toString(), zeroGroupRuntime, table.options(), now);
      PaimonAppendSnapshotAnalysis zeroAnalysis =
          PaimonAppendFileScanner.analyze(table, zeroHealth, zeroGroupRuntime, null, now);
      PaimonOptimizingPlanner zeroPlanner =
          new PaimonOptimizingPlanner(
              amoroTable,
              1L,
              3L,
              1.0D,
              -1L,
              uncappedTableConfig,
              0L,
              0L,
              0L,
              null,
              zeroGroupRuntime,
              zeroAnalysis);
      assertTrue(zeroPlanner.isNecessary());
      assertSame(zeroAnalysis, zeroPlanner.tableAnalysis().get());
    }
  }

  @Test
  void unnecessaryEvaluationStripsPlannerFactsAndOneShotScopeAvoidsSecondScan(
      @TempDir Path warehouse) throws Exception {
    Map<String, String> options = options();
    options.put("compaction.min.file-num", "2");
    try (PaimonFixedBucketTestSupport fixture =
        new PaimonFixedBucketTestSupport(warehouse, false, true, options)) {
      // 1. Only 1 small file -> not necessary -> evaluatePendingInput must strip plannerFiles.
      append(fixture.table, 1, "small-1");
      PaimonTable oneFileTable = wrap(fixture.table);
      OptimizingConfig config =
          new OptimizingConfig()
              .setEnabled(true)
              .setMinorLeastFileCount(2)
              .setMinorLeastInterval(0)
              .setFullTriggerInterval(-1)
              .setMaxTaskSize(64L * 1024 * 1024);
      OptimizationContext idleRuntime = runtime(config, 0L, 0L);
      org.apache.amoro.optimizing.PendingInputResult unnecessary =
          oneFileTable.evaluatePendingInput(idleRuntime, 1).orElseThrow(AssertionError::new);
      assertFalse(unnecessary.optimizingNecessary());
      PaimonAppendSnapshotAnalysis stripped =
          (PaimonAppendSnapshotAnalysis) unnecessary.tableAnalysis().get();
      assertFalse(stripped.plannerFactsAvailable());
      assertTrue(stripped.plannerFiles().isEmpty());
      org.junit.jupiter.api.Assertions.assertNull(stripped.snapshot());
      org.junit.jupiter.api.Assertions.assertNull(stripped.consumePreparedScope());

      // 2. Prepend a second small file + large healthy file: in ordered HASH_FIXED, adjacent
      // small files (seq 1 & seq 2) form a legal 2-file run while the trailing large file (seq 3)
      // keeps snapshot coverage partial (< fullSnapshotFileCount).
      append(fixture.table, 2, "small-2");
      append(fixture.table, 3, largePayload());

      AppendOnlyFileStoreTable spiedTable = spy(fixture.table);
      AppendOnlyFileStore spiedStore = spy(fixture.table.store());
      doReturn(spiedStore).when(spiedTable).store();
      PaimonTable necessaryWrapper = wrap(spiedTable);

      org.apache.amoro.optimizing.PendingInputResult ready =
          necessaryWrapper.evaluatePendingInput(idleRuntime, 1).orElseThrow(AssertionError::new);
      assertTrue(ready.optimizingNecessary());
      PaimonAppendSnapshotAnalysis preparedAnalysis =
          (PaimonAppendSnapshotAnalysis) ready.tableAnalysis().get();
      assertFalse(preparedAnalysis.plannerFiles().isEmpty());
      // Non-full-coverage HASH_FIXED must strip DataFileMeta to scalar facts in analysis.
      for (PlannerFile fact : preparedAnalysis.plannerFiles()) {
        org.junit.jupiter.api.Assertions.assertNull(
            fact.file(), "Queued HASH_FIXED analysis must retain scalar facts only");
      }

      // First planner with a smaller per-thread input limit (< config.getMaxTaskSize()) still hits
      // the non-limit-sensitive MINOR one-shot scope across isNecessary() -> plan() with ZERO
      // store.newScan() calls!
      clearInvocations(spiedStore);
      PaimonOptimizingPlanner firstPlanner =
          new PaimonOptimizingPlanner(
              necessaryWrapper,
              1L,
              101L,
              2.0D,
              16L * 1024 * 1024,
              config,
              0L,
              0L,
              0L,
              null,
              idleRuntime,
              preparedAnalysis);
      assertTrue(firstPlanner.isNecessary());
      org.apache.amoro.optimizing.OptimizingPlanResult<PaimonCompactionTask> firstPlan =
          firstPlanner.plan();
      assertEquals(1, firstPlan.getTasks().size());
      verify(spiedStore, org.mockito.Mockito.never()).newScan();

      // Second planner on the same analysis (one-shot scope already consumed) falls back cleanly
      // to scanning once and produces identical task file counts.
      PaimonOptimizingPlanner secondPlanner =
          new PaimonOptimizingPlanner(
              necessaryWrapper,
              1L,
              102L,
              2.0D,
              32L * 1024 * 1024,
              config,
              0L,
              0L,
              0L,
              null,
              idleRuntime,
              preparedAnalysis);
      assertTrue(secondPlanner.isNecessary());
      org.apache.amoro.optimizing.OptimizingPlanResult<PaimonCompactionTask> secondPlan =
          secondPlanner.plan();
      assertEquals(1, secondPlan.getTasks().size());
      verify(spiedStore, times(1)).newScan();

      // Fresh unconsumed preparedAnalysis with mismatched interval token (reachFullInterval
      // changed) must reject matches(...) and rescan cleanly without using stale scope.
      org.apache.amoro.optimizing.PendingInputResult freshReady =
          necessaryWrapper.evaluatePendingInput(idleRuntime, 1).orElseThrow(AssertionError::new);
      PaimonAppendSnapshotAnalysis unconsumedAnalysis =
          (PaimonAppendSnapshotAnalysis) freshReady.tableAnalysis().get();
      // Verify SoftReference wraps preparedDemandScope so GC can reclaim under PENDING backlog.
      java.lang.reflect.Field scopeField =
          PaimonAppendSnapshotAnalysis.class.getDeclaredField("preparedDemandScope");
      scopeField.setAccessible(true);
      Object atomicVal =
          ((java.util.concurrent.atomic.AtomicReference<?>) scopeField.get(unconsumedAnalysis))
              .get();
      assertTrue(
          atomicVal instanceof java.lang.ref.SoftReference,
          "Prepared scope must be held via SoftReference during PENDING queue residency");

      // withStructure shares the one-shot scope; withPlannerFilesTruncated(true) clears it when
      // truncation state flips.
      PaimonAppendSnapshotAnalysis truncatedCopy =
          unconsumedAnalysis.withPlannerFilesTruncated(true);
      org.junit.jupiter.api.Assertions.assertNull(
          truncatedCopy.consumePreparedScope(),
          "Flipping plannerFilesTruncated must not inherit a pre-truncation prepared scope");
      PaimonAppendSnapshotAnalysis structuredCopy =
          unconsumedAnalysis.withStructure(unconsumedAnalysis.healthDetails().getStructure());
      org.junit.jupiter.api.Assertions.assertNotNull(structuredCopy.consumePreparedScope());
      org.junit.jupiter.api.Assertions.assertNull(
          unconsumedAnalysis.consumePreparedScope(),
          "withStructure view must share the same one-shot prepared scope reference");

      org.apache.amoro.optimizing.PendingInputResult mismatchReady =
          necessaryWrapper.evaluatePendingInput(idleRuntime, 1).orElseThrow(AssertionError::new);
      PaimonAppendSnapshotAnalysis mismatchAnalysis =
          (PaimonAppendSnapshotAnalysis) mismatchReady.tableAnalysis().get();
      clearInvocations(spiedStore);
      OptimizingConfig fullDueConfig =
          new OptimizingConfig()
              .setEnabled(true)
              .setMinorLeastFileCount(2)
              .setMinorLeastInterval(0)
              .setFullTriggerInterval(1)
              .setFullRewriteAllFiles(true)
              .setMaxTaskSize(64L * 1024 * 1024);
      OptimizationContext fullDueRuntime = runtime(fullDueConfig, 0L, 0L);
      PaimonOptimizingPlanner mismatchedPlanner =
          new PaimonOptimizingPlanner(
              necessaryWrapper,
              1L,
              103L,
              2.0D,
              64L * 1024 * 1024,
              fullDueConfig,
              0L,
              0L,
              0L,
              null,
              fullDueRuntime,
              mismatchAnalysis);
      assertTrue(mismatchedPlanner.isNecessary());
      assertEquals(1, mismatchedPlanner.plan().getTasks().size());
      verify(spiedStore, org.mockito.Mockito.atLeastOnce()).newScan();
    }
  }

  @Test
  void unawareScalarAnalysisReloadsFullDataFileMetaToPreserveDeleteManifestStats(
      @TempDir Path warehouse) throws Exception {
    org.apache.paimon.catalog.Catalog catalog =
        org.apache.paimon.catalog.CatalogFactory.createCatalog(
            org.apache.paimon.catalog.CatalogContext.create(
                new org.apache.paimon.fs.Path(warehouse.toUri())));
    catalog.createDatabase("db", true);
    org.apache.paimon.schema.Schema schema =
        org.apache.paimon.schema.Schema.newBuilder()
            .column("pt", org.apache.paimon.types.DataTypes.STRING())
            .column("id", org.apache.paimon.types.DataTypes.INT())
            .column("v", org.apache.paimon.types.DataTypes.STRING())
            .partitionKeys("pt")
            .option("bucket", "-1")
            .option("write-only", "true")
            .option("self-optimizing.enabled", "true")
            .option("target-file-size", "64 mb")
            .option("compaction.min.file-num", "2")
            .option("manifest.delete-file-drop-stats", "false")
            .build();
    org.apache.paimon.catalog.Identifier id =
        org.apache.paimon.catalog.Identifier.create("db", "unaware_scalar");
    catalog.createTable(id, schema, false);
    AppendOnlyFileStoreTable table = (AppendOnlyFileStoreTable) catalog.getTable(id);

    for (int i = 0; i < 2; i++) {
      BatchWriteBuilder wb = table.newBatchWriteBuilder();
      try (BatchTableWrite w = wb.newWrite();
          BatchTableCommit c = wb.newCommit()) {
        w.write(
            GenericRow.of(BinaryString.fromString("p1"), i, BinaryString.fromString("val-" + i)));
        c.commit(w.prepareCommit());
      }
    }
    // Second partition with only 1 file (not eligible for MINOR) to ensure unselected partitions
    // are skipped.
    BatchWriteBuilder wb2 = table.newBatchWriteBuilder();
    try (BatchTableWrite w = wb2.newWrite();
        BatchTableCommit c = wb2.newCommit()) {
      w.write(
          GenericRow.of(BinaryString.fromString("p2"), 99, BinaryString.fromString("singleton")));
      c.commit(w.prepareCommit());
    }

    PaimonTable wrapper =
        new PaimonTable(TableIdentifier.of("test", "db", "unaware_scalar"), table);
    OptimizingConfig config =
        new OptimizingConfig()
            .setEnabled(true)
            .setMinorLeastFileCount(2)
            .setMinorLeastInterval(0)
            .setFullTriggerInterval(-1);
    OptimizationContext runtime = runtime(config, 0L, 0L);
    when(runtime.getMaxInputSizePerThread()).thenReturn(64L * 1024 * 1024);

    org.apache.amoro.optimizing.PendingInputResult eval =
        wrapper.evaluatePendingInput(runtime, 1).orElseThrow(AssertionError::new);
    assertTrue(eval.optimizingNecessary());
    PaimonAppendSnapshotAnalysis analysis =
        (PaimonAppendSnapshotAnalysis) eval.tableAnalysis().get();
    assertEquals(3, analysis.plannerFiles().size());
    for (PlannerFile fact : analysis.plannerFiles()) {
      org.junit.jupiter.api.Assertions.assertNull(
          fact.file(), "BUCKET_UNAWARE analysis must retain scalar facts only (file == null)");
    }

    PaimonOptimizingPlanner planner =
        new PaimonOptimizingPlanner(
            wrapper,
            1L,
            201L,
            2.0D,
            64L * 1024 * 1024,
            config,
            0L,
            0L,
            0L,
            null,
            runtime,
            analysis);
    org.apache.amoro.optimizing.OptimizingPlanResult<PaimonCompactionTask> planResult =
        planner.plan();
    assertSame(analysis, planner.tableAnalysis().get());
    assertEquals(1, planResult.getTasks().size());

    PaimonCompactionTask task = planResult.getTasks().get(0);
    PaimonCompactionOutput output = new PaimonCompactionExecutor(task.getInput()).execute();
    java.nio.ByteBuffer outBuf = org.apache.amoro.utils.SerializationUtil.simpleSerialize(output);
    byte[] outBytes = new byte[outBuf.remaining()];
    outBuf.get(outBytes);
    task.setOutputBytes(outBytes);
    new org.apache.amoro.formats.paimon.optimizing.commit.PaimonTableCommit(
            table,
            Collections.singletonList(task),
            task.getInput().getCommitUser(),
            task.getInput().getCommitIdentifier())
        .commit();

    org.apache.paimon.Snapshot compactSnapshot = table.latestSnapshot().get();
    List<org.apache.paimon.manifest.ManifestEntry> deltaEntries =
        table
            .store()
            .newScan()
            .withSnapshot(compactSnapshot)
            .withKind(org.apache.paimon.table.source.ScanMode.DELTA)
            .plan()
            .files();
    long deleteEntriesWithStats =
        deltaEntries.stream()
            .filter(e -> e.kind() == org.apache.paimon.manifest.FileKind.DELETE)
            .filter(e -> e.file().valueStats().minValues().getFieldCount() > 0)
            .count();
    assertEquals(
        2L,
        deleteEntriesWithStats,
        "Committed DELETE manifest entries must preserve column valueStats when manifest.delete-file-drop-stats=false");
  }

  @Test
  void unawareHydrationPreservesDistinctExternalPathsSharingFileName(@TempDir Path warehouse)
      throws Exception {
    org.apache.paimon.catalog.Catalog catalog =
        org.apache.paimon.catalog.CatalogFactory.createCatalog(
            org.apache.paimon.catalog.CatalogContext.create(
                new org.apache.paimon.fs.Path(warehouse.toUri())));
    catalog.createDatabase("db", true);
    org.apache.paimon.schema.Schema schema =
        org.apache.paimon.schema.Schema.newBuilder()
            .column("pt", org.apache.paimon.types.DataTypes.STRING())
            .column("id", org.apache.paimon.types.DataTypes.INT())
            .partitionKeys("pt")
            .option("bucket", "-1")
            .option("write-only", "true")
            .option("self-optimizing.enabled", "true")
            .option("target-file-size", "64 kb")
            .option("compaction.min.file-num", "2")
            .build();
    org.apache.paimon.catalog.Identifier id =
        org.apache.paimon.catalog.Identifier.create("db", "unaware_dup_name");
    catalog.createTable(id, schema, false);
    AppendOnlyFileStoreTable table = (AppendOnlyFileStoreTable) catalog.getTable(id);

    BinaryRow partition = new BinaryRow(1);
    org.apache.paimon.data.BinaryRowWriter partWriter =
        new org.apache.paimon.data.BinaryRowWriter(partition);
    partWriter.writeString(0, BinaryString.fromString("p1"));
    partWriter.complete();

    String extA = warehouse.resolve("ext-a/dup.parquet").toUri().toString();
    String extB = warehouse.resolve("ext-b/dup.parquet").toUri().toString();
    String extLarge = warehouse.resolve("ext-large/dup.parquet").toUri().toString();
    DataFileMeta smallA =
        DataFileMeta.forAppend(
            "dup.parquet",
            1024L,
            10L,
            SimpleStats.EMPTY_STATS,
            0L,
            9L,
            0L,
            Collections.emptyList(),
            null,
            null,
            null,
            extA,
            null,
            null);
    DataFileMeta smallB =
        DataFileMeta.forAppend(
            "dup.parquet",
            2048L,
            20L,
            SimpleStats.EMPTY_STATS,
            10L,
            29L,
            0L,
            Collections.emptyList(),
            null,
            null,
            null,
            extB,
            null,
            null);
    DataFileMeta largeClean =
        DataFileMeta.forAppend(
            "dup.parquet",
            128L * 1024,
            1000L,
            SimpleStats.EMPTY_STATS,
            30L,
            1029L,
            0L,
            Collections.emptyList(),
            null,
            null,
            null,
            extLarge,
            null,
            null);
    try (BatchTableCommit commit = table.newBatchWriteBuilder().newCommit()) {
      commit.commit(
          Collections.singletonList(
              new org.apache.paimon.table.sink.CommitMessageImpl(
                  partition,
                  0,
                  -1,
                  new org.apache.paimon.io.DataIncrement(
                      Arrays.asList(smallA, smallB, largeClean),
                      Collections.emptyList(),
                      Collections.emptyList()),
                  org.apache.paimon.io.CompactIncrement.emptyIncrement())));
    }

    AppendOnlyFileStoreTable refreshed = (AppendOnlyFileStoreTable) catalog.getTable(id);
    PaimonTable wrapper =
        new PaimonTable(TableIdentifier.of("test", "db", "unaware_dup_name"), refreshed);
    OptimizingConfig config =
        new OptimizingConfig()
            .setEnabled(true)
            .setMinorLeastFileCount(2)
            .setMinorLeastInterval(0)
            .setFullTriggerInterval(-1);
    OptimizationContext runtime = runtime(config, 0L, 0L);
    when(runtime.getMaxInputSizePerThread()).thenReturn(64L * 1024 * 1024);

    org.apache.amoro.optimizing.PendingInputResult eval =
        wrapper.evaluatePendingInput(runtime, 1).orElseThrow(AssertionError::new);
    assertTrue(eval.optimizingNecessary());
    PaimonAppendSnapshotAnalysis analysis =
        (PaimonAppendSnapshotAnalysis) eval.tableAnalysis().get();
    // Only the two small files are problem facts, stored as scalar facts (file == null).
    assertEquals(2, analysis.plannerFiles().size());
    for (PlannerFile fact : analysis.plannerFiles()) {
      org.junit.jupiter.api.Assertions.assertNull(fact.file());
    }

    PaimonOptimizingPlanner planner =
        new PaimonOptimizingPlanner(
            wrapper,
            1L,
            301L,
            2.0D,
            64L * 1024 * 1024,
            config,
            0L,
            0L,
            0L,
            null,
            runtime,
            analysis);
    org.apache.amoro.optimizing.OptimizingPlanResult<PaimonCompactionTask> planResult =
        planner.plan();
    assertSame(analysis, planner.tableAnalysis().get());
    assertEquals(1, planResult.getTasks().size());
    org.apache.paimon.append.AppendCompactTask compactTask =
        new org.apache.paimon.table.sink.AppendCompactTaskSerializer()
            .deserialize(
                planResult.getTasks().get(0).getInput().getSerializerVersion(),
                planResult.getTasks().get(0).getInput().getTaskBytes());
    assertEquals(2, compactTask.compactBefore().size());
    java.util.Set<String> plannedExternalPaths =
        compactTask.compactBefore().stream()
            .map(f -> f.externalPath().orElse(null))
            .collect(java.util.stream.Collectors.toSet());
    assertEquals(
        new java.util.HashSet<>(Arrays.asList(extA, extB)),
        plannedExternalPaths,
        "Duplicate fileName hydration must preserve both distinct externalPath files without dragging in the large file");
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void unawareDuplicateFileNameHydrationPreservesOriginalFileNumLimitScopeAndOrder(
      boolean indexCollision, @TempDir Path warehouse) throws Exception {
    org.apache.paimon.catalog.Catalog catalog =
        org.apache.paimon.catalog.CatalogFactory.createCatalog(
            org.apache.paimon.catalog.CatalogContext.create(
                new org.apache.paimon.fs.Path(warehouse.toUri())));
    catalog.createDatabase("db", true);
    org.apache.paimon.schema.Schema schema =
        org.apache.paimon.schema.Schema.newBuilder()
            .column("pt", org.apache.paimon.types.DataTypes.STRING())
            .column("id", org.apache.paimon.types.DataTypes.INT())
            .partitionKeys("pt")
            .option("bucket", "-1")
            .option("write-only", "true")
            .option("self-optimizing.enabled", "true")
            .option("target-file-size", "64 mb")
            .option("compaction.min.file-num", "2")
            .option("compaction.file-num-limit", "3")
            .build();
    org.apache.paimon.catalog.Identifier id =
        org.apache.paimon.catalog.Identifier.create("db", "unaware_dup_scope_limit");
    catalog.createTable(id, schema, false);
    AppendOnlyFileStoreTable table = (AppendOnlyFileStoreTable) catalog.getTable(id);

    BinaryRow p2 = new BinaryRow(1);
    org.apache.paimon.data.BinaryRowWriter w2 = new org.apache.paimon.data.BinaryRowWriter(p2);
    w2.writeString(0, BinaryString.fromString("p2"));
    w2.complete();

    BinaryRow p1 = new BinaryRow(1);
    org.apache.paimon.data.BinaryRowWriter w1 = new org.apache.paimon.data.BinaryRowWriter(p1);
    w1.writeString(0, BinaryString.fromString("p1"));
    w1.complete();

    // Commit p2 first so p2 consumes 1 of the 3 compaction.file-num-limit slots.
    DataFileMeta p2Only =
        DataFileMeta.forAppend(
            "file-p2.parquet",
            1024L,
            10L,
            SimpleStats.EMPTY_STATS,
            0L,
            9L,
            0L,
            Collections.emptyList(),
            null,
            null,
            null,
            null,
            null,
            null);
    try (BatchTableCommit commit = table.newBatchWriteBuilder().newCommit()) {
      commit.commit(
          Collections.singletonList(
              new org.apache.paimon.table.sink.CommitMessageImpl(
                  p2,
                  0,
                  -1,
                  new org.apache.paimon.io.DataIncrement(
                      Collections.singletonList(p2Only),
                      Collections.emptyList(),
                      Collections.emptyList()),
                  org.apache.paimon.io.CompactIncrement.emptyIncrement())));
    }

    // Commit 3 small files into p1; two share "dup.parquet" with distinct externalPaths.
    // Under compaction.file-num-limit=3, analysis selects p2Only + extA + extOther (3 files total)
    // and leaves extB beyond the limit.
    String extA = warehouse.resolve("ext-a/dup.parquet").toUri().toString();
    String extOther = warehouse.resolve("ext-a/other.parquet").toUri().toString();
    String extB = warehouse.resolve("ext-b/dup.parquet").toUri().toString();
    byte[] selectedEmbeddedIndex = indexCollision ? new byte[] {1, 0} : null;
    DataFileMeta fileA =
        DataFileMeta.forAppend(
            "dup.parquet",
            1024L,
            10L,
            SimpleStats.EMPTY_STATS,
            10L,
            19L,
            0L,
            Collections.emptyList(),
            selectedEmbeddedIndex,
            null,
            null,
            extA,
            null,
            null);
    DataFileMeta fileOther =
        DataFileMeta.forAppend(
            "other.parquet",
            1536L,
            15L,
            SimpleStats.EMPTY_STATS,
            20L,
            34L,
            0L,
            Collections.emptyList(),
            null,
            null,
            null,
            extOther,
            null,
            null);
    DataFileMeta fileB =
        DataFileMeta.forAppend(
            "dup.parquet",
            2048L,
            20L,
            SimpleStats.EMPTY_STATS,
            35L,
            54L,
            0L,
            Collections.emptyList(),
            null,
            null,
            null,
            extB,
            null,
            null);
    List<DataFileMeta> partitionFiles = Arrays.asList(fileA, fileOther, fileB);
    if (indexCollision) {
      byte[] excludedEmbeddedIndex = {0, 31};
      assertEquals(Arrays.hashCode(selectedEmbeddedIndex), Arrays.hashCode(excludedEmbeddedIndex));
      DataFileMeta excluded =
          DataFileMeta.forAppend(
              "dup.parquet",
              128L * 1024 * 1024,
              10L,
              SimpleStats.EMPTY_STATS,
              0L,
              9L,
              0L,
              Collections.emptyList(),
              excludedEmbeddedIndex,
              null,
              null,
              extA,
              null,
              null);
      partitionFiles = Arrays.asList(excluded, fileA, fileOther, fileB);
    }
    try (BatchTableCommit commit = table.newBatchWriteBuilder().newCommit()) {
      commit.commit(
          Collections.singletonList(
              new org.apache.paimon.table.sink.CommitMessageImpl(
                  p1,
                  0,
                  -1,
                  new org.apache.paimon.io.DataIncrement(
                      partitionFiles, Collections.emptyList(), Collections.emptyList()),
                  org.apache.paimon.io.CompactIncrement.emptyIncrement())));
    }

    AppendOnlyFileStoreTable refreshed = (AppendOnlyFileStoreTable) catalog.getTable(id);
    PaimonTable wrapper =
        new PaimonTable(TableIdentifier.of("test", "db", "unaware_dup_scope_limit"), refreshed);
    OptimizingConfig config =
        new OptimizingConfig()
            .setEnabled(true)
            .setMinorLeastFileCount(2)
            .setMinorLeastInterval(0)
            .setFullTriggerInterval(-1);
    OptimizationContext runtime = runtime(config, 0L, 0L);
    when(runtime.getMaxInputSizePerThread()).thenReturn(64L * 1024 * 1024);

    org.apache.amoro.optimizing.PendingInputResult eval =
        wrapper.evaluatePendingInput(runtime, 1).orElseThrow(AssertionError::new);
    assertTrue(eval.optimizingNecessary());
    PaimonAppendSnapshotAnalysis analysis =
        (PaimonAppendSnapshotAnalysis) eval.tableAnalysis().get();
    assertEquals(3, analysis.plannerFiles().size());
    assertTrue(analysis.plannerFilesTruncated());

    PaimonOptimizingPlanner planner =
        new PaimonOptimizingPlanner(
            wrapper,
            1L,
            302L,
            2.0D,
            64L * 1024 * 1024,
            config,
            0L,
            0L,
            0L,
            null,
            runtime,
            analysis);
    org.apache.amoro.optimizing.OptimizingPlanResult<PaimonCompactionTask> planResult =
        planner.plan();
    assertSame(analysis, planner.tableAnalysis().get());
    assertEquals(1, planResult.getTasks().size());
    org.apache.paimon.append.AppendCompactTask compactTask =
        new org.apache.paimon.table.sink.AppendCompactTaskSerializer()
            .deserialize(
                planResult.getTasks().get(0).getInput().getSerializerVersion(),
                planResult.getTasks().get(0).getInput().getTaskBytes());
    assertEquals(
        2,
        compactTask.compactBefore().size(),
        "Hydration must keep the exact 2 selected files for p1 without pulling in the 3rd file beyond fileNumLimit");
    assertEquals(
        Arrays.asList(extA, extOther),
        compactTask.compactBefore().stream()
            .map(f -> f.externalPath().orElse(null))
            .collect(java.util.stream.Collectors.toList()),
        "Hydration must match exact externalPath identity and preserve selected order");
    assertEquals(fileA.fileSize(), compactTask.compactBefore().get(0).fileSize());
    assertArrayEquals(selectedEmbeddedIndex, compactTask.compactBefore().get(0).embeddedIndex());
  }

  @Test
  void unawareScalarDemandShortCircuitsOnFirstPackablePartition(@TempDir Path warehouse)
      throws Exception {
    org.apache.paimon.catalog.Catalog catalog =
        org.apache.paimon.catalog.CatalogFactory.createCatalog(
            org.apache.paimon.catalog.CatalogContext.create(
                new org.apache.paimon.fs.Path(warehouse.toUri())));
    catalog.createDatabase("db", true);
    org.apache.paimon.schema.Schema schema =
        org.apache.paimon.schema.Schema.newBuilder()
            .column("pt", org.apache.paimon.types.DataTypes.STRING())
            .column("id", org.apache.paimon.types.DataTypes.INT())
            .partitionKeys("pt")
            .option("bucket", "-1")
            .option("write-only", "true")
            .option("self-optimizing.enabled", "true")
            .option("target-file-size", "64 mb")
            .option("compaction.min.file-num", "2")
            .build();
    org.apache.paimon.catalog.Identifier id =
        org.apache.paimon.catalog.Identifier.create("db", "unaware_short_circuit");
    catalog.createTable(id, schema, false);
    AppendOnlyFileStoreTable table = (AppendOnlyFileStoreTable) catalog.getTable(id);

    int partitionCount = 32;
    for (int round = 0; round < 2; round++) {
      BatchWriteBuilder wb = table.newBatchWriteBuilder();
      try (BatchTableWrite w = wb.newWrite();
          BatchTableCommit c = wb.newCommit()) {
        for (int p = 0; p < partitionCount; p++) {
          w.write(GenericRow.of(BinaryString.fromString("p-" + p), round * 100 + p));
        }
        c.commit(w.prepareCommit());
      }
    }

    AppendOnlyFileStoreTable refreshed = (AppendOnlyFileStoreTable) catalog.getTable(id);
    PaimonTable wrapper =
        new PaimonTable(TableIdentifier.of("test", "db", "unaware_short_circuit"), refreshed);
    long now = 10_000L;
    OptimizingConfig minorConfig =
        new OptimizingConfig()
            .setEnabled(true)
            .setMinorLeastFileCount(2)
            .setMinorLeastInterval(0)
            .setFullTriggerInterval(-1);
    OptimizationContext minorRuntime = runtime(minorConfig, 0L, 0L);
    PaimonHealthEvaluationContext minorHealth =
        PaimonHealthEvaluationContext.captureAt(
            refreshed, wrapper.id().toString(), minorRuntime, refreshed.options(), now);
    PaimonAppendSnapshotAnalysis minorAnalysis =
        PaimonAppendFileScanner.analyze(refreshed, minorHealth, minorRuntime, null, now);
    assertEquals(partitionCount * 2, minorAnalysis.plannerFiles().size());

    PaimonAppendFileScanner.AppendDemandEvaluation minorDemand =
        PaimonAppendFileScanner.evaluateAppendDemand(
            wrapper, minorHealth, minorAnalysis, refreshed.options(), minorRuntime, now);
    assertTrue(minorDemand.necessary());
    assertEquals(
        1,
        minorDemand.unawarePackCheckCount(),
        "Scalar MINOR demand check cannot reuse scope and must short-circuit on the first packable partition");
    org.junit.jupiter.api.Assertions.assertNull(minorAnalysis.consumePreparedScope());

    // When FULL fullRewriteAllFiles hydrates candidates for immediate planning, demand collects
    // all packable partitions and offers a reusable prepared scope so planner skips a second scan.
    AppendOnlyFileStoreTable spiedTable = spy(refreshed);
    AppendOnlyFileStore spiedStore = spy(refreshed.store());
    doReturn(spiedStore).when(spiedTable).store();
    PaimonTable spiedWrapper =
        new PaimonTable(TableIdentifier.of("test", "db", "unaware_short_circuit"), spiedTable);

    OptimizingConfig fullConfig =
        new OptimizingConfig()
            .setEnabled(true)
            .setMinorLeastFileCount(2)
            .setMinorLeastInterval(0)
            .setFullTriggerInterval(0)
            .setFullRewriteAllFiles(true)
            .setMaxTaskSize(64L * 1024 * 1024);
    OptimizationContext fullRuntime = runtime(fullConfig, 0L, 0L);
    when(fullRuntime.getMaxInputSizePerThread()).thenReturn(64L * 1024 * 1024);
    PaimonHealthEvaluationContext fullHealth =
        PaimonHealthEvaluationContext.captureAt(
            spiedTable, spiedWrapper.id().toString(), fullRuntime, spiedTable.options(), now);
    PaimonAppendSnapshotAnalysis fullAnalysis =
        PaimonAppendFileScanner.analyze(spiedTable, fullHealth, fullRuntime, null, now);

    PaimonAppendFileScanner.AppendDemandEvaluation fullDemand =
        PaimonAppendFileScanner.evaluateAppendDemand(
            spiedWrapper, fullHealth, fullAnalysis, spiedTable.options(), fullRuntime, now);
    assertTrue(fullDemand.necessary());
    assertEquals(partitionCount, fullDemand.unawarePackCheckCount());

    clearInvocations(spiedStore);
    PaimonOptimizingPlanner planner =
        new PaimonOptimizingPlanner(
            spiedWrapper,
            1L,
            303L,
            32.0D,
            64L * 1024 * 1024,
            fullConfig,
            0L,
            0L,
            0L,
            null,
            fullRuntime,
            fullAnalysis);
    assertTrue(planner.isNecessary());
    assertSame(fullAnalysis, planner.tableAnalysis().get());
    assertEquals(partitionCount, planner.plan().getTasks().size());
    verify(spiedStore, org.mockito.Mockito.never()).newScan();
  }

  private static DataFileMeta file(int sequence, byte[] index) {
    return DataFileMeta.forAppend(
        "file-" + sequence,
        1024L,
        10L,
        SimpleStats.EMPTY_STATS,
        10L * sequence,
        10L * sequence + 9L,
        0L,
        Collections.emptyList(),
        index,
        null,
        null,
        null,
        null,
        null);
  }

  private static PaimonTable wrap(AppendOnlyFileStoreTable table) {
    return new PaimonTable(TableIdentifier.of("test", "db", "fixed_append"), table);
  }

  private static Map<String, String> options() {
    Map<String, String> properties = new HashMap<>();
    properties.put("target-file-size", "32 kb");
    properties.put("compaction.min.file-num", "100");
    properties.put("source.split.open-file-cost", "10 b");
    return properties;
  }

  private static OptimizationContext runtime(
      OptimizingConfig config, long lastMinor, long lastFull) {
    OptimizationContext runtime = mock(OptimizationContext.class);
    when(runtime.getOptimizingConfig()).thenReturn(config);
    when(runtime.getLastMinorOptimizingTime()).thenReturn(lastMinor);
    when(runtime.getLastFullOptimizingTime()).thenReturn(lastFull);
    return runtime;
  }

  private static String largePayload() {
    byte[] bytes = new byte[128 * 1024];
    new Random(77L).nextBytes(bytes);
    return Base64.getEncoder().encodeToString(bytes);
  }

  private static void append(AppendOnlyFileStoreTable table, int sequence, String payload)
      throws Exception {
    BatchWriteBuilder builder = table.newBatchWriteBuilder();
    try (BatchTableWrite writer = builder.newWrite();
        BatchTableCommit commit = builder.newCommit()) {
      writer.write(
          GenericRow.of(
              0, BinaryString.fromString("key"), 0, sequence, BinaryString.fromString(payload)));
      commit.commit(writer.prepareCommit());
    }
  }
}
