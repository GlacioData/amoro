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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.when;

import org.apache.amoro.config.OptimizingConfig;
import org.apache.amoro.exception.OptimizingCommitException;
import org.apache.amoro.formats.paimon.PaimonCatalogFactory;
import org.apache.amoro.formats.paimon.PaimonTable;
import org.apache.amoro.formats.paimon.optimizing.commit.PaimonTableCommit;
import org.apache.amoro.formats.paimon.optimizing.health.PaimonAppendSnapshotAnalysis;
import org.apache.amoro.formats.paimon.optimizing.health.PaimonHealthEvaluationContext;
import org.apache.amoro.formats.paimon.optimizing.health.PaimonHealthSupport;
import org.apache.amoro.formats.paimon.optimizing.plan.PaimonOptimizingPlanner;
import org.apache.amoro.optimizing.OptimizationContext;
import org.apache.amoro.optimizing.PendingInputResult;
import org.apache.amoro.optimizing.TableOptimizingCommitter.CommitMode;
import org.apache.amoro.table.TableIdentifier;
import org.apache.amoro.utils.SerializationUtil;
import org.apache.hadoop.conf.Configuration;
import org.apache.paimon.Snapshot;
import org.apache.paimon.append.AppendCompactTask;
import org.apache.paimon.append.cluster.IncrementalClusterManager;
import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.compact.CompactUnit;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.disk.IOManager;
import org.apache.paimon.io.CompactIncrement;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.io.DataIncrement;
import org.apache.paimon.manifest.ManifestEntry;
import org.apache.paimon.operation.BaseAppendFileStoreWrite;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.SchemaChange;
import org.apache.paimon.table.AppendOnlyFileStoreTable;
import org.apache.paimon.table.BucketMode;
import org.apache.paimon.table.ExpireSnapshotsImpl;
import org.apache.paimon.table.sink.AppendCompactTaskSerializer;
import org.apache.paimon.table.sink.BatchTableCommit;
import org.apache.paimon.table.sink.BatchTableWrite;
import org.apache.paimon.table.sink.BatchWriteBuilder;
import org.apache.paimon.table.sink.CommitMessage;
import org.apache.paimon.table.sink.CommitMessageImpl;
import org.apache.paimon.table.sink.CommitMessageSerializer;
import org.apache.paimon.table.sink.StreamTableCommit;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.table.source.ReadBuilder;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.utils.SnapshotManager;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Collectors;
import java.util.stream.Stream;

class TestPaimonUnawareIncrementalClustering {
  @TempDir Path warehouse;
  @TempDir Path spillDir;

  @ParameterizedTest
  @CsvSource({"false", "true"})
  void rejectsEnabledIncrementalClusteringWithRealClusteredFilesWhileKeepingHealthAndReads(
      boolean full) throws Exception {
    try (Catalog catalog = catalog()) {
      Identifier id = Identifier.create("db", "enabled_cluster_" + full);
      createUnawareTable(catalog, id, true);
      appendRows(catalog, id, row(30, "c"), row(10, "a"));
      appendRows(catalog, id, row(40, "d"), row(20, "b"));
      AppendOnlyFileStoreTable clustered = runNativeIncrementalCluster(catalog, id, true);
      // Add two unclustered level-0 small files alongside the level > 0 clustered file.
      appendRows(catalog, id, row(5, "e"));
      appendRows(catalog, id, row(50, "f"));
      clustered = (AppendOnlyFileStoreTable) catalog.getTable(id);

      List<DataFileMeta> activeFiles = activeFiles(clustered);
      List<DataFileMeta> highLevelFiles =
          activeFiles.stream().filter(f -> f.level() > 0).collect(Collectors.toList());
      assertEquals(1, highLevelFiles.size());
      assertEquals(3, activeFiles.size());
      assertEquals(
          Arrays.asList("10|a", "20|b", "30|c", "40|d"),
          readSingleFileRows(clustered, highLevelFiles.get(0)));
      assertEquals(
          Arrays.asList("5|e", "10|a", "20|b", "30|c", "40|d", "50|f"), sortedReadRows(clustered));

      assertEquals(
          PaimonAppendCapabilities.APPEND_INCREMENTAL_CLUSTERING_UNSUPPORTED,
          PaimonAppendCapabilities.appendRejection(clustered).orElse(""));

      PaimonTable wrapped = wrap(clustered);
      OptimizingConfig config = config(full);
      OptimizationContext context = context(config);
      PendingInputResult pending = wrapped.evaluatePendingInput(context, 100).get();
      assertFalse(pending.optimizingNecessary());
      assertFalse(
          ((PaimonPendingInput) pending.optimizingPendingInput()).isSameSnapshotPlanningPending());
      PaimonAppendSnapshotAnalysis analysis =
          (PaimonAppendSnapshotAnalysis) pending.tableAnalysis().get();
      assertFalse(analysis.plannerFactsAvailable());
      assertTrue(((PaimonPendingInput) pending.pendingInput()).getHealthScore() >= 0);
      assertEquals(3, ((PaimonPendingInput) pending.pendingInput()).getDataFileCount());
      assertEquals("COMPLETE", analysis.healthDetails().getStructure().getAvailability());
      assertFalse(new PaimonHealthSupport().retryable(analysis.healthDetails()));

      PaimonOptimizingPlanner planner =
          new PaimonOptimizingPlanner(wrapped, 1L, 1L, 4, 64L * 1024 * 1024, config, 0, 0, 0, null);
      assertFalse(planner.isNecessary());
      assertTrue(planner.plan().getTasks().isEmpty());

      PaimonCompactionInput input =
          buildRawUnawareInput(clustered, activeFiles, "cluster-user", 1L);
      Set<Path> filesBefore = physicalFiles();
      long snapshotBefore = clustered.latestSnapshot().get().id();
      IllegalStateException execFailure =
          assertThrows(
              IllegalStateException.class, () -> new PaimonCompactionExecutor(input).execute());
      assertTrue(
          execFailure
              .getMessage()
              .contains(PaimonAppendCapabilities.APPEND_INCREMENTAL_CLUSTERING_UNSUPPORTED));
      assertEquals(filesBefore, physicalFiles());
      assertEquals(snapshotBefore, clustered.latestSnapshot().get().id());
    }
  }

  @Test
  void planningFingerprintTracksIncrementalClusteringWithoutInvalidatingStructuralHealth()
      throws Exception {
    try (Catalog catalog = catalog()) {
      Identifier id = Identifier.create("db", "fingerprint_cluster");
      createUnawareTable(catalog, id, false);
      appendRows(catalog, id, row(1, "a"));
      appendRows(catalog, id, row(2, "b"));
      AppendOnlyFileStoreTable before = (AppendOnlyFileStoreTable) catalog.getTable(id);
      AppendOnlyFileStoreTable toggledCopy =
          (AppendOnlyFileStoreTable)
              before.copy(Collections.singletonMap("clustering.incremental", "true"));

      assertEquals(before.schema().id(), toggledCopy.schema().id());
      assertEquals(before.latestSnapshot().get().id(), toggledCopy.latestSnapshot().get().id());
      OptimizationContext context = context(config(false));
      PaimonHealthEvaluationContext beforeCtx =
          PaimonHealthEvaluationContext.captureAt(before, "t", context, null, 1_000L);
      PaimonHealthEvaluationContext afterCtx =
          PaimonHealthEvaluationContext.captureAt(toggledCopy, "t", context, null, 1_000L);
      assertNotEquals(beforeCtx.key(), afterCtx.key());

      PaimonAppendSnapshotAnalysis beforeAnalysis =
          (PaimonAppendSnapshotAnalysis)
              wrap(before).evaluatePendingInput(context, 100).get().tableAnalysis().get();
      assertTrue(
          new PaimonHealthSupport().sameInput(afterCtx.key(), beforeAnalysis.healthDetails()));
    }
  }

  @ParameterizedTest
  @EnumSource(CommitMode.class)
  void blocksMidFlightEnablementInExecutorAndUnpublishedCommit(CommitMode commitMode)
      throws Exception {
    try (Catalog catalog = catalog()) {
      Identifier id = Identifier.create("db", "midflight_enable_" + commitMode);
      createUnawareTable(catalog, id, false);
      appendRows(catalog, id, row(2, "b"));
      appendRows(catalog, id, row(1, "a"));
      AppendOnlyFileStoreTable staleBeforeDdl = (AppendOnlyFileStoreTable) catalog.getTable(id);

      List<PaimonCompactionTask> planned = planTasks(staleBeforeDdl, false, 101L);
      assertEquals(1, planned.size());
      PaimonCompactionInput serializedStaleInput = roundTripSerialize(planned.get(0).getInput());

      // Execute one copy BEFORE DDL so we have real rewritten output for unpublished commit tests.
      PaimonCompactionOutput outputBeforeDdl =
          new PaimonCompactionExecutor(roundTripSerialize(planned.get(0).getInput())).execute();
      PaimonCompactionTask completedBeforeDdl =
          new PaimonCompactionTask(
              1L, planned.get(0).getPartition(), planned.get(0).getInput(), Collections.emptyMap());
      completedBeforeDdl.setOutputBytes(serializeBytes(outputBeforeDdl));

      // Operator enables incremental clustering mid-flight via ALTER TABLE (no new snapshot).
      catalog.alterTable(
          id,
          Arrays.asList(
              SchemaChange.setOption("clustering.columns", "k"),
              SchemaChange.setOption("clustering.incremental", "true")),
          false);
      AppendOnlyFileStoreTable refreshedAfterDdl = (AppendOnlyFileStoreTable) catalog.getTable(id);
      assertEquals(
          staleBeforeDdl.latestSnapshot().get().id(),
          refreshedAfterDdl.latestSnapshot().get().id());

      // 1) In-flight / recovered executor with stale bound table (and copyWithLatestSchema) must
      // reject before writing any new data files.
      Set<Path> filesAfterDdl = physicalFiles();
      IllegalStateException staleExecFailure =
          assertThrows(
              IllegalStateException.class,
              () -> new PaimonCompactionExecutor(serializedStaleInput).execute());
      assertTrue(
          staleExecFailure
              .getMessage()
              .contains(PaimonAppendCapabilities.APPEND_INCREMENTAL_CLUSTERING_UNSUPPORTED));
      PaimonCompactionInput schemaCopiedInput =
          new PaimonCompactionInput(
              wrap((AppendOnlyFileStoreTable) staleBeforeDdl.copyWithLatestSchema()),
              serializedStaleInput.getTaskBytes(),
              serializedStaleInput.getSerializerVersion(),
              serializedStaleInput.getCommitUser(),
              serializedStaleInput.getPartitionPath(),
              serializedStaleInput.getTargetSnapshotId(),
              serializedStaleInput.getCommitIdentifier());
      IllegalStateException copiedExecFailure =
          assertThrows(
              IllegalStateException.class,
              () -> new PaimonCompactionExecutor(schemaCopiedInput).execute());
      assertTrue(
          copiedExecFailure
              .getMessage()
              .contains(PaimonAppendCapabilities.APPEND_INCREMENTAL_CLUSTERING_UNSUPPORTED));
      assertEquals(filesAfterDdl, physicalFiles());

      // 2) Unpublished commit must reject for BOTH refreshed and stale table handles in NORMAL and
      // RECOVERY_REPLAY modes.
      long snapshotBeforeCommit = refreshedAfterDdl.latestSnapshot().get().id();
      for (AppendOnlyFileStoreTable commitTable :
          Arrays.asList(refreshedAfterDdl, staleBeforeDdl)) {
        OptimizingCommitException commitFailure =
            assertThrows(
                OptimizingCommitException.class,
                () ->
                    new PaimonTableCommit(
                            commitTable,
                            Collections.singletonList(completedBeforeDdl),
                            completedBeforeDdl.getInput().getCommitUser(),
                            completedBeforeDdl.getInput().getCommitIdentifier())
                        .commit(commitMode));
        assertTrue(
            commitFailure
                .getMessage()
                .contains(PaimonAppendCapabilities.APPEND_INCREMENTAL_CLUSTERING_UNSUPPORTED));
      }
      assertEquals(
          snapshotBeforeCommit,
          ((AppendOnlyFileStoreTable) catalog.getTable(id)).latestSnapshot().get().id());
      assertEquals(Arrays.asList("1|a", "2|b"), sortedReadRows(refreshedAfterDdl));
    }
  }

  @ParameterizedTest
  @CsvSource({"false", "true"})
  void preservesResidualHigherLevelFilesAfterDisablingIncrementalClustering(boolean full)
      throws Exception {
    try (Catalog catalog = catalog()) {
      Identifier id = Identifier.create("db", "residual_levels_" + full);
      createUnawareTable(catalog, id, true);
      appendRows(catalog, id, row(40, "d"), row(10, "a"));
      appendRows(catalog, id, row(30, "c"), row(20, "b"));
      runNativeIncrementalCluster(catalog, id, true);

      // Turn clustering.incremental off while residual level > 0 clustered files remain, and
      // append new unclustered level-0 small files.
      catalog.alterTable(
          id,
          Collections.singletonList(SchemaChange.setOption("clustering.incremental", "false")),
          false);
      appendRows(catalog, id, row(5, "e"));
      appendRows(catalog, id, row(50, "f"));
      AppendOnlyFileStoreTable disabledWithResiduals =
          (AppendOnlyFileStoreTable) catalog.getTable(id);
      assertFalse(disabledWithResiduals.coreOptions().clusteringIncrementalEnabled());

      List<DataFileMeta> beforeFiles = activeFiles(disabledWithResiduals);
      List<DataFileMeta> clusteredFiles =
          beforeFiles.stream().filter(f -> f.level() > 0).collect(Collectors.toList());
      assertEquals(1, clusteredFiles.size());
      assertTrue(clusteredFiles.get(0).level() > DataFileMeta.DUMMY_LEVEL);

      PaimonTable wrapped = wrap(disabledWithResiduals);
      OptimizingConfig config = config(full);
      OptimizationContext context = context(config);
      PendingInputResult pending = wrapped.evaluatePendingInput(context, 100).get();
      assertFalse(pending.optimizingNecessary());
      assertFalse(
          ((PaimonPendingInput) pending.optimizingPendingInput()).isSameSnapshotPlanningPending());
      PaimonAppendSnapshotAnalysis analysis =
          (PaimonAppendSnapshotAnalysis) pending.tableAnalysis().get();
      assertFalse(analysis.plannerFactsAvailable());
      assertTrue(((PaimonPendingInput) pending.pendingInput()).getHealthScore() >= 0);
      assertEquals("COMPLETE", analysis.healthDetails().getStructure().getAvailability());

      PaimonOptimizingPlanner planner =
          new PaimonOptimizingPlanner(
              wrapped, 1L, 202L, 4, 64L * 1024 * 1024, config, 0, 0, 0, null, analysis);
      assertFalse(planner.isNecessary());
      assertTrue(planner.plan().getTasks().isEmpty());

      PaimonOptimizingPlanner fallbackPlanner =
          new PaimonOptimizingPlanner(
              wrapped, 1L, 203L, 4, 64L * 1024 * 1024, config, 0, 0, 0, null);
      assertFalse(fallbackPlanner.isNecessary());
      assertTrue(fallbackPlanner.plan().getTasks().isEmpty());

      // Direct executor and unpublished commit must also refuse rewriting residual level > 0 files.
      PaimonCompactionInput rawInput =
          buildRawUnawareInput(disabledWithResiduals, beforeFiles, "residual-user", 204L);
      Set<Path> physicalBefore = physicalFiles();
      long snapshotBefore = disabledWithResiduals.latestSnapshot().get().id();
      IllegalStateException execFailure =
          assertThrows(
              IllegalStateException.class, () -> new PaimonCompactionExecutor(rawInput).execute());
      assertTrue(
          execFailure
              .getMessage()
              .contains(PaimonAppendCapabilities.APPEND_RESIDUAL_CLUSTERED_LEVEL_UNSUPPORTED));
      assertEquals(physicalBefore, physicalFiles());

      CommitMessageImpl syntheticRewriteOfClustered =
          new CommitMessageImpl(
              BinaryRow.EMPTY_ROW,
              0,
              BucketMode.UNAWARE_BUCKET,
              DataIncrement.emptyIncrement(),
              new CompactIncrement(
                  clusteredFiles, Collections.emptyList(), Collections.emptyList()));
      PaimonCompactionTask syntheticTask = taskWithMessage(rawInput, syntheticRewriteOfClustered);
      for (CommitMode mode : CommitMode.values()) {
        OptimizingCommitException commitFailure =
            assertThrows(
                OptimizingCommitException.class,
                () ->
                    new PaimonTableCommit(
                            disabledWithResiduals,
                            Collections.singletonList(syntheticTask),
                            "residual-user",
                            204L)
                        .commit(mode));
        assertTrue(
            commitFailure
                .getMessage()
                .contains(PaimonAppendCapabilities.APPEND_RESIDUAL_CLUSTERED_LEVEL_UNSUPPORTED));
      }

      // Original clustered file layout (level > 0 and sorted order) and full table reads remain
      // intact.
      AppendOnlyFileStoreTable reloaded = (AppendOnlyFileStoreTable) catalog.getTable(id);
      assertEquals(snapshotBefore, reloaded.latestSnapshot().get().id());
      assertEquals(beforeFiles, activeFiles(reloaded));
      assertEquals(
          Arrays.asList("10|a", "20|b", "30|c", "40|d"),
          readSingleFileRows(reloaded, clusteredFiles.get(0)));
      assertEquals(
          Arrays.asList("5|e", "10|a", "20|b", "30|c", "40|d", "50|f"), sortedReadRows(reloaded));
    }
  }

  @Test
  void recoveryReplayAcceptsAlreadyPublishedCompactAfterEnablingClusteringAndRejectsUnpublished()
      throws Exception {
    try (Catalog catalog = catalog()) {
      Identifier id = Identifier.create("db", "recovery_replay_cluster");
      createUnawareTable(catalog, id, false);
      appendRows(catalog, id, row(20, "b"));
      appendRows(catalog, id, row(10, "a"));
      AppendOnlyFileStoreTable initial = (AppendOnlyFileStoreTable) catalog.getTable(id);

      List<PaimonCompactionTask> tasks = planTasks(initial, false, 301L);
      assertEquals(1, tasks.size());
      PaimonCompactionTask publishedTask = tasks.get(0);
      PaimonCompactionOutput output =
          new PaimonCompactionExecutor(publishedTask.getInput()).execute();
      publishedTask.setOutputBytes(serializeBytes(output));
      String commitUser = publishedTask.getInput().getCommitUser();
      long commitIdentifier = publishedTask.getInput().getCommitIdentifier();

      // Publish the COMPACT snapshot before incremental clustering is enabled.
      new PaimonTableCommit(
              initial, Collections.singletonList(publishedTask), commitUser, commitIdentifier)
          .commit(CommitMode.NORMAL);
      AppendOnlyFileStoreTable afterCompact = (AppendOnlyFileStoreTable) catalog.getTable(id);
      Snapshot compactSnapshot = afterCompact.latestSnapshot().get();
      assertEquals(Snapshot.CommitKind.COMPACT, compactSnapshot.commitKind());

      // Enable incremental clustering, append new rows, and run native clustering producing level >
      // 0.
      catalog.alterTable(
          id,
          Arrays.asList(
              SchemaChange.setOption("clustering.columns", "k"),
              SchemaChange.setOption("clustering.incremental", "true")),
          false);
      appendRows(catalog, id, row(30, "c"), row(5, "e"));
      AppendOnlyFileStoreTable afterCluster = runNativeIncrementalCluster(catalog, id, true);
      long snapshotBeforeReplay = afterCluster.latestSnapshot().get().id();
      assertTrue(activeFiles(afterCluster).stream().anyMatch(f -> f.level() > 0));

      // 1) SUCCESS RECOVERY_REPLAY of the ALREADY PUBLISHED compaction must succeed idempotently.
      new PaimonTableCommit(
              afterCluster, Collections.singletonList(publishedTask), commitUser, commitIdentifier)
          .commit(CommitMode.RECOVERY_REPLAY);
      assertEquals(
          snapshotBeforeReplay,
          ((AppendOnlyFileStoreTable) catalog.getTable(id)).latestSnapshot().get().id());
      assertEquals(
          Arrays.asList("5|e", "10|a", "20|b", "30|c"),
          sortedReadRows((AppendOnlyFileStoreTable) catalog.getTable(id)));

      // 2) Reusing the same published (commitUser, commitIdentifier) with a different delta scope
      // must NOT be accepted.
      CommitMessageSerializer serializer = new CommitMessageSerializer();
      CommitMessageImpl originalMsg =
          (CommitMessageImpl)
              serializer.deserialize(
                  output.getCommitMessageVersion(), output.getCommitMessageBytes());
      CommitMessageImpl mismatchedScope =
          new CommitMessageImpl(
              originalMsg.partition(),
              originalMsg.bucket(),
              originalMsg.totalBuckets(),
              DataIncrement.emptyIncrement(),
              new CompactIncrement(
                  originalMsg.compactIncrement().compactBefore().subList(0, 1),
                  originalMsg.compactIncrement().compactAfter(),
                  Collections.emptyList()));
      PaimonCompactionTask tamperedTask =
          taskWithMessage(publishedTask.getInput(), mismatchedScope);
      assertThrows(
          OptimizingCommitException.class,
          () ->
              new PaimonTableCommit(
                      afterCluster,
                      Collections.singletonList(tamperedTask),
                      commitUser,
                      commitIdentifier)
                  .commit(CommitMode.RECOVERY_REPLAY));

      // 3) RECOVERY_REPLAY of an UNPUBLISHED identifier (302L) must still be rejected.
      OptimizingCommitException unpublishedFailure =
          assertThrows(
              OptimizingCommitException.class,
              () ->
                  new PaimonTableCommit(
                          afterCluster, Collections.singletonList(publishedTask), commitUser, 302L)
                      .commit(CommitMode.RECOVERY_REPLAY));
      assertTrue(
          unpublishedFailure
              .getMessage()
              .contains(PaimonAppendCapabilities.APPEND_INCREMENTAL_CLUSTERING_UNSUPPORTED));
      assertEquals(
          snapshotBeforeReplay,
          ((AppendOnlyFileStoreTable) catalog.getTable(id)).latestSnapshot().get().id());
    }
  }

  @Test
  void lostResponseFallbackSucceedsWhenPublishedBeforeConcurrentClusteringDdl() throws Exception {
    try (Catalog catalog = catalog()) {
      Identifier id = Identifier.create("db", "fallback_published_cluster");
      createUnawareTable(catalog, id, false);
      appendRows(catalog, id, row(2, "b"));
      appendRows(catalog, id, row(1, "a"));
      AppendOnlyFileStoreTable table = (AppendOnlyFileStoreTable) catalog.getTable(id);

      List<PaimonCompactionTask> tasks = planTasks(table, false, 401L);
      assertEquals(1, tasks.size());
      PaimonCompactionTask task = tasks.get(0);
      PaimonCompactionOutput output = new PaimonCompactionExecutor(task.getInput()).execute();
      task.setOutputBytes(serializeBytes(output));
      String commitUser = task.getInput().getCommitUser();
      long commitIdentifier = task.getInput().getCommitIdentifier();

      AppendOnlyFileStoreTable spied = spy(PaimonCommitOptions.appendCommitTable(table));
      AtomicBoolean injected = new AtomicBoolean(false);
      doAnswer(
              creation -> {
                StreamTableCommit realCommit = spy((StreamTableCommit) creation.callRealMethod());
                doAnswer(
                        commitCall -> {
                          Object res = commitCall.callRealMethod();
                          if (injected.compareAndSet(false, true)) {
                            catalog.alterTable(
                                id,
                                Arrays.asList(
                                    SchemaChange.setOption("clustering.columns", "k"),
                                    SchemaChange.setOption("clustering.incremental", "true")),
                                false);
                            throw new IllegalStateException(
                                "Simulated lost response after native commit published");
                          }
                          return res;
                        })
                    .when(realCommit)
                    .commit(eq(commitIdentifier), anyList());
                return realCommit;
              })
          .when(spied)
          .newCommit(commitUser);

      new PaimonTableCommit(spied, Collections.singletonList(task), commitUser, commitIdentifier)
          .commit(CommitMode.NORMAL);

      assertTrue(injected.get());
      AppendOnlyFileStoreTable reloaded = (AppendOnlyFileStoreTable) catalog.getTable(id);
      assertTrue(reloaded.coreOptions().clusteringIncrementalEnabled());
      assertEquals(Snapshot.CommitKind.COMPACT, reloaded.latestSnapshot().get().commitKind());
      assertEquals(commitIdentifier, reloaded.latestSnapshot().get().commitIdentifier());
      assertEquals(Arrays.asList("1|a", "2|b"), sortedReadRows(reloaded));
    }
  }

  @Test
  void recoveryFindsPublishedCompactBeyond256RetainedSnapshots() throws Exception {
    try (Catalog catalog = catalog()) {
      Identifier id = Identifier.create("db", "published_outside_probe_window");
      createUnawareTable(catalog, id, false);
      appendRows(catalog, id, row(2, "b"));
      appendRows(catalog, id, row(1, "a"));
      AppendOnlyFileStoreTable table = (AppendOnlyFileStoreTable) catalog.getTable(id);
      PaimonCompactionTask task = planTasks(table, false, 502L).get(0);
      PaimonCompactionOutput output = new PaimonCompactionExecutor(task.getInput()).execute();
      task.setOutputBytes(serializeBytes(output));
      String user = task.getInput().getCommitUser();
      long identifier = task.getInput().getCommitIdentifier();

      new PaimonTableCommit(table, Collections.singletonList(task), user, identifier)
          .commit(CommitMode.NORMAL);
      long published = table.latestSnapshot().get().id();
      catalog.alterTable(
          id,
          Collections.singletonList(SchemaChange.setOption("clustering.incremental", "true")),
          false);
      for (int i = 0; i < 256; i++) {
        appendRows(catalog, id, row(100 + i, "progress"));
      }
      AppendOnlyFileStoreTable refreshed = (AppendOnlyFileStoreTable) catalog.getTable(id);
      long latest = refreshed.latestSnapshot().get().id();
      assertEquals(published + 256, latest);
      Snapshot receipt = refreshed.snapshotManager().snapshot(published);
      assertEquals(Snapshot.CommitKind.COMPACT, receipt.commitKind());
      assertEquals(user, receipt.commitUser());
      assertEquals(identifier, receipt.commitIdentifier());
      CommitMessage original =
          new CommitMessageSerializer()
              .deserialize(output.getCommitMessageVersion(), output.getCommitMessageBytes());
      try (StreamTableCommit nativeCommit =
          PaimonCommitOptions.appendCommitTable(refreshed).newCommit(user)) {
        assertEquals(
            0,
            nativeCommit.filterAndCommit(
                Collections.singletonMap(identifier, Collections.singletonList(original))));
      }

      new PaimonTableCommit(refreshed, Collections.singletonList(task), user, identifier)
          .commit(CommitMode.RECOVERY_REPLAY);
      assertEquals(latest, refreshed.latestSnapshot().get().id());
    }
  }

  @Test
  void recoveryPreservesUnknownPublicationOnLookupFailureAndExpiration() throws Exception {
    try (Catalog catalog = catalog()) {
      Identifier id = Identifier.create("db", "publication_history_unavailable");
      createUnawareTable(catalog, id, false);
      appendRows(catalog, id, row(2, "b"));
      appendRows(catalog, id, row(1, "a"));
      AppendOnlyFileStoreTable table = (AppendOnlyFileStoreTable) catalog.getTable(id);
      PaimonCompactionTask task = planTasks(table, false, 503L).get(0);
      task.setOutputBytes(serializeBytes(new PaimonCompactionExecutor(task.getInput()).execute()));
      String user = task.getInput().getCommitUser();
      long identifier = task.getInput().getCommitIdentifier();

      new PaimonTableCommit(table, Collections.singletonList(task), user, identifier)
          .commit(CommitMode.NORMAL);
      long published = table.latestSnapshot().get().id();
      catalog.alterTable(
          id,
          Collections.singletonList(SchemaChange.setOption("clustering.incremental", "true")),
          false);
      appendRows(catalog, id, row(3, "c"));
      AppendOnlyFileStoreTable refreshed = (AppendOnlyFileStoreTable) catalog.getTable(id);
      long latest = refreshed.latestSnapshot().get().id();

      AppendOnlyFileStoreTable spied = spy(PaimonCommitOptions.appendCommitTable(refreshed));
      SnapshotManager manager = spy(refreshed.snapshotManager());
      doReturn(manager).when(spied).snapshotManager();
      UncheckedIOException readFailure =
          new UncheckedIOException(new IOException("temporary snapshot read failure"));
      doThrow(readFailure).doCallRealMethod().when(manager).tryGetSnapshot(published);

      PaimonTableCommit replay =
          new PaimonTableCommit(spied, Collections.singletonList(task), user, identifier);
      OptimizingCommitException lookupFailure =
          assertThrows(
              OptimizingCommitException.class, () -> replay.commit(CommitMode.RECOVERY_REPLAY));
      assertTrue(
          lookupFailure.getMessage().contains("Prior Paimon COMPACT publication is unknown"));
      assertSame(readFailure, lookupFailure.getCause());
      assertEquals(latest, refreshed.latestSnapshot().get().id());

      replay.commit(CommitMode.RECOVERY_REPLAY);
      assertEquals(latest, refreshed.latestSnapshot().get().id());

      ExpireSnapshotsImpl expire = (ExpireSnapshotsImpl) refreshed.newExpireSnapshots();
      assertTrue(expire.expireUntil(refreshed.snapshotManager().earliestSnapshotId(), latest) > 0);
      assertEquals(latest, refreshed.snapshotManager().earliestSnapshotId());
      OptimizingCommitException expired =
          assertThrows(
              OptimizingCommitException.class, () -> replay.commit(CommitMode.RECOVERY_REPLAY));
      assertTrue(expired.getMessage().contains("Prior Paimon COMPACT publication is unknown"));
      assertEquals(latest, refreshed.latestSnapshot().get().id());
      assertEquals(Arrays.asList("1|a", "2|b", "3|c"), sortedReadRows(refreshed));
    }
  }

  private Catalog catalog() throws Exception {
    Catalog catalog =
        PaimonCatalogFactory.paimonCatalog(
            Collections.singletonMap("warehouse", warehouse.toUri().toString()),
            new Configuration());
    catalog.createDatabase("db", true);
    return catalog;
  }

  private static void createUnawareTable(Catalog catalog, Identifier id, boolean clustering)
      throws Exception {
    Schema.Builder builder =
        Schema.newBuilder()
            .column("k", DataTypes.INT())
            .column("v", DataTypes.STRING())
            .option("bucket", "-1")
            .option("write-only", "true")
            .option("self-optimizing.enabled", "true")
            .option("target-file-size", "64 mb")
            .option("compaction.min.file-num", "2")
            .option("clustering.columns", "k")
            .option("clustering.incremental", Boolean.toString(clustering));
    catalog.createTable(id, builder.build(), false);
  }

  private static GenericRow row(int k, String v) {
    return GenericRow.of(k, BinaryString.fromString(v));
  }

  private static void appendRows(Catalog catalog, Identifier id, GenericRow... rows)
      throws Exception {
    AppendOnlyFileStoreTable table = (AppendOnlyFileStoreTable) catalog.getTable(id);
    BatchWriteBuilder builder = table.newBatchWriteBuilder();
    try (BatchTableWrite write = builder.newWrite();
        BatchTableCommit commit = builder.newCommit()) {
      for (GenericRow row : rows) {
        write.write(row);
      }
      commit.commit(write.prepareCommit());
    }
  }

  /**
   * Executes Paimon 1.4.2's native {@link IncrementalClusterManager}, {@link
   * BaseAppendFileStoreWrite#clusterRewrite}, and {@link IncrementalClusterManager#upgrade} to
   * commit real sorted {@code level > 0} clustered files into the unaware-bucket table.
   */
  private AppendOnlyFileStoreTable runNativeIncrementalCluster(
      Catalog catalog, Identifier id, boolean fullCluster) throws Exception {
    AppendOnlyFileStoreTable table = (AppendOnlyFileStoreTable) catalog.getTable(id);
    IncrementalClusterManager manager = new IncrementalClusterManager(table);
    Map<BinaryRow, CompactUnit> units = manager.createCompactUnits(fullCluster);
    assertFalse(units.isEmpty(), "Expected native IncrementalClusterManager to pick compact units");

    String clusterUser = "native-incremental-cluster";
    List<CommitMessage> messages = new ArrayList<>();
    try (IOManager ioManager = IOManager.create(spillDir.toString())) {
      BaseAppendFileStoreWrite write = table.store().newWrite(clusterUser);
      try {
        write.withIOManager(ioManager);
        for (Map.Entry<BinaryRow, CompactUnit> entry : units.entrySet()) {
          BinaryRow partition = entry.getKey();
          CompactUnit unit = entry.getValue();
          assertTrue(unit.outputLevel() > DataFileMeta.DUMMY_LEVEL);
          List<DataFileMeta> rewritten =
              write.clusterRewrite(partition, BucketMode.UNAWARE_BUCKET, unit.files());
          List<DataFileMeta> upgraded =
              IncrementalClusterManager.upgrade(rewritten, unit.outputLevel());
          messages.add(
              new CommitMessageImpl(
                  partition,
                  0,
                  table.coreOptions().bucket(),
                  DataIncrement.emptyIncrement(),
                  new CompactIncrement(unit.files(), upgraded, Collections.emptyList())));
        }
      } finally {
        write.close();
      }
    }
    try (StreamTableCommit commit = table.newCommit(clusterUser)) {
      commit.commit(System.nanoTime(), messages);
    }
    return (AppendOnlyFileStoreTable) catalog.getTable(id);
  }

  private static List<PaimonCompactionTask> planTasks(
      AppendOnlyFileStoreTable table, boolean full, long processId) {
    OptimizingConfig config = config(full);
    PaimonOptimizingPlanner planner =
        new PaimonOptimizingPlanner(
            wrap(table), 1L, processId, 4, 64L * 1024 * 1024, config, 0, 0, 0, null);
    assertTrue(planner.isNecessary());
    return planner.plan().getTasks();
  }

  private static PaimonCompactionInput buildRawUnawareInput(
      AppendOnlyFileStoreTable table,
      List<DataFileMeta> files,
      String commitUser,
      long commitIdentifier)
      throws Exception {
    AppendCompactTaskSerializer serializer = new AppendCompactTaskSerializer();
    return new PaimonCompactionInput(
        wrap(table),
        serializer.serialize(new AppendCompactTask(BinaryRow.EMPTY_ROW, files)),
        serializer.getVersion(),
        commitUser,
        "",
        table.latestSnapshot().get().id(),
        commitIdentifier);
  }

  private static PaimonCompactionTask taskWithMessage(
      PaimonCompactionInput input, CommitMessageImpl message) throws Exception {
    CommitMessageSerializer serializer = new CommitMessageSerializer();
    PaimonCompactionOutput output =
        new PaimonCompactionOutput(
            serializer.serialize(message), serializer.getVersion(), 1L, 0L, 1L, 0L);
    PaimonCompactionTask task = new PaimonCompactionTask(1L, "", input, Collections.emptyMap());
    task.setOutputBytes(serializeBytes(output));
    return task;
  }

  @SuppressWarnings("unchecked")
  private static <T> T roundTripSerialize(T value) {
    return (T) SerializationUtil.simpleDeserialize(serializeBytes(value));
  }

  private static byte[] serializeBytes(Object value) {
    ByteBuffer buffer = SerializationUtil.simpleSerialize(value);
    byte[] bytes = new byte[buffer.remaining()];
    buffer.get(bytes);
    return bytes;
  }

  private static List<DataFileMeta> activeFiles(AppendOnlyFileStoreTable table) {
    List<DataFileMeta> files = new ArrayList<>();
    for (ManifestEntry entry : table.store().newScan().plan().files()) {
      files.add(entry.file());
    }
    return files;
  }

  private static List<String> readSingleFileRows(AppendOnlyFileStoreTable table, DataFileMeta file)
      throws Exception {
    DataSplit split =
        DataSplit.builder()
            .withPartition(BinaryRow.EMPTY_ROW)
            .withBucket(0)
            .withTotalBuckets(1)
            .withDataFiles(Collections.singletonList(file))
            .rawConvertible(true)
            .withBucketPath(
                table.store().pathFactory().bucketPath(BinaryRow.EMPTY_ROW, 0).toString())
            .build();
    List<String> rows = new ArrayList<>();
    try (RecordReader<InternalRow> reader = table.newReadBuilder().newRead().createReader(split)) {
      reader.forEachRemaining(r -> rows.add(r.getInt(0) + "|" + r.getString(1)));
    }
    return rows;
  }

  private static List<String> sortedReadRows(AppendOnlyFileStoreTable table) throws Exception {
    ReadBuilder readBuilder = table.newReadBuilder();
    List<String> rows = new ArrayList<>();
    try (RecordReader<InternalRow> reader =
        readBuilder.newRead().createReader(readBuilder.newScan().plan())) {
      reader.forEachRemaining(r -> rows.add(r.getInt(0) + "|" + r.getString(1)));
    }
    rows.sort(Comparator.comparingInt(s -> Integer.parseInt(s.substring(0, s.indexOf('|')))));
    return rows;
  }

  private Set<Path> physicalFiles() throws Exception {
    try (Stream<Path> paths = Files.walk(warehouse)) {
      return paths.filter(Files::isRegularFile).collect(Collectors.toSet());
    }
  }

  private static PaimonTable wrap(AppendOnlyFileStoreTable table) {
    return new PaimonTable(TableIdentifier.of("test", "db", table.name()), table);
  }

  private static OptimizingConfig config(boolean full) {
    return new OptimizingConfig()
        .setEnabled(true)
        .setMinorLeastInterval(0)
        .setFullTriggerInterval(full ? 0 : -1)
        .setFullRewriteAllFiles(true)
        .setMaxTaskSize(64L * 1024 * 1024);
  }

  private static OptimizationContext context(OptimizingConfig config) {
    OptimizationContext context = mock(OptimizationContext.class);
    when(context.getOptimizingConfig()).thenReturn(config);
    when(context.isIdle()).thenReturn(true);
    return context;
  }
}
