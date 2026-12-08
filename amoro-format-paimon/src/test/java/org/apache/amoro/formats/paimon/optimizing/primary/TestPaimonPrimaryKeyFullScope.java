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
import static org.apache.amoro.formats.paimon.optimizing.primary.PaimonPrimaryKeyIntervalTestSupport.wrap;
import static org.apache.amoro.formats.paimon.optimizing.primary.TestPaimonPrimaryKeyProtectedCommit.committer;
import static org.apache.amoro.formats.paimon.optimizing.primary.TestPaimonPrimaryKeyProtectedCommit.intercept;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;

import org.apache.amoro.api.OptimizingTaskId;
import org.apache.amoro.config.OptimizingConfig;
import org.apache.amoro.exception.OptimizingCommitSkippedException;
import org.apache.amoro.formats.paimon.optimizing.plan.PaimonPrimaryKeyOptimizingPlanner;
import org.apache.amoro.optimizing.OptimizingPlanResult;
import org.apache.amoro.optimizing.OptimizingType;
import org.apache.amoro.optimizing.TableOptimizingCommitter.CommitMode;
import org.apache.amoro.optimizing.TableOptimizingCommitter.ReconciliationResult;
import org.apache.amoro.utils.SerializationUtil;
import org.apache.paimon.Snapshot;
import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.deletionvectors.BitmapDeletionVector;
import org.apache.paimon.deletionvectors.DeletionVector;
import org.apache.paimon.index.IndexFileMeta;
import org.apache.paimon.io.CompactIncrement;
import org.apache.paimon.io.DataIncrement;
import org.apache.paimon.manifest.ManifestEntry;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.sink.CommitMessage;
import org.apache.paimon.table.sink.CommitMessageImpl;
import org.apache.paimon.table.sink.RowKeyExtractor;
import org.apache.paimon.table.sink.StreamTableCommit;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.utils.SerializationUtils;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.file.Path;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;

class TestPaimonPrimaryKeyFullScope {
  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void coldPartitionSurvivesHotAppendsAcrossExecutionAndCasRetries(
      boolean dv, @TempDir Path warehouse) throws Exception {
    try (Catalog catalog = catalog(warehouse)) {
      Fixture fixture = new Fixture(catalog, true, dv);
      PaimonPrimaryKeyCompactionTask task = fixture.plan();
      fixture.write("hot", 0, 100);
      fixture.write("hot", 1, 200);
      execute(task);
      assertEquals(fixture.head(), task.getOutput().getReadDependency().snapshotId);
      fixture.write("hot", 0, 300);
      fixture.write("hot", 1, 400);
      AtomicInteger attempts = new AtomicInteger();
      FileStoreTable intercepted =
          intercept(
              fixture.table,
              (delegate, snapshot, branch, stats) -> {
                int attempt = attempts.incrementAndGet();
                if (attempt <= 2) {
                  fixture.write("hot", attempt - 1, 500 + attempt * 100);
                }
                return delegate.commit(snapshot, branch, stats);
              },
              false);
      PaimonPrimaryKeyTableCommit commit = committer(intercepted, task);
      long before = fixture.head();
      commit.commit();
      assertEquals(3, attempts.get());
      assertEquals(3, commit.lastGuard().conflictChecks());
      assertEquals(before + 3, fixture.head());
      assertEquals(Snapshot.CommitKind.COMPACT, fixture.table.latestSnapshot().get().commitKind());
      assertEquals(6, fixture.files("hot", -1).size());
      assertEquals(8, fixture.table.latestSnapshot().get().totalRecordCount());
      assertTrue(fixture.files("cold", 0).size() < 2);

      // Recovery recognizes the original publication even after target-scope changes.
      fixture.write("cold", 1, 800);
      fixture.write("hot", 1, 900);
      long after = fixture.head();
      assertEquals(ReconciliationResult.PUBLISHED, committer(fixture.table, task).reconcile());
      committer(fixture.table, task).commit(CommitMode.RECOVERY_REPLAY);
      assertEquals(after, fixture.head());
    }
  }

  @ParameterizedTest
  @CsvSource({"false,0", "false,1", "true,0", "true,1"})
  void partitionedFullRejectsFilesAddedToSelectedOrUnselectedBucket(
      boolean dv, int changedBucket, @TempDir Path warehouse) throws Exception {
    try (Catalog catalog = catalog(warehouse)) {
      Fixture fixture = new Fixture(catalog, true, dv);
      PaimonPrimaryKeyCompactionTask task = fixture.plan();
      execute(task);
      fixture.write("cold", changedBucket, 100);
      assertStale(committer(fixture.table, task));
      assertEquals(
          PaimonPrimaryKeyCompactionOutput.STALE_FULL_BEFORE_EXECUTE,
          new PaimonPrimaryKeyCompactionExecutor(task.getInput()).execute().getSkipReason());
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void unpartitionedFullOnlyDependsOnSelectedBucket(boolean dv, @TempDir Path warehouse)
      throws Exception {
    try (Catalog catalog = catalog(warehouse)) {
      Fixture fixture = new Fixture(catalog, false, dv);
      PaimonPrimaryKeyCompactionTask task = fixture.plan();
      fixture.write("cold", 1, 200);
      execute(task);
      fixture.write("cold", 1, 300);
      long before = fixture.head();
      committer(fixture.table, task).commit();
      assertEquals(before + 1, fixture.head());
      assertEquals(2, fixture.files("cold", 1).size());

      fixture.write("cold", 0, 400);
      PaimonPrimaryKeyCompactionTask stale = fixture.plan();
      execute(stale);
      fixture.write("cold", 0, 500);
      assertStale(committer(fixture.table, stale));
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void casRetryRejectsTargetWriteWithoutAnotherPublicationAttempt(
      boolean dv, @TempDir Path warehouse) throws Exception {
    try (Catalog catalog = catalog(warehouse)) {
      Fixture fixture = new Fixture(catalog, true, dv);
      PaimonPrimaryKeyCompactionTask task = fixture.plan();
      execute(task);
      AtomicInteger attempts = new AtomicInteger();
      FileStoreTable intercepted =
          intercept(
              fixture.table,
              (delegate, snapshot, branch, stats) -> {
                assertEquals(1, attempts.incrementAndGet());
                fixture.write("cold", 0, 200);
                return delegate.commit(snapshot, branch, stats);
              },
              false);
      long before = fixture.head();
      PaimonPrimaryKeyTableCommit commit = committer(intercepted, task);
      assertStale(commit);
      assertEquals(2, commit.lastGuard().conflictChecks());
      assertEquals(1, commit.lastGuard().snapshotCommitAttempts());
      assertEquals(before + 1, fixture.head());
      assertEquals(Snapshot.CommitKind.APPEND, fixture.table.latestSnapshot().get().commitKind());
    }
  }

  @ParameterizedTest
  @ValueSource(ints = {0, 1})
  void dvOnlyChangeInvalidatesFullEvenWhenAllDataFilesMatch(int bucket, @TempDir Path warehouse)
      throws Exception {
    try (Catalog catalog = catalog(warehouse)) {
      Fixture fixture = new Fixture(catalog, true, true);
      if (bucket != 0) {
        fixture.write("cold", bucket, 200);
      }
      PaimonPrimaryKeyCompactionTask task = fixture.plan();
      execute(task);
      ManifestEntry entry = fixture.coldFile(bucket);
      Set<String> before = fixture.files("cold", -1);
      DeletionVector dv = new BitmapDeletionVector();
      dv.delete(0);
      IndexFileMeta index =
          fixture
              .table
              .store()
              .newIndexFileHandler()
              .dvIndex(entry.partition(), entry.bucket())
              .writeSingleFile(Collections.singletonMap(entry.file().fileName(), dv));
      // Native COMPACT may publish an index increment without data changes.
      // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/operation/FileStoreCommitImpl.java#L340-L358
      CommitMessage message =
          new CommitMessageImpl(
              entry.partition(),
              entry.bucket(),
              entry.totalBuckets(),
              DataIncrement.emptyIncrement(),
              new CompactIncrement(
                  Collections.emptyList(),
                  Collections.emptyList(),
                  Collections.emptyList(),
                  Collections.singletonList(index),
                  Collections.emptyList()));
      try (StreamTableCommit commit = fixture.table.newCommit("dv-only")) {
        commit.commit(1L, Collections.singletonList(message));
      }
      assertEquals(before, fixture.files("cold", -1));
      assertStale(committer(fixture.table, task));
      assertEquals(
          PaimonPrimaryKeyCompactionOutput.STALE_FULL_BEFORE_EXECUTE,
          new PaimonPrimaryKeyCompactionExecutor(task.getInput()).execute().getSkipReason());
    }
  }

  @Test
  void legacyNonDvOutputUsesThePlannedScope(@TempDir Path warehouse) throws Exception {
    try (Catalog catalog = catalog(warehouse)) {
      Fixture fixture = new Fixture(catalog, true, false);
      PaimonPrimaryKeyCompactionTask task = fixture.plan();
      execute(task);
      PaimonPrimaryKeyCompactionOutput output = task.getOutput();
      output.setReadDependency(null);
      task.setOutput(SerializationUtil.simpleSerialize(output));
      fixture.write("hot", 0, 200);
      PaimonPrimaryKeyTableCommit commit = committer(fixture.table, task);
      commit.commit();
      assertEquals(1, commit.lastGuard().snapshotCommitAttempts());
    }
  }

  @Test
  void legacyDvDependencyStillChecksItsRestoredReadSet(@TempDir Path warehouse) throws Exception {
    try (Catalog catalog = catalog(warehouse)) {
      Fixture fixture = new Fixture(catalog, true, true);
      PaimonPrimaryKeyCompactionTask task = fixture.plan();
      execute(task);
      PaimonPrimaryKeyCompactionOutput output = task.getOutput();
      output.setReadDependency(
          new PaimonPrimaryKeySnapshotWriteRestore(
                  fixture.table, task.getInput().getTargetSnapshotId(), task.getInput().getUnits())
              .readDependency(fixture.table, null));
      task.setOutput(SerializationUtil.simpleSerialize(output));

      fixture.table.rollbackTo(task.getInput().getTargetSnapshotId() - 1);
      fixture.write("cold", 0, 200);
      assertEquals(task.getInput().getTargetSnapshotId(), fixture.head());
      PaimonPrimaryKeyTableCommit commit = committer(fixture.table, task);
      assertStale(commit);
      assertEquals(0, commit.lastGuard().snapshotCommitAttempts());
    }
  }

  @Test
  void executorSkipsWhenPlannedSnapshotHasExpired(@TempDir Path warehouse) throws Exception {
    try (Catalog catalog = catalog(warehouse)) {
      Fixture fixture = new Fixture(catalog, true, false);
      PaimonPrimaryKeyCompactionTask task = fixture.plan();
      execute(task);
      fixture.write("hot", 0, 200);
      fixture.table.snapshotManager().deleteSnapshot(task.getInput().getTargetSnapshotId());
      assertEquals(
          PaimonPrimaryKeyCompactionOutput.STALE_FULL_BEFORE_EXECUTE,
          new PaimonPrimaryKeyCompactionExecutor(task.getInput()).execute().getSkipReason());
      assertStale(committer(fixture.table, task));
    }
  }

  @Test
  void plannerIdentityRejectsSnapshotIdReusedAfterRollback(@TempDir Path warehouse)
      throws Exception {
    try (Catalog catalog = catalog(warehouse)) {
      Fixture fixture = new Fixture(catalog, true, false);
      OptimizingConfig config =
          new OptimizingConfig()
              .setEnabled(true)
              .setMinorLeastFileCount(99)
              .setFullTriggerInterval(1);
      OptimizingPlanResult<PaimonPrimaryKeyCompactionTask> plan =
          new PaimonPrimaryKeyOptimizingPlanner(
                  wrap(fixture.table), 1L, 20L, 4.0, 64L * 1024 * 1024, config, 0L, 0L, 0L, null)
              .plan();
      assertEquals(OptimizingType.FULL, plan.getOptimizingType());
      PaimonPrimaryKeyCompactionTask task = plan.getTasks().get(0);
      PaimonPrimaryKeyCompactionInput input =
          task.deserializeInput(
              task.extractProtocolTask(new OptimizingTaskId(20L, 1)).getTaskInput());
      assertNotNull(input.getFullTargetSnapshotIdentity());
      execute(task);
      fixture.table.rollbackTo(input.getTargetSnapshotId() - 1);
      fixture.write("hot", 0, 200);
      assertEquals(input.getTargetSnapshotId(), fixture.head());
      assertEquals(
          PaimonPrimaryKeyCompactionOutput.STALE_FULL_BEFORE_EXECUTE,
          new PaimonPrimaryKeyCompactionExecutor(input).execute().getSkipReason());
      assertStale(committer(fixture.table, task));
    }
  }

  @Test
  void sameSnapshotNeedsNoManifestOrIndexScan(@TempDir Path warehouse) throws Exception {
    try (Catalog catalog = catalog(warehouse)) {
      Fixture fixture = new Fixture(catalog, true, true);
      PaimonPrimaryKeyCompactionInput input = fixture.plan().getInput();
      Snapshot target = fixture.table.latestSnapshot().get();
      FileStoreTable table = spy(fixture.table);
      PaimonPrimaryKeyFullScope scope =
          new PaimonPrimaryKeyFullScope(table, target.id(), input.getUnits(), target.toJson());
      assertTrue(scope.isFresh(target));
      verify(table, never()).store();
    }
  }

  private static void execute(PaimonPrimaryKeyCompactionTask task) throws Exception {
    PaimonPrimaryKeyCompactionOutput output =
        new PaimonPrimaryKeyCompactionExecutor(task.getInput()).execute();
    assertNull(output.getSkipReason());
    assertNotNull(output.getReadDependency());
    assertFalse(output.getCommitMessageBytesList().isEmpty());
    task.setOutput(SerializationUtil.simpleSerialize(output));
  }

  private static void assertStale(PaimonPrimaryKeyTableCommit commit) {
    OptimizingCommitSkippedException skip =
        assertThrows(OptimizingCommitSkippedException.class, commit::commit);
    assertEquals(OptimizingCommitSkippedException.Reason.STALE_FULL, skip.getReason());
    assertFalse(skip.isPublicationUncertain());
  }

  private static final class Fixture {
    private final FileStoreTable table;
    private final boolean partitioned;

    private Fixture(Catalog catalog, boolean partitioned, boolean dv) throws Exception {
      this.partitioned = partitioned;
      catalog.createDatabase("db", true);
      Schema.Builder schema =
          Schema.newBuilder()
              .column("id", DataTypes.INT())
              .column("value", DataTypes.INT())
              .option("bucket", "2")
              .option("bucket-key", "id")
              .option("write-only", "true")
              .option("self-optimizing.enabled", "true")
              .option(PaimonPrimaryKeyOptions.PARTITION_IDLE_TIME, "0s")
              .option("num-sorted-run.compaction-trigger", "999")
              .option("deletion-vectors.enabled", Boolean.toString(dv));
      if (partitioned) {
        schema.column("p", DataTypes.STRING()).partitionKeys("p").primaryKey("id", "p");
      } else {
        schema.primaryKey("id");
      }
      Identifier id = Identifier.create("db", "scoped");
      catalog.createTable(id, schema.build(), false);
      table = (FileStoreTable) catalog.getTable(id);
      write("cold", 0, 1);
      write("cold", 0, 10);
    }

    private void write(String partition, int bucket, int startKey) throws Exception {
      RowKeyExtractor extractor = table.createRowKeyExtractor();
      for (int key = startKey; key < startKey + 100; key++) {
        GenericRow row =
            partitioned
                ? GenericRow.of(key, key, BinaryString.fromString(partition))
                : GenericRow.of(key, key);
        extractor.setRecord(row);
        if (extractor.bucket() == bucket) {
          append(table, row);
          return;
        }
      }
      throw new AssertionError("No key for bucket " + bucket);
    }

    private List<ManifestEntry> entries() {
      return table.store().newScan().plan().files();
    }

    private boolean inPartition(ManifestEntry entry, String partition) {
      return !partitioned || partition.equals(entry.partition().getString(0).toString());
    }

    private Set<String> files(String partition, int bucket) {
      return entries().stream()
          .filter(
              entry -> inPartition(entry, partition) && (bucket < 0 || entry.bucket() == bucket))
          .map(entry -> entry.file().fileName())
          .collect(Collectors.toSet());
    }

    private ManifestEntry coldFile(int bucket) {
      return entries().stream()
          .filter(entry -> inPartition(entry, "cold") && entry.bucket() == bucket)
          .findFirst()
          .get();
    }

    private PaimonPrimaryKeyCompactionTask plan() {
      ManifestEntry target = coldFile(0);
      PaimonBucketCompactionUnit unit =
          new PaimonBucketCompactionUnit(
              SerializationUtils.serializeBinaryRow(target.partition()),
              target.bucket(),
              files("cold", 0).size(),
              1L,
              1L,
              1L);
      PaimonPrimaryKeyCompactionInput input =
          new PaimonPrimaryKeyCompactionInput(
              wrap(table),
              Collections.singletonList(unit),
              OptimizingType.FULL,
              true,
              head(),
              "scoped-full",
              11L + head());
      return new PaimonPrimaryKeyCompactionTask(1L, "cold", input, new HashMap<>());
    }

    private long head() {
      return table.snapshotManager().latestSnapshotId();
    }
  }
}
