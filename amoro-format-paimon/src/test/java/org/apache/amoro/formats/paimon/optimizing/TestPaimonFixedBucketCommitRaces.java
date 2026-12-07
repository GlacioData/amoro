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

import static org.apache.amoro.formats.paimon.optimizing.PaimonFixedBucketTestSupport.COMMIT_IDENTIFIER;
import static org.apache.amoro.formats.paimon.optimizing.PaimonFixedBucketTestSupport.COMMIT_USER;
import static org.apache.amoro.formats.paimon.optimizing.PaimonFixedBucketTestSupport.committer;
import static org.apache.amoro.formats.paimon.optimizing.PaimonFixedBucketTestSupport.execute;
import static org.apache.amoro.formats.paimon.optimizing.PaimonFixedBucketTestSupport.expireBefore;
import static org.apache.amoro.formats.paimon.optimizing.PaimonFixedBucketTestSupport.fixture;
import static org.apache.amoro.formats.paimon.optimizing.PaimonFixedBucketTestSupport.input;
import static org.apache.amoro.formats.paimon.optimizing.PaimonFixedBucketTestSupport.liveFileNames;
import static org.apache.amoro.formats.paimon.optimizing.PaimonFixedBucketTestSupport.message;
import static org.apache.amoro.formats.paimon.optimizing.PaimonFixedBucketTestSupport.withEnvironment;
import static org.apache.paimon.deletionvectors.DeletionVectorsIndexFile.DELETION_VECTORS_INDEX;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;

import org.apache.amoro.exception.OptimizingCommitException;
import org.apache.amoro.optimizing.TableOptimizingCommitter.CommitMode;
import org.apache.paimon.Snapshot;
import org.apache.paimon.catalog.SnapshotCommit;
import org.apache.paimon.deletionvectors.BitmapDeletionVector;
import org.apache.paimon.deletionvectors.append.BaseAppendDeleteFileMaintainer;
import org.apache.paimon.fs.FileIO;
import org.apache.paimon.io.CompactIncrement;
import org.apache.paimon.io.DataIncrement;
import org.apache.paimon.manifest.IndexManifestEntry;
import org.apache.paimon.manifest.ManifestEntry;
import org.apache.paimon.schema.SchemaChange;
import org.apache.paimon.table.AppendOnlyFileStoreTable;
import org.apache.paimon.table.CatalogEnvironment;
import org.apache.paimon.table.sink.BatchTableCommit;
import org.apache.paimon.table.sink.CommitMessageImpl;
import org.apache.paimon.table.sink.StreamTableCommit;
import org.apache.paimon.utils.SnapshotLoader;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

class TestPaimonFixedBucketCommitRaces {
  @ParameterizedTest
  @CsvSource({"NORMAL,10", "NORMAL,0", "RECOVERY_REPLAY,0"})
  void recoversLostCasReplyAfterCompactAndDelete(
      CommitMode mode, int maxRetries, @TempDir Path warehouse) throws Exception {
    try (PaimonFixedBucketTestSupport fixture = dvFixture(warehouse, maxRetries)) {
      long source = fixture.table.latestSnapshot().get().id();
      PaimonCompactionTask task =
          execute(input(fixture.table, fixture.units().get("0:0"), COMMIT_USER, COMMIT_IDENTIFIER));
      AtomicReference<List<String>> expectedRows = new AtomicReference<>();
      List<Long> candidates = new ArrayList<>();
      AppendOnlyFileStoreTable observed =
          withCas(
              fixture.table,
              (candidate, publish) -> {
                candidates.add(candidate.id());
                assertTrue(publish.call());
                assertEquals(COMMIT_USER, fixture.table.latestSnapshot().get().commitUser());
                setDv(fixture, true);
                expectedRows.set(deleteFirstRow(fixture, "0:0"));
                throw new IllegalStateException("Lost response after COMPACT publication");
              });

      committer(observed, Collections.singletonList(task)).commit(mode);

      assertEquals(Collections.singletonList(source + 1), candidates);
      assertEquals(source + 2, fixture.table.latestSnapshot().get().id());
      assertEquals(expectedRows.get(), currentRows(fixture));
      expireBefore(fixture.table, source + 1);
      assertFalse(fixture.table.snapshotManager().snapshotExists(source));

      committer(currentTable(fixture), Collections.singletonList(task))
          .commit(CommitMode.RECOVERY_REPLAY);
      assertEquals(source + 2, fixture.table.latestSnapshot().get().id());
      assertEquals(expectedRows.get(), currentRows(fixture));
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void rejectsDeleteBeforePreflightEvenWithDvToggledBack(
      boolean leaveDvEnabled, @TempDir Path warehouse) throws Exception {
    try (PaimonFixedBucketTestSupport fixture = dvFixture(warehouse, 10)) {
      List<ManifestEntry> inputs = fixture.units().get("0:0");
      PaimonCompactionTask task =
          execute(input(fixture.table, inputs, COMMIT_USER, COMMIT_IDENTIFIER));
      setDv(fixture, true);
      List<String> rowsAfterDelete = deleteFirstRow(fixture, "0:0");
      if (!leaveDvEnabled) {
        setDv(fixture, false);
      }
      long deleteSnapshot = fixture.table.latestSnapshot().get().id();
      Set<String> liveFiles = liveFileNames(fixture);
      assertEquals(inputs, fixture.units().get("0:0"));

      for (CommitMode mode : CommitMode.values()) {
        OptimizingCommitException error =
            assertThrows(
                OptimizingCommitException.class,
                () -> committer(fixture.table, Collections.singletonList(task)).commit(mode));
        assertTrue(
            hasCause(
                error,
                leaveDvEnabled
                    ? "FIXED_APPEND_DV_UNSUPPORTED"
                    : "Active deletion vectors in fixed rewrite bucket"));
      }

      assertEquals(deleteSnapshot, fixture.table.latestSnapshot().get().id());
      assertEquals(liveFiles, liveFileNames(fixture));
      if (!leaveDvEnabled) {
        setDv(fixture, true);
      }
      assertEquals(rowsAfterDelete, currentRows(fixture));
    }
  }

  @Test
  void rechecksPersistedDdlAfterPreparingManifests(@TempDir Path warehouse) throws Exception {
    try (PaimonFixedBucketTestSupport fixture = dvFixture(warehouse, 10)) {
      PaimonCompactionTask task =
          execute(input(fixture.table, fixture.units().get("0:0"), COMMIT_USER, COMMIT_IDENTIFIER));
      long source = fixture.table.latestSnapshot().get().id();
      FileIO io = spy(fixture.table.fileIO());
      AtomicInteger schemaReads = new AtomicInteger();
      AtomicReference<List<String>> expectedRows = new AtomicReference<>();
      // Schema reads occur at preflight, before manifest construction, during native candidate
      // construction, and before CAS. Inject DELETE at the final guard's read.
      // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/operation/FileStoreCommitImpl.java#L936-L951
      // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/schema/SchemaManager.java#L135-L143
      doAnswer(
              call -> {
                if (call.getArgument(0, org.apache.paimon.fs.Path.class).getName().equals("schema")
                    && schemaReads.incrementAndGet() == 4) {
                  setDv(fixture, true);
                  expectedRows.set(deleteFirstRow(fixture, "0:0"));
                }
                return call.callRealMethod();
              })
          .when(io)
          .listStatus(any(org.apache.paimon.fs.Path.class));
      AppendOnlyFileStoreTable observed =
          new AppendOnlyFileStoreTable(
              io,
              fixture.table.location(),
              fixture.table.schema(),
              fixture.table.catalogEnvironment());
      List<Long> candidates = new ArrayList<>();
      AppendOnlyFileStoreTable withCas =
          withCas(
              observed,
              (candidate, publish) -> {
                candidates.add(candidate.id());
                return publish.call();
              });

      OptimizingCommitException error =
          assertThrows(
              OptimizingCommitException.class,
              () -> committer(withCas, Collections.singletonList(task)).commit());
      assertTrue(hasCause(error, "FIXED_APPEND_DV_UNSUPPORTED"));
      assertTrue(candidates.isEmpty());
      assertEquals(source + 1, fixture.table.latestSnapshot().get().id());
      assertEquals(expectedRows.get(), currentRows(fixture));
      assertEquals(4, schemaReads.get());
      assertEquals(0, error.getSuppressed().length);
    }
  }

  @Test
  void keepsConflictDetectionRejectionWhenDvIsDisabledAgain(@TempDir Path warehouse)
      throws Exception {
    try (PaimonFixedBucketTestSupport fixture = dvFixture(warehouse, 10)) {
      PaimonCompactionTask task =
          execute(input(fixture.table, fixture.units().get("0:0"), COMMIT_USER, COMMIT_IDENTIFIER));
      long source = fixture.table.latestSnapshot().get().id();
      List<String> rows = fixture.snapshotRows();
      FileIO io = spy(fixture.table.fileIO());
      AtomicInteger schemaReads = new AtomicInteger();
      // Give the conflict check the listing with DV enabled, then restore the persisted
      // capability before any Amoro fallback could read it.
      // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/schema/SchemaManager.java#L135-L143
      doAnswer(
              call -> {
                if (call.getArgument(0, org.apache.paimon.fs.Path.class).getName().equals("schema")
                    && schemaReads.incrementAndGet() == 2) {
                  setDv(fixture, true);
                  Object listed = call.callRealMethod();
                  setDv(fixture, false);
                  return listed;
                }
                return call.callRealMethod();
              })
          .when(io)
          .listStatus(any(org.apache.paimon.fs.Path.class));
      AppendOnlyFileStoreTable observed =
          new AppendOnlyFileStoreTable(
              io,
              fixture.table.location(),
              fixture.table.schema(),
              fixture.table.catalogEnvironment());

      OptimizingCommitException error =
          assertThrows(
              OptimizingCommitException.class,
              () -> committer(observed, Collections.singletonList(task)).commit());

      assertEquals("FIXED_APPEND_DV_UNSUPPORTED", error.getCause().getMessage());
      assertEquals(0, error.getSuppressed().length);
      assertEquals(2, schemaReads.get());
      assertFalse(currentTable(fixture).coreOptions().deletionVectorsEnabled());
      assertEquals(source, fixture.table.latestSnapshot().get().id());
      assertEquals(rows, fixture.snapshotRows());
    }
  }

  @Test
  void keepsPreCallbackRejectionWhenTheHeadIsVisibleAgain(@TempDir Path warehouse)
      throws Exception {
    try (PaimonFixedBucketTestSupport fixture = fixture(warehouse)) {
      PaimonCompactionTask task =
          execute(input(fixture.table, fixture.units().get("0:0"), COMMIT_USER, COMMIT_IDENTIFIER));
      Snapshot head = fixture.table.latestSnapshot().get();
      CatalogEnvironment environment = spy(fixture.table.catalogEnvironment());
      SnapshotLoader loader = mock(SnapshotLoader.class);
      AtomicInteger openedCommits = new AtomicInteger();
      AtomicBoolean hideHead = new AtomicBoolean();
      // The first native commit observes an empty head and reaches CommitPreCallback directly.
      // Later reads see the real head, so a fallback could otherwise publish the same output.
      // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/operation/FileStoreCommitImpl.java#L806-L810
      doAnswer(
              call -> hideHead.getAndSet(false) ? Optional.empty() : fixture.table.latestSnapshot())
          .when(loader)
          .load();
      doReturn(loader).when(environment).snapshotLoader();
      doAnswer(
              call -> {
                if (openedCommits.incrementAndGet() == 1) {
                  hideHead.set(true);
                }
                return call.callRealMethod();
              })
          .when(environment)
          .snapshotCommit(any());
      AppendOnlyFileStoreTable observed = withEnvironment(fixture.table, environment);

      OptimizingCommitException error =
          assertThrows(
              OptimizingCommitException.class,
              () -> committer(observed, Collections.singletonList(task)).commit());

      assertEquals("Missing fixed parent snapshot", error.getCause().getMessage());
      assertEquals(0, error.getSuppressed().length);
      assertEquals(1, openedCommits.get());
      assertEquals(head, observed.latestSnapshot().get());
      assertEquals(head, fixture.table.latestSnapshot().get());
    }
  }

  @Test
  void rejectsResidualTargetDvOnCasRetry(@TempDir Path warehouse) throws Exception {
    try (PaimonFixedBucketTestSupport fixture = dvFixture(warehouse, 10)) {
      PaimonCompactionTask task =
          execute(input(fixture.table, fixture.units().get("0:0"), COMMIT_USER, COMMIT_IDENTIFIER));
      long source = fixture.table.latestSnapshot().get().id();
      AtomicReference<List<String>> expectedRows = new AtomicReference<>();
      List<Long> candidates = new ArrayList<>();
      AppendOnlyFileStoreTable observed =
          withCas(
              fixture.table,
              (candidate, publish) -> {
                candidates.add(candidate.id());
                assertEquals(source + 1, candidate.id());
                setDv(fixture, true);
                expectedRows.set(deleteFirstRow(fixture, "0:0"));
                setDv(fixture, false);
                boolean committed = publish.call();
                assertFalse(committed);
                return committed;
              });

      OptimizingCommitException error =
          assertThrows(
              OptimizingCommitException.class,
              () -> committer(observed, Collections.singletonList(task)).commit());
      assertTrue(hasCause(error, "Active deletion vectors in fixed rewrite bucket"));
      assertEquals(Collections.singletonList(source + 1), candidates);
      assertEquals(source + 1, fixture.table.latestSnapshot().get().id());
      assertFalse(fixture.table.snapshotManager().latestSnapshotOfUser(COMMIT_USER).isPresent());
      setDv(fixture, true);
      assertEquals(expectedRows.get(), currentRows(fixture));
    }
  }

  @Test
  void retriesOnNewParentAndPreservesDvInAnotherBucket(@TempDir Path warehouse) throws Exception {
    try (PaimonFixedBucketTestSupport fixture = dvFixture(warehouse, 10)) {
      PaimonCompactionTask task =
          execute(input(fixture.table, fixture.units().get("0:0"), COMMIT_USER, COMMIT_IDENTIFIER));
      long source = fixture.table.latestSnapshot().get().id();
      List<Long> candidates = new ArrayList<>();
      AtomicReference<List<String>> expectedRows = new AtomicReference<>();
      AppendOnlyFileStoreTable observed =
          withCas(
              fixture.table,
              (candidate, publish) -> {
                candidates.add(candidate.id());
                if (candidates.size() == 1) {
                  setDv(fixture, true);
                  expectedRows.set(deleteFirstRow(fixture, "0:1"));
                  setDv(fixture, false);
                  boolean committed = publish.call();
                  assertFalse(committed);
                  return committed;
                }
                return publish.call();
              });

      committer(observed, Collections.singletonList(task)).commit();

      assertEquals(Arrays.asList(source + 1, source + 2), candidates);
      assertEquals(source + 2, fixture.table.latestSnapshot().get().id());
      setDv(fixture, true);
      assertEquals(expectedRows.get(), currentRows(fixture));
    }
  }

  @Test
  void rejectsAnOutputPathPublishedByAConcurrentAppend(@TempDir Path warehouse) throws Exception {
    try (PaimonFixedBucketTestSupport fixture = fixture(warehouse)) {
      PaimonCompactionTask task =
          execute(input(fixture.table, fixture.units().get("0:0"), COMMIT_USER, COMMIT_IDENTIFIER));
      CommitMessageImpl rewrite = message(task);
      long source = fixture.table.latestSnapshot().get().id();
      List<Long> candidates = new ArrayList<>();
      AppendOnlyFileStoreTable observed =
          withCas(
              fixture.table,
              (candidate, publish) -> {
                candidates.add(candidate.id());
                assertEquals(source + 1, candidate.id());
                fixture.commit(
                    new CommitMessageImpl(
                        rewrite.partition(),
                        rewrite.bucket(),
                        rewrite.totalBuckets(),
                        new DataIncrement(
                            rewrite.compactIncrement().compactAfter(),
                            Collections.emptyList(),
                            Collections.emptyList()),
                        CompactIncrement.emptyIncrement()));
                return publish.call();
              });

      OptimizingCommitException error =
          assertThrows(
              OptimizingCommitException.class,
              () -> committer(observed, Collections.singletonList(task)).commit());
      assertTrue(hasCause(error, "Fixed rewrite output reuses active data/index path"));
      assertEquals(Collections.singletonList(source + 1), candidates);
      assertEquals(source + 1, fixture.table.latestSnapshot().get().id());
      assertEquals(Snapshot.CommitKind.APPEND, fixture.table.latestSnapshot().get().commitKind());
    }
  }

  @Test
  void rejectsNativeCasRetryShortcutForDifferentCompactDelta(@TempDir Path warehouse)
      throws Exception {
    try (PaimonFixedBucketTestSupport fixture = fixture(warehouse)) {
      PaimonCompactionTask task =
          execute(input(fixture.table, fixture.units().get("0:0"), COMMIT_USER, COMMIT_IDENTIFIER));
      CommitMessageImpl other =
          message(
              execute(
                  input(
                      fixture.table, fixture.units().get("0:1"), COMMIT_USER, COMMIT_IDENTIFIER)));
      long source = fixture.table.latestSnapshot().get().id();
      List<Long> candidates = new ArrayList<>();
      List<String> rows = fixture.snapshotRows();
      AppendOnlyFileStoreTable observed =
          withCas(
              fixture.table,
              (candidate, publish) -> {
                candidates.add(candidate.id());
                assertEquals(source + 1, candidate.id());
                try (StreamTableCommit commit = fixture.table.newCommit(COMMIT_USER)) {
                  commit.commit(COMMIT_IDENTIFIER, Collections.singletonList(other));
                }
                return publish.call();
              });

      OptimizingCommitException error =
          assertThrows(
              OptimizingCommitException.class,
              () -> committer(observed, Collections.singletonList(task)).commit());
      assertTrue(hasCause(error, "Fixed committed delta differs from replay input/output"));
      assertEquals(Collections.singletonList(source + 1), candidates);
      assertEquals(source + 1, fixture.table.latestSnapshot().get().id());
      assertEquals(rows, fixture.snapshotRows());
    }
  }

  @Test
  void rejectsAnAlteredPositiveBucketCountBeforeAnyNewSnapshot(@TempDir Path warehouse)
      throws Exception {
    try (PaimonFixedBucketTestSupport fixture = fixture(warehouse)) {
      PaimonCompactionTask task =
          execute(input(fixture.table, fixture.units().get("0:0"), COMMIT_USER, COMMIT_IDENTIFIER));
      long source = fixture.table.latestSnapshot().get().id();
      fixture.catalog.alterTable(
          fixture.identifier,
          Collections.singletonList(SchemaChange.setOption("bucket", "3")),
          false);
      assertEquals(3, currentTable(fixture).coreOptions().bucket());

      OptimizingCommitException error =
          assertThrows(
              OptimizingCommitException.class,
              () -> committer(fixture.table, Collections.singletonList(task)).commit());
      assertTrue(hasCause(error, "Fixed bucket layout changed"));
      assertEquals(source, fixture.table.latestSnapshot().get().id());
    }
  }

  @Test
  void publishesOnTheTaskBranchWithoutChangingMain(@TempDir Path warehouse) throws Exception {
    try (PaimonFixedBucketTestSupport fixture = fixture(warehouse)) {
      long source = fixture.table.latestSnapshot().get().id();
      fixture.table.createTag("base", source);
      fixture.table.createBranch("work", "base");
      AppendOnlyFileStoreTable branch =
          (AppendOnlyFileStoreTable) fixture.table.switchToBranch("work");
      PaimonCompactionTask task =
          execute(input(branch, fixture.units().get("0:0"), COMMIT_USER, COMMIT_IDENTIFIER));
      assertEquals(
          new HashSet<>(fixture.table.store().newScan().plan().files()),
          new HashSet<>(branch.store().newScan().plan().files()));

      assertThrows(
          OptimizingCommitException.class,
          () -> committer(fixture.table, Collections.singletonList(task)).commit());
      PaimonFixedBucketCommitGuard guard =
          PaimonFixedBucketCommitGuard.validate(
              branch,
              Collections.singletonList(task),
              Collections.singletonList(message(task)),
              COMMIT_USER,
              COMMIT_IDENTIFIER);
      AppendOnlyFileStoreTable guarded = guard.commitTable();
      assertEquals(branch.catalogEnvironment(), guarded.catalogEnvironment());
      AppendOnlyFileStoreTable main = (AppendOnlyFileStoreTable) guarded.switchToBranch("main");
      assertTrue(main instanceof PaimonFixedBucketCommitTable);
      try (StreamTableCommit commit = main.newCommit(COMMIT_USER)) {
        assertThrows(
            IllegalArgumentException.class,
            () -> commit.commit(COMMIT_IDENTIFIER, Collections.singletonList(message(task))));
      }

      committer(branch, Collections.singletonList(task)).commit();
      committer(branch, Collections.singletonList(task)).commit(CommitMode.RECOVERY_REPLAY);
      assertEquals(source + 1, branch.latestSnapshot().get().id());
      assertEquals(source, fixture.table.latestSnapshot().get().id());
      assertEquals(fixture.snapshotRows(), PaimonFixedBucketTestSupport.snapshotRows(branch));
    }
  }

  private static PaimonFixedBucketTestSupport dvFixture(Path warehouse, int maxRetries)
      throws Exception {
    Map<String, String> options = new HashMap<>();
    options.put("deletion-vectors.modifiable", "true");
    options.put("commit.max-retries", Integer.toString(maxRetries));
    PaimonFixedBucketTestSupport fixture =
        new PaimonFixedBucketTestSupport(warehouse, true, true, options);
    fixture.append(0, 1);
    fixture.append(1, 1);
    return fixture;
  }

  private static void setDv(PaimonFixedBucketTestSupport fixture, boolean enabled)
      throws Exception {
    fixture.catalog.alterTable(
        fixture.identifier,
        Collections.singletonList(
            SchemaChange.setOption("deletion-vectors.enabled", Boolean.toString(enabled))),
        false);
  }

  private static AppendOnlyFileStoreTable currentTable(PaimonFixedBucketTestSupport fixture)
      throws Exception {
    return (AppendOnlyFileStoreTable) fixture.catalog.getTable(fixture.identifier);
  }

  private static List<String> currentRows(PaimonFixedBucketTestSupport fixture) throws Exception {
    return PaimonFixedBucketTestSupport.snapshotRows(currentTable(fixture));
  }

  private static List<String> deleteFirstRow(PaimonFixedBucketTestSupport fixture, String unit)
      throws Exception {
    AppendOnlyFileStoreTable table = currentTable(fixture);
    Snapshot parent = table.latestSnapshot().get();
    ManifestEntry file = fixture.units().get(unit).get(0);
    List<String> expected = currentRows(fixture);
    assertTrue(expected.remove(fixture.rows(file, Collections.singletonList(file.file())).get(0)));
    Set<String> liveFiles = liveFileNames(fixture);

    // Exercise the same native maintainer and index-only increment as Spark row-level DELETE.
    // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-spark/paimon-spark-common/src/main/scala/org/apache/paimon/spark/commands/PaimonSparkWriter.scala#L352-L401
    // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/deletionvectors/append/BucketedAppendDeleteFileMaintainer.java#L55-L66
    BaseAppendDeleteFileMaintainer maintainer =
        BaseAppendDeleteFileMaintainer.forBucketedAppend(
            table.store().newIndexFileHandler(), parent, file.partition(), file.bucket());
    BitmapDeletionVector dv = new BitmapDeletionVector();
    dv.delete(0);
    maintainer.notifyNewDeletionVector(file.fileName(), dv);
    List<IndexManifestEntry> entries = maintainer.persist();
    assertEquals(1, entries.size());
    assertEquals(DELETION_VECTORS_INDEX, entries.get(0).indexFile().indexType());
    CommitMessageImpl delete =
        new CommitMessageImpl(
            file.partition(),
            file.bucket(),
            null,
            new DataIncrement(
                Collections.emptyList(),
                Collections.emptyList(),
                Collections.emptyList(),
                Collections.singletonList(entries.get(0).indexFile()),
                Collections.emptyList()),
            CompactIncrement.emptyIncrement());
    try (BatchTableCommit commit = table.newBatchWriteBuilder().newCommit()) {
      commit.commit(Collections.singletonList(delete));
    }

    Snapshot published = table.latestSnapshot().get();
    assertEquals(parent.id() + 1, published.id());
    assertEquals(liveFiles, liveFileNames(fixture));
    assertEquals(
        1,
        table
            .store()
            .newIndexFileHandler()
            .scan(published, DELETION_VECTORS_INDEX, file.partition(), file.bucket())
            .size());
    assertEquals(expected, currentRows(fixture));
    return expected;
  }

  private static boolean hasCause(Throwable failure, String reason) {
    for (Throwable cause = failure; cause != null; cause = cause.getCause()) {
      if (cause.getMessage() != null && cause.getMessage().contains(reason)) {
        return true;
      }
    }
    return false;
  }

  @FunctionalInterface
  private interface CasAction {
    boolean commit(Snapshot candidate, java.util.concurrent.Callable<Boolean> publish)
        throws Exception;
  }

  private static AppendOnlyFileStoreTable withCas(
      AppendOnlyFileStoreTable table, CasAction action) {
    CatalogEnvironment environment = spy(table.catalogEnvironment());
    doAnswer(
            create -> {
              SnapshotCommit delegate = (SnapshotCommit) create.callRealMethod();
              SnapshotCommit commit = mock(SnapshotCommit.class);
              doAnswer(
                      call -> {
                        delegate.close();
                        return null;
                      })
                  .when(commit)
                  .close();
              doAnswer(
                      call ->
                          action.commit(
                              call.getArgument(0),
                              () ->
                                  delegate.commit(
                                      call.getArgument(0),
                                      call.getArgument(1),
                                      call.getArgument(2))))
                  .when(commit)
                  .commit(any(Snapshot.class), anyString(), anyList());
              return commit;
            })
        .when(environment)
        .snapshotCommit(any());
    return withEnvironment(table, environment);
  }
}
