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
import static org.apache.amoro.formats.paimon.optimizing.primary.PaimonPrimaryKeyIntervalTestSupport.files;
import static org.apache.amoro.formats.paimon.optimizing.primary.PaimonPrimaryKeyIntervalTestSupport.input;
import static org.apache.amoro.formats.paimon.optimizing.primary.PaimonPrimaryKeyIntervalTestSupport.rows;
import static org.apache.amoro.formats.paimon.optimizing.primary.TestPaimonPrimaryKeyReadDependencies.decode;
import static org.apache.amoro.formats.paimon.optimizing.primary.TestPaimonPrimaryKeyReadDependencies.fixture;
import static org.apache.amoro.formats.paimon.optimizing.primary.TestPaimonPrimaryKeyReadDependencies.independentLookupCompact;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import org.apache.amoro.exception.OptimizingCommitException;
import org.apache.amoro.exception.OptimizingCommitSkippedException;
import org.apache.amoro.formats.paimon.PaimonTable;
import org.apache.amoro.formats.paimon.controlplane.PaimonCommitPublicationProbe;
import org.apache.amoro.optimizing.OptimizingType;
import org.apache.amoro.optimizing.TableOptimizingCommitter.CommitMode;
import org.apache.amoro.optimizing.TableOptimizingCommitter.ReconciliationResult;
import org.apache.amoro.utils.SerializationUtil;
import org.apache.paimon.Snapshot;
import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.SnapshotCommit;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.fs.FileStatus;
import org.apache.paimon.operation.LocalOrphanFilesClean;
import org.apache.paimon.partition.PartitionStatistics;
import org.apache.paimon.table.CatalogEnvironment;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.Instant;
import org.apache.paimon.table.PrimaryKeyFileStoreTable;
import org.apache.paimon.table.sink.StreamTableCommit;
import org.apache.paimon.table.sink.StreamTableWrite;
import org.apache.paimon.table.sink.StreamWriteBuilder;
import org.apache.paimon.utils.SnapshotLoader;
import org.apache.paimon.utils.SnapshotManager;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.attribute.FileTime;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

class TestPaimonPrimaryKeyProtectedCommit {
  @ParameterizedTest
  @ValueSource(strings = {"none", "lookup"})
  void retryRevalidatesAfterDvChangesBetweenCheckAndPublication(
      String producer, @TempDir Path warehouse) throws Exception {
    try (Catalog catalog = catalog(warehouse)) {
      FileStoreTable t = fixture(catalog, producer);
      PaimonPrimaryKeyCompactionTask task = prepare(t, OptimizingType.MINOR);
      AtomicInteger attempts = new AtomicInteger();
      AtomicReference<Set<String>> manifestsAfterCasFalse = new AtomicReference<>();
      FileStoreTable intercepted =
          intercept(
              t,
              (delegate, snapshot, branch, stats) -> {
                if (attempts.incrementAndGet() == 1) {
                  append(t, GenericRow.of(1, 11, 11, 2L));
                  independentLookupCompact(t);
                  manifestsAfterCasFalse.set(manifestFiles(t));
                }
                return delegate.commit(snapshot, branch, stats);
              },
              false);
      PaimonPrimaryKeyTableCommit commit = committer(intercepted, task);
      OptimizingCommitException rejected =
          assertThrows(OptimizingCommitException.class, commit::commit);
      assertTrue(rejected.getCause() instanceof PaimonPrimaryKeyCommitGuard.ReadConflict);
      assertTrue(rejected.isDefinitelyNotPublished());
      assertEquals(1, attempts.get(), "Stale retries must not reach the catalog again");
      assertEquals(2, commit.lastGuard().conflictChecks());
      assertEquals(1, commit.lastGuard().preCommitChecks());
      assertEquals(1, commit.lastGuard().snapshotCommitAttempts());
      assertFalse(commit.lastGuard().publicationUncertain());
      assertEquals(
          manifestsAfterCasFalse.get(),
          manifestFiles(t),
          "Attempt 2 must abort at ConflictDetection before writing any manifest/index-manifest");
      assertEquals(6L, t.snapshotManager().latestSnapshotId());
      assertEquals(1001, rows(t).size());
      assertTrue(rows(t).contains("1|11|11|2"));
      assertOutputExists(t, task);
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"none", "lookup"})
  void retryAllowsConcurrentAppendWithoutChangingReadDependencies(
      String producer, @TempDir Path warehouse) throws Exception {
    try (Catalog catalog = catalog(warehouse)) {
      FileStoreTable t = fixture(catalog, producer);
      List<String> expected = new ArrayList<>(rows(t));
      PaimonPrimaryKeyCompactionTask task = prepare(t, OptimizingType.MAJOR);
      AtomicInteger attempts = new AtomicInteger();
      FileStoreTable intercepted =
          intercept(
              t,
              (delegate, snapshot, branch, stats) -> {
                if (attempts.incrementAndGet() == 1) {
                  append(t, GenericRow.of(9999, 99, 99, 2L));
                }
                return delegate.commit(snapshot, branch, stats);
              },
              false);
      PaimonPrimaryKeyTableCommit commit = committer(intercepted, task);
      commit.commit();
      assertEquals(2, attempts.get());
      assertEquals(2, commit.lastGuard().conflictChecks());
      assertEquals(2, commit.lastGuard().preCommitChecks());
      assertEquals(2, commit.lastGuard().snapshotCommitAttempts());
      assertFalse(commit.lastGuard().publicationUncertain());
      assertFalse(commit.lastGuard().rejected());
      assertEquals(6L, t.snapshotManager().latestSnapshotId());
      assertEquals(1002L, t.latestSnapshot().get().totalRecordCount());
      // DV batch reads normally omit L0. Make the legitimate appended row visible first.
      assertTrue(files(t).stream().anyMatch(f -> f.level() == 0));
      independentLookupCompact(t);
      expected.add("9999|99|99|2");
      Collections.sort(expected);
      assertEquals(expected, rows(t));
      committer(t, task).commit(CommitMode.RECOVERY_REPLAY);
      assertEquals(7L, t.snapshotManager().latestSnapshotId());
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"direct", "replay", "lost-response", "fallback", "close"})
  void publicationAndReplayAreIdempotent(String fault, @TempDir Path warehouse) throws Exception {
    try (Catalog catalog = catalog(warehouse)) {
      FileStoreTable t = fixture(catalog, "lookup");
      List<String> expected = rows(t);
      PaimonPrimaryKeyCompactionTask task = prepare(t, OptimizingType.FULL);
      AtomicInteger attempts = new AtomicInteger();
      FileStoreTable intercepted =
          intercept(
              t,
              (delegate, snapshot, branch, stats) -> {
                int attempt = attempts.incrementAndGet();
                if (fault.equals("fallback") && attempt == 1) {
                  throw new IOException("Injected failure before publication");
                }
                boolean published = delegate.commit(snapshot, branch, stats);
                if (fault.equals("lost-response") && attempt == 1 && published) {
                  throw new IOException("Injected lost response after publication");
                }
                return published;
              },
              fault.equals("close"));
      intercepted = intercepted.copy(Collections.singletonMap("commit.max-retries", "0"));
      PaimonPrimaryKeyTableCommit commit = committer(intercepted, task);
      commit.commit(fault.equals("replay") ? CommitMode.RECOVERY_REPLAY : CommitMode.NORMAL);
      assertEquals(5L, t.snapshotManager().latestSnapshotId());
      assertEquals(Snapshot.CommitKind.COMPACT, t.latestSnapshot().get().commitKind());
      assertEquals(expected, rows(t));
      assertEquals(fault.equals("fallback") ? 2 : 1, attempts.get());
      committer(t, task).commit(CommitMode.RECOVERY_REPLAY);
      committer(t, task).commit();
      assertEquals(ReconciliationResult.PUBLISHED, committer(t, task).reconcile());
      assertEquals(5L, t.snapshotManager().latestSnapshotId());
    }
  }

  @ParameterizedTest
  @EnumSource(OptimizingType.class)
  void oldOutputMustBeReexecutedUnlessExactCompactIsPublished(
      OptimizingType type, @TempDir Path warehouse) throws Exception {
    try (Catalog catalog = catalog(warehouse)) {
      FileStoreTable t = fixture(catalog, "none");
      PaimonPrimaryKeyCompactionTask task = prepare(t, type);
      PaimonPrimaryKeyReadDependency evidence = task.getOutput().getReadDependency();
      task.getOutput().setReadDependency(null);
      OptimizingCommitException rejected =
          assertThrows(OptimizingCommitException.class, () -> committer(t, task).commit());
      assertEquals(
          type == OptimizingType.FULL, rejected instanceof OptimizingCommitSkippedException);
      assertEquals(4L, t.snapshotManager().latestSnapshotId());
      assertOutputExists(t, task);
      task.getOutput().setReadDependency(evidence);
      committer(t, task).commit();
      task.getOutput().setReadDependency(null);
      committer(t, task).commit(CommitMode.RECOVERY_REPLAY);
      assertEquals(5L, t.snapshotManager().latestSnapshotId());
    }
  }

  @Test
  void filterReturningZeroForAppendDoesNotProveCompactPublication(@TempDir Path warehouse)
      throws Exception {
    try (Catalog catalog = catalog(warehouse)) {
      FileStoreTable t = fixture(catalog, "none");
      PaimonPrimaryKeyCompactionTask task = prepare(t, OptimizingType.MINOR);
      StreamWriteBuilder builder =
          t.newStreamWriteBuilder().withCommitUser(task.getInput().getCommitUser());
      try (StreamTableWrite write = builder.newWrite();
          StreamTableCommit commit = builder.newCommit()) {
        write.write(GenericRow.of(9999, 99, 99, 2L));
        commit.commit(
            task.getInput().getCommitIdentifier(),
            write.prepareCommit(false, task.getInput().getCommitIdentifier()));
      }
      assertEquals(Snapshot.CommitKind.APPEND, t.latestSnapshot().get().commitKind());
      assertThrows(
          OptimizingCommitException.class,
          () -> committer(t, task).commit(CommitMode.RECOVERY_REPLAY));
      assertEquals(5L, t.snapshotManager().latestSnapshotId());
      assertOutputExists(t, task);
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"expired", "read-failure"})
  void unavailableHistoryRetainsFailureAndOutput(String fault, @TempDir Path warehouse)
      throws Exception {
    try (Catalog catalog = catalog(warehouse)) {
      FileStoreTable t = fixture(catalog, "none");
      PaimonPrimaryKeyCompactionTask task = prepare(t, OptimizingType.FULL);
      append(t, GenericRow.of(9998, 98, 98, 2L));
      append(t, GenericRow.of(9999, 99, 99, 2L));
      FileStoreTable observed = t;
      if (fault.equals("expired")) {
        t.fileIO().delete(t.snapshotManager().snapshotPath(5L), false);
        t.snapshotManager().invalidateCache();
        assertFalse(t.snapshotManager().snapshotExists(5L));
      } else {
        observed = spy(t);
        SnapshotManager manager = spy(t.snapshotManager());
        doThrow(new java.io.UncheckedIOException(new IOException("Injected history read failure")))
            .when(manager)
            .tryGetSnapshot(5L);
        doReturn(manager).when(observed).snapshotManager();
        doReturn(observed).when(observed).copy(any(java.util.Map.class));
        doReturn(observed).when(observed).copyWithoutTimeTravel(any(java.util.Map.class));
      }
      PaimonPrimaryKeyTableCommit commit = committer(observed, task);
      OptimizingCommitException failure =
          assertThrows(
              OptimizingCommitException.class, () -> commit.commit(CommitMode.RECOVERY_REPLAY));
      assertFalse(
          failure instanceof OptimizingCommitSkippedException,
          "Unknown publication must remain recoverable");
      assertThrows(OptimizingCommitException.class, commit::reconcile);
      assertEquals(6L, t.snapshotManager().latestSnapshotId());
      assertOutputExists(t, task);
    }
  }

  @Test
  void fullConflictSkipsWithoutPublicationButUncertainFailureRemainsRecoverable(
      @TempDir Path warehouse) throws Exception {
    try (Catalog catalog = catalog(warehouse)) {
      FileStoreTable t = fixture(catalog, "none");
      PaimonPrimaryKeyCompactionTask task = prepare(t, OptimizingType.FULL);
      FileStoreTable intercepted =
          intercept(
              t,
              (delegate, snapshot, branch, stats) -> {
                append(t, GenericRow.of(1, 11, 11, 2L));
                independentLookupCompact(t);
                return false;
              },
              false);
      OptimizingCommitSkippedException conflict =
          assertThrows(
              OptimizingCommitSkippedException.class, () -> committer(intercepted, task).commit());
      assertFalse(conflict.isPublicationUncertain());
      assertEquals(6L, t.snapshotManager().latestSnapshotId());
      assertOutputExists(t, task);

      PaimonPrimaryKeyCompactionTask retry = prepare(t, OptimizingType.FULL);
      FileStoreTable unavailable =
          intercept(
                  t,
                  (delegate, snapshot, branch, stats) -> {
                    throw new IOException("Unknown publication result");
                  },
                  false)
              .copy(Collections.singletonMap("commit.max-retries", "0"));
      OptimizingCommitException failure =
          assertThrows(
              OptimizingCommitException.class, () -> committer(unavailable, retry).commit());
      assertFalse(failure instanceof OptimizingCommitSkippedException);
      assertOutputExists(t, retry);
    }
  }

  @Test
  void protectedCommitRunsInsideTableAuthentication(@TempDir Path warehouse) throws Exception {
    try (Catalog catalog = catalog(warehouse)) {
      FileStoreTable t = fixture(catalog, "none");
      PaimonPrimaryKeyCompactionTask task = prepare(t, OptimizingType.FULL);
      PaimonTable authenticated = mock(PaimonTable.class);
      AtomicInteger scope = new AtomicInteger();
      when(authenticated.doAs(any()))
          .thenAnswer(
              call -> {
                scope.incrementAndGet();
                try {
                  return call.getArgument(0, Callable.class).call();
                } finally {
                  scope.decrementAndGet();
                }
              });
      FileStoreTable observed =
          intercept(
              t,
              (delegate, snapshot, branch, stats) -> {
                assertEquals(1, scope.get());
                return delegate.commit(snapshot, branch, stats);
              },
              false);
      PaimonPrimaryKeyTableCommit commit =
          new PaimonPrimaryKeyTableCommit(authenticated, observed, Collections.singletonList(task));
      commit.commit();
      assertEquals(ReconciliationResult.PUBLISHED, commit.reconcile());
      verify(authenticated, times(2)).doAs(any());
    }
  }

  @Test
  void lostResponseAndReplayDoNotDuplicateLookupChangelog(@TempDir Path warehouse)
      throws Exception {
    try (Catalog catalog = catalog(warehouse)) {
      FileStoreTable t = fixture(catalog, "lookup");
      org.apache.paimon.table.source.StreamTableScan changes = t.newReadBuilder().newStreamScan();
      changes.restore(5L);
      append(t, GenericRow.of(1, 11, 11, 2L));
      PaimonPrimaryKeyCompactionTask task = prepare(t, OptimizingType.FULL);
      FileStoreTable unavailable =
          intercept(
                  t,
                  (delegate, snapshot, branch, stats) -> {
                    boolean published = delegate.commit(snapshot, branch, stats);
                    if (published) {
                      throw new IOException("Lost COMPACT reply");
                    }
                    return false;
                  },
                  false)
              .copy(Collections.singletonMap("commit.max-retries", "0"));
      committer(unavailable, task).commit();
      assertEquals(
          java.util.Arrays.asList("+U:1:11:11:2", "-U:1:10:10:1"),
          TestPaimonPrimaryKeyProtectedSemantics.drain(t, changes));
      committer(t, task).commit(CommitMode.RECOVERY_REPLAY);
      assertEquals(
          Collections.emptyList(), TestPaimonPrimaryKeyProtectedSemantics.drain(t, changes));
      assertEquals(6L, t.snapshotManager().latestSnapshotId());
    }
  }

  @Test
  void invalidContextRetainsItsOriginalDiagnostic(@TempDir Path warehouse) throws Exception {
    try (Catalog catalog = catalog(warehouse)) {
      FileStoreTable t = fixture(catalog, "none");
      PaimonPrimaryKeyCompactionTask task = prepare(t, OptimizingType.MINOR);
      java.lang.reflect.Field version =
          PaimonPrimaryKeyReadDependency.class.getDeclaredField("version");
      version.setAccessible(true);
      version.set(task.getOutput().getReadDependency(), 2);
      OptimizingCommitException failure =
          assertThrows(OptimizingCommitException.class, () -> committer(t, task).commit());
      assertTrue(failure.getCause() instanceof PaimonPrimaryKeyCommitGuard.ReadConflict);
      assertTrue(failure.getCause().getMessage().contains("Invalid read dependency version"));
      assertEquals(4L, t.snapshotManager().latestSnapshotId());
      assertOutputExists(t, task);
    }
  }

  @Test
  void protectedFullReconcileHandlesMissingOutputLegacyOutputStaleSkipAndEmptyMessages(
      @TempDir Path warehouse) throws Exception {
    try (Catalog catalog = catalog(warehouse)) {
      FileStoreTable t = fixture(catalog, "none");
      PaimonPrimaryKeyCompactionTask prepared = prepare(t, OptimizingType.FULL);

      // 1. Missing output before publication keeps publication UNKNOWN (never NPE, never REPLAN).
      PaimonPrimaryKeyCompactionTask missingOutput =
          new PaimonPrimaryKeyCompactionTask(1L, "bucket", prepared.getInput(), new HashMap<>());
      OptimizingCommitException missingFailure =
          assertThrows(
              OptimizingCommitException.class, () -> committer(t, missingOutput).reconcile());
      assertTrue(missingFailure.getMessage().contains("UNKNOWN"));

      // 2. Legacy task output without readDependency before publication keeps publication UNKNOWN.
      PaimonPrimaryKeyCompactionTask legacyTask =
          new PaimonPrimaryKeyCompactionTask(1L, "bucket", prepared.getInput(), new HashMap<>());
      legacyTask.setOutput(
          new PaimonPrimaryKeyCompactionOutput(
              prepared.getOutput().getCommitMessageBytesList(), 1, 2, 3, 4, 1, 2));
      OptimizingCommitException legacyFailure =
          assertThrows(OptimizingCommitException.class, () -> committer(t, legacyTask).reconcile());
      assertTrue(legacyFailure.getMessage().contains("UNKNOWN"));

      // 3. Explicit pre-execution stale FULL skip output reconciles as REPLAN when unpublished.
      PaimonPrimaryKeyCompactionTask skippedTask =
          new PaimonPrimaryKeyCompactionTask(1L, "bucket", prepared.getInput(), new HashMap<>());
      skippedTask.setOutput(PaimonPrimaryKeyCompactionOutput.staleFull());
      assertEquals(ReconciliationResult.REPLAN, committer(t, skippedTask).reconcile());

      // 4. Normal empty-message DV FULL task with readDependency commits and reconciles cleanly.
      PaimonPrimaryKeyCompactionTask emptyMessageTask =
          new PaimonPrimaryKeyCompactionTask(1L, "bucket", prepared.getInput(), new HashMap<>());
      PaimonPrimaryKeyCompactionOutput emptyOutput =
          new PaimonPrimaryKeyCompactionOutput(Collections.emptyList(), 0, 0, 0, 0, 0, 0);
      emptyOutput.setReadDependency(prepared.getOutput().getReadDependency());
      emptyMessageTask.setOutput(emptyOutput);
      assertEquals(ReconciliationResult.REPLAN, committer(t, emptyMessageTask).reconcile());
      committer(t, emptyMessageTask).commit();
      assertEquals(4L, t.snapshotManager().latestSnapshotId());

      // 5. Once exact COMPACT publication exists on storage, both missing-output and legacy-output
      // reconcile as PUBLISHED, while a conflicting stale-skip output fails closed.
      committer(t, prepared).commit();
      assertEquals(5L, t.snapshotManager().latestSnapshotId());
      assertEquals(ReconciliationResult.PUBLISHED, committer(t, missingOutput).reconcile());
      assertEquals(ReconciliationResult.PUBLISHED, committer(t, legacyTask).reconcile());
      assertThrows(OptimizingCommitException.class, () -> committer(t, skippedTask).reconcile());
    }
  }

  @Test
  void dvChangeAfterPreflightBeforeAttemptAbortsWithZeroManifestsAndZeroRetries(
      @TempDir Path warehouse) throws Exception {
    try (Catalog catalog = catalog(warehouse)) {
      FileStoreTable t = fixture(catalog, "lookup");
      PaimonPrimaryKeyCompactionTask task = prepare(t, OptimizingType.MINOR);
      AtomicInteger loaderCalls = new AtomicInteger();
      AtomicReference<Set<String>> expectedManifests = new AtomicReference<>();
      FileStoreTable hooked =
          withSnapshotLoader(
              t,
              () -> {
                // Call 1: inspectProtected(guard); Call 2: guard.preflight();
                // Call 3: FileStoreCommitImpl.tryCommit iteration 0 -> inject DV mutation!
                if (loaderCalls.incrementAndGet() == 3) {
                  try {
                    append(t, GenericRow.of(1, 11, 11, 2L));
                    independentLookupCompact(t);
                    expectedManifests.set(manifestFiles(t));
                  } catch (Exception e) {
                    throw new RuntimeException(e);
                  }
                }
                return Optional.ofNullable(t.snapshotManager().latestSnapshotFromFileSystem());
              });
      PaimonPrimaryKeyTableCommit commit = committer(hooked, task);
      OptimizingCommitException rejected =
          assertThrows(OptimizingCommitException.class, commit::commit);
      assertTrue(rejected.getCause() instanceof PaimonPrimaryKeyCommitGuard.ReadConflict);
      assertEquals(1, commit.lastGuard().conflictChecks());
      assertEquals(0, commit.lastGuard().preCommitChecks());
      assertEquals(0, commit.lastGuard().snapshotCommitAttempts());
      assertFalse(commit.lastGuard().publicationUncertain());
      assertEquals(
          expectedManifests.get(),
          manifestFiles(t),
          "Terminal ReadConflict at Stage 2 must write 0 manifest or index-manifest files");
      assertOutputExists(t, task);
    }
  }

  @Test
  void preCallbackAbortsMidPrepConflictAndEmptyRollbackWithoutDeletingManifests(
      @TempDir Path warehouse) throws Exception {
    try (Catalog catalog = catalog(warehouse)) {
      FileStoreTable t = fixture(catalog, "lookup");
      // Ensure DV exists on bucket so compact produces delta + changelog + index-manifest.
      append(t, GenericRow.of(1, 12, 12, 2L));
      independentLookupCompact(t);
      PaimonPrimaryKeyCompactionTask task = prepare(t, OptimizingType.MINOR);

      // Subcase A: DV mutates while Stage 3 manifests are being written (before CommitPreCallback).
      Set<String> baselineManifests = manifestFiles(t);
      AtomicInteger loaderCalls = new AtomicInteger();
      AtomicReference<Set<String>> expectedAfterConflict = new AtomicReference<>();
      FileStoreTable midPrepConflict =
          withSnapshotLoader(
              t,
              () -> {
                // Calls: 1=inspectProtected, 2=preflight, 3=tryCommit L700, 4=CommitPreCallback!
                if (loaderCalls.incrementAndGet() == 4) {
                  assertTrue(manifestFiles(t).size() > baselineManifests.size());
                  try {
                    append(t, GenericRow.of(1, 13, 13, 3L));
                    independentLookupCompact(t);
                    expectedAfterConflict.set(manifestFiles(t));
                  } catch (Exception e) {
                    throw new RuntimeException(e);
                  }
                }
                return Optional.ofNullable(t.snapshotManager().latestSnapshotFromFileSystem());
              });
      PaimonPrimaryKeyTableCommit commitA = committer(midPrepConflict, task);
      OptimizingCommitException rejectedA =
          assertThrows(OptimizingCommitException.class, commitA::commit);
      assertTrue(rejectedA.getCause() instanceof PaimonPrimaryKeyCommitGuard.ReadConflict);
      assertEquals(1, commitA.lastGuard().conflictChecks());
      assertEquals(1, commitA.lastGuard().preCommitChecks());
      assertEquals(0, commitA.lastGuard().snapshotCommitAttempts());
      assertEquals(expectedAfterConflict.get(), manifestFiles(t));
      assertOutputExists(t, task);

      // Subcase B: latestSnapshot becomes null at tryCommit L700 (ConflictDetection skipped at
      // L835).
      PaimonPrimaryKeyCompactionTask taskB = prepare(t, OptimizingType.MINOR);
      Set<String> beforeEmptyRollback = manifestFiles(t);
      AtomicInteger emptyLoaderCalls = new AtomicInteger();
      FileStoreTable emptyRollback =
          withSnapshotLoader(
              t,
              () -> {
                // Return null at tryCommit L700 (call 3) so FileStoreCommitImpl skips
                // ConflictDetection and builds uncommitted manifests for newSnapshotId = 1.
                if (emptyLoaderCalls.incrementAndGet() == 3) {
                  return Optional.empty();
                }
                return Optional.ofNullable(t.snapshotManager().latestSnapshotFromFileSystem());
              });
      PaimonPrimaryKeyTableCommit commitB = committer(emptyRollback, taskB);
      OptimizingCommitException rejectedB =
          assertThrows(OptimizingCommitException.class, commitB::commit);
      assertTrue(rejectedB.getCause() instanceof PaimonPrimaryKeyCommitGuard.ReadConflict);
      assertTrue(rejectedB.getCause().getMessage().contains("Missing parent snapshot"));
      assertEquals(0, commitB.lastGuard().conflictChecks());
      assertEquals(1, commitB.lastGuard().preCommitChecks());
      assertEquals(0, commitB.lastGuard().snapshotCommitAttempts());
      Set<String> afterEmptyRollback = manifestFiles(t);
      assertTrue(afterEmptyRollback.containsAll(beforeEmptyRollback));
      assertTrue(afterEmptyRollback.size() > beforeEmptyRollback.size());
    }
  }

  @Test
  void lostReplyAfterPublishRecognizesOwnSnapshotViaSnapshotLoaderOnNativeRetry(
      @TempDir Path warehouse) throws Exception {
    try (Catalog catalog = catalog(warehouse)) {
      FileStoreTable t = fixture(catalog, "lookup");
      List<String> expected = rows(t);
      PaimonPrimaryKeyCompactionTask task = prepare(t, OptimizingType.FULL);
      AtomicInteger loaderCalls = new AtomicInteger();
      AtomicBoolean loadedOwnPublishedSnapshot = new AtomicBoolean();
      AtomicInteger delegateCalls = new AtomicInteger();
      FileStoreTable withLoaderAndFault =
          intercept(
              t,
              () -> {
                loaderCalls.incrementAndGet();
                Snapshot latest = t.snapshotManager().latestSnapshotFromFileSystem();
                if (latest != null
                    && latest.commitIdentifier() == task.getInput().getCommitIdentifier()
                    && latest.commitKind() == Snapshot.CommitKind.COMPACT) {
                  loadedOwnPublishedSnapshot.set(true);
                }
                return Optional.ofNullable(latest);
              },
              (delegate, snapshot, branch, stats) -> {
                boolean published = delegate.commit(snapshot, branch, stats);
                if (delegateCalls.incrementAndGet() == 1 && published) {
                  throw new IOException("Injected lost reply after publishing COMPACT snapshot");
                }
                return published;
              },
              false);
      // Keep default commit.max-retries=10 active so FileStoreCommitImpl retries internally!
      PaimonPrimaryKeyTableCommit commit = committer(withLoaderAndFault, task);
      commit.commit();
      assertTrue(
          loadedOwnPublishedSnapshot.get(),
          "SnapshotLoader must load our own published COMPACT snapshot on retry without failing");
      assertTrue(loaderCalls.get() >= 3);
      assertEquals(1, delegateCalls.get());
      assertEquals(1, commit.lastGuard().conflictChecks());
      assertEquals(1, commit.lastGuard().preCommitChecks());
      assertEquals(1, commit.lastGuard().snapshotCommitAttempts());
      assertFalse(commit.lastGuard().rejected());
      assertEquals(5L, t.snapshotManager().latestSnapshotId());
      assertEquals(expected, rows(t));
    }
  }

  @Test
  void delayedVisibilityInFallbackStage2RecognizesOwnSnapshotWithoutDuplicateOrReadConflict(
      @TempDir Path warehouse) throws Exception {
    try (Catalog catalog = catalog(warehouse)) {
      FileStoreTable t = fixture(catalog, "lookup");
      List<String> expected = rows(t);
      PaimonPrimaryKeyCompactionTask task = prepare(t, OptimizingType.MINOR);
      Snapshot prePublishHead = t.snapshotManager().latestSnapshot();
      AtomicBoolean hiddenUntilFallbackTryCommit = new AtomicBoolean(false);
      AtomicInteger postFaultLoads = new AtomicInteger();
      AtomicReference<Set<String>> manifestsAfterPublish = new AtomicReference<>();
      FileStoreTable delayed =
          intercept(
                  t,
                  () -> {
                    if (hiddenUntilFallbackTryCommit.get()) {
                      // Hide snapshot-5 during: 1=inspectProtected(L354), 2=preflight(L362),
                      // 3=fallback filterCommitted(latestSnapshotOfUser); reveal snapshot-5 right
                      // when fallback tryCommit calls latestSnapshot at L700 -> Stage 2!
                      if (postFaultLoads.incrementAndGet() <= 3) {
                        return Optional.of(prePublishHead);
                      }
                    }
                    return Optional.ofNullable(t.snapshotManager().latestSnapshotFromFileSystem());
                  },
                  (delegate, snapshot, branch, stats) -> {
                    boolean published = delegate.commit(snapshot, branch, stats);
                    manifestsAfterPublish.set(manifestFiles(t));
                    hiddenUntilFallbackTryCommit.set(true);
                    if (published) {
                      throw new IOException("Lost reply with delayed catalog visibility");
                    }
                    return false;
                  },
                  false)
              .copy(Collections.singletonMap("commit.max-retries", "0"));
      PaimonPrimaryKeyTableCommit commit = committer(delayed, task);
      commit.commit();
      assertFalse(commit.lastGuard().rejected());
      assertFalse(commit.lastGuard().publicationUncertain());
      assertEquals(1, commit.lastGuard().snapshotCommitAttempts());
      assertEquals(
          manifestsAfterPublish.get(),
          manifestFiles(t),
          "Fallback Stage 2 must recognize already-published COMPACT before writing manifests");
      assertEquals(5L, t.snapshotManager().latestSnapshotId());
      assertEquals(expected, rows(t));
    }
  }

  @ParameterizedTest
  @CsvSource({
    "MINOR, true, cas", "MAJOR, true, cas",
    "MINOR, true, lock", "MAJOR, true, lock",
    "MINOR, true, io", "MAJOR, true, io",
    "MINOR, false, cas", "MAJOR, false, cas",
    "MINOR, false, lock", "MAJOR, false, lock",
    "MINOR, false, io-then-lock", "MAJOR, false, io",
    "MINOR, false, conflict", "MAJOR, false, conflict",
    "MAJOR, false, history-io"
  })
  void classifiesPrimaryKeyCommitFailures(
      OptimizingType type, boolean guarded, String fault, @TempDir Path warehouse)
      throws Exception {
    try (Catalog catalog = catalog(warehouse)) {
      FileStoreTable table;
      if (guarded) {
        table = fixture(catalog, "lookup");
      } else {
        table =
            PaimonPrimaryKeyIntervalTestSupport.table(
                catalog, "ordinary_pk", PaimonPrimaryKeyIntervalTestSupport.options(false));
        append(table, GenericRow.of(1, 10, 10, 1L));
        append(table, GenericRow.of(1, 11, 11, 2L));
        append(table, GenericRow.of(2, 12, 12, 3L));
      }
      PaimonPrimaryKeyCompactionInput input = input(table, type, 9901L);
      PaimonPrimaryKeyCompactionTask task =
          new PaimonPrimaryKeyCompactionTask(1L, "bucket", input, new HashMap<>());
      task.setOutput(
          SerializationUtil.simpleSerialize(
              new PaimonPrimaryKeyCompactionExecutor(input).execute()));
      assertFalse(task.getOutput().getCommitMessageBytesList().isEmpty());
      if ("conflict".equals(fault)) {
        try (StreamTableCommit winner = table.newCommit("concurrent-winner")) {
          winner.commit(1L, new ArrayList<>(decode(task.getOutput().getCommitMessageBytesList())));
        }
      }
      long head = table.latestSnapshot().get().id();
      AtomicInteger attempts = new AtomicInteger();
      FileStoreTable intercepted =
          intercept(
                  table,
                  () -> {
                    if ("history-io".equals(fault) && attempts.get() > 0) {
                      throw new IOException("snapshot history unreadable after a clean CAS miss");
                    }
                    return table.latestSnapshot();
                  },
                  (delegate, snapshot, branch, stats) -> {
                    int attempt = attempts.incrementAndGet();
                    if ("io".equals(fault) || ("io-then-lock".equals(fault) && attempt == 1)) {
                      throw new IOException("ambiguous snapshot write");
                    }
                    if (fault.endsWith("lock")) {
                      throw new IllegalStateException(
                          "Acquire lock failed for table db.tbl (lockId=1) after 10ms. Final lock state: WAITING");
                    }
                    return false;
                  },
                  false)
              .copy(Map.of("commit.max-retries", "1", "commit.min-retry-wait", "1ms"));

      PaimonPrimaryKeyTableCommit commit = committer(intercepted, task);
      OptimizingCommitException failure =
          assertThrows(OptimizingCommitException.class, commit::commit);
      boolean definitelyNotPublished = !fault.contains("io");
      assertEquals(definitelyNotPublished, failure.isDefinitelyNotPublished());
      PaimonCommitPublicationProbe probe = new PaimonCommitPublicationProbe();
      assertEquals(definitelyNotPublished, probe.isDefinitelyNotPublished(failure));
      assertEquals(guarded, commit.lastGuard() != null);
      assertEquals(head, table.latestSnapshot().get().id());
      if ("conflict".equals(fault)) {
        assertEquals(0, attempts.get());
        assertTrue(
            java.util.Arrays.stream(failure.getCause().getStackTrace())
                .anyMatch(frame -> frame.getClassName().endsWith(".ConflictDetection")));
      } else if ("history-io".equals(fault)) {
        assertEquals(1, attempts.get());
        assertEquals(2, failure.getSuppressed().length);
        assertTrue(failure.getSuppressed()[1].getMessage().contains("snapshot history unreadable"));
      } else {
        assertEquals(4, attempts.get());
      }

      OptimizingCommitException replay =
          assertThrows(
              OptimizingCommitException.class, () -> commit.commit(CommitMode.RECOVERY_REPLAY));
      assertFalse(replay.isDefinitelyNotPublished());
      assertFalse(probe.isDefinitelyNotPublished(replay));
    }
  }

  @Test
  void timeoutAndRetryExhaustionBoundAttemptsAndPreserveUncertainArtifacts(@TempDir Path warehouse)
      throws Exception {
    try (Catalog catalog = catalog(warehouse)) {
      FileStoreTable t = fixture(catalog, "none");
      PaimonPrimaryKeyCompactionTask casTimeoutTask = prepare(t, OptimizingType.MINOR);
      Map<String, String> timeoutOpts = new HashMap<>();
      timeoutOpts.put("commit.timeout", "10ms");
      timeoutOpts.put("commit.min-retry-wait", "25ms");
      timeoutOpts.put("commit.max-retry-wait", "30ms");
      timeoutOpts.put("commit.max-retries", "10");
      FileStoreTable casContended =
          intercept(
                  t,
                  (delegate, snapshot, branch, stats) -> {
                    Thread.sleep(15L);
                    return false;
                  },
                  false)
              .copy(timeoutOpts);
      PaimonPrimaryKeyTableCommit timeoutCommit = committer(casContended, casTimeoutTask);
      assertThrows(OptimizingCommitException.class, timeoutCommit::commit);
      // 1 attempt in direct + 1 attempt in fallback because commit.timeout expires immediately.
      assertEquals(2, timeoutCommit.lastGuard().snapshotCommitAttempts());
      assertFalse(timeoutCommit.lastGuard().publicationUncertain());
      assertFalse(timeoutCommit.lastGuard().rejected());
      assertOutputExists(t, casTimeoutTask);

      // Uncertain IOException exhaustion with max-retries=2: 3 attempts in direct + 3 in fallback.
      PaimonPrimaryKeyCompactionTask uncertainTask = prepare(t, OptimizingType.MINOR);
      Set<String> baselineManifests = manifestFiles(t);
      Map<String, String> retryOpts = new HashMap<>();
      retryOpts.put("commit.max-retries", "2");
      retryOpts.put("commit.min-retry-wait", "1ms");
      retryOpts.put("commit.max-retry-wait", "2ms");
      FileStoreTable uncertainTable =
          intercept(
                  t,
                  (delegate, snapshot, branch, stats) -> {
                    throw new IOException("Uncertain catalog commit timeout");
                  },
                  false)
              .copy(retryOpts);
      PaimonPrimaryKeyTableCommit uncertainCommit = committer(uncertainTable, uncertainTask);
      assertThrows(OptimizingCommitException.class, uncertainCommit::commit);
      assertEquals(6, uncertainCommit.lastGuard().snapshotCommitAttempts());
      assertTrue(uncertainCommit.lastGuard().publicationUncertain());
      assertFalse(uncertainCommit.lastGuard().rejected());
      assertTrue(
          manifestFiles(t).size() > baselineManifests.size(),
          "Uncertain attempt manifests must be preserved on disk for recovery");
      assertOutputExists(t, uncertainTask);
    }
  }

  @Test
  void rollbackReusingParentIdPreservesBranchManifestsUntilSafeOrphanSweep(@TempDir Path warehouse)
      throws Exception {
    try (Catalog catalog = catalog(warehouse)) {
      FileStoreTable t = fixture(catalog, "lookup");
      Snapshot originalParent = t.snapshotManager().latestSnapshot();
      t.createTag("saved", originalParent.id());
      t.createBranch("savedbranch", "saved");
      FileStoreTable savedBranch = t.switchToBranch("savedbranch");
      List<String> savedRows = rows(savedBranch);
      PaimonPrimaryKeyCompactionTask task = prepare(t, OptimizingType.MINOR);
      Set<String> initialManifests = manifestFiles(t);
      AtomicReference<Set<String>> attemptManifests = new AtomicReference<>();
      AtomicInteger loads = new AtomicInteger();
      FileStoreTable intercepted =
          withSnapshotLoader(
              t,
              () -> {
                // The fourth load runs in the pre-CAS callback, after manifests were written.
                if (loads.incrementAndGet() == 4) {
                  Set<String> createdDuringAttempt = manifestFiles(t);
                  createdDuringAttempt.removeAll(initialManifests);
                  assertFalse(createdDuringAttempt.isEmpty());
                  attemptManifests.set(createdDuringAttempt);
                  t.rollbackTo(originalParent.id() - 2);
                  try {
                    append(t, GenericRow.of(2000, 20, 20, 2L));
                    independentLookupCompact(t);
                    append(t, GenericRow.of(2001, 21, 21, 3L));
                    assertEquals(savedRows, rows(savedBranch));
                  } catch (Exception e) {
                    throw new IOException(e);
                  }
                  assertEquals(originalParent.id() + 1, t.snapshotManager().latestSnapshotId());
                  assertNotEquals(
                      originalParent.toJson(),
                      t.snapshotManager().tryGetSnapshot(originalParent.id()).toJson());
                }
                return Optional.ofNullable(t.snapshotManager().latestSnapshotFromFileSystem());
              });

      PaimonPrimaryKeyTableCommit commit = committer(intercepted, task);
      OptimizingCommitException failure =
          assertThrows(OptimizingCommitException.class, commit::commit);
      assertTrue(failure.getCause() instanceof PaimonPrimaryKeyCommitGuard.ReadConflict);
      assertEquals(1, commit.lastGuard().preCommitChecks());
      assertEquals(0, commit.lastGuard().snapshotCommitAttempts());
      assertEquals(savedRows, rows(savedBranch));
      List<String> mainRows = rows(t);
      Set<String> beforeSweep = manifestFiles(t);
      assertTrue(beforeSweep.containsAll(attemptManifests.get()));

      // Make the test warehouse manifests eligible without waiting for the production age cutoff.
      long now = System.currentTimeMillis();
      FileTime old = FileTime.fromMillis(now - TimeUnit.DAYS.toMillis(2));
      Path manifestDirectory = Paths.get(t.store().pathFactory().manifestPath().toUri());
      for (String manifest : beforeSweep) {
        Files.setLastModifiedTime(manifestDirectory.resolve(manifest), old);
      }
      new LocalOrphanFilesClean(t, now - TimeUnit.DAYS.toMillis(1)).clean();

      assertTrue(Collections.disjoint(attemptManifests.get(), manifestFiles(t)));
      assertEquals(savedRows, rows(savedBranch));
      assertEquals(mainRows, rows(t));
    }
  }

  @Test
  void prePublishDvDriftMarksCommitDefinitelyNotPublishedWhileInCommitIoRemainsUncertain(
      @TempDir Path warehouse) throws Exception {
    try (Catalog catalog = catalog(warehouse)) {
      FileStoreTable t = fixture(catalog, "lookup");

      // Drift happening before TableCommit.commit(...) (during guard.preflight()) is definitively
      // unpublished in NORMAL mode.
      PaimonPrimaryKeyCompactionTask prePublishTask = prepare(t, OptimizingType.MINOR);
      append(t, GenericRow.of(1, 11, 11, 2L));
      independentLookupCompact(t);
      PaimonPrimaryKeyTableCommit prePublishCommit = committer(t, prePublishTask);
      OptimizingCommitException prePublishFailure =
          assertThrows(OptimizingCommitException.class, prePublishCommit::commit);
      assertTrue(prePublishFailure.isDefinitelyNotPublished());
      assertEquals(0, prePublishCommit.lastGuard().snapshotCommitAttempts());

      // A failure thrown once TableCommit.commit(...) begins attempting publication stays
      // uncertain.
      PaimonPrimaryKeyCompactionTask inCommitTask = prepare(t, OptimizingType.MINOR);
      FileStoreTable failingCommitTable =
          intercept(
              t,
              (delegate, snapshot, branch, stats) -> {
                throw new IOException("Uncertain catalog commit failure");
              },
              false);
      PaimonPrimaryKeyTableCommit inCommit = committer(failingCommitTable, inCommitTask);
      OptimizingCommitException inCommitFailure =
          assertThrows(OptimizingCommitException.class, inCommit::commit);
      assertFalse(inCommitFailure.isDefinitelyNotPublished());
      assertTrue(inCommit.lastGuard().snapshotCommitAttempts() > 0);
    }
  }

  static PaimonPrimaryKeyCompactionTask prepare(FileStoreTable table, OptimizingType type)
      throws Exception {
    PaimonPrimaryKeyCompactionInput input = input(table, type, 9901L);
    PaimonPrimaryKeyCompactionTask task =
        new PaimonPrimaryKeyCompactionTask(1L, "bucket", input, new HashMap<>());
    task.setOutput(
        SerializationUtil.simpleSerialize(new PaimonPrimaryKeyCompactionExecutor(input).execute()));
    assertNotNull(task.getOutput().getReadDependency());
    return task;
  }

  static PaimonPrimaryKeyTableCommit committer(
      FileStoreTable table, PaimonPrimaryKeyCompactionTask task) {
    return new PaimonPrimaryKeyTableCommit(table, Collections.singletonList(task));
  }

  static void assertOutputExists(FileStoreTable table, PaimonPrimaryKeyCompactionTask task)
      throws Exception {
    for (org.apache.paimon.table.sink.CommitMessageImpl message :
        decode(task.getOutput().getCommitMessageBytesList())) {
      for (org.apache.paimon.io.DataFileMeta file : message.compactIncrement().compactAfter()) {
        assertTrue(
            table
                .fileIO()
                .exists(
                    table
                        .store()
                        .pathFactory()
                        .createDataFilePathFactory(message.partition(), message.bucket())
                        .toPath(file)),
            "Uncertain/rejected output must not be deleted");
      }
    }
  }

  static FileStoreTable intercept(
      FileStoreTable table, PublicationAction action, boolean failClose) {
    return intercept(table, null, action, failClose);
  }

  static FileStoreTable intercept(
      FileStoreTable table,
      SnapshotLoadAction loaderAction,
      PublicationAction action,
      boolean failClose) {
    CatalogEnvironment environment = spy(table.catalogEnvironment());
    if (loaderAction != null) {
      SnapshotLoader loader =
          new SnapshotLoader() {
            @Override
            public Optional<Snapshot> load() throws IOException {
              return loaderAction.load();
            }

            @Override
            public void rollback(Instant instant) {
              throw new UnsupportedOperationException();
            }

            @Override
            public SnapshotLoader copyWithBranch(String branch) {
              return this;
            }
          };
      doReturn(loader).when(environment).snapshotLoader();
    }
    doAnswer(
            call -> {
              SnapshotCommit delegate = (SnapshotCommit) call.callRealMethod();
              return new SnapshotCommit() {
                @Override
                public boolean commit(
                    Snapshot snapshot, String branch, List<PartitionStatistics> stats)
                    throws Exception {
                  return action.commit(delegate, snapshot, branch, stats);
                }

                @Override
                public void close() throws Exception {
                  delegate.close();
                  if (failClose) {
                    throw new IOException("Injected close failure");
                  }
                }
              };
            })
        .when(environment)
        .snapshotCommit(any(SnapshotManager.class));
    return new PrimaryKeyFileStoreTable(
        table.fileIO(), table.location(), table.schema(), environment);
  }

  static Set<String> manifestFiles(FileStoreTable table) throws IOException {
    org.apache.paimon.fs.Path dir = table.store().pathFactory().manifestPath();
    if (!table.fileIO().exists(dir)) {
      return new HashSet<>();
    }
    Set<String> names = new HashSet<>();
    for (FileStatus status : table.fileIO().listStatus(dir)) {
      names.add(status.getPath().getName());
    }
    return names;
  }

  interface SnapshotLoadAction {
    Optional<Snapshot> load() throws IOException;
  }

  static FileStoreTable withSnapshotLoader(FileStoreTable table, SnapshotLoadAction loaderAction) {
    CatalogEnvironment environment = spy(table.catalogEnvironment());
    SnapshotLoader loader =
        new SnapshotLoader() {
          @Override
          public Optional<Snapshot> load() throws IOException {
            return loaderAction.load();
          }

          @Override
          public void rollback(Instant instant) {
            throw new UnsupportedOperationException();
          }

          @Override
          public SnapshotLoader copyWithBranch(String branch) {
            return this;
          }
        };
    doReturn(loader).when(environment).snapshotLoader();
    return new PrimaryKeyFileStoreTable(
        table.fileIO(), table.location(), table.schema(), environment);
  }

  interface PublicationAction {
    boolean commit(
        SnapshotCommit delegate, Snapshot snapshot, String branch, List<PartitionStatistics> stats)
        throws Exception;
  }
}
