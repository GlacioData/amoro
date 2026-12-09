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
import static org.apache.amoro.formats.paimon.optimizing.primary.PaimonPrimaryKeyIntervalTestSupport.options;
import static org.apache.amoro.formats.paimon.optimizing.primary.PaimonPrimaryKeyIntervalTestSupport.rows;
import static org.apache.amoro.formats.paimon.optimizing.primary.PaimonPrimaryKeyIntervalTestSupport.table;
import static org.apache.paimon.deletionvectors.DeletionVectorsIndexFile.DELETION_VECTORS_INDEX;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.when;

import org.apache.amoro.exception.OptimizingCommitException;
import org.apache.amoro.optimizing.OptimizingType;
import org.apache.amoro.optimizing.TableOptimizingCommitter.CommitMode;
import org.apache.amoro.utils.SerializationUtil;
import org.apache.paimon.KeyValueFileStore;
import org.apache.paimon.Snapshot;
import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.deletionvectors.Bitmap64DeletionVector;
import org.apache.paimon.deletionvectors.BitmapDeletionVector;
import org.apache.paimon.deletionvectors.DeletionVector;
import org.apache.paimon.fs.FileStatus;
import org.apache.paimon.index.DeletionVectorMeta;
import org.apache.paimon.index.IndexFileHandler;
import org.apache.paimon.index.IndexFileMeta;
import org.apache.paimon.io.CompactIncrement;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.io.DataIncrement;
import org.apache.paimon.manifest.FileKind;
import org.apache.paimon.manifest.IndexManifestEntry;
import org.apache.paimon.operation.RestoreFiles;
import org.apache.paimon.operation.WriteRestore;
import org.apache.paimon.options.ExpireConfig;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.sink.BatchTableCommit;
import org.apache.paimon.table.sink.BatchWriteBuilder;
import org.apache.paimon.table.sink.CommitMessage;
import org.apache.paimon.table.sink.CommitMessageImpl;
import org.apache.paimon.table.sink.TableWriteImpl;
import org.apache.paimon.utils.Pair;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.stream.Collectors;

class TestPaimonPrimaryKeyFileRewriteDvIndex {
  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void fallbackSkipsNullDvRanges(boolean hasMatchingIndex, @TempDir Path warehouse)
      throws Exception {
    try (Catalog catalog = catalog(warehouse)) {
      FileStoreTable table = dvTable(catalog);
      DataFileMeta file = appendAtMaxLevel(table, 1, 2);
      Snapshot snapshot = table.latestSnapshot().get();

      IndexFileMeta withoutRanges =
          new IndexFileMeta(DELETION_VECTORS_INDEX, "no-ranges", 1, 0, null, null, null);
      LinkedHashMap<String, DeletionVectorMeta> dvRanges = new LinkedHashMap<>();
      dvRanges.put(file.fileName(), new DeletionVectorMeta(file.fileName(), 1, 10, 1L));
      IndexFileMeta matching =
          new IndexFileMeta(DELETION_VECTORS_INDEX, "with-ranges", 11, 1, dvRanges, null);
      List<IndexFileMeta> indexes =
          hasMatchingIndex
              ? Arrays.asList(withoutRanges, matching)
              : Collections.singletonList(withoutRanges);
      IndexFileHandler handler = mock(IndexFileHandler.class);
      when(handler.scan(
              snapshot, DELETION_VECTORS_INDEX, Collections.singleton(BinaryRow.EMPTY_ROW)))
          .thenReturn(Collections.singletonMap(Pair.of(BinaryRow.EMPTY_ROW, 0), indexes));
      KeyValueFileStore store = spy((KeyValueFileStore) table.store());
      doReturn(handler).when(store).newIndexFileHandler();
      FileStoreTable restoreTable = spy(table);
      doReturn(store).when(restoreTable).store();
      PaimonPrimaryKeySnapshotWriteRestore restore =
          new PaimonPrimaryKeySnapshotWriteRestore(
              restoreTable, snapshot.id(), input(table, OptimizingType.FULL, 1L).getUnits());
      CompactIncrement increment =
          new CompactIncrement(
              Collections.singletonList(file), Collections.emptyList(), Collections.emptyList());

      new PaimonPrimaryKeyRewriteDvFallback()
          .apply(
              table,
              restore,
              new CommitMessageImpl(
                  BinaryRow.EMPTY_ROW, 0, 1, DataIncrement.emptyIncrement(), increment));

      assertTrue(increment.newIndexFiles().isEmpty());
      assertEquals(
          hasMatchingIndex ? indexes : Collections.emptyList(), increment.deletedIndexFiles());
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void singleRunRemovesOldIndexAndReplaysCleanly(boolean deleteAllRows, @TempDir Path warehouse)
      throws Exception {
    try (Catalog catalog = catalog(warehouse)) {
      FileStoreTable table = dvTable(catalog);
      DataFileMeta file = appendAtMaxLevel(table, 1, 2);
      IndexFileMeta oldIndex =
          commitDv(table, Collections.singletonMap(file.fileName(), dv(deleteAllRows ? 2 : 1)));
      List<String> expectedRows =
          deleteAllRows ? Collections.emptyList() : Collections.singletonList("2|2|2|2");
      assertEquals(expectedRows, rows(table));
      Snapshot restored = table.latestSnapshot().get();
      assertEquals(Collections.singletonList(oldIndex), indexes(table, restored));

      PaimonPrimaryKeyCompactionInput planned = input(table, OptimizingType.FULL, 1L);
      PaimonPrimaryKeyCompactionOutput output =
          new PaimonPrimaryKeyCompactionExecutor(planned).execute();
      CompactIncrement increment = onlyMessage(output).compactIncrement();
      assertEquals(Collections.singletonList(file), increment.compactBefore());
      assertEquals(deleteAllRows ? 0 : 1, increment.compactAfter().size());
      assertEquals(Collections.singletonList(oldIndex), increment.deletedIndexFiles());
      assertTrue(increment.newIndexFiles().isEmpty());
      assertNotNull(output.getReadDependency());

      committer(table, planned, output)
          .commit(deleteAllRows ? CommitMode.RECOVERY_REPLAY : CommitMode.NORMAL);
      Snapshot compact = table.latestSnapshot().get();
      assertEquals(Snapshot.CommitKind.COMPACT, compact.commitKind());
      assertTrue(indexes(table, compact).isEmpty());
      assertEquals(Collections.singletonList(oldIndex), indexes(table, restored));
      assertFalse(files(table).contains(file));
      assertEquals(deleteAllRows ? 0 : 1, files(table).size());
      assertEquals(expectedRows, rows(table));

      committer(table, planned, output).commit(CommitMode.RECOVERY_REPLAY);
      assertEquals(compact.id(), table.latestSnapshot().get().id());
      assertTrue(indexes(table, compact).isEmpty());
      assertEquals(expectedRows, rows(table));
      assertExpiredIndexReclaimed(table, oldIndex);
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void partialRewritePreservesTheUntouchedFileDv(boolean bitmap64, @TempDir Path warehouse)
      throws Exception {
    try (Catalog catalog = catalog(warehouse)) {
      FileStoreTable table = dvTable(catalog, bitmap64);
      DataFileMeta rewritten = appendAtMaxLevel(table, 1, 2);
      DataFileMeta untouched = appendAtMaxLevel(table, 3, 4);
      IndexFileMeta oldIndex = commitDv(table, twoVectors(rewritten, untouched, bitmap64));
      assertEquals(Arrays.asList("2|2|2|2", "4|4|4|4"), rows(table));

      FileStoreTable selected =
          withNativeWriter(table, writer -> restrictWriteRestore(writer, rewritten));
      PaimonPrimaryKeyCompactionInput planned = input(selected, OptimizingType.FULL, 1L);
      PaimonPrimaryKeyCompactionOutput output =
          new PaimonPrimaryKeyCompactionExecutor(planned).execute();
      CompactIncrement increment = onlyMessage(output).compactIncrement();
      assertEquals(Collections.singletonList(rewritten), increment.compactBefore());
      assertEquals(1, increment.compactAfter().size());
      assertTrue(increment.deletedIndexFiles().isEmpty());
      assertEquals(1, increment.newIndexFiles().size());
      IndexFileMeta replacement = increment.newIndexFiles().get(0);
      assertFalse(oldIndex.fileName().equals(replacement.fileName()));
      assertEquals(Collections.singleton(untouched.fileName()), replacement.dvRanges().keySet());
      assertEquals(2, output.getReadDependency().buckets.get(0).files.size());

      committer(table, planned, output)
          .commit(bitmap64 ? CommitMode.RECOVERY_REPLAY : CommitMode.NORMAL);
      Snapshot compact = table.latestSnapshot().get();
      assertEquals(Collections.singletonList(replacement), indexes(table, compact));
      assertTrue(files(table).contains(untouched));
      assertFalse(files(table).contains(rewritten));
      assertEquals(Arrays.asList("2|2|2|2", "4|4|4|4"), rows(table));
      DeletionVector survivor =
          table
              .store()
              .newIndexFileHandler()
              .dvIndex(BinaryRow.EMPTY_ROW, 0)
              .readAllDeletionVectors(replacement)
              .get(untouched.fileName());
      assertEquals(
          bitmap64 ? Bitmap64DeletionVector.class : BitmapDeletionVector.class,
          survivor.getClass());
      assertTrue(survivor.isDeleted(0));
      assertFalse(survivor.isDeleted(1));

      committer(table, planned, output).commit(CommitMode.RECOVERY_REPLAY);
      assertEquals(compact.id(), table.latestSnapshot().get().id());
      assertEquals(Collections.singletonList(replacement), indexes(table, compact));
      assertEquals(Arrays.asList("2|2|2|2", "4|4|4|4"), rows(table));
      assertExpiredIndexReclaimed(table, oldIndex);
      assertEquals(Arrays.asList("2|2|2|2", "4|4|4|4"), rows(table));
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void discardsOnlyTheUnpublishedReplacementOnClose(boolean cancel, @TempDir Path warehouse)
      throws Exception {
    try (Catalog catalog = catalog(warehouse)) {
      FileStoreTable table = dvTable(catalog);
      DataFileMeta rewritten = appendAtMaxLevel(table, 1, 2);
      DataFileMeta untouched = appendAtMaxLevel(table, 3, 4);
      IndexFileMeta oldIndex = commitDv(table, twoVectors(rewritten, untouched, false));
      Snapshot restored = table.latestSnapshot().get();
      org.apache.paimon.fs.Path oldPath =
          table.store().newIndexFileHandler().dvIndex(BinaryRow.EMPTY_ROW, 0).path(oldIndex);
      Set<org.apache.paimon.fs.Path> originalIndexes = indexPaths(table, oldPath);
      AtomicReference<PaimonPrimaryKeyCompactionExecutor> execution = new AtomicReference<>();
      AtomicReference<Set<org.apache.paimon.fs.Path>> indexesAtClose = new AtomicReference<>();
      FileStoreTable selected =
          withNativeWriter(
              table,
              writer -> {
                restrictWriteRestore(writer, rewritten);
                try {
                  doAnswer(
                          invocation -> {
                            invocation.callRealMethod();
                            indexesAtClose.set(indexPaths(table, oldPath));
                            if (cancel) {
                              execution.get().close();
                              return null;
                            }
                            throw new IOException("Injected writer close failure");
                          })
                      .when(writer)
                      .close();
                } catch (Exception e) {
                  throw new AssertionError(e);
                }
              });
      PaimonPrimaryKeyCompactionPool pool = new PaimonPrimaryKeyCompactionPool(1);
      PaimonPrimaryKeyCompactionInput planned = input(selected, OptimizingType.FULL, 1L);
      execution.set(new PaimonPrimaryKeyCompactionExecutor(planned, null, pool));
      IllegalStateException failure =
          assertThrows(IllegalStateException.class, execution.get()::execute);
      if (!cancel) {
        assertEquals("Injected writer close failure", failure.getCause().getMessage());
      }
      // A cancellation returns to the caller before the single worker finishes its cleanup.
      FutureTask<Void> afterCleanup = new FutureTask<>(() -> null);
      assertTrue(pool.submit(afterCleanup));
      afterCleanup.get(10, TimeUnit.SECONDS);

      assertNotNull(indexesAtClose.get());
      assertTrue(indexesAtClose.get().containsAll(originalIndexes));
      assertEquals(originalIndexes.size() + 1, indexesAtClose.get().size());
      assertEquals(originalIndexes, indexPaths(table, oldPath));
      assertEquals(restored.id(), table.latestSnapshot().get().id());
      assertEquals(Collections.singletonList(oldIndex), indexes(table, restored));
      assertEquals(Arrays.asList("2|2|2|2", "4|4|4|4"), rows(table));
    }
  }

  @Test
  void guardRejectsAnIndexOnlyConcurrentDvChange(@TempDir Path warehouse) throws Exception {
    try (Catalog catalog = catalog(warehouse)) {
      FileStoreTable table = dvTable(catalog);
      DataFileMeta file = appendAtMaxLevel(table, 1, 2);
      IndexFileMeta restoredIndex =
          commitDv(table, Collections.singletonMap(file.fileName(), dv(1)));
      AtomicReference<IndexFileMeta> concurrentIndex = new AtomicReference<>();
      FileStoreTable observed =
          withNativeWriter(
              table,
              writer -> {
                try {
                  doAnswer(
                          invocation -> {
                            Object messages = invocation.callRealMethod();
                            concurrentIndex.set(
                                commitDv(table, Collections.singletonMap(file.fileName(), dv(2))));
                            return messages;
                          })
                      .when(writer)
                      .prepareCommit();
                } catch (Exception e) {
                  throw new AssertionError(e);
                }
              });
      PaimonPrimaryKeyCompactionInput planned = input(observed, OptimizingType.FULL, 1L);
      PaimonPrimaryKeyCompactionOutput output =
          new PaimonPrimaryKeyCompactionExecutor(planned).execute();
      CommitMessageImpl message = onlyMessage(output);
      assertEquals(
          Collections.singletonList(restoredIndex), message.compactIncrement().deletedIndexFiles());
      assertEquals(
          PaimonPrimaryKeyReadDependency.dvIdentities(Collections.singletonList(restoredIndex)),
          output.getReadDependency().buckets.get(0).deletionVectors);
      assertEquals(planned.getTargetSnapshotId(), output.getReadDependency().snapshotId);

      PaimonPrimaryKeyCompactionTask task = task(planned, output);
      PaimonPrimaryKeyCommitGuard guard =
          new PaimonPrimaryKeyCommitGuard(
              table,
              Collections.singletonList(task),
              planned.getCommitUser(),
              planned.getCommitIdentifier(),
              planned.getTargetSnapshotId());
      guard.prepare(Collections.singletonList(message));

      Snapshot head = table.latestSnapshot().get();
      assertTrue(head.id() > output.getReadDependency().snapshotId);
      assertEquals(Collections.singletonList(file), files(table));
      assertTrue(rows(table).isEmpty());
      PaimonPrimaryKeyCommitGuard.ReadConflict rejection =
          assertThrows(PaimonPrimaryKeyCommitGuard.ReadConflict.class, guard::preflight);
      assertTrue(
          rejection.getMessage().contains("FULL scope changed")
              || rejection.getMessage().contains("Deletion vectors changed"));
      assertTrue(guard.rejected());
      assertThrows(OptimizingCommitException.class, committer(table, planned, output)::commit);
      assertEquals(head.id(), table.latestSnapshot().get().id());
      assertEquals(Collections.singletonList(concurrentIndex.get()), indexes(table, head));
      assertTrue(rows(table).isEmpty());
    }
  }

  @Test
  void levelOnlyUpgradeKeepsTheLiveFileDv(@TempDir Path warehouse) throws Exception {
    try (Catalog catalog = catalog(warehouse)) {
      FileStoreTable table = dvTable(catalog);
      DataFileMeta atLevelTwo = appendAtLevel(table, 1, 2, 2);
      IndexFileMeta oldIndex =
          commitDv(table, Collections.singletonMap(atLevelTwo.fileName(), dv(1)));
      PaimonPrimaryKeyCompactionInput planned = input(table, OptimizingType.FULL, 1L);
      PaimonPrimaryKeyCompactionOutput output =
          new PaimonPrimaryKeyCompactionExecutor(planned).execute();
      CompactIncrement increment = onlyMessage(output).compactIncrement();
      assertEquals(Collections.singletonList(atLevelTwo), increment.compactBefore());
      assertEquals(Collections.singletonList(atLevelTwo.upgrade(3)), increment.compactAfter());
      assertTrue(increment.newIndexFiles().isEmpty());
      assertTrue(increment.deletedIndexFiles().isEmpty());

      committer(table, planned, output).commit();
      assertEquals(
          Collections.singletonList(oldIndex), indexes(table, table.latestSnapshot().get()));
      assertEquals(Collections.singletonList("2|2|2|2"), rows(table));
    }
  }

  @Test
  void multiRunPreservesNativeDvIncrement(@TempDir Path warehouse) throws Exception {
    try (Catalog catalog = catalog(warehouse)) {
      FileStoreTable table = dvTable(catalog);
      DataFileMeta older = appendAtMaxLevel(table, 1, 2);
      IndexFileMeta oldIndex = commitDv(table, Collections.singletonMap(older.fileName(), dv(1)));
      append(table, GenericRow.of(2, 20, 20, 20L), row(3));
      assertEquals(2, files(table).size());
      IndexFileHandler indexHandler = table.store().newIndexFileHandler();
      org.apache.paimon.fs.Path oldPath =
          indexHandler.dvIndex(BinaryRow.EMPTY_ROW, 0).path(oldIndex);
      Set<org.apache.paimon.fs.Path> indexesBefore = indexPaths(table, oldPath);
      AtomicReference<CompactIncrement> nativeIncrement = new AtomicReference<>();
      FileStoreTable observed =
          withNativeWriter(
              table,
              writer -> {
                try {
                  doAnswer(
                          invocation -> {
                            @SuppressWarnings("unchecked")
                            List<CommitMessage> nativeMessages =
                                (List<CommitMessage>) invocation.callRealMethod();
                            assertEquals(1, nativeMessages.size());
                            CompactIncrement increment =
                                ((CommitMessageImpl) nativeMessages.get(0)).compactIncrement();
                            nativeIncrement.set(
                                new CompactIncrement(
                                    increment.compactBefore(),
                                    increment.compactAfter(),
                                    increment.changelogFiles(),
                                    new ArrayList<>(increment.newIndexFiles()),
                                    new ArrayList<>(increment.deletedIndexFiles())));
                            return nativeMessages;
                          })
                      .when(writer)
                      .prepareCommit();
                } catch (Exception e) {
                  throw new AssertionError(e);
                }
              });
      PaimonPrimaryKeyCompactionInput planned = input(observed, OptimizingType.FULL, 1L);
      PaimonPrimaryKeyCompactionOutput output =
          new PaimonPrimaryKeyCompactionExecutor(planned).execute();
      CompactIncrement increment = onlyMessage(output).compactIncrement();
      assertNotNull(nativeIncrement.get());
      assertEquals(2, increment.compactBefore().size());
      assertEquals(1, nativeIncrement.get().newIndexFiles().size());
      assertEquals(
          DELETION_VECTORS_INDEX, nativeIncrement.get().newIndexFiles().get(0).indexType());
      assertEquals(nativeIncrement.get(), increment);
      assertTrue(
          indexesBefore.add(
              indexHandler.dvIndex(BinaryRow.EMPTY_ROW, 0).path(increment.newIndexFiles().get(0))));
      assertEquals(indexesBefore, indexPaths(table, oldPath));

      committer(table, planned, output).commit();
      assertEquals(increment.newIndexFiles(), indexes(table, table.latestSnapshot().get()));
      assertEquals(Arrays.asList("2|20|20|20", "3|3|3|3"), rows(table));
      assertExpiredIndexReclaimed(table, oldIndex);
    }
  }

  private static FileStoreTable dvTable(Catalog catalog) throws Exception {
    return dvTable(catalog, false);
  }

  private static FileStoreTable dvTable(Catalog catalog, boolean bitmap64) throws Exception {
    Map<String, String> options = options(false);
    options.put("deletion-vectors.enabled", "true");
    options.put("deletion-vectors.bitmap64", Boolean.toString(bitmap64));
    options.put("num-levels", "4");
    return table(catalog, "file_rewrite_dv", options);
  }

  private static DataFileMeta appendAtMaxLevel(FileStoreTable table, int first, int second)
      throws Exception {
    return appendAtLevel(table, first, second, 3);
  }

  private static DataFileMeta appendAtLevel(FileStoreTable table, int first, int second, int level)
      throws Exception {
    append(table, row(first), row(second));
    DataFileMeta before = files(table).stream().filter(file -> file.level() == 0).findFirst().get();
    DataFileMeta upgraded = before.upgrade(level);
    // A native level upgrade replaces only the data-file manifest entry.
    commit(
        table,
        DataIncrement.emptyIncrement(),
        new CompactIncrement(
            Collections.singletonList(before),
            Collections.singletonList(upgraded),
            Collections.emptyList()));
    return upgraded;
  }

  private static GenericRow row(int key) {
    return GenericRow.of(key, key, key, (long) key);
  }

  private static DeletionVector dv(int deletedRows) {
    return dv(deletedRows, false);
  }

  private static DeletionVector dv(int deletedRows, boolean bitmap64) {
    DeletionVector vector = bitmap64 ? new Bitmap64DeletionVector() : new BitmapDeletionVector();
    for (int position = 0; position < deletedRows; position++) {
      vector.delete(position);
    }
    return vector;
  }

  private static Map<String, DeletionVector> twoVectors(
      DataFileMeta first, DataFileMeta second, boolean bitmap64) {
    Map<String, DeletionVector> vectors = new LinkedHashMap<>();
    vectors.put(first.fileName(), dv(1, bitmap64));
    vectors.put(second.fileName(), dv(1, bitmap64));
    return vectors;
  }

  private static FileStoreTable withNativeWriter(
      FileStoreTable table, Consumer<TableWriteImpl<?>> configure) {
    FileStoreTable observed = spy(table);
    doAnswer(
            invocation -> {
              FileStoreTable compactTable = spy((FileStoreTable) invocation.callRealMethod());
              BatchWriteBuilder builder = spy(compactTable.newBatchWriteBuilder());
              doAnswer(
                      writeInvocation -> {
                        TableWriteImpl<?> writer =
                            spy((TableWriteImpl<?>) writeInvocation.callRealMethod());
                        configure.accept(writer);
                        return writer;
                      })
                  .when(builder)
                  .newWrite();
              doReturn(builder).when(compactTable).newBatchWriteBuilder();
              return compactTable;
            })
        .when(observed)
        .copyWithoutTimeTravel(any());
    return observed;
  }

  private static void restrictWriteRestore(TableWriteImpl<?> writer, DataFileMeta selected) {
    // Native FULL selects every live file with a DV in a lone max-level run. Narrow the native
    // writer's data selection only so a real Paimon rewrite exercises the partial-output contract.
    // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/mergetree/compact/CompactStrategy.java#L65-L87
    doAnswer(
            invocation -> {
              WriteRestore restore = invocation.getArgument(0);
              writer
                  .getWrite()
                  .withWriteRestore(
                      new WriteRestore() {
                        @Override
                        public long latestCommittedIdentifier(String user) {
                          return restore.latestCommittedIdentifier(user);
                        }

                        @Override
                        public RestoreFiles restoreFiles(
                            BinaryRow partition,
                            int bucket,
                            boolean scanDynamicBucketIndex,
                            boolean scanDeleteVectorsIndex) {
                          RestoreFiles restored =
                              restore.restoreFiles(
                                  partition,
                                  bucket,
                                  scanDynamicBucketIndex,
                                  scanDeleteVectorsIndex);
                          assertTrue(restored.dataFiles().contains(selected));
                          return new RestoreFiles(
                              restored.snapshot(),
                              restored.totalBuckets(),
                              Collections.singletonList(selected),
                              restored.dynamicBucketIndex(),
                              restored.deleteVectorsIndex());
                        }
                      });
              return writer;
            })
        .when(writer)
        .withWriteRestore(any());
  }

  private static IndexFileMeta commitDv(FileStoreTable table, Map<String, DeletionVector> vectors)
      throws Exception {
    IndexFileMeta dvIndex =
        table
            .store()
            .newIndexFileHandler()
            .dvIndex(BinaryRow.EMPTY_ROW, 0)
            .writeSingleFile(vectors);
    commit(
        table,
        DataIncrement.indexIncrement(Collections.singletonList(dvIndex)),
        CompactIncrement.emptyIncrement());
    return dvIndex;
  }

  private static void commit(FileStoreTable table, DataIncrement data, CompactIncrement compact)
      throws Exception {
    try (BatchTableCommit commit = table.newBatchWriteBuilder().newCommit()) {
      commit.commit(
          Collections.singletonList(
              new CommitMessageImpl(BinaryRow.EMPTY_ROW, 0, 1, data, compact)));
    }
  }

  private static List<IndexFileMeta> indexes(FileStoreTable table, Snapshot snapshot) {
    return table
        .store()
        .newIndexFileHandler()
        .scan(snapshot, DELETION_VECTORS_INDEX, BinaryRow.EMPTY_ROW, 0);
  }

  private static Set<org.apache.paimon.fs.Path> indexPaths(
      FileStoreTable table, org.apache.paimon.fs.Path oldIndex) throws IOException {
    return Arrays.stream(table.fileIO().listStatus(oldIndex.getParent()))
        .map(FileStatus::getPath)
        .collect(Collectors.toSet());
  }

  private static CommitMessageImpl onlyMessage(PaimonPrimaryKeyCompactionOutput output)
      throws Exception {
    List<CommitMessageImpl> messages =
        TestPaimonPrimaryKeyReadDependencies.decode(output.getCommitMessageBytesList());
    assertEquals(1, messages.size());
    return messages.get(0);
  }

  private static PaimonPrimaryKeyTableCommit committer(
      FileStoreTable table,
      PaimonPrimaryKeyCompactionInput planned,
      PaimonPrimaryKeyCompactionOutput output) {
    return new PaimonPrimaryKeyTableCommit(table, Collections.singletonList(task(planned, output)));
  }

  private static PaimonPrimaryKeyCompactionTask task(
      PaimonPrimaryKeyCompactionInput planned, PaimonPrimaryKeyCompactionOutput output) {
    PaimonPrimaryKeyCompactionTask task =
        new PaimonPrimaryKeyCompactionTask(1L, "bucket", planned, Collections.emptyMap());
    task.setOutputBytes(SerializationUtil.simpleSerialize(output).array());
    return task;
  }

  private static void assertExpiredIndexReclaimed(FileStoreTable table, IndexFileMeta oldIndex) {
    IndexFileHandler handler = table.store().newIndexFileHandler();
    IndexManifestEntry entry =
        new IndexManifestEntry(FileKind.ADD, BinaryRow.EMPTY_ROW, 0, oldIndex);
    assertTrue(handler.existsIndexFile(entry), "retained snapshots still reference the old index");
    // Expiration preserves indexes from the retained snapshot and drops older unreferenced files.
    // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/operation/FileDeletionBase.java#L290-L309
    assertTrue(
        table
                .newExpireSnapshots()
                .config(
                    ExpireConfig.builder()
                        .snapshotRetainMax(1)
                        .snapshotRetainMin(1)
                        .snapshotTimeRetain(Duration.ZERO)
                        .build())
                .expire()
            > 0);
    assertFalse(handler.existsIndexFile(entry), "expired snapshots release the obsolete DV index");
  }
}
