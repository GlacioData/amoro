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

import static org.apache.paimon.deletionvectors.DeletionVectorsIndexFile.DELETION_VECTORS_INDEX;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import org.apache.amoro.config.OptimizingConfig;
import org.apache.amoro.formats.paimon.PaimonCatalogFactory;
import org.apache.amoro.formats.paimon.PaimonTable;
import org.apache.amoro.formats.paimon.optimizing.PaimonOptimizingEligibility;
import org.apache.amoro.formats.paimon.optimizing.plan.PaimonPrimaryKeyOptimizingPlanner;
import org.apache.amoro.optimizing.OptimizingExecutor;
import org.apache.amoro.optimizing.OptimizingPlanResult;
import org.apache.amoro.optimizing.OptimizingType;
import org.apache.amoro.table.TableIdentifier;
import org.apache.amoro.utils.SerializationUtil;
import org.apache.hadoop.conf.Configuration;
import org.apache.paimon.CoreOptions;
import org.apache.paimon.FileStore;
import org.apache.paimon.Snapshot;
import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.fs.FileIO;
import org.apache.paimon.index.IndexFileHandler;
import org.apache.paimon.index.IndexFileMeta;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.manifest.ManifestEntry;
import org.apache.paimon.operation.FileStoreScan;
import org.apache.paimon.operation.RestoreFiles;
import org.apache.paimon.operation.WriteRestore;
import org.apache.paimon.options.CatalogOptions;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.SchemaChange;
import org.apache.paimon.table.BucketMode;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.Table;
import org.apache.paimon.table.sink.BatchTableCommit;
import org.apache.paimon.table.sink.BatchTableWrite;
import org.apache.paimon.table.sink.BatchWriteBuilder;
import org.apache.paimon.table.sink.CommitMessage;
import org.apache.paimon.table.sink.InnerTableWrite;
import org.apache.paimon.table.source.ReadBuilder;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowKind;
import org.apache.paimon.utils.SerializationUtils;
import org.apache.paimon.utils.SnapshotManager;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.ArgumentCaptor;

import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;

@DisplayName("PaimonPrimaryKeyCompactionExecutor")
class TestPaimonPrimaryKeyCompactionExecutor {

  @Test
  @DisplayName("Factory creates a primary-key compaction executor")
  void factoryCreatesExecutor() {
    PaimonPrimaryKeyCompactionExecutorFactory factory =
        new PaimonPrimaryKeyCompactionExecutorFactory();
    factory.initialize(new HashMap<>());

    OptimizingExecutor<PaimonPrimaryKeyCompactionOutput> executor =
        factory.createExecutor(new PaimonPrimaryKeyCompactionInput());

    assertNotNull(executor);
    assertTrue(executor instanceof PaimonPrimaryKeyCompactionExecutor);
  }

  @Test
  @DisplayName("execute rejects missing required input")
  void executorRejectsMissingInput() {
    IllegalStateException nullInput =
        assertThrows(
            IllegalStateException.class,
            () -> new PaimonPrimaryKeyCompactionExecutor(null).execute());
    assertTrue(nullInput.getMessage().contains("missing required fields"));

    IllegalStateException emptyInput =
        assertThrows(
            IllegalStateException.class,
            () ->
                new PaimonPrimaryKeyCompactionExecutor(new PaimonPrimaryKeyCompactionInput())
                    .execute());
    assertTrue(emptyInput.getMessage().contains("missing required fields"));
  }

  @Test
  @DisplayName("execute rejects missing commit identity")
  void executorRejectsMissingCommitIdentity(@TempDir Path warehouse) throws Exception {
    Catalog catalog = fsCatalog(warehouse);
    Identifier id = createPrimaryKeyTable(catalog, "t_bad_identity", primaryKeyOptions());
    writeCommits(catalog.getTable(id), 2);
    PaimonPrimaryKeyCompactionInput valid = planMinorTasks(catalog, id).get(0).getInput();

    PaimonPrimaryKeyCompactionInput missingUser =
        copyInput(valid, valid.getUnits(), "", valid.getCommitIdentifier());
    IllegalStateException missingUserEx =
        assertThrows(
            IllegalStateException.class,
            () -> new PaimonPrimaryKeyCompactionExecutor(missingUser).execute());
    assertTrue(missingUserEx.getMessage().contains("missing commitUser"));

    PaimonPrimaryKeyCompactionInput invalidIdentifier =
        copyInput(valid, valid.getUnits(), valid.getCommitUser(), 0L);
    IllegalStateException invalidIdentifierEx =
        assertThrows(
            IllegalStateException.class,
            () -> new PaimonPrimaryKeyCompactionExecutor(invalidIdentifier).execute());
    assertTrue(invalidIdentifierEx.getMessage().contains("invalid commitIdentifier"));
  }

  @Test
  @DisplayName("execute rejects inconsistent optimizing type and compaction mode")
  void executorRejectsInconsistentOptimizingMode(@TempDir Path warehouse) throws Exception {
    Catalog catalog = fsCatalog(warehouse);
    Identifier id = createPrimaryKeyTable(catalog, "t_bad_mode", primaryKeyOptions());
    writeCommits(catalog.getTable(id), 2);
    PaimonPrimaryKeyCompactionInput valid = planMinorTasks(catalog, id).get(0).getInput();

    PaimonPrimaryKeyCompactionInput minorFull =
        copyInput(
            valid,
            valid.getUnits(),
            OptimizingType.MINOR,
            true,
            valid.getCommitUser(),
            valid.getCommitIdentifier());
    IllegalStateException minorFullEx =
        assertThrows(
            IllegalStateException.class,
            () -> new PaimonPrimaryKeyCompactionExecutor(minorFull).execute());
    assertTrue(minorFullEx.getMessage().contains("requires fullCompaction=false"));

    PaimonPrimaryKeyCompactionInput majorFull =
        copyInput(
            valid,
            valid.getUnits(),
            OptimizingType.MAJOR,
            true,
            valid.getCommitUser(),
            valid.getCommitIdentifier());
    IllegalStateException majorFullEx =
        assertThrows(
            IllegalStateException.class,
            () -> new PaimonPrimaryKeyCompactionExecutor(majorFull).execute());
    assertTrue(majorFullEx.getMessage().contains("requires fullCompaction=false"));

    PaimonPrimaryKeyCompactionInput fullNonFull =
        copyInput(
            valid,
            valid.getUnits(),
            OptimizingType.FULL,
            false,
            valid.getCommitUser(),
            valid.getCommitIdentifier());
    IllegalStateException fullNonFullEx =
        assertThrows(
            IllegalStateException.class,
            () -> new PaimonPrimaryKeyCompactionExecutor(fullNonFull).execute());
    assertTrue(fullNonFullEx.getMessage().contains("requires fullCompaction=true"));
  }

  @Test
  @DisplayName("executor forwards exact native fullCompaction flag")
  void executorForwardsExactNativeFullCompactionFlag() throws Exception {
    assertNativeFullCompactionFlag(OptimizingType.MINOR, false);
    assertNativeFullCompactionFlag(OptimizingType.MAJOR, false);
    assertNativeFullCompactionFlag(OptimizingType.FULL, true);
  }

  @Test
  void executorUsesConfiguredWriterReturnedByIoManagerSetup() throws Exception {
    InnerTableWrite raw = mock(InnerTableWrite.class);
    InnerTableWrite configured = mock(InnerTableWrite.class);
    PaimonPrimaryKeyCompactionInput input = nativeInput(OptimizingType.MINOR, false, raw);
    when(raw.withIOManager(any())).thenReturn(configured);
    when(configured.prepareCommit()).thenReturn(Collections.emptyList());

    new PaimonPrimaryKeyCompactionExecutor(input).execute();

    verify(configured).withWriteRestore(any(WriteRestore.class));
    verify(configured).compact(any(BinaryRow.class), eq(0), eq(false));
    verify(configured).prepareCommit();
    verify(configured).close();
    verify(raw, never()).withWriteRestore(any(WriteRestore.class));
    verify(raw, never()).compact(any(BinaryRow.class), eq(0), eq(false));
    verify(raw, never()).prepareCommit();
    verify(raw, never()).close();
  }

  @Test
  void failedIoManagerSetupClosesTheRawWriter() throws Exception {
    InnerTableWrite raw = mock(InnerTableWrite.class);
    PaimonPrimaryKeyCompactionInput input = nativeInput(OptimizingType.MINOR, false, raw);
    IllegalStateException setupFailure = new IllegalStateException("IOManager setup failed");
    IllegalStateException closeFailure = new IllegalStateException("Writer close failed");
    when(raw.withIOManager(any())).thenThrow(setupFailure);
    doThrow(closeFailure).when(raw).close();

    IllegalStateException failure =
        assertThrows(
            IllegalStateException.class,
            () -> new PaimonPrimaryKeyCompactionExecutor(input).execute());

    assertSame(setupFailure, failure.getCause());
    assertEquals(1, setupFailure.getSuppressed().length);
    assertSame(closeFailure, setupFailure.getSuppressed()[0]);
    verify(raw).close();
    verify(raw, never()).prepareCommit();
  }

  @Test
  void cancellingDelegatedWriterWaitsForNativeCompactionBeforeClosing() throws Exception {
    InnerTableWrite write = mock(InnerTableWrite.class);
    PaimonPrimaryKeyCompactionInput input = nativeInput(OptimizingType.MINOR, false, write);
    CountDownLatch compactStarted = new CountDownLatch(1);
    CountDownLatch allowCompactReturn = new CountDownLatch(1);
    CountDownLatch preparing = new CountDownLatch(1);
    CountDownLatch nativeCompactionDone = new CountDownLatch(1);
    CountDownLatch writerClosed = new CountDownLatch(1);
    doAnswer(
            invocation -> {
              compactStarted.countDown();
              assertTrue(allowCompactReturn.await(10, TimeUnit.SECONDS));
              return null;
            })
        .when(write)
        .compact(any(BinaryRow.class), eq(0), eq(false));
    when(write.prepareCommit())
        .thenAnswer(
            invocation -> {
              preparing.countDown();
              assertTrue(nativeCompactionDone.await(10, TimeUnit.SECONDS));
              return Collections.emptyList();
            });
    doAnswer(
            invocation -> {
              writerClosed.countDown();
              return null;
            })
        .when(write)
        .close();

    PaimonPrimaryKeyCompactionExecutor executor = new PaimonPrimaryKeyCompactionExecutor(input);
    FutureTask<PaimonPrimaryKeyCompactionOutput> caller = new FutureTask<>(executor::execute);
    Thread callerThread = new Thread(caller);
    callerThread.start();
    try {
      assertTrue(compactStarted.await(5, TimeUnit.SECONDS));
      executor.close();
      ExecutionException failure =
          assertThrows(ExecutionException.class, () -> caller.get(2, TimeUnit.SECONDS));
      assertTrue(failure.getCause() instanceof IllegalStateException);
      assertEquals(1L, writerClosed.getCount());

      // Cancellation landed before prepareCommit. The writer still has to synchronize the
      // compaction submitted by compact(), so neither it nor its IOManager can close yet.
      allowCompactReturn.countDown();
      assertTrue(preparing.await(5, TimeUnit.SECONDS));
      assertEquals(1L, writerClosed.getCount());
      nativeCompactionDone.countDown();
      assertTrue(writerClosed.await(5, TimeUnit.SECONDS));
    } finally {
      allowCompactReturn.countDown();
      nativeCompactionDone.countDown();
      callerThread.join(5_000L);
    }
  }

  @Test
  @DisplayName("executor restores files from the latest reachable snapshot without listing")
  @SuppressWarnings("unchecked")
  void executorRestoresFilesFromLatestReachableSnapshot() throws Exception {
    long targetSnapshotId = 10L;
    long restoreSnapshotId = 12L;
    FileStoreTable table = mock(FileStoreTable.class);
    when(table.primaryKeys()).thenReturn(Collections.singletonList("id"));
    when(table.bucketMode()).thenReturn(BucketMode.HASH_DYNAMIC);
    when(table.options()).thenReturn(Collections.singletonMap("deletion-vectors.enabled", "true"));
    when(table.location()).thenReturn(new org.apache.paimon.fs.Path("file:/tmp/table"));
    FileStoreTable compactTable = mock(FileStoreTable.class);
    when(table.copy(anyMap())).thenReturn(compactTable);
    when(table.copyWithoutTimeTravel(anyMap())).thenReturn(compactTable);
    when(compactTable.options()).thenReturn(Collections.emptyMap());
    SnapshotManager snapshotManager = mock(SnapshotManager.class);
    Snapshot restoreSnapshot = mock(Snapshot.class);
    when(restoreSnapshot.id()).thenReturn(restoreSnapshotId);
    when(table.snapshotManager()).thenReturn(snapshotManager);
    when(table.schema())
        .thenReturn(org.mockito.Mockito.mock(org.apache.paimon.schema.TableSchema.class));
    FileIO fileIO = mock(FileIO.class);
    when(snapshotManager.fileIO()).thenReturn(fileIO);
    when(snapshotManager.snapshotDirectory())
        .thenReturn(new org.apache.paimon.fs.Path("file:/tmp/snapshot"));
    when(fileIO.readOverwrittenFileUtf8(any(org.apache.paimon.fs.Path.class)))
        .thenReturn(Optional.empty());
    when(snapshotManager.snapshotExists(11L)).thenReturn(true);
    when(snapshotManager.snapshotExists(12L)).thenReturn(true);
    when(snapshotManager.snapshotExists(13L)).thenReturn(false);
    when(snapshotManager.snapshot(restoreSnapshotId)).thenReturn(restoreSnapshot);
    FileStore<?> store = mock(FileStore.class);
    FileStoreScan scan = mock(FileStoreScan.class);
    IndexFileHandler indexFileHandler = mock(IndexFileHandler.class);
    ManifestEntry entry = mock(ManifestEntry.class);
    DataFileMeta dataFile = mock(DataFileMeta.class);
    when(dataFile.fileName()).thenReturn("data-0");
    when(dataFile.externalPath()).thenReturn(Optional.empty());
    IndexFileMeta dynamicBucketIndex = mock(IndexFileMeta.class);
    IndexFileMeta deletionVectorIndex = mock(IndexFileMeta.class);
    when(deletionVectorIndex.indexType()).thenReturn(DELETION_VECTORS_INDEX);
    when(deletionVectorIndex.fileName()).thenReturn("index-0");
    when(table.store()).thenReturn((FileStore) store);
    when(store.newScan()).thenReturn(scan);
    when(store.newIndexFileHandler()).thenReturn(indexFileHandler);
    when(scan.withSnapshot(restoreSnapshot)).thenReturn(scan);
    when(scan.withPartitionBucket(any(BinaryRow.class), eq(0))).thenReturn(scan);
    when(scan.readFileIterator()).thenReturn(Collections.singletonList(entry).iterator());
    when(entry.partition()).thenReturn(BinaryRow.EMPTY_ROW);
    when(entry.bucket()).thenReturn(0);
    when(entry.totalBuckets()).thenReturn(1);
    when(entry.file()).thenReturn(dataFile);
    when(indexFileHandler.scan(
            restoreSnapshot, DELETION_VECTORS_INDEX, Collections.singleton(BinaryRow.EMPTY_ROW)))
        .thenReturn(
            Collections.singletonMap(
                org.apache.paimon.utils.Pair.of(BinaryRow.EMPTY_ROW, 0),
                Collections.singletonList(deletionVectorIndex)));
    BatchWriteBuilder writeBuilder = mock(BatchWriteBuilder.class);
    InnerTableWrite write = mock(InnerTableWrite.class);
    when(compactTable.newBatchWriteBuilder()).thenReturn(writeBuilder);
    when(writeBuilder.newWrite()).thenReturn(write);
    when(write.withIOManager(any())).thenReturn(write);
    when(write.prepareCommit()).thenReturn(Collections.emptyList());
    PaimonPrimaryKeyCompactionInput input =
        new PaimonPrimaryKeyCompactionInput(
            wrap(table, "t_latest_reachable_snapshot_restore"),
            Collections.singletonList(
                new PaimonBucketCompactionUnit(
                    SerializationUtils.serializeBinaryRow(BinaryRow.EMPTY_ROW), 0, 1L, 1L, 1L, 1L)),
            OptimizingType.MINOR,
            false,
            targetSnapshotId,
            "user",
            1L);

    PaimonPrimaryKeyCompactionOutput output =
        new PaimonPrimaryKeyCompactionExecutor(input).execute();
    assertNotNull(output.getReadDependency());
    assertEquals(restoreSnapshotId, output.getReadDependency().snapshotId);

    ArgumentCaptor<WriteRestore> restoreCaptor = ArgumentCaptor.forClass(WriteRestore.class);
    verify(write).withWriteRestore(restoreCaptor.capture());
    assertEquals(Long.MIN_VALUE, restoreCaptor.getValue().latestCommittedIdentifier("user"));
    RestoreFiles restored =
        restoreCaptor.getValue().restoreFiles(BinaryRow.EMPTY_ROW, 0, true, true);
    verify(snapshotManager).snapshot(restoreSnapshotId);
    verify(snapshotManager, never()).snapshot(targetSnapshotId);
    verify(snapshotManager, never()).latestSnapshotFromFileSystem();
    assertSame(restoreSnapshot, restored.snapshot());
    assertEquals(1, restored.totalBuckets());
    assertEquals(Collections.singletonList(dataFile), restored.dataFiles());
    org.junit.jupiter.api.Assertions.assertNull(restored.dynamicBucketIndex());
    verify(indexFileHandler, never())
        .scanHashIndex(any(), any(BinaryRow.class), org.mockito.ArgumentMatchers.anyInt());
    assertEquals(Collections.singletonList(deletionVectorIndex), restored.deleteVectorsIndex());
  }

  @Test
  @DisplayName(
      "compacts historical HASH_FIXED partitions after ALTER TABLE SET ('bucket' = N) scale-up and scale-down")
  void compactsHistoricalPartitionsAfterBucketCountScaleUpAndScaleDown(@TempDir Path warehouse)
      throws Exception {
    try (Catalog catalog = fsCatalog(warehouse)) {
      catalog.createDatabase("db1", true);
      Identifier id = Identifier.create("db1", "t_pk_bucket_rescale");
      catalog.createTable(
          id,
          Schema.newBuilder()
              .column("pt", DataTypes.STRING())
              .column("id", DataTypes.INT())
              .column("name", DataTypes.STRING())
              .partitionKeys("pt")
              .primaryKey("pt", "id")
              .option(CoreOptions.WRITE_ONLY.key(), "true")
              .option(PaimonOptimizingEligibility.SELF_OPTIMIZING_ENABLED, "true")
              .option("deletion-vectors.enabled", "true")
              .option("bucket", "8")
              .option("num-sorted-run.compaction-trigger", "2")
              .build(),
          true);

      // Write 2 commits into historical partition pt=2026-11-26 while bucket=8.
      Table tableAt8 = catalog.getTable(id);
      for (int batch = 0; batch < 2; batch++) {
        BatchWriteBuilder wb = tableAt8.newBatchWriteBuilder();
        try (BatchTableWrite write = wb.newWrite();
            BatchTableCommit commit = wb.newCommit()) {
          for (int row = 0; row < 24; row++) {
            write.write(
                GenericRow.of(
                    BinaryString.fromString("2026-11-26"),
                    row,
                    BinaryString.fromString("v8-" + batch + "-" + row)));
          }
          commit.commit(write.prepareCommit());
        }
      }

      // Scale table bucket count UP to 16; historical partition pt=2026-11-26 keeps totalBuckets=8.
      catalog.alterTable(
          id, Collections.singletonList(SchemaChange.setOption("bucket", "16")), false);
      FileStoreTable tableAt16 = (FileStoreTable) catalog.getTable(id);
      OptimizingPlanResult<PaimonPrimaryKeyCompactionTask> scaleUpPlan =
          planner(catalog, id, Collections.emptyMap(), defaultConfig()).plan();
      assertFalse(scaleUpPlan.getTasks().isEmpty());
      for (PaimonPrimaryKeyCompactionTask task : scaleUpPlan.getTasks()) {
        PaimonPrimaryKeyCompactionOutput output =
            new PaimonPrimaryKeyCompactionExecutor(task.getInput()).execute();
        List<CommitMessage> messages =
            org.apache.paimon.table.sink.CommitMessageSerializer.deserializeAll(
                output.getCommitMessageBytesList());
        assertFalse(messages.isEmpty());
        for (CommitMessage msg : messages) {
          assertEquals(
              Integer.valueOf(8),
              ((org.apache.paimon.table.sink.CommitMessageImpl) msg).totalBuckets(),
              "Compaction commit message must preserve historical partition totalBuckets=8");
        }
        ByteBuffer buffer = SerializationUtil.simpleSerialize(output);
        byte[] bytes = new byte[buffer.remaining()];
        buffer.get(bytes);
        task.setOutputBytes(bytes);
      }
      new PaimonPrimaryKeyTableCommit(
              wrap(tableAt16, id.getObjectName()), tableAt16, scaleUpPlan.getTasks())
          .commit();

      // Write 2 commits into partition pt=2026-11-27 while bucket=16, then scale bucket DOWN to 4.
      for (int batch = 0; batch < 2; batch++) {
        BatchWriteBuilder wb = tableAt16.newBatchWriteBuilder();
        try (BatchTableWrite write = wb.newWrite();
            BatchTableCommit commit = wb.newCommit()) {
          for (int row = 0; row < 24; row++) {
            write.write(
                GenericRow.of(
                    BinaryString.fromString("2026-11-27"),
                    row,
                    BinaryString.fromString("v16-" + batch + "-" + row)));
          }
          commit.commit(write.prepareCommit());
        }
      }
      catalog.alterTable(
          id, Collections.singletonList(SchemaChange.setOption("bucket", "4")), false);
      FileStoreTable tableAt4 = (FileStoreTable) catalog.getTable(id);
      OptimizingPlanResult<PaimonPrimaryKeyCompactionTask> scaleDownPlan =
          planner(catalog, id, Collections.emptyMap(), defaultConfig()).plan();
      assertFalse(scaleDownPlan.getTasks().isEmpty());
      for (PaimonPrimaryKeyCompactionTask task : scaleDownPlan.getTasks()) {
        PaimonPrimaryKeyCompactionOutput output =
            new PaimonPrimaryKeyCompactionExecutor(task.getInput()).execute();
        List<CommitMessage> messages =
            org.apache.paimon.table.sink.CommitMessageSerializer.deserializeAll(
                output.getCommitMessageBytesList());
        assertFalse(messages.isEmpty());
        for (CommitMessage msg : messages) {
          assertEquals(
              Integer.valueOf(16),
              ((org.apache.paimon.table.sink.CommitMessageImpl) msg).totalBuckets(),
              "Compaction commit message must preserve historical partition totalBuckets=16");
        }
        ByteBuffer buffer = SerializationUtil.simpleSerialize(output);
        byte[] bytes = new byte[buffer.remaining()];
        buffer.get(bytes);
        task.setOutputBytes(bytes);
      }
      new PaimonPrimaryKeyTableCommit(
              wrap(tableAt4, id.getObjectName()), tableAt4, scaleDownPlan.getTasks())
          .commit();

      // Verify all 48 updated primary-key rows across both historical partitions read back intact.
      FileStoreTable finalTable = (FileStoreTable) catalog.getTable(id);
      ReadBuilder rb = finalTable.newReadBuilder();
      Map<String, String> rowsByKey = new HashMap<>();
      try (RecordReader<org.apache.paimon.data.InternalRow> reader =
          rb.newRead().createReader(rb.newScan().plan())) {
        reader.forEachRemaining(
            row ->
                rowsByKey.put(row.getString(0) + "#" + row.getInt(1), row.getString(2).toString()));
      }
      assertEquals(48, rowsByKey.size());
      for (int row = 0; row < 24; row++) {
        assertEquals("v8-1-" + row, rowsByKey.get("2026-11-26#" + row));
        assertEquals("v16-1-" + row, rowsByKey.get("2026-11-27#" + row));
      }
    }
  }

  @Test
  @DisplayName("execute rejects append-only table")
  void executorRejectsAppendOnlyTable(@TempDir Path warehouse) throws Exception {
    Catalog catalog = fsCatalog(warehouse);
    Identifier id = createNonPrimaryKeyHashTable(catalog, "t_non_primary_key_hash");
    PaimonPrimaryKeyCompactionInput input =
        new PaimonPrimaryKeyCompactionInput(
            wrap(catalog.getTable(id), id.getObjectName()),
            Collections.singletonList(
                new PaimonBucketCompactionUnit(new byte[] {0}, 0, 1L, 1L, 1L, 1L)),
            OptimizingType.MINOR,
            false,
            1L,
            "user",
            1L);

    IllegalStateException ex =
        assertThrows(
            IllegalStateException.class,
            () -> new PaimonPrimaryKeyCompactionExecutor(input).execute());

    assertTrue(ex.getMessage().contains("requires non-append FileStoreTable"), ex::getMessage);
  }

  @Test
  @DisplayName("execute rejects primary-key non-hash bucket mode")
  void executorRejectsPrimaryKeyNonHashBucketMode(@TempDir Path warehouse) throws Exception {
    Catalog catalog = fsCatalog(warehouse);
    Identifier id = createPostponePrimaryKeyTable(catalog, "t_postpone_primary_key");
    PaimonPrimaryKeyCompactionInput input =
        new PaimonPrimaryKeyCompactionInput(
            wrap(catalog.getTable(id), id.getObjectName()),
            Collections.singletonList(
                new PaimonBucketCompactionUnit(new byte[] {0}, -2, 1L, 1L, 1L, 1L)),
            OptimizingType.MINOR,
            false,
            1L,
            "user",
            1L);

    IllegalStateException ex =
        assertThrows(
            IllegalStateException.class,
            () -> new PaimonPrimaryKeyCompactionExecutor(input).execute());

    assertTrue(ex.getMessage().contains("primary-key HASH_FIXED/HASH_DYNAMIC"), ex::getMessage);
    assertTrue(ex.getMessage().contains("POSTPONE_MODE"), ex::getMessage);
  }

  @Test
  @DisplayName("execute rejects PK clustering override before creating a writer")
  void executorRejectsPkClusteringOverrideBeforeCreatingWriter(@TempDir Path warehouse)
      throws Exception {
    Catalog catalog = fsCatalog(warehouse);
    Map<String, String> options = primaryKeyOptions();
    options.put("deletion-vectors.enabled", "true");
    options.put("clustering.columns", "name");
    options.put("pk-clustering-override", "true");
    Identifier id = createPrimaryKeyTable(catalog, "t_clustering_override", options);
    FileStoreTable table = spy((FileStoreTable) catalog.getTable(id));
    PaimonPrimaryKeyCompactionInput input =
        new PaimonPrimaryKeyCompactionInput(
            wrap(table, id.getObjectName()),
            Collections.singletonList(
                new PaimonBucketCompactionUnit(new byte[] {0}, 0, 1L, 1L, 1L, 1L)),
            OptimizingType.MINOR,
            false,
            1L,
            "user",
            1L);

    IllegalStateException ex =
        assertThrows(
            IllegalStateException.class,
            () -> new PaimonPrimaryKeyCompactionExecutor(input).execute());

    assertTrue(ex.getMessage().contains("pk-clustering-override"), ex::getMessage);
    verify(table, never()).copy(anyMap());
  }

  @Test
  @DisplayName("MINOR executor continues after a newer snapshot without committing it")
  void minorExecutorContinuesAfterNewerSnapshot(@TempDir Path warehouse) throws Exception {
    Catalog catalog = fsCatalog(warehouse);
    Identifier id = createPrimaryKeyTable(catalog, "t_minor_execute", primaryKeyOptions());
    writeCommits(catalog.getTable(id), 2);
    List<PaimonPrimaryKeyCompactionTask> tasks = planMinorTasks(catalog, id);
    assertFalse(tasks.isEmpty());
    PaimonPrimaryKeyCompactionTask task = tasks.get(0);
    assertEquals(task.getInput().getTargetSnapshotId(), latestSnapshotId(catalog, id));
    writeCommits(catalog.getTable(id), 1);
    long concurrentSnapshotId = latestSnapshotId(catalog, id);
    assertTrue(concurrentSnapshotId > task.getInput().getTargetSnapshotId());

    PaimonPrimaryKeyCompactionOutput output =
        new PaimonPrimaryKeyCompactionExecutor(task.getInput()).execute();

    assertFalse(output.getCommitMessageBytesList().isEmpty());
    assertEquals(task.getInput().getUnits().size(), output.getCompactedBucketCount());
    // Actual execution includes the newly added file instead of using the planned bucket total.
    assertEquals(2, sumFiles(task.getInput().getUnits()));
    assertEquals(3, output.getCompactedFileCount());
    assertEquals(3, output.getCompactedRecordCount());
    assertTrue(output.getProducedRecordCount() > 0);
    assertTrue(output.getProducedFileCount() > 0);
    assertTrue(output.getProducedFileSize() > 0);
    assertEquals(concurrentSnapshotId, latestSnapshotId(catalog, id));
  }

  @Test
  @DisplayName("MAJOR executor continues after a newer snapshot with normal compaction")
  void majorExecutorContinuesAfterNewerSnapshot(@TempDir Path warehouse) throws Exception {
    Catalog catalog = fsCatalog(warehouse);
    Map<String, String> options = primaryKeyOptions();
    options.put("num-sorted-run.compaction-trigger", "99");
    Identifier id = createPrimaryKeyTable(catalog, "t_major_execute", options);
    writeCommits(catalog.getTable(id), 3);
    List<PaimonPrimaryKeyCompactionTask> tasks = planMajorTasks(catalog, id);
    assertFalse(tasks.isEmpty());
    PaimonPrimaryKeyCompactionTask task = tasks.get(0);
    assertFalse(task.getInput().isFullCompaction());
    assertEquals(task.getInput().getTargetSnapshotId(), latestSnapshotId(catalog, id));
    writeCommits(catalog.getTable(id), 1);
    long concurrentSnapshotId = latestSnapshotId(catalog, id);
    assertTrue(concurrentSnapshotId > task.getInput().getTargetSnapshotId());

    PaimonPrimaryKeyCompactionOutput output =
        new PaimonPrimaryKeyCompactionExecutor(task.getInput()).execute();

    assertFalse(output.getCommitMessageBytesList().isEmpty());
    assertEquals(task.getInput().getUnits().size(), output.getCompactedBucketCount());
    assertTrue(output.getCompactedFileCount() >= output.getProducedFileCount());
    assertTrue(output.getCompactedFileSize() > 0);
    assertTrue(output.getProducedFileSize() > 0);
    assertEquals(concurrentSnapshotId, latestSnapshotId(catalog, id));
  }

  @Test
  @DisplayName("MAJOR executor compacts write-only table by forcing write-only false")
  void majorExecutorCompactsWriteOnlyTable(@TempDir Path warehouse) throws Exception {
    Catalog catalog = fsCatalog(warehouse);
    Map<String, String> options = primaryKeyOptions();
    options.put("write-only", "true");
    options.put("num-sorted-run.compaction-trigger", "99");
    Identifier id = createPrimaryKeyTable(catalog, "t_write_only_major_execute", options);
    writeCommits(catalog.getTable(id), 3);
    List<PaimonPrimaryKeyCompactionTask> tasks = planMajorTasks(catalog, id);
    assertFalse(tasks.isEmpty());

    PaimonPrimaryKeyCompactionOutput output =
        new PaimonPrimaryKeyCompactionExecutor(tasks.get(0).getInput()).execute();

    assertFalse(output.getCommitMessageBytesList().isEmpty());
    assertTrue(output.getProducedFileCount() > 0);
  }

  @Test
  void fullMetricsIncludePhysicalDeleteRows(@TempDir Path warehouse) throws Exception {
    verifyFullDeleteMetrics(warehouse, false);
  }

  @Test
  void fullMetricsWithDeletionVectors(@TempDir Path warehouse) throws Exception {
    verifyFullDeleteMetrics(warehouse, true);
  }

  private void verifyFullDeleteMetrics(Path warehouse, boolean deletionVectors) throws Exception {
    try (Catalog catalog = fsCatalog(warehouse)) {
      Map<String, String> options = primaryKeyOptions();
      options.put("deletion-vectors.enabled", Boolean.toString(deletionVectors));
      Identifier id = createPrimaryKeyTable(catalog, "t_full_delete_metrics", options);
      writeCommits(catalog.getTable(id), 2);
      BatchWriteBuilder builder = catalog.getTable(id).newBatchWriteBuilder();
      try (BatchTableWrite write = builder.newWrite();
          BatchTableCommit commit = builder.newCommit()) {
        GenericRow deletion = GenericRow.of(0, BinaryString.fromString("name-0"));
        deletion.setRowKind(RowKind.DELETE);
        write.write(deletion);
        commit.commit(write.prepareCommit());
      }
      PaimonPrimaryKeyCompactionInput planned = planMinorTasks(catalog, id).get(0).getInput();
      PaimonPrimaryKeyCompactionInput full =
          new PaimonPrimaryKeyCompactionInput(
              planned.getTable(),
              planned.getUnits(),
              OptimizingType.FULL,
              true,
              planned.getTargetSnapshotId(),
              planned.getCommitUser(),
              planned.getCommitIdentifier());
      PaimonPrimaryKeyCompactionOutput output =
          new PaimonPrimaryKeyCompactionExecutor(full).execute();
      assertEquals(3, output.getCompactedFileCount());
      assertEquals(3, output.getCompactedRecordCount());
      assertEquals(1, output.getProducedRecordCount());
    }
  }

  @Test
  @DisplayName(
      "executor factory routes lookup compaction local spill directories to TaskProperties.DISK_STORAGE_PATH and cleans up channel dirs")
  void executorFactoryUsesConfiguredDiskStoragePathForLookupCompaction(@TempDir Path tempRoot)
      throws Exception {
    Path warehouse = tempRoot.resolve("warehouse");
    Path spillDir1 = tempRoot.resolve("spill-disk-1");
    Path spillDir2 = tempRoot.resolve("spill-disk-2");
    try (Catalog catalog = fsCatalog(warehouse)) {
      Map<String, String> options = primaryKeyOptions();
      options.put("deletion-vectors.enabled", "true");
      options.put("num-sorted-run.compaction-trigger", "99");
      Identifier id = createPrimaryKeyTable(catalog, "t_lookup_spill_dirs", options);

      // Commit #1 and FULL-compact to maxLevel so subsequent minor/major lookup compaction must
      // build local LookupLevels SST files through IOManager#createChannel.
      writeCommits(catalog.getTable(id), 1);
      PaimonPrimaryKeyCompactionInput seedMinor =
          planner(catalog, id, Collections.emptyMap(), defaultConfig().setMinorLeastFileCount(1))
              .plan()
              .getTasks()
              .get(0)
              .getInput();
      PaimonPrimaryKeyCompactionOutput seedFullOut =
          new PaimonPrimaryKeyCompactionExecutor(
                  new PaimonPrimaryKeyCompactionInput(
                      seedMinor.getTable(),
                      seedMinor.getUnits(),
                      OptimizingType.FULL,
                      true,
                      seedMinor.getTargetSnapshotId(),
                      seedMinor.getCommitUser(),
                      seedMinor.getCommitIdentifier()))
              .execute();
      try (org.apache.paimon.table.sink.StreamTableCommit commit =
          ((FileStoreTable) catalog.getTable(id)).newCommit(seedMinor.getCommitUser())) {
        commit.commit(
            seedMinor.getCommitIdentifier(),
            org.apache.paimon.table.sink.CommitMessageSerializer.deserializeAll(
                seedFullOut.getCommitMessageBytesList()));
      }

      // Add two L0 files so minor lookup compaction probes the maxLevel file via local
      // LookupLevels.
      writeCommits(catalog.getTable(id), 2);
      List<PaimonPrimaryKeyCompactionTask> lookupTasks = planMinorTasks(catalog, id);
      assertFalse(lookupTasks.isEmpty());

      assertFalse(java.nio.file.Files.exists(spillDir1));
      assertFalse(java.nio.file.Files.exists(spillDir2));

      PaimonPrimaryKeyCompactionExecutorFactory factory =
          new PaimonPrimaryKeyCompactionExecutorFactory();
      Map<String, String> factoryProps = new HashMap<>();
      factoryProps.put(
          org.apache.amoro.optimizing.TaskProperties.DISK_STORAGE_PATH,
          "  " + spillDir1 + " , " + java.io.File.pathSeparator + spillDir2 + " , ");
      factory.initialize(factoryProps);

      PaimonPrimaryKeyCompactionOutput output =
          factory.createExecutor(lookupTasks.get(0).getInput()).execute();
      assertFalse(output.getCommitMessageBytesList().isEmpty());

      // FileChannelManagerImpl#createFiles creates baseDirs + paimon-io-<uuid>, and close() removes
      // the paimon-io-<uuid> subdirectories while leaving the configured baseDirs initialized.
      assertTrue(java.nio.file.Files.isDirectory(spillDir1));
      assertTrue(java.nio.file.Files.isDirectory(spillDir2));
      try (java.util.stream.Stream<Path> left1 = java.nio.file.Files.list(spillDir1);
          java.util.stream.Stream<Path> left2 = java.nio.file.Files.list(spillDir2)) {
        assertEquals(0L, left1.count());
        assertEquals(0L, left2.count());
      }

      // Null or blank disk-storage-path falls back cleanly to java.io.tmpdir.
      Map<String, String> nullPathProps = new HashMap<>();
      nullPathProps.put(org.apache.amoro.optimizing.TaskProperties.DISK_STORAGE_PATH, " , ");
      PaimonPrimaryKeyCompactionExecutorFactory fallbackFactory =
          new PaimonPrimaryKeyCompactionExecutorFactory();
      fallbackFactory.initialize(nullPathProps);
      assertFalse(
          fallbackFactory
              .createExecutor(lookupTasks.get(0).getInput())
              .execute()
              .getCommitMessageBytesList()
              .isEmpty());

      // An uncreatable path (regular file) proves IOManager strictly targets disk-storage-path
      // rather than silently spilling to /tmp.
      Path blockedFile = java.nio.file.Files.write(warehouse.resolve("not-a-dir"), new byte[] {1});
      Map<String, String> invalidPathProps = new HashMap<>();
      invalidPathProps.put(
          org.apache.amoro.optimizing.TaskProperties.DISK_STORAGE_PATH, blockedFile.toString());
      PaimonPrimaryKeyCompactionExecutorFactory invalidFactory =
          new PaimonPrimaryKeyCompactionExecutorFactory();
      invalidFactory.initialize(invalidPathProps);
      IllegalStateException ex =
          assertThrows(
              IllegalStateException.class,
              () -> invalidFactory.createExecutor(lookupTasks.get(0).getInput()).execute());
      assertNotNull(ex.getCause());
      assertTrue(ex.getCause().getMessage().contains("No available temporary directories"));
    }
  }

  @Test
  @DisplayName("FULL executor returns no-op output when snapshot changed after planning")
  void fullExecutorNoOpsWhenSnapshotChangedAfterPlanning(@TempDir Path warehouse) throws Exception {
    Catalog catalog = fsCatalog(warehouse);
    Map<String, String> options = primaryKeyOptions();
    options.put(PaimonPrimaryKeyOptions.PARTITION_IDLE_TIME, "0s");
    Identifier id = createPrimaryKeyTable(catalog, "t_full_stale_snapshot", options);
    writeCommits(catalog.getTable(id), 1);
    OptimizingPlanResult<PaimonPrimaryKeyCompactionTask> result =
        planner(catalog, id, Collections.emptyMap(), defaultConfig().setFullTriggerInterval(1))
            .plan();
    assertEquals(OptimizingType.FULL, result.getOptimizingType());
    assertFalse(result.getTasks().isEmpty());
    writeCommits(catalog.getTable(id), 1);

    PaimonPrimaryKeyCompactionOutput output =
        new PaimonPrimaryKeyCompactionExecutor(result.getTasks().get(0).getInput()).execute();

    assertTrue(output.getCommitMessageBytesList().isEmpty());
    assertEquals(
        PaimonPrimaryKeyCompactionOutput.STALE_FULL_BEFORE_EXECUTE, output.getSkipReason());
    assertEquals(0, output.getCompactedBucketCount());
    assertEquals(0L, output.getCompactedFileCount());
    assertEquals(0L, output.getProducedFileCount());
    assertEquals(0L, output.getCompactedFileSize());
    assertEquals(0L, output.getProducedFileSize());
    assertEquals(0L, output.getCompactedRecordCount());
    assertEquals(0L, output.getProducedRecordCount());
  }

  @Test
  @DisplayName("FULL executor returns no-op output when latest snapshot is missing")
  void fullExecutorNoOpsWhenLatestSnapshotIsMissing() {
    FileStoreTable table = mock(FileStoreTable.class);
    when(table.primaryKeys()).thenReturn(Collections.singletonList("id"));
    when(table.bucketMode()).thenReturn(BucketMode.HASH_FIXED);
    when(table.options()).thenReturn(Collections.emptyMap());
    when(table.latestSnapshot()).thenReturn(Optional.empty());
    PaimonPrimaryKeyCompactionInput input =
        new PaimonPrimaryKeyCompactionInput(
            wrap(table, "t_full_missing_snapshot"),
            Collections.singletonList(
                new PaimonBucketCompactionUnit(
                    SerializationUtils.serializeBinaryRow(BinaryRow.EMPTY_ROW), 0, 1L, 1L, 1L, 1L)),
            OptimizingType.FULL,
            true,
            10L,
            "user",
            1L);

    PaimonPrimaryKeyCompactionOutput output =
        new PaimonPrimaryKeyCompactionExecutor(input).execute();

    assertTrue(output.getCommitMessageBytesList().isEmpty());
    assertEquals(0, output.getCompactedBucketCount());
    assertEquals(0L, output.getCompactedFileCount());
    assertEquals(0L, output.getProducedFileCount());
    assertEquals(0L, output.getCompactedFileSize());
    assertEquals(0L, output.getProducedFileSize());
    assertEquals(0L, output.getCompactedRecordCount());
    assertEquals(0L, output.getProducedRecordCount());
    verify(table, never()).copy(anyMap());
  }

  @Test
  @DisplayName("compaction with time-travel option preserves newly added column values")
  void compactionWithTimeTravelOptionPreservesAddedColumnValues(@TempDir Path warehouse)
      throws Exception {
    try (Catalog catalog = fsCatalog(warehouse)) {
      Map<String, String> options = primaryKeyOptions();
      options.put("num-sorted-run.compaction-trigger", "2");
      Identifier id = createPrimaryKeyTable(catalog, "t_time_travel_schema", options);
      writeCommits(catalog.getTable(id), 1);

      catalog.alterTable(
          id,
          Collections.singletonList(SchemaChange.addColumn("extra", DataTypes.STRING())),
          false);

      FileStoreTable evolved = (FileStoreTable) catalog.getTable(id);
      BatchWriteBuilder writeBuilder = evolved.newBatchWriteBuilder();
      try (BatchTableWrite write = writeBuilder.newWrite()) {
        write.write(
            GenericRow.of(
                2, BinaryString.fromString("name-2"), BinaryString.fromString("extra-2")));
        List<CommitMessage> messages = write.prepareCommit();
        try (BatchTableCommit commit = writeBuilder.newCommit()) {
          commit.commit(messages);
        }
      }

      // Mirrors PaimonCatalog#withRuntimeTableDefaults injecting catalog-level table.scan.* options
      // via copyWithoutTimeTravel while keeping the latest 3-column TableSchema.
      FileStoreTable tableWithScanOption =
          evolved.copyWithoutTimeTravel(Collections.singletonMap("scan.snapshot-id", "1"));
      assertEquals("1", tableWithScanOption.options().get("scan.snapshot-id"));
      assertEquals(3, tableWithScanOption.rowType().getFieldCount());

      OptimizingPlanResult<PaimonPrimaryKeyCompactionTask> planResult =
          new PaimonPrimaryKeyOptimizingPlanner(
                  wrap(tableWithScanOption, id.getObjectName()),
                  100L,
                  7L,
                  4.0,
                  64L * 1024 * 1024,
                  defaultConfig(),
                  0L,
                  0L,
                  0L,
                  null)
              .plan();
      List<PaimonPrimaryKeyCompactionTask> tasks = planResult.getTasks();
      assertEquals(1, tasks.size());

      for (PaimonPrimaryKeyCompactionTask task : tasks) {
        PaimonPrimaryKeyCompactionOutput output =
            new PaimonPrimaryKeyCompactionExecutor(task.getInput()).execute();
        ByteBuffer buffer = SerializationUtil.simpleSerialize(output);
        byte[] bytes = new byte[buffer.remaining()];
        buffer.get(bytes);
        task.setOutputBytes(bytes);
      }
      new PaimonPrimaryKeyTableCommit(
              wrap(tableWithScanOption, id.getObjectName()), tableWithScanOption, tasks)
          .commit();

      FileStoreTable readerTable = (FileStoreTable) catalog.getTable(id);
      ReadBuilder readBuilder = readerTable.newReadBuilder();
      List<String> actualRows = new java.util.ArrayList<>();
      try (RecordReader<org.apache.paimon.data.InternalRow> reader =
          readBuilder.newRead().createReader(readBuilder.newScan().plan())) {
        reader.forEachRemaining(
            row ->
                actualRows.add(
                    row.getInt(0)
                        + "|"
                        + row.getString(1)
                        + "|"
                        + (row.isNullAt(2) ? "NULL" : row.getString(2).toString())));
      }
      Collections.sort(actualRows);
      assertEquals(java.util.Arrays.asList("0|name-0|NULL", "2|name-2|extra-2"), actualRows);
    }
  }

  private static PaimonPrimaryKeyCompactionInput copyInput(
      PaimonPrimaryKeyCompactionInput input,
      List<PaimonBucketCompactionUnit> units,
      String commitUser,
      long commitIdentifier) {
    return copyInput(
        input,
        units,
        input.getOptimizingType(),
        input.isFullCompaction(),
        commitUser,
        commitIdentifier);
  }

  private static void assertNativeFullCompactionFlag(
      OptimizingType optimizingType, boolean expectedFullCompaction) throws Exception {
    InnerTableWrite write = mock(InnerTableWrite.class);
    new PaimonPrimaryKeyCompactionExecutor(
            nativeInput(optimizingType, expectedFullCompaction, write))
        .execute();

    verify(write).compact(any(BinaryRow.class), eq(0), eq(expectedFullCompaction));
    verify(write).prepareCommit();
  }

  private static PaimonPrimaryKeyCompactionInput nativeInput(
      OptimizingType optimizingType, boolean expectedFullCompaction, InnerTableWrite write)
      throws Exception {
    FileStoreTable table = mock(FileStoreTable.class);
    when(table.primaryKeys()).thenReturn(Collections.singletonList("id"));
    when(table.bucketMode()).thenReturn(BucketMode.HASH_FIXED);
    when(table.options()).thenReturn(Collections.emptyMap());
    FileStoreTable compactTable = mock(FileStoreTable.class);
    when(table.copy(anyMap())).thenReturn(compactTable);
    when(table.copyWithoutTimeTravel(anyMap())).thenReturn(compactTable);
    when(compactTable.options()).thenReturn(Collections.emptyMap());
    SnapshotManager snapshotManager = mock(SnapshotManager.class);
    Snapshot plannedSnapshot = mock(Snapshot.class);
    when(table.snapshotManager()).thenReturn(snapshotManager);
    when(table.schema())
        .thenReturn(org.mockito.Mockito.mock(org.apache.paimon.schema.TableSchema.class));
    FileStore<?> store = mock(FileStore.class);
    when(table.store()).thenReturn((FileStore) store);
    FileStoreScan scan = mock(FileStoreScan.class);
    when(store.newScan()).thenReturn(scan);
    when(scan.withSnapshot(plannedSnapshot)).thenReturn(scan);
    when(scan.withPartitionBucket(any(BinaryRow.class), eq(0))).thenReturn(scan);
    when(scan.readFileIterator()).thenReturn(Collections.emptyIterator());
    FileIO fileIO = mock(FileIO.class);
    when(snapshotManager.fileIO()).thenReturn(fileIO);
    when(snapshotManager.snapshotDirectory())
        .thenReturn(new org.apache.paimon.fs.Path("file:/tmp/snapshot"));
    when(fileIO.readOverwrittenFileUtf8(any(org.apache.paimon.fs.Path.class)))
        .thenReturn(Optional.empty());
    when(store.newIndexFileHandler()).thenReturn(mock(IndexFileHandler.class));
    BatchWriteBuilder writeBuilder = mock(BatchWriteBuilder.class);
    when(compactTable.newBatchWriteBuilder()).thenReturn(writeBuilder);
    when(writeBuilder.newWrite()).thenReturn(write);
    when(write.withIOManager(any())).thenReturn(write);
    when(write.prepareCommit()).thenReturn(Collections.emptyList());

    long targetSnapshotId = 10L;
    when(snapshotManager.snapshot(targetSnapshotId)).thenReturn(plannedSnapshot);
    when(snapshotManager.snapshotExists(targetSnapshotId)).thenReturn(true);
    when(plannedSnapshot.id()).thenReturn(targetSnapshotId);
    if (optimizingType == OptimizingType.FULL) {
      Snapshot snapshot = mock(Snapshot.class);
      when(snapshot.id()).thenReturn(targetSnapshotId);
      when(table.latestSnapshot()).thenReturn(Optional.of(snapshot));
    }
    return new PaimonPrimaryKeyCompactionInput(
        wrap(table, "t_native_" + optimizingType.name().toLowerCase()),
        Collections.singletonList(
            new PaimonBucketCompactionUnit(
                SerializationUtils.serializeBinaryRow(BinaryRow.EMPTY_ROW), 0, 1L, 1L, 1L, 1L)),
        optimizingType,
        expectedFullCompaction,
        targetSnapshotId,
        "user",
        1L);
  }

  private static PaimonPrimaryKeyCompactionInput copyInput(
      PaimonPrimaryKeyCompactionInput input,
      List<PaimonBucketCompactionUnit> units,
      OptimizingType optimizingType,
      boolean fullCompaction,
      String commitUser,
      long commitIdentifier) {
    return new PaimonPrimaryKeyCompactionInput(
        input.getTable(),
        units,
        optimizingType,
        fullCompaction,
        input.getTargetSnapshotId(),
        commitUser,
        commitIdentifier);
  }

  private static List<PaimonPrimaryKeyCompactionTask> planMinorTasks(Catalog catalog, Identifier id)
      throws Exception {
    OptimizingPlanResult<PaimonPrimaryKeyCompactionTask> result =
        planner(catalog, id, runtimeOptions("num-sorted-run.compaction-trigger", "2")).plan();
    assertEquals(OptimizingType.MINOR, result.getOptimizingType());
    return result.getTasks();
  }

  private static List<PaimonPrimaryKeyCompactionTask> planMajorTasks(Catalog catalog, Identifier id)
      throws Exception {
    OptimizingPlanResult<PaimonPrimaryKeyCompactionTask> result =
        planner(
                catalog,
                id,
                runtimeOptions(
                    "num-sorted-run.compaction-trigger", "2", "num-sorted-run.stop-trigger", "2"))
            .plan();
    assertEquals(OptimizingType.MAJOR, result.getOptimizingType());
    return result.getTasks();
  }

  private static PaimonPrimaryKeyOptimizingPlanner planner(
      Catalog catalog, Identifier id, Map<String, String> runtimeOptions) throws Exception {
    return planner(catalog, id, runtimeOptions, defaultConfig());
  }

  private static PaimonPrimaryKeyOptimizingPlanner planner(
      Catalog catalog, Identifier id, Map<String, String> runtimeOptions, OptimizingConfig config)
      throws Exception {
    PaimonTable table = wrap(catalog.getTable(id).copy(runtimeOptions), id.getObjectName());
    return new PaimonPrimaryKeyOptimizingPlanner(
        table, 100L, 7L, 4.0, 64L * 1024 * 1024, config, 0L, 0L, 0L, null);
  }

  private static Catalog fsCatalog(Path warehouse) {
    Map<String, String> props = new HashMap<>();
    props.put(CatalogOptions.WAREHOUSE.key(), warehouse.toUri().toString());
    return PaimonCatalogFactory.paimonCatalog(props, new Configuration());
  }

  private static Identifier createPrimaryKeyTable(
      Catalog catalog, String tableName, Map<String, String> options) throws Exception {
    catalog.createDatabase("db1", true);
    Schema.Builder builder =
        Schema.newBuilder()
            .column("id", DataTypes.INT())
            .column("name", DataTypes.STRING())
            .primaryKey("id");
    options.forEach(builder::option);
    Identifier id = Identifier.create("db1", tableName);
    catalog.createTable(id, builder.build(), true);
    return id;
  }

  private static Identifier createNonPrimaryKeyHashTable(Catalog catalog, String tableName)
      throws Exception {
    catalog.createDatabase("db1", true);
    Schema schema =
        Schema.newBuilder()
            .column("id", DataTypes.INT())
            .column("name", DataTypes.STRING())
            .option("bucket", "1")
            .option("bucket-key", "id")
            .build();
    Identifier id = Identifier.create("db1", tableName);
    catalog.createTable(id, schema, true);
    return id;
  }

  private static Identifier createPostponePrimaryKeyTable(Catalog catalog, String tableName)
      throws Exception {
    Map<String, String> options = primaryKeyOptions();
    options.put("bucket", "-2");
    return createPrimaryKeyTable(catalog, tableName, options);
  }

  private static void writeCommits(Table table, int count) throws Exception {
    for (int i = 0; i < count; i++) {
      BatchWriteBuilder builder = table.newBatchWriteBuilder();
      try (BatchTableWrite write = builder.newWrite()) {
        write.write(GenericRow.of(i, BinaryString.fromString("name-" + i)));
        List<CommitMessage> messages = write.prepareCommit();
        try (BatchTableCommit commit = builder.newCommit()) {
          commit.commit(messages);
        }
      }
    }
  }

  private static long latestSnapshotId(Catalog catalog, Identifier id) throws Exception {
    return ((FileStoreTable) catalog.getTable(id)).snapshotManager().latestSnapshot().id();
  }

  private static long sumFiles(List<PaimonBucketCompactionUnit> units) {
    return units.stream().mapToLong(PaimonBucketCompactionUnit::getFileCount).sum();
  }

  private static long sumBytes(List<PaimonBucketCompactionUnit> units) {
    return units.stream().mapToLong(PaimonBucketCompactionUnit::getFileSizeInBytes).sum();
  }

  private static long sumRecords(List<PaimonBucketCompactionUnit> units) {
    return units.stream().mapToLong(PaimonBucketCompactionUnit::getRecordCount).sum();
  }

  private static Map<String, String> primaryKeyOptions() {
    Map<String, String> options = new HashMap<>();
    options.put(CoreOptions.WRITE_ONLY.key(), "true");
    options.put(PaimonOptimizingEligibility.SELF_OPTIMIZING_ENABLED, "true");
    options.put("bucket", "1");
    return options;
  }

  private static Map<String, String> runtimeOptions(String... keyValues) {
    Map<String, String> options = new HashMap<>();
    for (int i = 0; i < keyValues.length; i += 2) {
      options.put(keyValues[i], keyValues[i + 1]);
    }
    return options;
  }

  private static PaimonTable wrap(Table table, String name) {
    return new PaimonTable(TableIdentifier.of("test_catalog", "db1", name), table);
  }

  private static OptimizingConfig defaultConfig() {
    return new OptimizingConfig()
        .setEnabled(true)
        .setMinorLeastFileCount(2)
        .setMinorLeastInterval(0)
        .setFullTriggerInterval(-1)
        .setFullRewriteAllFiles(false)
        .setMaxTaskSize(64L * 1024 * 1024);
  }
}
