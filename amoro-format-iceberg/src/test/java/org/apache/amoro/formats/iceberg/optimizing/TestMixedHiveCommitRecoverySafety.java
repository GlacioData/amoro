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

package org.apache.amoro.formats.iceberg.optimizing;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;

import org.apache.amoro.TableFormat;
import org.apache.amoro.data.DefaultKeyedFile;
import org.apache.amoro.exception.OptimizingCommitException;
import org.apache.amoro.formats.iceberg.controlplane.MixedCommitPublicationProbe;
import org.apache.amoro.mixed.CatalogLoader;
import org.apache.amoro.mixed.MixedFormatCatalog;
import org.apache.amoro.optimizing.RewriteFilesInput;
import org.apache.amoro.optimizing.RewriteFilesOutput;
import org.apache.amoro.optimizing.RewriteStageTask;
import org.apache.amoro.optimizing.TaskProperties;
import org.apache.amoro.properties.CatalogMetaProperties;
import org.apache.amoro.scan.CombinedScanTask;
import org.apache.amoro.table.BaseTable;
import org.apache.amoro.table.KeyedTable;
import org.apache.amoro.table.MixedTable;
import org.apache.amoro.table.PrimaryKeySpec;
import org.apache.amoro.table.TableIdentifier;
import org.apache.amoro.table.TableMetaStore;
import org.apache.amoro.table.UnkeyedTable;
import org.apache.amoro.utils.SerializationUtil;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.CatalogUtil;
import org.apache.iceberg.ContentFile;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileMetadata;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Transaction;
import org.apache.iceberg.exceptions.CommitFailedException;
import org.apache.iceberg.exceptions.CommitStateUnknownException;
import org.apache.iceberg.exceptions.ValidationException;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Safety tests for {@link UnKeyedTableCommit} and {@link KeyedTableCommit} during Hive-location
 * failure cleanup (BLOCKING-3).
 */
class TestMixedHiveCommitRecoverySafety {

  private static final Schema SCHEMA =
      new Schema(
          Types.NestedField.required(1, "id", Types.IntegerType.get()),
          Types.NestedField.required(2, "name", Types.StringType.get()));

  @Test
  void classifiesUnwrappedIcebergFailuresAndPreservesExplicitMixedDecisions() {
    MixedCommitPublicationProbe probe = new MixedCommitPublicationProbe();
    CommitFailedException rejected = new CommitFailedException("Snapshot rejected");
    assertTrue(probe.isDefinitelyNotPublished(rejected));
    assertTrue(probe.isDefinitelyNotPublished(new ValidationException("Conflicting files")));
    assertTrue(
        probe.isDefinitelyNotPublished(
            OptimizingCommitException.beforePublication(
                "Failed to move files", new IOException())));
    assertFalse(
        probe.isDefinitelyNotPublished(
            new OptimizingCommitException(
                "Failed to clean up after the base overwrite", rejected)));
  }

  @Test
  void unkeyedCommitStateUnknownLeavesMovedHiveFilesIntact(@TempDir Path tempDir) throws Exception {
    MixedFormatCatalog catalog = createMixedHadoopCatalog(tempDir, "unkeyed_csu_wh");
    UnkeyedTable realTable =
        catalog
            .newTableBuilder(TableIdentifier.of("unkeyed_csu_wh", "db", "tbl"), SCHEMA)
            .create()
            .asUnkeyedTable();
    DataFile seedFile = writeDummyFile(tempDir.resolve("seed.parquet"));
    realTable.newAppend().appendFile(seedFile).commit();
    long fromSnapshotId = realTable.currentSnapshot().snapshotId();

    Path hiveMovedPath = tempDir.resolve("hive/moved-1.parquet");
    DataFile hiveMovedFile = writeDummyFile(hiveMovedPath);
    RewriteStageTask task = buildUnkeyedMoveTask(realTable, seedFile, hiveMovedFile);

    UncheckedIOException hiveFailure =
        new UncheckedIOException(new IOException("Hive unavailable"));
    UnKeyedTableCommit prepareFailure =
        new UnKeyedTableCommit(fromSnapshotId, realTable, Collections.singletonList(task)) {
          @Override
          protected List<DataFile> moveFile2HiveIfNeed() {
            throw hiveFailure;
          }
        };
    OptimizingCommitException rejected =
        assertThrows(OptimizingCommitException.class, prepareFailure::commit);
    assertSame(hiveFailure, rejected.getCause());
    assertTrue(new MixedCommitPublicationProbe().isDefinitelyNotPublished(rejected));

    CommitStateUnknownException direct = new CommitStateUnknownException(new RuntimeException("d"));
    RuntimeException wrappedCause =
        new RuntimeException("outer", new CommitStateUnknownException(new RuntimeException("c")));
    RuntimeException suppressed = new RuntimeException("outer-suppressed");
    suppressed.addSuppressed(new CommitStateUnknownException(new RuntimeException("s")));

    for (RuntimeException unknownFailure :
        new RuntimeException[] {direct, wrappedCause, suppressed}) {
      UnkeyedTable unkeyedSpy = spy(realTable);
      doReturn(unkeyedSpy).when(unkeyedSpy).asUnkeyedTable();
      doAnswer(
              invocation -> {
                Transaction tx = spy((Transaction) invocation.callRealMethod());
                doThrow(unknownFailure).when(tx).commitTransaction();
                return tx;
              })
          .when(unkeyedSpy)
          .newTransaction();

      UnKeyedTableCommit committer =
          new TestableUnKeyedTableCommit(
              fromSnapshotId, unkeyedSpy, Collections.singletonList(task), hiveMovedFile);
      assertThrows(OptimizingCommitException.class, committer::commit);
      assertTrue(
          Files.exists(hiveMovedPath),
          "Moved Hive file must NOT be deleted on CommitStateUnknownException: "
              + unknownFailure.getMessage());
    }
  }

  @Test
  void unkeyedCorrectHiveDataRefreshesBaseStoreBeforeCleanup(@TempDir Path tempDir)
      throws Exception {
    MixedFormatCatalog catalog = createMixedHadoopCatalog(tempDir, "unkeyed_refresh_wh");
    TableIdentifier tableId = TableIdentifier.of("unkeyed_refresh_wh", "db", "tbl");
    UnkeyedTable staleHandle = catalog.newTableBuilder(tableId, SCHEMA).create().asUnkeyedTable();
    DataFile seedFile = writeDummyFile(tempDir.resolve("seed-refresh.parquet"));
    staleHandle.newAppend().appendFile(seedFile).commit();
    long fromSnapshotId = staleHandle.currentSnapshot().snapshotId();

    // Separate catalog handle represents an external/remote commit publication whose Iceberg
    // snapshot succeeded while downstream HMS sync threw a non-unknown RuntimeException.
    UnkeyedTable writerHandle = catalog.loadTable(tableId).asUnkeyedTable();
    Path committedHivePath = tempDir.resolve("hive/published-target.parquet");
    Path uncommittedHivePath = tempDir.resolve("hive/orphan-extra.parquet");
    DataFile committedHiveFile = writeDummyFile(committedHivePath);
    DataFile uncommittedHiveFile = writeDummyFile(uncommittedHivePath);

    UnkeyedTable unkeyedSpy = spy(staleHandle);
    doReturn(unkeyedSpy).when(unkeyedSpy).asUnkeyedTable();
    doAnswer(
            invocation -> {
              Transaction tx = spy((Transaction) invocation.callRealMethod());
              doAnswer(
                      commitInv -> {
                        writerHandle.newAppend().appendFile(committedHiveFile).commit();
                        throw new RuntimeException(
                            "HMS partition sync failed after Iceberg commit");
                      })
                  .when(tx)
                  .commitTransaction();
              return tx;
            })
        .when(unkeyedSpy)
        .newTransaction();

    RewriteStageTask task = buildUnkeyedMoveTask(unkeyedSpy, seedFile, committedHiveFile);
    UnKeyedTableCommit committer =
        new TestableUnKeyedTableCommit(
            fromSnapshotId,
            unkeyedSpy,
            Collections.singletonList(task),
            committedHiveFile,
            uncommittedHiveFile);
    assertThrows(OptimizingCommitException.class, committer::commit);

    verify(unkeyedSpy).refresh();
    assertTrue(
        Files.exists(committedHivePath),
        "Committed Hive target file must survive cleanup once baseStore.refresh() observes snapshot");
    assertFalse(
        Files.exists(uncommittedHivePath),
        "Uncommitted extra Hive file should still be deleted on definite non-unknown failure");
  }

  @Test
  void keyedCommitStateUnknownAndPostPublishRefreshSafety(@TempDir Path tempDir) throws Exception {
    MixedFormatCatalog catalog = createMixedHadoopCatalog(tempDir, "keyed_csu_wh");
    TableIdentifier tableId = TableIdentifier.of("keyed_csu_wh", "db", "keyed_tbl");
    KeyedTable realKeyed =
        catalog
            .newTableBuilder(tableId, SCHEMA)
            .withPrimaryKeySpec(PrimaryKeySpec.builderFor(SCHEMA).addColumn("id").build())
            .create()
            .asKeyedTable();

    DataFile rawChangeFile =
        DefaultKeyedFile.parseChange(writeDummyFile(tempDir.resolve("1-I-1-00000-0-00-1.parquet")));
    realKeyed.changeTable().newAppend().appendFile(rawChangeFile).commit();
    DataFile changeFile;
    try (CloseableIterable<CombinedScanTask> scanTasks = realKeyed.newScan().planTasks()) {
      changeFile =
          scanTasks
              .iterator()
              .next()
              .tasks()
              .iterator()
              .next()
              .dataTasks()
              .iterator()
              .next()
              .file();
    }

    // Case 1: CommitStateUnknownException on KeyedTableCommit leaves moved Hive file intact.
    Path unknownHivePath = tempDir.resolve("hive/keyed-unknown.parquet");
    DataFile unknownHiveFile = writeDummyFile(unknownHivePath);
    RewriteStageTask unknownTask = buildKeyedMoveTask(realKeyed, changeFile, unknownHiveFile);

    UncheckedIOException hiveFailure =
        new UncheckedIOException(new IOException("Hive unavailable"));
    KeyedTableCommit prepareFailure =
        new KeyedTableCommit(
            realKeyed,
            Collections.singletonList(unknownTask),
            null,
            Collections.singletonMap("", 0L),
            Collections.singletonMap("", 1L)) {
          @Override
          protected List<DataFile> moveFile2HiveIfNeed() {
            throw hiveFailure;
          }
        };
    OptimizingCommitException rejected =
        assertThrows(OptimizingCommitException.class, prepareFailure::commit);
    assertSame(hiveFailure, rejected.getCause());
    assertTrue(new MixedCommitPublicationProbe().isDefinitelyNotPublished(rejected));

    KeyedTable keyedSpy = spy(realKeyed);
    BaseTable baseSpy = spy(realKeyed.baseTable());
    doReturn(keyedSpy).when(keyedSpy).asKeyedTable();
    doReturn(baseSpy).when(keyedSpy).baseTable();
    doAnswer(
            invocation -> {
              Transaction tx = spy((Transaction) invocation.callRealMethod());
              doThrow(
                      new RuntimeException(
                          "nested", new CommitStateUnknownException(new Throwable())))
                  .when(tx)
                  .commitTransaction();
              return tx;
            })
        .when(baseSpy)
        .newTransaction();

    KeyedTableCommit unknownCommitter =
        new TestableKeyedTableCommit(
            keyedSpy,
            Collections.singletonList(unknownTask),
            null,
            Collections.singletonMap("", 0L),
            Collections.singletonMap("", 1L),
            unknownHiveFile);
    assertThrows(OptimizingCommitException.class, unknownCommitter::commit);
    assertTrue(
        Files.exists(unknownHivePath),
        "KeyedTableCommit must preserve moved Hive file on CommitStateUnknownException");

    // Case 2: Non-unknown failure after remote Iceberg base snapshot publication refreshes
    // baseStore and preserves published files while deleting unpublished files.
    KeyedTable staleKeyed = catalog.loadTable(tableId).asKeyedTable();
    KeyedTable writerKeyed = catalog.loadTable(tableId).asKeyedTable();
    Path publishedPath = tempDir.resolve("hive/keyed-published.parquet");
    Path staleOrphanPath = tempDir.resolve("hive/keyed-orphan.parquet");
    DataFile publishedFile = writeDummyFile(publishedPath);
    DataFile staleOrphanFile = writeDummyFile(staleOrphanPath);

    KeyedTable refreshKeyedSpy = spy(staleKeyed);
    BaseTable refreshBaseSpy = spy(staleKeyed.baseTable());
    doReturn(refreshKeyedSpy).when(refreshKeyedSpy).asKeyedTable();
    doReturn(refreshBaseSpy).when(refreshKeyedSpy).baseTable();
    doAnswer(
            invocation -> {
              Transaction tx = spy((Transaction) invocation.callRealMethod());
              doAnswer(
                      commitInv -> {
                        writerKeyed.baseTable().newAppend().appendFile(publishedFile).commit();
                        throw new RuntimeException("HMS sync failed after base snapshot published");
                      })
                  .when(tx)
                  .commitTransaction();
              return tx;
            })
        .when(refreshBaseSpy)
        .newTransaction();

    RewriteStageTask refreshTask = buildKeyedMoveTask(refreshKeyedSpy, changeFile, publishedFile);
    KeyedTableCommit refreshCommitter =
        new TestableKeyedTableCommit(
            refreshKeyedSpy,
            Collections.singletonList(refreshTask),
            null,
            Collections.singletonMap("", 0L),
            Collections.singletonMap("", 1L),
            publishedFile,
            staleOrphanFile);
    assertThrows(OptimizingCommitException.class, refreshCommitter::commit);

    verify(refreshBaseSpy).refresh();
    assertTrue(
        Files.exists(publishedPath),
        "Committed baseStore Hive file must survive KeyedTableCommit cleanup");
    assertFalse(
        Files.exists(staleOrphanPath),
        "Uncommitted extra Hive file should be deleted on definite non-unknown failure");

    KeyedTable cleanupTable = spy(catalog.loadTable(tableId).asKeyedTable());
    BaseTable cleanupBase = spy(cleanupTable.baseTable());
    doReturn(cleanupTable).when(cleanupTable).asKeyedTable();
    doReturn(cleanupBase).when(cleanupTable).baseTable();
    long previousSnapshot = cleanupBase.currentSnapshot().snapshotId();
    CommitFailedException cleanupFailure =
        new CommitFailedException("delete-file cleanup rejected");
    doThrow(cleanupFailure).when(cleanupBase).newRewrite();
    DataFile replacement = writeDummyFile(tempDir.resolve("hive/keyed-cleanup.parquet"));
    DeleteFile obsoleteDelete =
        FileMetadata.deleteFileBuilder(PartitionSpec.unpartitioned())
            .ofPositionDeletes()
            .withPath(tempDir.resolve("obsolete-delete.parquet").toString())
            .withFileSizeInBytes(4L)
            .withRecordCount(1L)
            .build();
    RewriteStageTask cleanupTask = buildKeyedMoveTask(cleanupTable, changeFile, replacement);
    cleanupTask.setInput(
        new RewriteFilesInput(
            new DataFile[] {changeFile},
            new DataFile[0],
            new ContentFile<?>[0],
            new ContentFile<?>[] {obsoleteDelete},
            cleanupTable));
    KeyedTableCommit cleanupCommitter =
        new TestableKeyedTableCommit(
            cleanupTable,
            Collections.singletonList(cleanupTask),
            null,
            Collections.singletonMap("", 0L),
            Collections.singletonMap("", 1L),
            replacement);
    OptimizingCommitException uncertain =
        assertThrows(OptimizingCommitException.class, cleanupCommitter::commit);
    assertSame(cleanupFailure, uncertain.getCause());
    assertFalse(uncertain.isDefinitelyNotPublished());
    assertFalse(new MixedCommitPublicationProbe().isDefinitelyNotPublished(uncertain));
    cleanupBase.refresh();
    assertNotEquals(previousSnapshot, cleanupBase.currentSnapshot().snapshotId());
  }

  private static MixedFormatCatalog createMixedHadoopCatalog(Path tempDir, String name) {
    Map<String, String> catalogProps = new HashMap<>();
    catalogProps.put(CatalogMetaProperties.KEY_WAREHOUSE, tempDir.resolve(name).toUri().toString());
    catalogProps.put(CatalogUtil.ICEBERG_CATALOG_TYPE, CatalogMetaProperties.CATALOG_TYPE_HADOOP);
    catalogProps.put(CatalogMetaProperties.TABLE_FORMATS, TableFormat.MIXED_ICEBERG.name());
    MixedFormatCatalog catalog =
        CatalogLoader.createCatalog(
            name, CatalogMetaProperties.CATALOG_TYPE_HADOOP, catalogProps, TableMetaStore.EMPTY);
    catalog.createDatabase("db");
    return catalog;
  }

  private static DataFile writeDummyFile(Path path) throws Exception {
    if (path.getParent() != null) {
      Files.createDirectories(path.getParent());
    }
    Files.write(path, new byte[] {1, 2, 3, 4});
    // Ensure Configuration class initialized when building Iceberg DataFile.
    new Configuration();
    return DataFiles.builder(PartitionSpec.unpartitioned())
        .withPath(path.toString())
        .withFileSizeInBytes(4L)
        .withRecordCount(1L)
        .build();
  }

  private static RewriteStageTask buildUnkeyedMoveTask(
      UnkeyedTable table, DataFile removed, DataFile movedTarget) {
    RewriteFilesInput input =
        new RewriteFilesInput(
            new DataFile[] {removed},
            new DataFile[0],
            new ContentFile<?>[0],
            new ContentFile<?>[0],
            table);
    Map<String, String> props = new HashMap<>();
    props.put(TaskProperties.MOVE_FILE_TO_HIVE_LOCATION, "true");
    RewriteStageTask task = new RewriteStageTask(1L, "", input, props);
    task.setOutputBytes(
        SerializationUtil.simpleSerialize(
                new RewriteFilesOutput(
                    new DataFile[] {movedTarget}, new DeleteFile[0], Collections.emptyMap()))
            .array());
    return task;
  }

  private static RewriteStageTask buildKeyedMoveTask(
      KeyedTable table, DataFile changeFile, DataFile movedTarget) {
    RewriteFilesInput input =
        new RewriteFilesInput(
            new DataFile[] {changeFile},
            new DataFile[0],
            new ContentFile<?>[0],
            new ContentFile<?>[0],
            table);
    Map<String, String> props = new HashMap<>();
    props.put(TaskProperties.MOVE_FILE_TO_HIVE_LOCATION, "true");
    RewriteStageTask task = new RewriteStageTask(1L, "", input, props);
    task.setOutputBytes(
        SerializationUtil.simpleSerialize(
                new RewriteFilesOutput(
                    new DataFile[] {movedTarget}, new DeleteFile[0], Collections.emptyMap()))
            .array());
    return task;
  }

  private static final class TestableUnKeyedTableCommit extends UnKeyedTableCommit {
    private final List<DataFile> movedFiles;

    private TestableUnKeyedTableCommit(
        Long targetSnapshotId,
        MixedTable table,
        List<RewriteStageTask> tasks,
        DataFile... movedFiles) {
      super(targetSnapshotId, table, tasks, 77L, "token-77");
      this.movedFiles = java.util.Arrays.asList(movedFiles);
    }

    @Override
    protected List<DataFile> moveFile2HiveIfNeed() {
      return movedFiles;
    }
  }

  private static final class TestableKeyedTableCommit extends KeyedTableCommit {
    private final List<DataFile> movedFiles;

    private TestableKeyedTableCommit(
        MixedTable table,
        List<RewriteStageTask> tasks,
        Long fromSnapshotId,
        Map<String, Long> fromSeq,
        Map<String, Long> toSeq,
        DataFile... movedFiles) {
      super(table, tasks, fromSnapshotId, fromSeq, toSeq, 88L, "token-88");
      this.movedFiles = java.util.Arrays.asList(movedFiles);
    }

    @Override
    protected List<DataFile> moveFile2HiveIfNeed() {
      return movedFiles;
    }
  }
}
