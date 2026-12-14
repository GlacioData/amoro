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

package org.apache.amoro.formats.paimon.optimizing.commit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import org.apache.amoro.controlplane.spi.ActionCommitContext;
import org.apache.amoro.controlplane.spi.ActionDescriptor;
import org.apache.amoro.controlplane.spi.ActionUrgency;
import org.apache.amoro.controlplane.spi.TableActionClass;
import org.apache.amoro.exception.OptimizingCommitException;
import org.apache.amoro.formats.paimon.PaimonCatalog;
import org.apache.amoro.formats.paimon.PaimonCatalogFactory;
import org.apache.amoro.formats.paimon.PaimonTable;
import org.apache.amoro.formats.paimon.controlplane.PaimonCommitPublicationProbe;
import org.apache.amoro.formats.paimon.controlplane.PaimonFormatLifecyclePlugin;
import org.apache.amoro.formats.paimon.optimizing.PaimonCompactionExecutor;
import org.apache.amoro.formats.paimon.optimizing.PaimonCompactionOutput;
import org.apache.amoro.formats.paimon.optimizing.PaimonCompactionTask;
import org.apache.amoro.formats.paimon.optimizing.PaimonOptimizingEligibility;
import org.apache.amoro.formats.paimon.optimizing.plan.PaimonOptimizingPlanner;
import org.apache.amoro.optimizing.OptimizingPlanResult;
import org.apache.amoro.optimizing.TableOptimizingCommitter.CommitMode;
import org.apache.amoro.table.TableIdentifier;
import org.apache.amoro.utils.SerializationUtil;
import org.apache.hadoop.conf.Configuration;
import org.apache.paimon.CoreOptions;
import org.apache.paimon.Snapshot;
import org.apache.paimon.catalog.CachingCatalog;
import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.options.CatalogOptions;
import org.apache.paimon.options.Options;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.SchemaChange;
import org.apache.paimon.table.AppendOnlyFileStoreTable;
import org.apache.paimon.table.Table;
import org.apache.paimon.table.sink.BatchTableCommit;
import org.apache.paimon.table.sink.BatchTableWrite;
import org.apache.paimon.table.sink.BatchWriteBuilder;
import org.apache.paimon.table.sink.CommitMessage;
import org.apache.paimon.table.sink.CommitMessageImpl;
import org.apache.paimon.table.sink.CommitMessageSerializer;
import org.apache.paimon.table.sink.TableCommitImpl;
import org.apache.paimon.table.source.ReadBuilder;
import org.apache.paimon.types.DataTypes;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.InOrder;

import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.atomic.AtomicBoolean;

@DisplayName("PaimonTableCommit")
public class TestPaimonTableCommit {

  private static Catalog fsCatalog(Path warehouse) {
    Map<String, String> props = new HashMap<>();
    props.put(CatalogOptions.WAREHOUSE.key(), warehouse.toUri().toString());
    return PaimonCatalogFactory.paimonCatalog(props, new Configuration());
  }

  private static Table createTinyAppendTable(Catalog catalog, String tableName, int rows)
      throws Exception {
    catalog.createDatabase("db1", true);
    Schema schema =
        Schema.newBuilder()
            .column("id", DataTypes.INT())
            .column("name", DataTypes.STRING())
            .option("bucket", "-1")
            .option("target-file-size", "1 kb")
            .option("compaction.min.file-num", "2")
            .option("write-only", "true")
            .option(PaimonOptimizingEligibility.SELF_OPTIMIZING_ENABLED, "true")
            .build();
    Identifier id = Identifier.create("db1", tableName);
    catalog.createTable(id, schema, true);
    Table table = catalog.getTable(id);
    for (int i = 0; i < rows; i++) {
      BatchWriteBuilder builder = table.newBatchWriteBuilder();
      try (BatchTableWrite write = builder.newWrite()) {
        write.write(GenericRow.of(i, BinaryString.fromString("r-" + i)));
        List<CommitMessage> messages = write.prepareCommit();
        try (BatchTableCommit commit = builder.newCommit()) {
          commit.commit(messages);
        }
      }
    }
    return catalog.getTable(id);
  }

  private static void appendRows(Catalog catalog, Identifier id, GenericRow... rows)
      throws Exception {
    Table table = catalog.getTable(id);
    BatchWriteBuilder builder = table.newBatchWriteBuilder();
    try (BatchTableWrite write = builder.newWrite()) {
      for (GenericRow row : rows) {
        write.write(row);
      }
      List<CommitMessage> messages = write.prepareCommit();
      try (BatchTableCommit commit = builder.newCommit()) {
        commit.commit(messages);
      }
    }
  }

  private static List<PaimonCompactionTask> planAndExecute(
      Catalog catalog, Identifier id, long tableId, long processId) throws Exception {
    PaimonTable wrapped =
        new PaimonTable(
            TableIdentifier.of("test_catalog", id.getDatabaseName(), id.getObjectName()),
            catalog.getTable(id));
    PaimonOptimizingPlanner planner =
        new PaimonOptimizingPlanner(
            wrapped,
            tableId,
            processId,
            1.0,
            64L * 1024 * 1024,
            new org.apache.amoro.config.OptimizingConfig()
                .setEnabled(true)
                .setMinorLeastInterval(1)
                .setFullTriggerInterval(-1)
                .setFullRewriteAllFiles(false)
                .setMaxTaskSize(64L * 1024 * 1024),
            0L,
            0L,
            0L,
            null);
    OptimizingPlanResult<PaimonCompactionTask> result = planner.plan();
    List<PaimonCompactionTask> tasks = new ArrayList<>(result.getTasks());
    for (PaimonCompactionTask task : tasks) {
      PaimonCompactionOutput output = new PaimonCompactionExecutor(task.getInput()).execute();
      ByteBuffer buffer = SerializationUtil.simpleSerialize(output);
      byte[] bytes = new byte[buffer.remaining()];
      buffer.get(bytes);
      task.setOutputBytes(bytes);
    }
    return tasks;
  }

  private static long countDataFiles(AppendOnlyFileStoreTable table) throws Exception {
    return table.newReadBuilder().newScan().plan().splits().stream()
        .filter(s -> s instanceof org.apache.paimon.table.source.DataSplit)
        .mapToLong(s -> ((org.apache.paimon.table.source.DataSplit) s).dataFiles().size())
        .sum();
  }

  private static List<String> readRowStrings(Table table) throws Exception {
    ReadBuilder readBuilder = table.newReadBuilder();
    List<String> rows = new ArrayList<>();
    RecordReader<InternalRow> reader =
        readBuilder.newRead().createReader(readBuilder.newScan().plan());
    reader.forEachRemaining(row -> rows.add(row.getInt(0) + "|" + row.getString(1).toString()));
    Collections.sort(rows);
    return rows;
  }

  private static void assertCompactMessageRowCountPreserved(List<PaimonCompactionTask> tasks)
      throws Exception {
    CommitMessageSerializer serializer = new CommitMessageSerializer();
    for (PaimonCompactionTask task : tasks) {
      PaimonCompactionOutput output = task.getOutput();
      CommitMessageImpl message =
          (CommitMessageImpl)
              serializer.deserialize(
                  output.getCommitMessageVersion(), output.getCommitMessageBytes());
      long beforeRows =
          message.compactIncrement().compactBefore().stream()
              .mapToLong(DataFileMeta::rowCount)
              .sum();
      long afterRows =
          message.compactIncrement().compactAfter().stream()
              .mapToLong(DataFileMeta::rowCount)
              .sum();
      assertEquals(beforeRows, afterRows, "Compact message must preserve row count");
    }
  }

  private static long commitIdentifier(List<PaimonCompactionTask> tasks) {
    return tasks.get(0).getInput().getCommitIdentifier();
  }

  private static void assertSingleCompactSnapshot(
      AppendOnlyFileStoreTable table, long snapshotBefore, long commitIdentifier) {
    Snapshot snapshot = table.snapshotManager().latestSnapshot();
    assertEquals(
        snapshotBefore + 1,
        snapshot.id(),
        "Compaction commit must create exactly one snapshot; no empty APPEND snapshot is allowed");
    assertEquals(Snapshot.CommitKind.COMPACT, snapshot.commitKind());
    assertEquals(commitIdentifier, snapshot.commitIdentifier());
  }

  @Test
  @DisplayName("Commit merges many small files into fewer, preserving row count")
  void testCommitMergesFiles(@TempDir Path warehouse) throws Exception {
    Catalog catalog = fsCatalog(warehouse);
    createTinyAppendTable(catalog, "t_merge", 5);
    Identifier id = Identifier.create("db1", "t_merge");

    List<String> rowsBefore = readRowStrings(catalog.getTable(id));
    long before = countDataFiles((AppendOnlyFileStoreTable) catalog.getTable(id));
    List<PaimonCompactionTask> tasks = planAndExecute(catalog, id, 1L, 42L);
    assertTrue(tasks.size() >= 1);
    assertCompactMessageRowCountPreserved(tasks);
    AtomicBoolean insideDoAs = new AtomicBoolean(false);
    PaimonTable paimonTable = mock(PaimonTable.class);
    when(paimonTable.doAs(any()))
        .thenAnswer(
            invocation -> {
              insideDoAs.set(true);
              Callable<?> callable = invocation.getArgument(0);
              return callable.call();
            });

    PaimonTableCommit committer =
        new PaimonTableCommit(
            paimonTable,
            (AppendOnlyFileStoreTable) catalog.getTable(id),
            tasks,
            "user-1",
            commitIdentifier(tasks));
    committer.commit();

    assertTrue(insideDoAs.get());
    verify(paimonTable).doAs(any());

    long after = countDataFiles((AppendOnlyFileStoreTable) catalog.getTable(id));
    List<String> rowsAfter = readRowStrings(catalog.getTable(id));
    assertSingleCompactSnapshot(
        (AppendOnlyFileStoreTable) catalog.getTable(id),
        tasks.get(0).getInput().getTargetSnapshotId(),
        commitIdentifier(tasks));
    assertTrue(after < before, "Compaction must drop file count");
    assertEquals(rowsBefore.size(), rowsAfter.size(), "Compaction must preserve row count");
    assertEquals(rowsBefore, rowsAfter, "Compaction must preserve row content");
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  @DisplayName("Recovery publishes exactly one snapshot whether a prior attempt published or not")
  void testReplaySameCommitIdentifierIsIdempotent(
      boolean previouslyPublished, @TempDir Path warehouse) throws Exception {
    Catalog catalog = fsCatalog(warehouse);
    createTinyAppendTable(catalog, "t_retry", 5);
    Identifier id = Identifier.create("db1", "t_retry");
    List<String> rowsBefore = readRowStrings(catalog.getTable(id));
    List<PaimonCompactionTask> tasks = planAndExecute(catalog, id, 1L, 43L);
    assertTrue(tasks.size() >= 1);
    assertCompactMessageRowCountPreserved(tasks);

    String commitUser = "user-retry";
    long commitIdentifier = commitIdentifier(tasks);
    if (previouslyPublished) {
      new PaimonTableCommit(
              (AppendOnlyFileStoreTable) catalog.getTable(id), tasks, commitUser, commitIdentifier)
          .commit();
    }

    PaimonTableCommit replay =
        new PaimonTableCommit(
            (AppendOnlyFileStoreTable) catalog.getTable(id), tasks, commitUser, commitIdentifier);
    replay.commit(CommitMode.RECOVERY_REPLAY);

    AppendOnlyFileStoreTable afterReplay = (AppendOnlyFileStoreTable) catalog.getTable(id);
    assertSingleCompactSnapshot(
        afterReplay, tasks.get(0).getInput().getTargetSnapshotId(), commitIdentifier);
    assertEquals(rowsBefore, readRowStrings(afterReplay), "Replay must preserve row content");
  }

  @Test
  @DisplayName("NORMAL mode uses direct commit without historical filtering")
  void testNormalModeUsesDirectCommit() throws Exception {
    AppendOnlyFileStoreTable table = mockOrdinaryAppendTable();
    TableCommitImpl directCommit = mock(TableCommitImpl.class);
    List<CommitMessage> messages = Collections.singletonList(mock(CommitMessage.class));
    when(table.name()).thenReturn("direct-table");
    when(table.newCommit("direct-user")).thenReturn(directCommit);

    new PaimonTableCommit(table, Collections.emptyList(), "direct-user", 101L)
        .commitMessages(messages, CommitMode.NORMAL);

    verify(directCommit).commit(101L, messages);
    verify(directCommit, never()).filterAndCommit(anyMap());
    verify(directCommit).close();
    verify(table).newCommit("direct-user");
  }

  @Test
  @DisplayName("NORMAL failure retries once with a fresh filterAndCommit")
  void testNormalFailureFallsBackWithFreshCommit() throws Exception {
    AppendOnlyFileStoreTable table = mockOrdinaryAppendTable();
    TableCommitImpl directCommit = mock(TableCommitImpl.class);
    TableCommitImpl fallbackCommit = mock(TableCommitImpl.class);
    List<CommitMessage> messages = Collections.singletonList(mock(CommitMessage.class));
    RuntimeException directFailure = new RuntimeException("direct-failure");
    when(table.name()).thenReturn("fallback-table");
    when(table.newCommit("fallback-user")).thenReturn(directCommit, fallbackCommit);
    doThrow(directFailure).when(directCommit).commit(102L, messages);
    when(fallbackCommit.filterAndCommit(Collections.singletonMap(102L, messages))).thenReturn(1);

    new PaimonTableCommit(table, Collections.emptyList(), "fallback-user", 102L)
        .commitMessages(messages, CommitMode.NORMAL);

    InOrder order = inOrder(table, directCommit, fallbackCommit);
    order.verify(table).newCommit("fallback-user");
    order.verify(directCommit).commit(102L, messages);
    order.verify(directCommit).close();
    order.verify(table).newCommit("fallback-user");
    order.verify(fallbackCommit).filterAndCommit(Collections.singletonMap(102L, messages));
    order.verify(fallbackCommit).close();
    verify(table, times(2)).newCommit("fallback-user");
  }

  @Test
  @DisplayName("RECOVERY_REPLAY mode only uses filterAndCommit")
  void testRecoveryReplayOnlyUsesFilterAndCommit() throws Exception {
    AppendOnlyFileStoreTable table = mockOrdinaryAppendTable();
    TableCommitImpl replayCommit = mock(TableCommitImpl.class);
    List<CommitMessage> messages = Collections.singletonList(mock(CommitMessage.class));
    when(table.name()).thenReturn("replay-table");
    when(table.newCommit("replay-user")).thenReturn(replayCommit);
    when(replayCommit.filterAndCommit(Collections.singletonMap(103L, messages))).thenReturn(0);

    new PaimonTableCommit(table, Collections.emptyList(), "replay-user", 103L)
        .commitMessages(messages, CommitMode.RECOVERY_REPLAY);

    verify(replayCommit, never()).commit(103L, messages);
    verify(replayCommit).filterAndCommit(Collections.singletonMap(103L, messages));
    verify(replayCommit).close();
    verify(table).newCommit("replay-user");
  }

  @Test
  @DisplayName("A direct close failure triggers the idempotent fallback")
  void testDirectCloseFailureTriggersFallback() throws Exception {
    AppendOnlyFileStoreTable table = mockOrdinaryAppendTable();
    TableCommitImpl directCommit = mock(TableCommitImpl.class);
    TableCommitImpl fallbackCommit = mock(TableCommitImpl.class);
    List<CommitMessage> messages = Collections.singletonList(mock(CommitMessage.class));
    Exception closeFailure = new Exception("direct-close-failure");
    when(table.name()).thenReturn("close-failure-table");
    when(table.newCommit("close-failure-user")).thenReturn(directCommit, fallbackCommit);
    doThrow(closeFailure).when(directCommit).close();
    when(fallbackCommit.filterAndCommit(Collections.singletonMap(106L, messages))).thenReturn(0);

    new PaimonTableCommit(table, Collections.emptyList(), "close-failure-user", 106L)
        .commitMessages(messages, CommitMode.NORMAL);

    verify(directCommit).commit(106L, messages);
    verify(fallbackCommit).filterAndCommit(Collections.singletonMap(106L, messages));
    verify(table, times(2)).newCommit("close-failure-user");
  }

  @Test
  @DisplayName("Error bypasses fallback and propagates unchanged")
  void testErrorBypassesFallback() {
    AppendOnlyFileStoreTable table = mockOrdinaryAppendTable();
    TableCommitImpl directCommit = mock(TableCommitImpl.class);
    List<CommitMessage> messages = Collections.singletonList(mock(CommitMessage.class));
    AssertionError directError = new AssertionError("direct-error");
    when(table.name()).thenReturn("error-table");
    when(table.newCommit("error-user")).thenReturn(directCommit);
    doThrow(directError).when(directCommit).commit(107L, messages);

    AssertionError failure =
        assertThrows(
            AssertionError.class,
            () ->
                new PaimonTableCommit(table, Collections.emptyList(), "error-user", 107L)
                    .commitMessages(messages, CommitMode.NORMAL));

    assertSame(directError, failure);
    verify(table).newCommit("error-user");
  }

  @Test
  @DisplayName("filterAndCommit rejects an impossible committed count")
  void testFilterAndCommitRejectsImpossibleCount() {
    AppendOnlyFileStoreTable table = mockOrdinaryAppendTable();
    TableCommitImpl replayCommit = mock(TableCommitImpl.class);
    List<CommitMessage> messages = Collections.singletonList(mock(CommitMessage.class));
    when(table.name()).thenReturn("invalid-count-table");
    when(table.newCommit("invalid-count-user")).thenReturn(replayCommit);
    when(replayCommit.filterAndCommit(Collections.singletonMap(104L, messages))).thenReturn(2);

    OptimizingCommitException failure =
        assertThrows(
            OptimizingCommitException.class,
            () ->
                new PaimonTableCommit(table, Collections.emptyList(), "invalid-count-user", 104L)
                    .commitMessages(messages, CommitMode.RECOVERY_REPLAY));

    assertTrue(failure.getMessage().contains("filterAndCommit"));
    assertTrue(failure.getMessage().contains("2"));
  }

  @Test
  @DisplayName("Dual failure keeps fallback as cause and direct failure as suppressed")
  void testDualFailurePreservesBothCauses() {
    AppendOnlyFileStoreTable table = mockOrdinaryAppendTable();
    TableCommitImpl directCommit = mock(TableCommitImpl.class);
    TableCommitImpl fallbackCommit = mock(TableCommitImpl.class);
    List<CommitMessage> messages = Collections.singletonList(mock(CommitMessage.class));
    RuntimeException directFailure = new RuntimeException("direct-failure");
    RuntimeException fallbackFailure = new RuntimeException("fallback-failure");
    when(table.name()).thenReturn("dual-failure-table");
    when(table.newCommit("dual-failure-user")).thenReturn(directCommit, fallbackCommit);
    doThrow(directFailure).when(directCommit).commit(105L, messages);
    when(fallbackCommit.filterAndCommit(Collections.singletonMap(105L, messages)))
        .thenThrow(fallbackFailure);

    OptimizingCommitException failure =
        assertThrows(
            OptimizingCommitException.class,
            () ->
                new PaimonTableCommit(table, Collections.emptyList(), "dual-failure-user", 105L)
                    .commitMessages(messages, CommitMode.NORMAL));

    assertTrue(failure.isDefinitelyNotPublished());
    assertSame(fallbackFailure, failure.getCause());
    assertEquals(1, failure.getSuppressed().length);
    assertSame(directFailure, failure.getSuppressed()[0]);
  }

  @Test
  @DisplayName("Commit after concurrent append preserves newly appended rows")
  void testCommitAfterConcurrentAppendPreservesRows(@TempDir Path warehouse) throws Exception {
    Catalog catalog = fsCatalog(warehouse);
    createTinyAppendTable(catalog, "t_concurrent_append", 5);
    Identifier id = Identifier.create("db1", "t_concurrent_append");
    List<String> rowsBeforePlan = readRowStrings(catalog.getTable(id));
    List<PaimonCompactionTask> tasks = planAndExecute(catalog, id, 1L, 50L);
    assertTrue(tasks.size() >= 1);

    appendRows(
        catalog,
        id,
        GenericRow.of(9001, BinaryString.fromString("new-a")),
        GenericRow.of(9002, BinaryString.fromString("new-b")));
    List<String> rowsAfterAppend = readRowStrings(catalog.getTable(id));

    PaimonCompactionTask first = tasks.get(0);
    new PaimonTableCommit(
            (AppendOnlyFileStoreTable) catalog.getTable(id),
            tasks,
            first.getInput().getCommitUser(),
            first.getInput().getCommitIdentifier())
        .commit();

    List<String> rowsAfterCommit = readRowStrings(catalog.getTable(id));
    assertEquals(
        rowsAfterAppend,
        rowsAfterCommit,
        "Compact commit must preserve rows appended after planning");
    assertTrue(rowsAfterCommit.containsAll(rowsBeforePlan));
    assertTrue(
        rowsAfterCommit.containsAll(Arrays.asList("9001|new-a", "9002|new-b")),
        "Rows appended after planning must remain visible after compact commit");
  }

  @ParameterizedTest
  @EnumSource(CommitMode.class)
  @DisplayName("Commit classifies a real native conflict by commit mode")
  void testCommitFailsWhenPlannedFilesWereAlreadyCompacted(CommitMode mode, @TempDir Path warehouse)
      throws Exception {
    Catalog catalog = fsCatalog(warehouse);
    createTinyAppendTable(catalog, "t_stale_plan", 5);
    Identifier id = Identifier.create("db1", "t_stale_plan");
    List<PaimonCompactionTask> staleTasks = planAndExecute(catalog, id, 1L, 60L);
    List<PaimonCompactionTask> winningTasks = planAndExecute(catalog, id, 1L, 61L);
    assertTrue(staleTasks.size() >= 1);
    assertTrue(winningTasks.size() >= 1);

    PaimonCompactionTask winning = winningTasks.get(0);
    new PaimonTableCommit(
            (AppendOnlyFileStoreTable) catalog.getTable(id),
            winningTasks,
            winning.getInput().getCommitUser(),
            winning.getInput().getCommitIdentifier())
        .commit();

    PaimonCompactionTask stale = staleTasks.get(0);
    long winningSnapshot =
        ((AppendOnlyFileStoreTable) catalog.getTable(id)).latestSnapshot().get().id();
    OptimizingCommitException ex =
        assertThrows(
            OptimizingCommitException.class,
            () ->
                new PaimonTableCommit(
                        (AppendOnlyFileStoreTable) catalog.getTable(id),
                        staleTasks,
                        stale.getInput().getCommitUser(),
                        stale.getInput().getCommitIdentifier())
                    .commit(mode));
    assertTrue(ex.getMessage().contains("Paimon"));
    assertTrue(
        Arrays.stream(ex.getCause().getStackTrace())
            .anyMatch(frame -> frame.getClassName().endsWith(".ConflictDetection")));
    assertEquals(mode == CommitMode.NORMAL, ex.isDefinitelyNotPublished());
    assertEquals(
        mode == CommitMode.NORMAL, new PaimonCommitPublicationProbe().isDefinitelyNotPublished(ex));
    assertEquals(
        winningSnapshot,
        ((AppendOnlyFileStoreTable) catalog.getTable(id)).latestSnapshot().get().id());
  }

  @Test
  @DisplayName(
      "Invalid CommitMessage bytes are surfaced as OptimizingCommitException (AMS re-plans)")
  void testInvalidCommitMessageBytesSurfacesException(@TempDir Path warehouse) throws Exception {
    Catalog catalog = fsCatalog(warehouse);
    createTinyAppendTable(catalog, "t_bad_bytes", 5);
    Identifier id = Identifier.create("db1", "t_bad_bytes");
    List<PaimonCompactionTask> tasks = planAndExecute(catalog, id, 1L, 33L);

    // Corrupt the CommitMessage bytes carried by every task so the committer cannot deserialise.
    for (PaimonCompactionTask task : tasks) {
      PaimonCompactionOutput corrupted =
          new PaimonCompactionOutput(
              new byte[] {0x7F, 0x7F, 0x7F}, /* version */ 99, 0L, 0L, 0L, 0L);
      ByteBuffer buffer = SerializationUtil.simpleSerialize(corrupted);
      byte[] bytes = new byte[buffer.remaining()];
      buffer.get(bytes);
      task.setOutputBytes(bytes);
    }

    AppendOnlyFileStoreTable t = (AppendOnlyFileStoreTable) catalog.getTable(id);
    PaimonTableCommit committer = new PaimonTableCommit(t, tasks, "user", 33L);
    org.apache.amoro.exception.OptimizingCommitException ex =
        org.junit.jupiter.api.Assertions.assertThrows(
            org.apache.amoro.exception.OptimizingCommitException.class, committer::commit);
    assertTrue(
        ex.getMessage().contains("deserialize") || ex.getMessage().contains("Paimon commit"));
  }

  @Test
  @DisplayName("Empty task collection is a no-op and creates no snapshot")
  void testEmptyCommitIsNoOp(@TempDir Path warehouse) throws Exception {
    Catalog catalog = fsCatalog(warehouse);
    createTinyAppendTable(catalog, "t_noop", 3);
    Identifier id = Identifier.create("db1", "t_noop");
    AppendOnlyFileStoreTable t = (AppendOnlyFileStoreTable) catalog.getTable(id);
    long snapshotBefore = t.snapshotManager().latestSnapshot().id();

    PaimonTableCommit committer = new PaimonTableCommit(t, Collections.emptyList(), "user", 1L);
    committer.commit();

    AppendOnlyFileStoreTable after = (AppendOnlyFileStoreTable) catalog.getTable(id);
    assertEquals(snapshotBefore, after.snapshotManager().latestSnapshot().id());
  }

  @Test
  @DisplayName("Non-empty commit rejects non-positive commit identifier")
  void testCommitRejectsNonPositiveCommitIdentifier(@TempDir Path warehouse) throws Exception {
    Catalog catalog = fsCatalog(warehouse);
    createTinyAppendTable(catalog, "t_bad_identifier", 5);
    Identifier id = Identifier.create("db1", "t_bad_identifier");
    List<PaimonCompactionTask> tasks = planAndExecute(catalog, id, 1L, 71L);
    assertTrue(tasks.size() >= 1);
    AppendOnlyFileStoreTable table = (AppendOnlyFileStoreTable) catalog.getTable(id);
    long snapshotBefore = table.snapshotManager().latestSnapshot().id();

    OptimizingCommitException ex =
        assertThrows(
            OptimizingCommitException.class,
            () ->
                new PaimonTableCommit(table, tasks, tasks.get(0).getInput().getCommitUser(), 0L)
                    .commit());
    assertTrue(ex.getMessage().contains("must be > 0"));
    assertEquals(
        snapshotBefore,
        ((AppendOnlyFileStoreTable) catalog.getTable(id)).snapshotManager().latestSnapshot().id(),
        "Invalid commit identifier must not create a snapshot");
  }

  @Test
  @DisplayName("Non-empty commit rejects missing commit user")
  void testCommitRejectsMissingCommitUser(@TempDir Path warehouse) throws Exception {
    Catalog catalog = fsCatalog(warehouse);
    createTinyAppendTable(catalog, "t_bad_user", 5);
    Identifier id = Identifier.create("db1", "t_bad_user");
    List<PaimonCompactionTask> tasks = planAndExecute(catalog, id, 1L, 72L);
    assertTrue(tasks.size() >= 1);
    AppendOnlyFileStoreTable table = (AppendOnlyFileStoreTable) catalog.getTable(id);
    long snapshotBefore = table.snapshotManager().latestSnapshot().id();

    OptimizingCommitException ex =
        assertThrows(
            OptimizingCommitException.class,
            () -> new PaimonTableCommit(table, tasks, "", commitIdentifier(tasks)).commit());
    assertTrue(ex.getMessage().contains("commit user must not be empty"));
    assertEquals(
        snapshotBefore,
        ((AppendOnlyFileStoreTable) catalog.getTable(id)).snapshotManager().latestSnapshot().id(),
        "Missing commit user must not create a snapshot");
  }

  @Test
  @DisplayName("Missing CommitMessage on a success task fails instead of partially committing")
  void testMissingCommitMessageFailsFast(@TempDir Path warehouse) throws Exception {
    Catalog catalog = fsCatalog(warehouse);
    createTinyAppendTable(catalog, "t_missing_output", 5);
    Identifier id = Identifier.create("db1", "t_missing_output");
    List<PaimonCompactionTask> tasks = planAndExecute(catalog, id, 1L, 70L);
    assertTrue(tasks.size() >= 1);
    AppendOnlyFileStoreTable table = (AppendOnlyFileStoreTable) catalog.getTable(id);
    long snapshotBefore = table.snapshotManager().latestSnapshot().id();

    PaimonCompactionTask missingOutput =
        new PaimonCompactionTask(1L, "missing", tasks.get(0).getInput(), new HashMap<>());
    List<PaimonCompactionTask> tasksWithMissingOutput = new ArrayList<>(tasks);
    tasksWithMissingOutput.add(missingOutput);

    OptimizingCommitException ex =
        assertThrows(
            OptimizingCommitException.class,
            () ->
                new PaimonTableCommit(
                        table,
                        tasksWithMissingOutput,
                        tasks.get(0).getInput().getCommitUser(),
                        commitIdentifier(tasks))
                    .commit());
    assertTrue(ex.getMessage().contains("has no Paimon CommitMessage"));
    assertEquals(
        snapshotBefore,
        ((AppendOnlyFileStoreTable) catalog.getTable(id)).snapshotManager().latestSnapshot().id(),
        "Commit must not create a snapshot when any success task output is missing");
  }

  @Test
  @DisplayName(
      "Pre-commit guard atomically rejects duplicate deleted DV index files in same partition")
  void testRejectsDuplicateDeletedDvIndexAcrossTasksInSamePartition(@TempDir Path warehouse)
      throws Exception {
    Catalog catalog = fsCatalog(warehouse);
    catalog.createDatabase("db1", true);
    Identifier id = Identifier.create("db1", "t_dup_dv_delete");
    catalog.createTable(
        id,
        Schema.newBuilder()
            .column("id", DataTypes.INT())
            .column("name", DataTypes.STRING())
            .option("bucket", "-1")
            .option("deletion-vectors.enabled", "true")
            .option("write-only", "true")
            .option(PaimonOptimizingEligibility.SELF_OPTIMIZING_ENABLED, "true")
            .build(),
        true);
    appendRows(catalog, id, GenericRow.of(1, BinaryString.fromString("a")));
    appendRows(catalog, id, GenericRow.of(2, BinaryString.fromString("b")));
    AppendOnlyFileStoreTable table = (AppendOnlyFileStoreTable) catalog.getTable(id);
    long snapshotBefore = table.snapshotManager().latestSnapshot().id();

    org.apache.paimon.index.IndexFileMeta sharedDeletedIndex =
        new org.apache.paimon.index.IndexFileMeta(
            org.apache.paimon.deletionvectors.DeletionVectorsIndexFile.DELETION_VECTORS_INDEX,
            "index-shared-conflict",
            64L,
            1L,
            new java.util.LinkedHashMap<>(),
            null);
    CommitMessageSerializer serializer = new CommitMessageSerializer();
    List<PaimonCompactionTask> conflictingTasks = new ArrayList<>();
    for (int i = 0; i < 2; i++) {
      CommitMessageImpl msg =
          new CommitMessageImpl(
              org.apache.paimon.data.BinaryRow.EMPTY_ROW,
              0,
              -1,
              org.apache.paimon.io.DataIncrement.emptyIncrement(),
              new org.apache.paimon.io.CompactIncrement(
                  Collections.emptyList(),
                  Collections.emptyList(),
                  Collections.emptyList(),
                  Collections.emptyList(),
                  Collections.singletonList(sharedDeletedIndex)));
      PaimonCompactionOutput out =
          new PaimonCompactionOutput(
              serializer.serialize(msg), serializer.getVersion(), 0L, 0L, 0L, 0L);
      ByteBuffer buf = SerializationUtil.simpleSerialize(out);
      byte[] bytes = new byte[buf.remaining()];
      buf.get(bytes);
      PaimonCompactionTask task = new PaimonCompactionTask(1L, "p-" + i, null, new HashMap<>());
      task.setOutputBytes(bytes);
      conflictingTasks.add(task);
    }

    for (CommitMode mode : Arrays.asList(CommitMode.NORMAL, CommitMode.RECOVERY_REPLAY)) {
      OptimizingCommitException ex =
          assertThrows(
              OptimizingCommitException.class,
              () -> new PaimonTableCommit(table, conflictingTasks, "amoro-user", 88L).commit(mode));
      assertTrue(ex.getMessage().contains("index-shared-conflict"));
    }
    assertEquals(
        snapshotBefore,
        ((AppendOnlyFileStoreTable) catalog.getTable(id)).snapshotManager().latestSnapshot().id(),
        "Conflicting deleted DV index batch must fail atomically before creating any snapshot");
  }

  private static AppendOnlyFileStoreTable mockOrdinaryAppendTable() {
    AppendOnlyFileStoreTable table = mock(AppendOnlyFileStoreTable.class);
    when(table.coreOptions())
        .thenReturn(CoreOptions.fromMap(Collections.singletonMap("bucket", "-1")));
    return table;
  }

  @Test
  @DisplayName(
      "Pre-commit guard rejects duplicate deleted DV index files across different partitions")
  void testRejectsDuplicateDeletedDvIndexAcrossDifferentPartitions(@TempDir Path warehouse)
      throws Exception {
    Catalog catalog = fsCatalog(warehouse);
    catalog.createDatabase("db1", true);
    Identifier id = Identifier.create("db1", "t_dup_dv_cross_partition");
    catalog.createTable(
        id,
        Schema.newBuilder()
            .column("dt", DataTypes.STRING())
            .column("id", DataTypes.INT())
            .partitionKeys("dt")
            .option("bucket", "-1")
            .option("deletion-vectors.enabled", "true")
            .option("write-only", "true")
            .option(PaimonOptimizingEligibility.SELF_OPTIMIZING_ENABLED, "true")
            .build(),
        true);
    appendRows(catalog, id, GenericRow.of(BinaryString.fromString("p1"), 1));
    appendRows(catalog, id, GenericRow.of(BinaryString.fromString("p2"), 2));
    AppendOnlyFileStoreTable table = (AppendOnlyFileStoreTable) catalog.getTable(id);
    long snapshotBefore = table.snapshotManager().latestSnapshot().id();

    org.apache.paimon.index.IndexFileMeta sharedDeletedIndex =
        new org.apache.paimon.index.IndexFileMeta(
            org.apache.paimon.deletionvectors.DeletionVectorsIndexFile.DELETION_VECTORS_INDEX,
            "index-cross-partition-dup",
            64L,
            1L,
            new java.util.LinkedHashMap<>(),
            null);
    CommitMessageSerializer serializer = new CommitMessageSerializer();
    List<PaimonCompactionTask> conflictingTasks = new ArrayList<>();
    for (String part : Arrays.asList("p1", "p2")) {
      CommitMessageImpl msg =
          new CommitMessageImpl(
              org.apache.paimon.data.BinaryRow.singleColumn(BinaryString.fromString(part)),
              0,
              -1,
              org.apache.paimon.io.DataIncrement.emptyIncrement(),
              new org.apache.paimon.io.CompactIncrement(
                  Collections.emptyList(),
                  Collections.emptyList(),
                  Collections.emptyList(),
                  Collections.emptyList(),
                  Collections.singletonList(sharedDeletedIndex)));
      PaimonCompactionOutput out =
          new PaimonCompactionOutput(
              serializer.serialize(msg), serializer.getVersion(), 0L, 0L, 0L, 0L);
      ByteBuffer buf = SerializationUtil.simpleSerialize(out);
      byte[] bytes = new byte[buf.remaining()];
      buf.get(bytes);
      PaimonCompactionTask task = new PaimonCompactionTask(1L, "dt=" + part, null, new HashMap<>());
      task.setOutputBytes(bytes);
      conflictingTasks.add(task);
    }

    OptimizingCommitException ex =
        assertThrows(
            OptimizingCommitException.class,
            () ->
                new PaimonTableCommit(table, conflictingTasks, "amoro-user", 89L)
                    .commit(CommitMode.NORMAL));
    assertTrue(
        ex.getMessage().contains("Duplicate deleted deletion-vector index file")
            && ex.getMessage().contains("index-cross-partition-dup"),
        "Pre-commit guard must reject duplicate deleted index file globally before native commit: "
            + ex.getMessage());
    assertEquals(
        snapshotBefore,
        ((AppendOnlyFileStoreTable) catalog.getTable(id)).snapshotManager().latestSnapshot().id());
  }

  @Test
  @DisplayName("Write-only append commits avoid creating the asynchronous expiration executor")
  void testWriteOnlyCommitAppliesSyncExpireOverride(@TempDir Path warehouse) throws Exception {
    Catalog catalog = fsCatalog(warehouse);
    catalog.createDatabase("db1", true);
    Identifier id = Identifier.create("db1", "t_commit_overrides");
    catalog.createTable(
        id,
        Schema.newBuilder()
            .column("id", DataTypes.INT())
            .option("bucket", "-1")
            .option("write-only", "true")
            .option("snapshot.expire.execution-mode", "async")
            .option(PaimonOptimizingEligibility.SELF_OPTIMIZING_ENABLED, "true")
            .build(),
        true);
    AppendOnlyFileStoreTable raw = (AppendOnlyFileStoreTable) catalog.getTable(id);
    PaimonTableCommit committer = new PaimonTableCommit(raw, Collections.emptyList(), "user", 1L);
    java.lang.reflect.Field tableField = PaimonTableCommit.class.getDeclaredField("table");
    tableField.setAccessible(true);
    AppendOnlyFileStoreTable bound = (AppendOnlyFileStoreTable) tableField.get(committer);
    assertTrue(bound.coreOptions().writeOnly(), "Committer table copy must force write-only=true");
    assertEquals(
        CoreOptions.ExpireExecutionMode.SYNC,
        bound.coreOptions().toConfiguration().get(CoreOptions.SNAPSHOT_EXPIRE_EXECUTION_MODE),
        "Committer table copy must force snapshot.expire.execution-mode=sync to avoid expire-main-thread");
  }

  @Test
  void testInFlightAppendCommitKeepsNativeExpirationAfterWriteOnlyIsDisabled(
      @TempDir Path warehouse) throws Exception {
    try (Catalog catalog = fsCatalog(warehouse)) {
      String tableName = "append_retention";
      createTinyAppendTable(catalog, tableName, 6);
      Identifier id = Identifier.create("db1", tableName);
      catalog.alterTable(
          id,
          Arrays.asList(
              SchemaChange.setOption("snapshot.num-retained.min", "1"),
              SchemaChange.setOption("snapshot.num-retained.max", "1"),
              SchemaChange.setOption("snapshot.expire.execution-mode", "sync")),
          false);
      List<PaimonCompactionTask> tasks = planAndExecute(catalog, id, 1L, 42L);
      assertFalse(tasks.isEmpty());

      Catalog cachingCatalog = CachingCatalog.tryToCreate(catalog, new Options());
      PaimonCatalog amoroCatalog = new PaimonCatalog(cachingCatalog, "test");
      amoroCatalog.loadTable("db1", tableName);
      catalog.alterTable(id, SchemaChange.setOption("write-only", "false"), false);

      PaimonTable cached = (PaimonTable) amoroCatalog.loadTable("db1", tableName);
      AppendOnlyFileStoreTable stale = (AppendOnlyFileStoreTable) cached.originalTable();
      assertTrue(stale.coreOptions().writeOnly());
      long earliestBefore = stale.snapshotManager().earliestSnapshotId();
      long latestBefore = stale.snapshotManager().latestSnapshotId();
      List<String> expectedRows = readRowStrings(stale);

      PaimonFormatLifecyclePlugin plugin = new PaimonFormatLifecyclePlugin();
      plugin.open(Collections.emptyMap());
      ActionDescriptor descriptor =
          ActionDescriptor.builder(
                  TableActionClass.REWRITE_DATA,
                  TableActionClass.REWRITE_DATA.defaultActionName(),
                  ActionUrgency.REWRITE)
              .build();
      plugin
          .createCommitter(
              ActionCommitContext.builder(cached, descriptor)
                  .targetVersionId(latestBefore)
                  .successTasks(tasks)
                  .build())
          .orElseThrow(AssertionError::new)
          .commit();

      catalog.invalidateTable(id);
      AppendOnlyFileStoreTable result = (AppendOnlyFileStoreTable) catalog.getTable(id);
      assertEquals(latestBefore + 1, result.snapshotManager().latestSnapshotId());
      assertEquals(latestBefore + 1, result.snapshotManager().earliestSnapshotId());
      assertFalse(result.snapshotManager().snapshotExists(earliestBefore));
      assertEquals(expectedRows, readRowStrings(result));
    }
  }
}
