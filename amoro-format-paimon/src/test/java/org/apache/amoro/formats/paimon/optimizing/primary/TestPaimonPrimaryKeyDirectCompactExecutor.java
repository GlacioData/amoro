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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.apache.amoro.config.OptimizingConfig;
import org.apache.amoro.formats.paimon.PaimonCatalogFactory;
import org.apache.amoro.formats.paimon.PaimonTable;
import org.apache.amoro.formats.paimon.optimizing.PaimonOptimizingEligibility;
import org.apache.amoro.formats.paimon.optimizing.plan.PaimonPrimaryKeyOptimizingPlanner;
import org.apache.amoro.optimizing.OptimizingPlanResult;
import org.apache.amoro.optimizing.OptimizingType;
import org.apache.amoro.optimizing.TaskProperties;
import org.apache.amoro.table.TableIdentifier;
import org.apache.amoro.utils.SerializationUtil;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.security.UserGroupInformation;
import org.apache.paimon.CoreOptions;
import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.fs.FileIO;
import org.apache.paimon.fs.FileStatus;
import org.apache.paimon.fs.PositionOutputStream;
import org.apache.paimon.fs.SeekableInputStream;
import org.apache.paimon.options.CatalogOptions;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.FileStoreTableFactory;
import org.apache.paimon.table.Table;
import org.apache.paimon.table.sink.BatchTableCommit;
import org.apache.paimon.table.sink.BatchTableWrite;
import org.apache.paimon.table.sink.BatchWriteBuilder;
import org.apache.paimon.table.sink.CommitMessage;
import org.apache.paimon.table.sink.TableWriteImpl;
import org.apache.paimon.table.source.ReadBuilder;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowKind;
import org.apache.paimon.utils.SerializationUtils;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.io.InterruptedIOException;
import java.lang.management.ManagementFactory;
import java.lang.management.ThreadMXBean;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.PrivilegedExceptionAction;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.FutureTask;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.Stream;

@DisplayName("P-04 Paimon primary-key compaction worker pool")
class TestPaimonPrimaryKeyDirectCompactExecutor {

  private static final Pattern BUCKET_DATA_FILE =
      Pattern.compile(".*/bucket-(\\d+)/data-[^/]+\\.parquet$");

  @Test
  @DisplayName("real and no-op compactions reuse a warmed worker and match the native baseline")
  void realAndNoOpCompactionReuseWorkerAndMatchAsyncBaseline(@TempDir Path warehouse)
      throws Exception {
    Path directWarehouse = warehouse.resolve("direct");
    Path asyncWarehouse = warehouse.resolve("async");
    ThreadMXBean threadMxBean = ManagementFactory.getThreadMXBean();
    PaimonPrimaryKeyCompactionPool pool = new PaimonPrimaryKeyCompactionPool(1);

    try (Catalog directCatalog = fsCatalog(directWarehouse);
        Catalog asyncCatalog = fsCatalog(asyncWarehouse)) {
      Map<String, String> opts = dvPrimaryKeyOptions(1);
      Identifier directWarmupId = createPkTable(directCatalog, "t_warmup_direct", opts);
      writeOverlappingBatches(directCatalog.getTable(directWarmupId));
      runSinglePlannedTask(directCatalog, directWarmupId, pool);

      Identifier asyncWarmupId = createPkTable(asyncCatalog, "t_warmup_async", opts);
      writeOverlappingBatches(asyncCatalog.getTable(asyncWarmupId));
      runSingleBucketDefaultAsync((FileStoreTable) asyncCatalog.getTable(asyncWarmupId));

      int iterations = 10;
      List<Identifier> directTables = new ArrayList<>(iterations);
      List<Identifier> asyncTables = new ArrayList<>(iterations);
      for (int i = 0; i < iterations; i++) {
        Identifier dId = createPkTable(directCatalog, "t_direct_" + i, opts);
        writeOverlappingBatches(directCatalog.getTable(dId));
        directTables.add(dId);

        Identifier aId = createPkTable(asyncCatalog, "t_async_" + i, opts);
        writeOverlappingBatches(asyncCatalog.getTable(aId));
        asyncTables.add(aId);
      }

      // Measure un-injected Paimon BatchTableWrite baseline: each writer with actual compaction
      // starts a "<caller>-compaction-thread-1" OS thread.
      Set<String> asyncThreadsObserved = ConcurrentHashMap.newKeySet();
      AtomicReference<Long> asyncStartedDeltaRef = new AtomicReference<>(0L);
      runOnNamedThread(
          "p04-baseline-worker",
          () -> {
            long startedBeforeAsync = threadMxBean.getTotalStartedThreadCount();
            for (Identifier aId : asyncTables) {
              FileStoreTable rawTable = (FileStoreTable) asyncCatalog.getTable(aId);
              InterceptingFileIO probeIo =
                  new InterceptingFileIO(rawTable.fileIO())
                      .onDataRead(
                          path -> {
                            asyncThreadsObserved.add(Thread.currentThread().getName());
                          });
              FileStoreTable probed = reopenWithFileIO(rawTable, probeIo);
              List<CommitMessage> messages = runSingleBucketDefaultAsync(probed);
              try (BatchTableCommit commit = rawTable.newBatchWriteBuilder().newCommit()) {
                commit.commit(messages);
              }
            }
            asyncStartedDeltaRef.set(
                threadMxBean.getTotalStartedThreadCount() - startedBeforeAsync);
          });
      long asyncStartedDelta = asyncStartedDeltaRef.get();
      assertTrue(
          asyncStartedDelta >= iterations,
          "Default un-injected BatchTableWrite should spawn >= "
              + iterations
              + " compaction threads, got delta="
              + asyncStartedDelta);
      assertTrue(
          asyncThreadsObserved.stream()
              .anyMatch(name -> name.startsWith("p04-baseline-worker-compaction-thread-")),
          "Expected default async compaction to execute on <caller>-compaction-thread-*, got "
              + asyncThreadsObserved);

      // After warmup these compactions reuse the same worker without starting more Java threads.
      Set<String> directThreadsObserved = ConcurrentHashMap.newKeySet();
      AtomicBoolean sawLiveCompactionThread = new AtomicBoolean(false);
      AtomicReference<Long> directStartedDeltaRef = new AtomicReference<>(-1L);
      runOnNamedThread(
          "p04-direct-worker",
          () -> {
            long startedBeforeDirect = threadMxBean.getTotalStartedThreadCount();
            for (Identifier dId : directTables) {
              FileStoreTable rawTable = (FileStoreTable) directCatalog.getTable(dId);
              InterceptingFileIO probeIo =
                  new InterceptingFileIO(rawTable.fileIO())
                      .onDataRead(
                          path -> {
                            directThreadsObserved.add(Thread.currentThread().getName());
                            if (hasLiveThreadMatching("p04-direct-worker-compaction")) {
                              sawLiveCompactionThread.set(true);
                            }
                          })
                      .onDataWrite(
                          path -> {
                            directThreadsObserved.add(Thread.currentThread().getName());
                            if (hasLiveThreadMatching("p04-direct-worker-compaction")) {
                              sawLiveCompactionThread.set(true);
                            }
                          });
              FileStoreTable probed = reopenWithFileIO(rawTable, probeIo);
              OptimizingPlanResult<PaimonPrimaryKeyCompactionTask> plan =
                  planMinor(probed, dId.getObjectName());
              assertEquals(1, plan.getTasks().size());
              PaimonPrimaryKeyCompactionTask task = plan.getTasks().get(0);
              PaimonPrimaryKeyCompactionOutput output =
                  new PaimonPrimaryKeyCompactionExecutor(task.getInput(), null, pool).execute();
              assertTrue(output.getProducedFileCount() > 0);
              setTaskOutput(task, output);
              new PaimonPrimaryKeyTableCommit(
                      wrap(rawTable, dId.getObjectName()),
                      rawTable,
                      Collections.singletonList(task))
                  .commit();
            }
            directStartedDeltaRef.set(
                threadMxBean.getTotalStartedThreadCount() - startedBeforeDirect);
          });
      long directStartedDelta = directStartedDeltaRef.get();
      assertEquals(
          0L,
          directStartedDelta,
          "Warm pool must spawn zero Java threads across " + iterations + " real PK compactions");
      assertEquals(
          Collections.singleton(PaimonPrimaryKeyCompactionPool.THREAD_PREFIX + "1"),
          directThreadsObserved,
          "Compaction I/O must run on the reused pool worker");
      assertFalse(
          sawLiveCompactionThread.get(),
          "No <caller>-compaction thread may exist during synchronous PK compaction");

      // Verify identical merged rows and file counts across all 10 tables vs async baseline.
      for (int i = 0; i < iterations; i++) {
        FileStoreTable directFinal = (FileStoreTable) directCatalog.getTable(directTables.get(i));
        FileStoreTable asyncFinal = (FileStoreTable) asyncCatalog.getTable(asyncTables.get(i));
        assertEquals(readAllRows(asyncFinal), readAllRows(directFinal));
        assertEquals(
            listBucketDataFiles(asyncFinal, 0).size(), listBucketDataFiles(directFinal, 0).size());
      }

      // Measure no-op compaction (already fully compacted single max-level run + stale FULL skip):
      // zero threads spawned and empty commit messages.
      FileStoreTable compactedTable = (FileStoreTable) directCatalog.getTable(directTables.get(0));
      long snapId = compactedTable.latestSnapshot().get().id();
      PaimonPrimaryKeyCompactionInput noOpMinorInput =
          new PaimonPrimaryKeyCompactionInput(
              wrap(compactedTable, "t_noop_minor"),
              Collections.singletonList(
                  new PaimonBucketCompactionUnit(
                      SerializationUtils.serializeBinaryRow(BinaryRow.EMPTY_ROW),
                      0,
                      1L,
                      1L,
                      1L,
                      1L)),
              OptimizingType.MINOR,
              false,
              snapId,
              "noop-user",
              1L);
      AtomicReference<Long> noOpStartedDeltaRef = new AtomicReference<>(-1L);
      runOnNamedThread(
          "p04-noop-worker",
          () -> {
            long startedBeforeNoOp = threadMxBean.getTotalStartedThreadCount();
            for (int i = 0; i < 5; i++) {
              PaimonPrimaryKeyCompactionOutput out =
                  new PaimonPrimaryKeyCompactionExecutor(noOpMinorInput, null, pool).execute();
              assertEquals(0L, out.getProducedFileCount());
              assertEquals(0L, out.getCompactedFileCount());
            }
            noOpStartedDeltaRef.set(threadMxBean.getTotalStartedThreadCount() - startedBeforeNoOp);
          });
      assertEquals(0L, noOpStartedDeltaRef.get(), "No-op compactions must reuse the warm pool");
    }
  }

  @Test
  @DisplayName(
      "closing the native writer leaves ownership of the injected executor with its caller")
  void closeOwnershipRetainedByExecutorNotWriter(@TempDir Path warehouse) throws Exception {
    try (Catalog catalog = fsCatalog(warehouse)) {
      Identifier id = createPkTable(catalog, "t_close_ownership", dvPrimaryKeyOptions(1));
      writeOverlappingBatches(catalog.getTable(id));
      FileStoreTable table = (FileStoreTable) catalog.getTable(id);

      FileStoreTable compactTable =
          table.copyWithoutTimeTravel(
              PaimonPrimaryKeyOptions.compactionWriteOverrides(table.options()));
      PaimonSynchronousCompactExecutor customDirect = new PaimonSynchronousCompactExecutor();
      try (org.apache.paimon.disk.IOManager ioManager =
              org.apache.paimon.disk.IOManager.create(warehouse.resolve("spill").toString());
          BatchTableWrite write =
              compactTable.newBatchWriteBuilder().newWrite().withIOManager(ioManager)) {
        TableWriteImpl<?> tableWrite = (TableWriteImpl<?>) write;
        tableWrite.withCompactExecutor(customDirect);
        write.compact(BinaryRow.EMPTY_ROW, 0, true);
        assertFalse(write.prepareCommit().isEmpty());
      }
      // AbstractFileStoreWrite#withCompactExecutor sets closeCompactExecutorWhenLeaving = false,
      // so closing BatchTableWrite must NOT shut down the caller-owned executor.
      assertFalse(customDirect.isShutdown());
      assertFalse(customDirect.isTerminated());

      customDirect.shutdown();
      assertTrue(customDirect.isShutdown());
      assertTrue(customDirect.isTerminated());
      assertTrue(customDirect.awaitTermination(1, TimeUnit.SECONDS));
      assertThrows(RejectedExecutionException.class, () -> customDirect.execute(() -> {}));
    }
  }

  @Test
  @DisplayName(
      "compaction IOException and Error propagate exact causes and clean up partial files and IOManager spill dirs")
  void compactionExceptionPropagatesCleanlyAndCleansResources(@TempDir Path warehouse)
      throws Exception {
    Path spillDir = warehouse.resolve("spill");
    try (Catalog catalog = fsCatalog(warehouse.resolve("wh"))) {
      Identifier id = createPkTable(catalog, "t_fail_cleanup", dvPrimaryKeyOptions(1));
      writeOverlappingBatches(catalog.getTable(id));
      FileStoreTable rawTable = (FileStoreTable) catalog.getTable(id);
      Set<String> committedFilesBefore = listBucketDataFiles(rawTable, 0);
      assertEquals(2, committedFilesBefore.size());

      // 1. Checked IOException thrown mid-compaction after output file was already created on disk.
      AtomicBoolean wroteOutputBeforeFail = new AtomicBoolean(false);
      IOException injectedIoError = new IOException("simulated object-store write close failure");
      InterceptingFileIO failingWriteIo =
          new InterceptingFileIO(rawTable.fileIO())
              .onDataWrite(path -> wroteOutputBeforeFail.set(true))
              .onDataWriteClose(
                  path -> {
                    assertTrue(rawTable.fileIO().exists(path));
                    throw injectedIoError;
                  });
      FileStoreTable failingTable = reopenWithFileIO(rawTable, failingWriteIo);
      PaimonPrimaryKeyCompactionInput failInput =
          planMinor(failingTable, id.getObjectName()).getTasks().get(0).getInput();

      PaimonPrimaryKeyCompactionExecutorFactory factory =
          new PaimonPrimaryKeyCompactionExecutorFactory();
      factory.initialize(
          Collections.singletonMap(TaskProperties.DISK_STORAGE_PATH, spillDir.toString()));

      IllegalStateException ex =
          assertThrows(
              IllegalStateException.class, () -> factory.createExecutor(failInput).execute());
      assertTrue(ex.getMessage().contains("Failed to execute Paimon primary-key compaction."));
      assertTrue(ex.getCause() instanceof ExecutionException);
      assertTrue(containsCause(ex, injectedIoError));
      assertTrue(wroteOutputBeforeFail.get());
      assertEquals(
          committedFilesBefore,
          listBucketDataFiles(rawTable, 0),
          "Partial compaction output files must be aborted on failure");
      assertEmptySpillDir(spillDir);

      // 2. Error (e.g. AssertionError) thrown inside CompactTask#call() is also captured by
      // DirectCompactFuture just like FutureTask and cleans up resources without leaking.
      AssertionError injectedError = new AssertionError("simulated codec assertion failure");
      InterceptingFileIO failingErrorIo =
          new InterceptingFileIO(rawTable.fileIO())
              .onDataRead(
                  path -> {
                    throw injectedError;
                  });
      PaimonPrimaryKeyCompactionInput errorInput =
          planMinor(reopenWithFileIO(rawTable, failingErrorIo), id.getObjectName())
              .getTasks()
              .get(0)
              .getInput();
      IllegalStateException errWrapped =
          assertThrows(
              IllegalStateException.class, () -> factory.createExecutor(errorInput).execute());
      assertTrue(errWrapped.getCause() instanceof ExecutionException);
      assertSame(injectedError, errWrapped.getCause().getCause());
      assertEquals(committedFilesBefore, listBucketDataFiles(rawTable, 0));
      assertEmptySpillDir(spillDir);
    }
  }

  @Test
  @DisplayName(
      "cancellation and worker-thread interruption before and during slow compaction abort promptly without leaks")
  void cancellationAndInterruptionBeforeAndDuringCompaction(@TempDir Path warehouse)
      throws Exception {
    Path spillDir = warehouse.resolve("spill");
    PaimonPrimaryKeyCompactionPool pool = new PaimonPrimaryKeyCompactionPool(1);
    try (Catalog catalog = fsCatalog(warehouse.resolve("wh"))) {
      Identifier id = createPkTable(catalog, "t_cancel_interrupt", dvPrimaryKeyOptions(1));
      writeOverlappingBatches(catalog.getTable(id));
      FileStoreTable rawTable = (FileStoreTable) catalog.getTable(id);
      Set<String> committedFilesBefore = listBucketDataFiles(rawTable, 0);

      // Mode A: Pre-interrupted worker thread before execute() fails fast without reading data and
      // preserves Thread.currentThread().isInterrupted().
      AtomicInteger modeADataReads = new AtomicInteger();
      FileStoreTable modeATable =
          reopenWithFileIO(
              rawTable,
              new InterceptingFileIO(rawTable.fileIO())
                  .onDataRead(path -> modeADataReads.incrementAndGet()));
      PaimonPrimaryKeyCompactionInput modeAInput =
          planMinor(modeATable, id.getObjectName()).getTasks().get(0).getInput();
      AtomicBoolean modeAPreservedInterrupt = new AtomicBoolean(false);
      AtomicReference<Throwable> modeAError = new AtomicReference<>();
      runOnNamedThread(
          "p04-pre-interrupted",
          () -> {
            Thread.currentThread().interrupt();
            try {
              new PaimonPrimaryKeyCompactionExecutor(
                      modeAInput, new String[] {spillDir.toString()}, pool)
                  .execute();
            } catch (Throwable t) {
              modeAError.set(t);
              modeAPreservedInterrupt.set(Thread.currentThread().isInterrupted());
              Thread.interrupted();
            }
          });
      assertTrue(modeAError.get() instanceof IllegalStateException);
      assertTrue(modeAPreservedInterrupt.get(), "Pre-existing thread interrupt must be preserved");
      assertEquals(0, modeADataReads.get(), "Pre-interrupted execution must not read data files");
      assertEmptySpillDir(spillDir);

      // Mode B: executor.close() called before execute() fails fast with CancellationException and
      // leaves caller thread un-interrupted.
      PaimonPrimaryKeyCompactionExecutor preClosedExecutor =
          new PaimonPrimaryKeyCompactionExecutor(
              modeAInput, new String[] {spillDir.toString()}, pool);
      preClosedExecutor.close();
      IllegalStateException preClosedEx =
          assertThrows(IllegalStateException.class, preClosedExecutor::execute);
      assertTrue(preClosedEx.getCause() instanceof CancellationException);
      assertFalse(Thread.currentThread().isInterrupted());
      assertEquals(0, modeADataReads.get());

      // Mode C: Slow reader blocked inside doCompact() interrupted via workerThread.interrupt()
      // (simulating Optimizer#stopOptimizing / FlinkExecutor#drainThenForceStop timeout interrupt).
      CountDownLatch modeCInCompaction = new CountDownLatch(1);
      CountDownLatch modeCBlockForever = new CountDownLatch(1);
      InterceptingFileIO slowInterruptIo =
          new InterceptingFileIO(rawTable.fileIO())
              .onDataRead(
                  path -> {
                    modeCInCompaction.countDown();
                    try {
                      modeCBlockForever.await(10, TimeUnit.SECONDS);
                    } catch (InterruptedException e) {
                      Thread.currentThread().interrupt();
                      throw new InterruptedIOException("Compaction stream interrupted");
                    }
                  });
      PaimonPrimaryKeyCompactionInput modeCInput =
          planMinor(reopenWithFileIO(rawTable, slowInterruptIo), id.getObjectName())
              .getTasks()
              .get(0)
              .getInput();
      AtomicBoolean modeCPreservedInterrupt = new AtomicBoolean(false);
      AtomicReference<Throwable> modeCFailure = new AtomicReference<>();
      Thread modeCWorker =
          new Thread(
              () -> {
                try {
                  new PaimonPrimaryKeyCompactionExecutor(
                          modeCInput, new String[] {spillDir.toString()}, pool)
                      .execute();
                } catch (Throwable t) {
                  modeCFailure.set(t);
                  modeCPreservedInterrupt.set(Thread.currentThread().isInterrupted());
                  Thread.interrupted();
                }
              },
              "p04-slow-interrupt-worker");
      modeCWorker.start();
      assertTrue(modeCInCompaction.await(5, TimeUnit.SECONDS));
      long interruptStartNs = System.nanoTime();
      modeCWorker.interrupt();
      modeCWorker.join(3_000L);
      long interruptLatencyMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - interruptStartNs);
      assertFalse(modeCWorker.isAlive(), "Interrupted compaction worker must terminate promptly");
      assertTrue(
          interruptLatencyMs < 1_500L,
          "Expected fast interrupt abort (< 1500ms vs 10s stall), got "
              + interruptLatencyMs
              + "ms");
      assertTrue(modeCFailure.get() instanceof IllegalStateException);
      assertTrue(
          modeCPreservedInterrupt.get(),
          "External workerThread.interrupt() flag must be preserved for Optimizer drain exit");
      awaitPool(pool);
      assertEquals(committedFilesBefore, listBucketDataFiles(rawTable, 0));
      assertEmptySpillDir(spillDir);

      // Mode D: Slow reader blocked inside doCompact() cancelled concurrently via executor.close()
      // from another thread — aborts promptly, cleans partial files/spill dirs, and does not leave
      // a synthetic interrupt flag on the pooled worker thread.
      CountDownLatch modeDInCompaction = new CountDownLatch(1);
      CountDownLatch modeDBlockForever = new CountDownLatch(1);
      InterceptingFileIO slowCloseIo =
          new InterceptingFileIO(rawTable.fileIO())
              .onDataRead(
                  path -> {
                    modeDInCompaction.countDown();
                    try {
                      modeDBlockForever.await(10, TimeUnit.SECONDS);
                    } catch (InterruptedException e) {
                      Thread.currentThread().interrupt();
                      throw new InterruptedIOException("Compaction stream cancelled by close()");
                    }
                  });
      PaimonPrimaryKeyCompactionInput modeDInput =
          planMinor(reopenWithFileIO(rawTable, slowCloseIo), id.getObjectName())
              .getTasks()
              .get(0)
              .getInput();
      PaimonPrimaryKeyCompactionExecutor modeDExecutor =
          new PaimonPrimaryKeyCompactionExecutor(
              modeDInput, new String[] {spillDir.toString()}, pool);
      AtomicBoolean modeDLeftInterrupted = new AtomicBoolean(true);
      AtomicReference<Throwable> modeDFailure = new AtomicReference<>();
      Thread modeDWorker =
          new Thread(
              () -> {
                try {
                  modeDExecutor.execute();
                } catch (Throwable t) {
                  modeDFailure.set(t);
                  modeDLeftInterrupted.set(Thread.currentThread().isInterrupted());
                }
              },
              "p04-slow-close-worker");
      modeDWorker.start();
      assertTrue(modeDInCompaction.await(5, TimeUnit.SECONDS));
      long closeStartNs = System.nanoTime();
      modeDExecutor.close();
      modeDWorker.join(3_000L);
      long closeLatencyMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - closeStartNs);
      assertFalse(modeDWorker.isAlive());
      assertTrue(
          closeLatencyMs < 1_500L,
          "Expected fast close() cancellation (< 1500ms vs 10s stall), got "
              + closeLatencyMs
              + "ms");
      assertTrue(modeDFailure.get() instanceof IllegalStateException);
      assertFalse(
          modeDLeftInterrupted.get(),
          "executor.close() does not interrupt the waiting Optimizer caller");
      awaitPool(pool);
      assertEquals(committedFilesBefore, listBucketDataFiles(rawTable, 0));
      assertEmptySpillDir(spillDir);

      // Mode E: Real Java NIO FileChannel ClosedByInterruptException inside LocalFileIO when an
      // external interrupt lands right before Parquet seeks/reads the input channel.
      InterceptingFileIO nioInterruptIo =
          new InterceptingFileIO(rawTable.fileIO())
              .onDataRead(path -> Thread.currentThread().interrupt());
      PaimonPrimaryKeyCompactionInput modeEInput =
          planMinor(reopenWithFileIO(rawTable, nioInterruptIo), id.getObjectName())
              .getTasks()
              .get(0)
              .getInput();
      AtomicBoolean modeECallerInterrupted = new AtomicBoolean(false);
      AtomicReference<Throwable> modeEFailure = new AtomicReference<>();
      runOnNamedThread(
          "p04-nio-channel-interrupt-worker",
          () -> {
            try {
              new PaimonPrimaryKeyCompactionExecutor(
                      modeEInput, new String[] {spillDir.toString()}, pool)
                  .execute();
            } catch (Throwable t) {
              modeEFailure.set(t);
              modeECallerInterrupted.set(Thread.currentThread().isInterrupted());
              Thread.interrupted();
            }
          });
      assertTrue(modeEFailure.get() instanceof IllegalStateException);
      assertTrue(
          hasCauseInstanceOf(
              modeEFailure.get(), java.nio.channels.ClosedByInterruptException.class));
      assertFalse(
          modeECallerInterrupted.get(), "The storage worker interrupt must stay on that worker");
      assertEquals(committedFilesBefore, listBucketDataFiles(rawTable, 0));
      assertEmptySpillDir(spillDir);
    }
  }

  @Test
  @DisplayName(
      "multi-bucket units execute serially and clean up earlier buckets' uncommitted outputs on partial failure or cancellation")
  void multiBucketUnitsExecuteSeriallyAndCleanUpOnPartialFailureOrCancellation(
      @TempDir Path warehouse) throws Exception {
    Path spillDir = warehouse.resolve("spill");
    ThreadMXBean threadMxBean = ManagementFactory.getThreadMXBean();
    PaimonPrimaryKeyCompactionPool pool = new PaimonPrimaryKeyCompactionPool(1);

    try (Catalog catalog = fsCatalog(warehouse.resolve("wh"))) {
      Identifier id = createPkTable(catalog, "t_multi_bucket", dvPrimaryKeyOptions(3));
      FileStoreTable rawTable = (FileStoreTable) catalog.getTable(id);
      writeMultiBucketOverlappingBatches(rawTable);

      Map<Integer, Set<String>> initialBucketFiles = new HashMap<>();
      for (int b = 0; b < 3; b++) {
        Set<String> files = listBucketDataFiles(rawTable, b);
        assertTrue(files.size() >= 2, "Bucket " + b + " should have >= 2 L0 files, got " + files);
        initialBucketFiles.put(b, files);
      }

      OptimizingPlanResult<PaimonPrimaryKeyCompactionTask> planned =
          planMinor(rawTable, id.getObjectName());
      assertEquals(3, planned.getTasks().size());
      List<PaimonBucketCompactionUnit> sortedUnits =
          planned.getTasks().stream()
              .flatMap(t -> t.getInput().getUnits().stream())
              .sorted(Comparator.comparingInt(PaimonBucketCompactionUnit::getBucket))
              .collect(Collectors.toList());
      assertEquals(
          Arrays.asList(0, 1, 2),
          sortedUnits.stream()
              .map(PaimonBucketCompactionUnit::getBucket)
              .collect(Collectors.toList()));
      long targetSnapshotId = planned.getTasks().get(0).getInput().getTargetSnapshotId();

      // 1. Partial failure at bucket 1 after bucket 0 already succeeded and wrote new output file:
      // bucket 2 must NOT start, and bucket 0's uncommitted output file MUST be deleted by close().
      List<Integer> partialFailOrder = new CopyOnWriteArrayList<>();
      InterceptingFileIO failBucket1Io =
          new InterceptingFileIO(rawTable.fileIO())
              .onDataWrite(
                  path -> {
                    Integer bucket = extractBucket(path);
                    if (bucket != null && !partialFailOrder.contains(bucket)) {
                      partialFailOrder.add(bucket);
                    }
                  })
              .onDataWriteClose(
                  path -> {
                    Integer bucket = extractBucket(path);
                    if (bucket != null && bucket == 1) {
                      throw new IOException("simulated failure in bucket-1");
                    }
                  });
      PaimonPrimaryKeyCompactionInput multiFailInput =
          new PaimonPrimaryKeyCompactionInput(
              wrap(reopenWithFileIO(rawTable, failBucket1Io), id.getObjectName()),
              sortedUnits,
              OptimizingType.MINOR,
              false,
              targetSnapshotId,
              "multi-fail-user",
              1L);
      IllegalStateException partialFailEx =
          assertThrows(
              IllegalStateException.class,
              () ->
                  new PaimonPrimaryKeyCompactionExecutor(
                          multiFailInput, new String[] {spillDir.toString()}, pool)
                      .execute());
      assertTrue(partialFailEx.getCause() instanceof ExecutionException);
      assertEquals(
          Arrays.asList(0, 1),
          partialFailOrder,
          "Bucket 2 must never start after bucket 1 fails synchronously");
      for (int b = 0; b < 3; b++) {
        assertEquals(
            initialBucketFiles.get(b),
            listBucketDataFiles(rawTable, b),
            "Uncommitted output files in bucket "
                + b
                + " must be deleted when a later bucket fails");
      }
      assertEmptySpillDir(spillDir);

      // 2. Cancellation right after bucket 0 finishes writing (before bucket 1 starts):
      // bucket 1 and bucket 2 must NOT start, and bucket 0's uncommitted output file is deleted.
      List<Integer> cancelBetweenBucketsOrder = new CopyOnWriteArrayList<>();
      AtomicReference<PaimonPrimaryKeyCompactionExecutor> cancelRef = new AtomicReference<>();
      InterceptingFileIO cancelAfterBucket0Io =
          new InterceptingFileIO(rawTable.fileIO())
              .onDataWrite(
                  path -> {
                    Integer bucket = extractBucket(path);
                    if (bucket != null && !cancelBetweenBucketsOrder.contains(bucket)) {
                      cancelBetweenBucketsOrder.add(bucket);
                    }
                  })
              .onDataWriteClose(
                  path -> {
                    Integer bucket = extractBucket(path);
                    if (bucket != null && bucket == 0) {
                      // Close the executor as bucket 0 finishes closing its compacted output file
                      // so cancellation lands right at the boundary before bucket 1 begins.
                      cancelRef.get().close();
                    }
                  });
      PaimonPrimaryKeyCompactionInput multiCancelInput =
          new PaimonPrimaryKeyCompactionInput(
              wrap(reopenWithFileIO(rawTable, cancelAfterBucket0Io), id.getObjectName()),
              sortedUnits,
              OptimizingType.MINOR,
              false,
              targetSnapshotId,
              "multi-cancel-user",
              2L);
      PaimonPrimaryKeyCompactionExecutor multiCancelExecutor =
          new PaimonPrimaryKeyCompactionExecutor(
              multiCancelInput, new String[] {spillDir.toString()}, pool);
      cancelRef.set(multiCancelExecutor);
      assertThrows(IllegalStateException.class, multiCancelExecutor::execute);
      awaitPool(pool);
      assertEquals(
          Collections.singletonList(0),
          cancelBetweenBucketsOrder,
          "Buckets 1 and 2 must not execute when cancelled right after bucket 0");
      for (int b = 0; b < 3; b++) {
        assertEquals(
            initialBucketFiles.get(b),
            listBucketDataFiles(rawTable, b),
            "Bucket " + b + " must have zero orphan output files after mid-batch cancellation");
      }
      assertEmptySpillDir(spillDir);

      // 3. Full multi-bucket success: serial order on one reused worker and valid commit output.
      List<Integer> successWriteOrder = new CopyOnWriteArrayList<>();
      Set<String> multiBucketThreads = ConcurrentHashMap.newKeySet();
      InterceptingFileIO multiSuccessIo =
          new InterceptingFileIO(rawTable.fileIO())
              .onDataWrite(
                  path -> {
                    multiBucketThreads.add(Thread.currentThread().getName());
                    Integer bucket = extractBucket(path);
                    if (bucket != null && !successWriteOrder.contains(bucket)) {
                      successWriteOrder.add(bucket);
                    }
                  });
      PaimonPrimaryKeyCompactionInput multiSuccessInput =
          new PaimonPrimaryKeyCompactionInput(
              wrap(reopenWithFileIO(rawTable, multiSuccessIo), id.getObjectName()),
              sortedUnits,
              OptimizingType.MINOR,
              false,
              targetSnapshotId,
              "multi-ok-user",
              3L);

      AtomicReference<Long> multiThreadDeltaRef = new AtomicReference<>(-1L);
      AtomicReference<PaimonPrimaryKeyCompactionOutput> multiOutputRef = new AtomicReference<>();
      runOnNamedThread(
          "p04-multi-bucket-worker",
          () -> {
            long threadsBeforeMulti = threadMxBean.getTotalStartedThreadCount();
            multiOutputRef.set(
                new PaimonPrimaryKeyCompactionExecutor(
                        multiSuccessInput, new String[] {spillDir.toString()}, pool)
                    .execute());
            multiThreadDeltaRef.set(threadMxBean.getTotalStartedThreadCount() - threadsBeforeMulti);
          });
      long multiThreadDelta = multiThreadDeltaRef.get();

      assertEquals(0L, multiThreadDelta, "Multi-bucket PK compaction must spawn 0 extra threads");
      assertEquals(
          Collections.singleton(PaimonPrimaryKeyCompactionPool.THREAD_PREFIX + "1"),
          multiBucketThreads);
      assertEquals(Arrays.asList(0, 1, 2), successWriteOrder);

      PaimonPrimaryKeyCompactionOutput multiOutput = multiOutputRef.get();
      assertNotNull(multiOutput);
      assertEquals(3, multiOutput.getCompactedBucketCount());
      assertEquals(3, multiOutput.commitMessageCount());
      assertEmptySpillDir(spillDir);

      PaimonPrimaryKeyCompactionTask multiTask =
          PaimonPrimaryKeyCompactionTask.buildTask(
              100L, "", multiSuccessInput, Collections.emptyMap());
      setTaskOutput(multiTask, multiOutput);
      new PaimonPrimaryKeyTableCommit(
              wrap(rawTable, id.getObjectName()), rawTable, Collections.singletonList(multiTask))
          .commit();

      FileStoreTable committed = (FileStoreTable) catalog.getTable(id);
      List<String> rows = readAllRows(committed);
      assertEquals(27, rows.size());
      for (int i = 0; i < 30; i++) {
        if (i % 10 == 0) {
          assertFalse(rows.contains(i + "|deleted"));
        } else {
          assertTrue(rows.contains(i + "|v2-" + i), "Missing updated row for id=" + i);
        }
      }
    }
  }

  @Test
  void socketTimeoutDoesNotInterruptReusableWorker(@TempDir Path warehouse) throws Exception {
    try (Catalog catalog = fsCatalog(warehouse.resolve("wh"))) {
      Identifier id = createPkTable(catalog, "t_socket_timeout", dvPrimaryKeyOptions(1));
      writeOverlappingBatches(catalog.getTable(id));
      FileStoreTable rawTable = (FileStoreTable) catalog.getTable(id);
      java.net.SocketTimeoutException timeout =
          new java.net.SocketTimeoutException("simulated object-store read timeout");
      FileStoreTable failingTable =
          reopenWithFileIO(
              rawTable,
              new InterceptingFileIO(rawTable.fileIO())
                  .onDataRead(
                      path -> {
                        throw timeout;
                      }));
      PaimonPrimaryKeyCompactionInput failingInput =
          planMinor(failingTable, id.getObjectName()).getTasks().get(0).getInput();
      PaimonPrimaryKeyCompactionInput healthyInput =
          planMinor(rawTable, id.getObjectName()).getTasks().get(0).getInput();
      AtomicBoolean interruptedAfterFailure = new AtomicBoolean();
      AtomicReference<Throwable> secondFailure = new AtomicReference<>();
      runOnNamedThread(
          "p04-timeout-reusable-worker",
          () -> {
            IllegalStateException failure =
                assertThrows(
                    IllegalStateException.class,
                    () -> new PaimonPrimaryKeyCompactionExecutor(failingInput).execute());
            assertTrue(containsCause(failure, timeout));
            interruptedAfterFailure.set(Thread.currentThread().isInterrupted());
            try {
              new PaimonPrimaryKeyCompactionExecutor(healthyInput).execute();
            } catch (Throwable t) {
              secondFailure.set(t);
            } finally {
              Thread.interrupted();
            }
          });
      assertFalse(
          interruptedAfterFailure.get(), "Socket timeout must not synthesize worker interruption");
      assertEquals(
          null, secondFailure.get(), "A healthy next task must execute on the reusable worker");
    }
  }

  @Test
  void workerTerminationWhileStorageReadStillBlocks(@TempDir Path warehouse) throws Exception {
    PaimonPrimaryKeyCompactionPool pool = new PaimonPrimaryKeyCompactionPool(1);
    Path spillDir = warehouse.resolve("spill");
    try (Catalog catalog = fsCatalog(warehouse.resolve("wh"))) {
      Identifier id = createPkTable(catalog, "t_worker_cancellation", dvPrimaryKeyOptions(1));
      writeOverlappingBatches(catalog.getTable(id));
      FileStoreTable raw = (FileStoreTable) catalog.getTable(id);
      CountDownLatch readStarted = new CountDownLatch(1);
      CountDownLatch allowReadToReturn = new CountDownLatch(1);
      CountDownLatch readSawInterrupt = new CountDownLatch(1);
      CountDownLatch readDone = new CountDownLatch(1);
      CountDownLatch workerDone = new CountDownLatch(1);
      AtomicReference<Thread> readThread = new AtomicReference<>();
      AtomicReference<Throwable> failure = new AtomicReference<>();
      FileStoreTable blocked =
          reopenWithFileIO(
              raw,
              new InterceptingFileIO(raw.fileIO())
                  .onDataRead(
                      path -> {
                        readThread.set(Thread.currentThread());
                        readStarted.countDown();
                        try {
                          while (true) {
                            try {
                              assertTrue(allowReadToReturn.await(30, TimeUnit.SECONDS));
                              break;
                            } catch (InterruptedException ignored) {
                              readSawInterrupt.countDown();
                            }
                          }
                          throw new IOException("Injected storage failure after release");
                        } finally {
                          readDone.countDown();
                        }
                      }));
      PaimonPrimaryKeyCompactionInput input =
          planMinor(blocked, id.getObjectName()).getTasks().get(0).getInput();
      Thread worker =
          new Thread(
              () -> {
                try {
                  new PaimonPrimaryKeyCompactionExecutor(
                          input, new String[] {spillDir.toString()}, pool)
                      .execute();
                } catch (Throwable t) {
                  failure.set(t);
                } finally {
                  workerDone.countDown();
                }
              },
              "probe-optimizer-worker");
      worker.start();
      boolean finishedWhileReadBlocked;
      try {
        assertTrue(readStarted.await(15, TimeUnit.SECONDS));
        worker.interrupt();
        assertTrue(readSawInterrupt.await(15, TimeUnit.SECONDS));
        finishedWhileReadBlocked = workerDone.await(1, TimeUnit.SECONDS);
        assertEquals(1L, readDone.getCount(), "storage read remains blocked");
        try (Stream<Path> spills = Files.list(spillDir)) {
          assertTrue(spills.findAny().isPresent(), "The running writer still owns its spill area");
        }
      } finally {
        allowReadToReturn.countDown();
        worker.join(10_000L);
      }
      assertTrue(readDone.await(10, TimeUnit.SECONDS));
      awaitPool(pool);
      assertEmptySpillDir(spillDir);
      assertFalse(worker.isAlive());
      assertTrue(failure.get() instanceof IllegalStateException);
      assertTrue(finishedWhileReadBlocked, "Optimizer worker should stop after deadline interrupt");
      assertFalse(worker == readThread.get(), "Storage read must own a separate thread");
    }
  }

  @Test
  void capacityWaitCanBeCancelledWithoutStartingAnotherWriter(@TempDir Path warehouse)
      throws Exception {
    PaimonPrimaryKeyCompactionPool pool = new PaimonPrimaryKeyCompactionPool(1);
    CountDownLatch blockerStarted = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    FutureTask<Boolean> blocker =
        new FutureTask<>(
            () -> {
              blockerStarted.countDown();
              return release.await(20, TimeUnit.SECONDS);
            });
    assertTrue(pool.submit(blocker));
    try (Catalog catalog = fsCatalog(warehouse)) {
      assertTrue(blockerStarted.await(5, TimeUnit.SECONDS));
      Identifier id = createPkTable(catalog, "t_waiting_compaction", dvPrimaryKeyOptions(1));
      writeOverlappingBatches(catalog.getTable(id));
      FileStoreTable raw = (FileStoreTable) catalog.getTable(id);
      AtomicInteger reads = new AtomicInteger();
      FileStoreTable table =
          reopenWithFileIO(
              raw,
              new InterceptingFileIO(raw.fileIO()).onDataRead(path -> reads.incrementAndGet()));
      PaimonPrimaryKeyCompactionInput input =
          planMinor(table, id.getObjectName()).getTasks().get(0).getInput();

      for (boolean close : new boolean[] {true, false}) {
        PaimonPrimaryKeyCompactionExecutor executor =
            new PaimonPrimaryKeyCompactionExecutor(input, null, pool);
        CountDownLatch calling = new CountDownLatch(1);
        CountDownLatch returned = new CountDownLatch(1);
        AtomicReference<Throwable> failure = new AtomicReference<>();
        AtomicBoolean callerInterrupted = new AtomicBoolean();
        Thread caller =
            new Thread(
                () -> {
                  calling.countDown();
                  try {
                    executor.execute();
                  } catch (Throwable t) {
                    failure.set(t);
                  } finally {
                    callerInterrupted.set(Thread.currentThread().isInterrupted());
                    returned.countDown();
                  }
                });
        caller.start();
        try {
          assertTrue(calling.await(5, TimeUnit.SECONDS));
          assertFalse(returned.await(200, TimeUnit.MILLISECONDS));
          if (close) {
            executor.close();
          } else {
            caller.interrupt();
          }
          assertTrue(returned.await(2, TimeUnit.SECONDS));
          assertTrue(failure.get() instanceof IllegalStateException);
          assertEquals(!close, callerInterrupted.get());
          assertEquals(0, reads.get(), "Cancelled waiting attempt must never open the bucket");
          assertFalse(blocker.isDone(), "Cancelling one attempt does not affect the active worker");
        } finally {
          caller.interrupt();
          caller.join(5_000L);
        }
      }

      release.countDown();
      assertTrue(blocker.get(5, TimeUnit.SECONDS));
      assertTrue(
          new PaimonPrimaryKeyCompactionExecutor(input, null, pool).execute().getProducedFileCount()
              > 0);
    } finally {
      release.countDown();
    }
  }

  @Test
  void sequentialAttemptsReuseWorkerWithTheirOwnIdentityAndTransferBothResults(
      @TempDir Path warehouse) throws Exception {
    PaimonPrimaryKeyCompactionPool pool = new PaimonPrimaryKeyCompactionPool(1);
    try (Catalog catalog = fsCatalog(warehouse)) {
      Identifier id = createPkTable(catalog, "t_pooled_identity", dvPrimaryKeyOptions(1));
      writeOverlappingBatches(catalog.getTable(id));
      FileStoreTable raw = (FileStoreTable) catalog.getTable(id);
      Set<String> users = ConcurrentHashMap.newKeySet();
      Set<ClassLoader> loaders = ConcurrentHashMap.newKeySet();
      Set<Thread> workers = ConcurrentHashMap.newKeySet();
      FileStoreTable table =
          reopenWithFileIO(
              raw,
              new InterceptingFileIO(raw.fileIO())
                  .onDataRead(
                      path -> {
                        users.add(UserGroupInformation.getCurrentUser().getUserName());
                        loaders.add(Thread.currentThread().getContextClassLoader());
                        workers.add(Thread.currentThread());
                      }));
      PaimonPrimaryKeyCompactionTask task = planMinor(table, id.getObjectName()).getTasks().get(0);
      PaimonPrimaryKeyCompactionExecutor executor =
          new PaimonPrimaryKeyCompactionExecutor(task.getInput(), null, pool);

      Thread caller = Thread.currentThread();
      ClassLoader original = caller.getContextClassLoader();
      ClassLoader firstLoader = new ClassLoader(original) {};
      ClassLoader secondLoader = new ClassLoader(original) {};
      PaimonPrimaryKeyCompactionOutput second;
      try {
        caller.setContextClassLoader(firstLoader);
        PaimonPrimaryKeyCompactionOutput first =
            UserGroupInformation.createRemoteUser("compaction-first")
                .doAs(
                    (PrivilegedExceptionAction<PaimonPrimaryKeyCompactionOutput>)
                        executor::execute);
        assertTrue(first.getProducedFileCount() > 0);

        caller.setContextClassLoader(secondLoader);
        second =
            UserGroupInformation.createRemoteUser("compaction-second")
                .doAs(
                    (PrivilegedExceptionAction<PaimonPrimaryKeyCompactionOutput>)
                        executor::execute);
      } finally {
        caller.setContextClassLoader(original);
        executor.close();
      }

      assertEquals(new HashSet<>(Arrays.asList("compaction-first", "compaction-second")), users);
      assertEquals(new HashSet<>(Arrays.asList(firstLoader, secondLoader)), loaders);
      assertEquals(1, workers.size(), "The same background worker should serve both identities");
      assertFalse(workers.contains(caller));
      assertTrue(second.getProducedFileCount() > 0);

      // Closing a finished attempt leaves its returned commit messages usable by AMS.
      setTaskOutput(task, second);
      new PaimonPrimaryKeyTableCommit(
              wrap(raw, id.getObjectName()), raw, Collections.singletonList(task))
          .commit();
      assertTrue(
          ((FileStoreTable) catalog.getTable(id)).latestSnapshot().get().id()
              > task.getInput().getTargetSnapshotId());
    }
  }

  private static void awaitPool(PaimonPrimaryKeyCompactionPool pool) throws Exception {
    FutureTask<Boolean> marker = new FutureTask<>(() -> Boolean.TRUE);
    assertTrue(pool.submit(marker));
    assertTrue(marker.get(10, TimeUnit.SECONDS));
  }

  private static void runSinglePlannedTask(
      Catalog catalog, Identifier id, PaimonPrimaryKeyCompactionPool pool) throws Exception {
    FileStoreTable table = (FileStoreTable) catalog.getTable(id);
    OptimizingPlanResult<PaimonPrimaryKeyCompactionTask> plan =
        planMinor(table, id.getObjectName());
    PaimonPrimaryKeyCompactionTask task = plan.getTasks().get(0);
    PaimonPrimaryKeyCompactionOutput out =
        new PaimonPrimaryKeyCompactionExecutor(task.getInput(), null, pool).execute();
    setTaskOutput(task, out);
    new PaimonPrimaryKeyTableCommit(
            wrap(table, id.getObjectName()), table, Collections.singletonList(task))
        .commit();
  }

  private static List<CommitMessage> runSingleBucketDefaultAsync(FileStoreTable table)
      throws Exception {
    FileStoreTable compactTable =
        table.copyWithoutTimeTravel(
            PaimonPrimaryKeyOptions.compactionWriteOverrides(table.options()));
    try (org.apache.paimon.disk.IOManager ioManager =
            org.apache.paimon.disk.IOManager.create(System.getProperty("java.io.tmpdir"));
        BatchTableWrite write =
            compactTable.newBatchWriteBuilder().newWrite().withIOManager(ioManager)) {
      write.compact(BinaryRow.EMPTY_ROW, 0, false);
      return write.prepareCommit();
    }
  }

  private static OptimizingPlanResult<PaimonPrimaryKeyCompactionTask> planMinor(
      FileStoreTable table, String name) {
    Map<String, String> runtimeOpts = new HashMap<>();
    runtimeOpts.put("num-sorted-run.compaction-trigger", "2");
    PaimonTable wrapped = wrap(table.copyWithoutTimeTravel(runtimeOpts), name);
    OptimizingConfig config =
        new OptimizingConfig()
            .setEnabled(true)
            .setMinorLeastFileCount(2)
            .setMinorLeastInterval(0)
            .setFullTriggerInterval(-1)
            .setFullRewriteAllFiles(false)
            .setMaxTaskSize(64L * 1024 * 1024);
    OptimizingPlanResult<PaimonPrimaryKeyCompactionTask> result =
        new PaimonPrimaryKeyOptimizingPlanner(
                wrapped, 100L, 7L, 4.0, 64L * 1024 * 1024, config, 0L, 0L, 0L, null)
            .plan();
    assertEquals(OptimizingType.MINOR, result.getOptimizingType());
    return result;
  }

  private static void setTaskOutput(
      PaimonPrimaryKeyCompactionTask task, PaimonPrimaryKeyCompactionOutput output) {
    ByteBuffer buffer = SerializationUtil.simpleSerialize(output);
    byte[] bytes = new byte[buffer.remaining()];
    buffer.get(bytes);
    task.setOutputBytes(bytes);
  }

  private static FileStoreTable reopenWithFileIO(FileStoreTable base, FileIO customFileIO) {
    return FileStoreTableFactory.create(
        customFileIO, base.location(), base.schema(), base.catalogEnvironment());
  }

  private static Catalog fsCatalog(Path warehouse) {
    Map<String, String> props = new HashMap<>();
    props.put(CatalogOptions.WAREHOUSE.key(), warehouse.toUri().toString());
    return PaimonCatalogFactory.paimonCatalog(props, new Configuration());
  }

  private static Map<String, String> dvPrimaryKeyOptions(int buckets) {
    Map<String, String> options = new HashMap<>();
    options.put(CoreOptions.WRITE_ONLY.key(), "true");
    options.put(PaimonOptimizingEligibility.SELF_OPTIMIZING_ENABLED, "true");
    options.put("deletion-vectors.enabled", "true");
    options.put("bucket", String.valueOf(buckets));
    options.put("num-sorted-run.compaction-trigger", "2");
    return options;
  }

  private static Identifier createPkTable(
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

  private static void writeOverlappingBatches(Table table) throws Exception {
    BatchWriteBuilder wb1 = table.newBatchWriteBuilder();
    try (BatchTableWrite write = wb1.newWrite();
        BatchTableCommit commit = wb1.newCommit()) {
      for (int i = 0; i < 20; i++) {
        write.write(GenericRow.of(i, BinaryString.fromString("v1-" + i)));
      }
      commit.commit(write.prepareCommit());
    }
    BatchWriteBuilder wb2 = table.newBatchWriteBuilder();
    try (BatchTableWrite write = wb2.newWrite();
        BatchTableCommit commit = wb2.newCommit()) {
      for (int i = 0; i < 20; i += 2) {
        write.write(GenericRow.of(i, BinaryString.fromString("v2-" + i)));
      }
      write.write(GenericRow.ofKind(RowKind.DELETE, 1, BinaryString.fromString("v1-1")));
      commit.commit(write.prepareCommit());
    }
  }

  private static void writeMultiBucketOverlappingBatches(Table table) throws Exception {
    BatchWriteBuilder wb1 = table.newBatchWriteBuilder();
    try (BatchTableWrite write = wb1.newWrite();
        BatchTableCommit commit = wb1.newCommit()) {
      for (int i = 0; i < 30; i++) {
        write.write(GenericRow.of(i, BinaryString.fromString("v1-" + i)));
      }
      commit.commit(write.prepareCommit());
    }
    BatchWriteBuilder wb2 = table.newBatchWriteBuilder();
    try (BatchTableWrite write = wb2.newWrite();
        BatchTableCommit commit = wb2.newCommit()) {
      for (int i = 0; i < 30; i++) {
        if (i % 10 == 0) {
          write.write(GenericRow.ofKind(RowKind.DELETE, i, BinaryString.fromString("v1-" + i)));
        } else {
          write.write(GenericRow.of(i, BinaryString.fromString("v2-" + i)));
        }
      }
      commit.commit(write.prepareCommit());
    }
  }

  private static List<String> readAllRows(FileStoreTable table) throws Exception {
    ReadBuilder rb = table.newReadBuilder();
    List<String> rows = new ArrayList<>();
    try (RecordReader<InternalRow> reader = rb.newRead().createReader(rb.newScan().plan())) {
      reader.forEachRemaining(row -> rows.add(row.getInt(0) + "|" + row.getString(1)));
    }
    Collections.sort(rows);
    return rows;
  }

  private static Set<String> listBucketDataFiles(FileStoreTable table, int bucket)
      throws IOException {
    org.apache.paimon.fs.Path bucketDir =
        new org.apache.paimon.fs.Path(table.location(), "bucket-" + bucket);
    if (!table.fileIO().exists(bucketDir)) {
      return Collections.emptySet();
    }
    Set<String> names = new TreeSet<>();
    for (FileStatus status : table.fileIO().listStatus(bucketDir)) {
      String name = status.getPath().getName();
      if (name.startsWith("data-")) {
        names.add(name);
      }
    }
    return names;
  }

  private static void assertEmptySpillDir(Path spillDir) throws IOException {
    if (!Files.exists(spillDir)) {
      return;
    }
    try (Stream<Path> children = Files.list(spillDir)) {
      List<Path> remaining = children.collect(Collectors.toList());
      assertEquals(
          Collections.emptyList(),
          remaining,
          "IOManager must remove all paimon-io-* spill directories on close");
    }
  }

  private static PaimonTable wrap(Table table, String name) {
    return new PaimonTable(TableIdentifier.of("test_catalog", "db1", name), table);
  }

  private static boolean hasLiveThreadMatching(String prefix) {
    for (Thread t : Thread.getAllStackTraces().keySet()) {
      if (t.isAlive() && t.getName().startsWith(prefix)) {
        return true;
      }
    }
    return false;
  }

  private static boolean containsCause(Throwable root, Throwable target) {
    Throwable cursor = root;
    while (cursor != null) {
      if (cursor == target) {
        return true;
      }
      cursor = cursor.getCause();
    }
    return false;
  }

  private static boolean hasCauseInstanceOf(Throwable root, Class<? extends Throwable> type) {
    Throwable cursor = root;
    while (cursor != null) {
      if (type.isInstance(cursor)) {
        return true;
      }
      cursor = cursor.getCause();
    }
    return false;
  }

  private static Integer extractBucket(org.apache.paimon.fs.Path path) {
    Matcher matcher = BUCKET_DATA_FILE.matcher(path.toString());
    return matcher.matches() ? Integer.parseInt(matcher.group(1)) : null;
  }

  @FunctionalInterface
  private interface ThrowingRunnable {
    void run() throws Exception;
  }

  private static void runOnNamedThread(String threadName, ThrowingRunnable action)
      throws Exception {
    AtomicReference<Throwable> error = new AtomicReference<>();
    Thread worker =
        new Thread(
            () -> {
              try {
                action.run();
              } catch (Throwable t) {
                error.set(t);
              }
            },
            threadName);
    worker.start();
    worker.join(30_000L);
    assertFalse(worker.isAlive(), "Worker thread " + threadName + " timed out");
    if (error.get() != null) {
      if (error.get() instanceof Exception) {
        throw (Exception) error.get();
      }
      throw new RuntimeException(error.get());
    }
  }

  @FunctionalInterface
  private interface PathHook {
    void accept(org.apache.paimon.fs.Path path) throws IOException;
  }

  private static final class InterceptingFileIO implements FileIO {

    private static final long serialVersionUID = 1L;

    private final FileIO delegate;
    private PathHook onDataRead;
    private PathHook onDataWrite;
    private PathHook onDataWriteClose;

    private InterceptingFileIO(FileIO delegate) {
      this.delegate = delegate;
    }

    InterceptingFileIO onDataRead(PathHook hook) {
      this.onDataRead = hook;
      return this;
    }

    InterceptingFileIO onDataWrite(PathHook hook) {
      this.onDataWrite = hook;
      return this;
    }

    InterceptingFileIO onDataWriteClose(PathHook hook) {
      this.onDataWriteClose = hook;
      return this;
    }

    private static boolean isBucketDataFile(org.apache.paimon.fs.Path path) {
      return BUCKET_DATA_FILE.matcher(path.toString()).matches();
    }

    @Override
    public boolean isObjectStore() {
      return delegate.isObjectStore();
    }

    @Override
    public void configure(CatalogContext context) {
      delegate.configure(context);
    }

    @Override
    public SeekableInputStream newInputStream(org.apache.paimon.fs.Path path) throws IOException {
      if (onDataRead != null && isBucketDataFile(path)) {
        onDataRead.accept(path);
      }
      return delegate.newInputStream(path);
    }

    @Override
    public PositionOutputStream newOutputStream(org.apache.paimon.fs.Path path, boolean overwrite)
        throws IOException {
      if (onDataWrite != null && isBucketDataFile(path)) {
        onDataWrite.accept(path);
      }
      PositionOutputStream rawOut = delegate.newOutputStream(path, overwrite);
      if (onDataWriteClose == null || !isBucketDataFile(path)) {
        return rawOut;
      }
      return new PositionOutputStream() {
        @Override
        public long getPos() throws IOException {
          return rawOut.getPos();
        }

        @Override
        public void write(int b) throws IOException {
          rawOut.write(b);
        }

        @Override
        public void write(byte[] b) throws IOException {
          rawOut.write(b);
        }

        @Override
        public void write(byte[] b, int off, int len) throws IOException {
          rawOut.write(b, off, len);
        }

        @Override
        public void flush() throws IOException {
          rawOut.flush();
        }

        @Override
        public void close() throws IOException {
          rawOut.close();
          onDataWriteClose.accept(path);
        }
      };
    }

    @Override
    public FileStatus getFileStatus(org.apache.paimon.fs.Path path) throws IOException {
      return delegate.getFileStatus(path);
    }

    @Override
    public FileStatus[] listStatus(org.apache.paimon.fs.Path path) throws IOException {
      return delegate.listStatus(path);
    }

    @Override
    public boolean exists(org.apache.paimon.fs.Path path) throws IOException {
      return delegate.exists(path);
    }

    @Override
    public boolean delete(org.apache.paimon.fs.Path path, boolean recursive) throws IOException {
      return delegate.delete(path, recursive);
    }

    @Override
    public boolean mkdirs(org.apache.paimon.fs.Path path) throws IOException {
      return delegate.mkdirs(path);
    }

    @Override
    public boolean rename(org.apache.paimon.fs.Path src, org.apache.paimon.fs.Path dst)
        throws IOException {
      return delegate.rename(src, dst);
    }
  }
}
