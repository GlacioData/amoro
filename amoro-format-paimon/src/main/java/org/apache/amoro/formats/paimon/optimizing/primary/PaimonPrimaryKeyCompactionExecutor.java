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

import org.apache.amoro.formats.paimon.optimizing.PaimonCompactionSchema;
import org.apache.amoro.formats.paimon.optimizing.PaimonRewriteMetrics;
import org.apache.amoro.optimizing.OptimizingExecutor;
import org.apache.amoro.optimizing.OptimizingType;
import org.apache.hadoop.security.UserGroupInformation;
import org.apache.paimon.CoreOptions;
import org.apache.paimon.Snapshot;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.disk.IOManager;
import org.apache.paimon.table.AppendOnlyFileStoreTable;
import org.apache.paimon.table.BucketMode;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.sink.BatchTableWrite;
import org.apache.paimon.table.sink.CommitMessage;
import org.apache.paimon.table.sink.CommitMessageImpl;
import org.apache.paimon.table.sink.CommitMessageSerializer;
import org.apache.paimon.table.sink.InnerTableWrite;
import org.apache.paimon.table.sink.TableWriteImpl;
import org.apache.paimon.utils.SerializationUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.security.PrivilegedAction;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.FutureTask;

public class PaimonPrimaryKeyCompactionExecutor
    implements OptimizingExecutor<PaimonPrimaryKeyCompactionOutput>, AutoCloseable {

  private static final Logger LOG =
      LoggerFactory.getLogger(PaimonPrimaryKeyCompactionExecutor.class);

  private static final long serialVersionUID = 1L;

  private final PaimonPrimaryKeyCompactionInput input;
  private final String[] spillDirs;
  private final transient PaimonPrimaryKeyCompactionPool executionPool;
  private transient boolean closed;
  private transient Attempt activeAttempt;

  public PaimonPrimaryKeyCompactionExecutor(PaimonPrimaryKeyCompactionInput input) {
    this(input, null);
  }

  public PaimonPrimaryKeyCompactionExecutor(
      PaimonPrimaryKeyCompactionInput input, String[] spillDirs) {
    this(input, spillDirs, PaimonPrimaryKeyCompactionPool.SHARED);
  }

  PaimonPrimaryKeyCompactionExecutor(
      PaimonPrimaryKeyCompactionInput input,
      String[] spillDirs,
      PaimonPrimaryKeyCompactionPool executionPool) {
    this.input = input;
    this.spillDirs = sanitizeSpillDirs(spillDirs);
    this.executionPool = executionPool;
  }

  @Override
  public PaimonPrimaryKeyCompactionOutput execute() {
    if (Thread.currentThread().isInterrupted()) {
      throw executionFailure(new InterruptedException("Compaction caller is interrupted."));
    }

    Attempt attempt;
    try {
      attempt =
          new Attempt(
              UserGroupInformation.getCurrentUser(),
              Thread.currentThread().getContextClassLoader(),
              new Cancellation());
    } catch (IOException e) {
      throw executionFailure(e);
    }
    start(attempt);

    boolean submitted = false;
    try {
      PaimonPrimaryKeyCompactionPool pool =
          executionPool == null ? PaimonPrimaryKeyCompactionPool.SHARED : executionPool;
      submitted = pool.submit(attempt);
      return attempt.get();
    } catch (InterruptedException e) {
      try {
        if (!attempt.cancel(true) && !attempt.isCancelled()) {
          // The worker completed concurrently with interruption. The caller discards its output.
          attempt.discardFallbackIndexes();
        }
      } finally {
        Thread.currentThread().interrupt();
      }
      throw executionFailure(e);
    } catch (CancellationException e) {
      throw executionFailure(e);
    } catch (ExecutionException e) {
      Throwable cause = e.getCause();
      if (cause instanceof RuntimeException && !(cause instanceof CancellationException)) {
        throw (RuntimeException) cause;
      }
      if (cause instanceof Error) {
        throw (Error) cause;
      }
      throw executionFailure(cause);
    } finally {
      if (!submitted || (attempt.isDone() && !attempt.isCancelled())) {
        finish(attempt);
      }
    }
  }

  @Override
  public void close() {
    Attempt attempt;
    synchronized (this) {
      closed = true;
      attempt = activeAttempt;
    }
    if (attempt != null) {
      attempt.cancel(true);
    }
  }

  private synchronized void start(Attempt attempt) {
    if (closed) {
      throw executionFailure(new CancellationException("Compaction executor has been closed."));
    }
    if (activeAttempt != null) {
      throw new IllegalStateException("Compaction executor is already running.");
    }
    activeAttempt = attempt;
  }

  private synchronized void finish(Attempt attempt) {
    if (activeAttempt == attempt) {
      activeAttempt = null;
    }
  }

  private PaimonPrimaryKeyCompactionOutput executeAs(
      UserGroupInformation user, Cancellation cancellation) {
    return user.doAs(
        (PrivilegedAction<PaimonPrimaryKeyCompactionOutput>)
            () -> {
              try {
                PaimonPrimaryKeyCompactionOutput output = compact(cancellation);
                checkActive(cancellation);
                return output;
              } catch (RuntimeException | Error failure) {
                cancellation.prepareCleanup();
                cancellation.rewriteDvFallback.discardIndexes();
                throw failure;
              }
            });
  }

  private PaimonPrimaryKeyCompactionOutput compact(Cancellation cancellation) {
    checkActive(cancellation);
    validateInput();

    Object raw = input.getTable().originalTable();
    if (!(raw instanceof FileStoreTable) || raw instanceof AppendOnlyFileStoreTable) {
      throw new IllegalStateException(
          "PaimonPrimaryKeyCompactionExecutor requires non-append FileStoreTable, got "
              + (raw == null ? "null" : raw.getClass().getName()));
    }
    FileStoreTable table = (FileStoreTable) raw;
    if (table.primaryKeys() == null
        || table.primaryKeys().isEmpty()
        || (table.bucketMode() != BucketMode.HASH_FIXED
            && table.bucketMode() != BucketMode.HASH_DYNAMIC)) {
      throw new IllegalStateException(
          "PaimonPrimaryKeyCompactionExecutor requires primary-key HASH_FIXED/HASH_DYNAMIC"
              + " FileStoreTable, got bucketMode="
              + table.bucketMode()
              + ", primaryKeys="
              + table.primaryKeys());
    }
    if (CoreOptions.fromMap(table.options()).pkClusteringOverride()) {
      throw new IllegalStateException(
          "PaimonPrimaryKeyCompactionExecutor does not support pk-clustering-override=true.");
    }

    Snapshot fullSnapshot = null;
    PaimonPrimaryKeyFullScope fullScope = null;
    if (input.getOptimizingType() == OptimizingType.FULL) {
      // Freeze the snapshot checked here for native writer restore.
      // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/operation/AbstractFileStoreWrite.java#L446-L504
      fullSnapshot = table.latestSnapshot().orElse(null);
      fullScope =
          new PaimonPrimaryKeyFullScope(
              table,
              input.getTargetSnapshotId(),
              input.getUnits(),
              input.getFullTargetSnapshotIdentity());
      if (!fullScope.isFresh(fullSnapshot)) {
        return PaimonPrimaryKeyCompactionOutput.staleFull();
      }
    }

    PaimonPrimaryKeySnapshotWriteRestore restore;
    try (PaimonPrimaryKeyManifestCache.ScanLease scan =
        PaimonPrimaryKeyManifestCache.acquire(input.getTable(), table)) {
      checkActive(cancellation);
      restore =
          new PaimonPrimaryKeySnapshotWriteRestore(
              table, input.getTargetSnapshotId(), input.getUnits(), scan, fullSnapshot);
    } catch (RuntimeException e) {
      throw new IllegalStateException(
          "Failed to prepare Paimon compaction inputs: table="
              + input.getTable().id()
              + ", plannedSnapshot="
              + input.getTargetSnapshotId(),
          e);
    }
    FileStoreTable refreshed =
        PaimonCompactionSchema.refresh(table, restore.inputSchemaIds(), restore.snapshotId());

    // In Paimon 1.4.2, the writer uses MergeTreeCompactManagerFactory#createCompactStrategy to
    // recreate
    // EarlyFullCompaction from options. Disabling it only in the evaluator does not constrain
    // execution.
    // Source:
    // paimon-core/src/main/java/org/apache/paimon/mergetree/compact/MergeTreeCompactManagerFactory.java
    // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/mergetree/compact/MergeTreeCompactManagerFactory.java#L190-L224
    // See compactionWriteOverrides for native null-removal semantics; preserve original table
    // options and the explicit FULL argument. Use copyWithoutTimeTravel so scan.* options never
    // roll the refreshed schema back to an older snapshot schema via tryTimeTravel.
    // Source:
    // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/table/AbstractFileStoreTable.java#L328-L379
    // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/table/AbstractFileStoreTable.java#L511-L524
    FileStoreTable compactTable =
        refreshed.copyWithoutTimeTravel(
            PaimonPrimaryKeyOptions.compactionWriteOverrides(table.options()));
    // Route Paimon's IOManager to Optimizer-configured disk-storage-path (falling back to
    // java.io.tmpdir only when unset) so LookupLevels local SST caches and external-sort spills do
    // not fill container root /tmp. FileChannelManagerImpl#createFiles creates per-task
    // paimon-io-<uuid> subdirectories under these base paths and deletes them on IOManager#close():
    // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/operation/KeyValueFileStoreWrite.java#L156-L164
    // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/mergetree/compact/MergeTreeCompactManagerFactory.java#L352-L369
    // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/disk/IOManager.java#L49-L55
    // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/disk/IOManagerImpl.java#L62-L80
    // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/disk/FileChannelManagerImpl.java#L72-L99
    // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/disk/FileChannelManagerImpl.java#L124-L154
    checkActive(cancellation);
    try (PaimonSynchronousCompactExecutor compactExecutor = new PaimonSynchronousCompactExecutor();
        IOManager ioManager = IOManager.create(resolveSpillDirs(spillDirs));
        BatchTableWrite write =
            configureWrite(
                compactTable.newBatchWriteBuilder().newWrite(), ioManager, cancellation)) {
      try {
        if (!(write instanceof InnerTableWrite)) {
          throw new IllegalStateException(
              "Paimon primary-key compaction requires InnerTableWrite, got "
                  + write.getClass().getName());
        }
        boolean inline = write instanceof TableWriteImpl;
        if (!inline) {
          // A delegated writer may schedule its own background compaction. Leave it
          // time to settle in prepareCommit before closing its resources.
          cancellation.stopInterrupting();
          checkActive(cancellation);
        }
        ((InnerTableWrite) write).withWriteRestore(restore);
        if (inline) {
          TableWriteImpl<?> tableWrite = (TableWriteImpl<?>) write;
          // Paimon 1.4.2 permits ALTER TABLE SET ('bucket' = 'N') on fixed-bucket primary-key
          // tables
          // while historical partitions retain their previous totalBuckets in manifest entries.
          // Compaction only merges existing bucket files without rehashing records across buckets,
          // and
          // AbstractFileStoreWrite preserves restored.totalBuckets() into CommitMessageImpl when
          // ignoreNumBucketCheck is enabled.
          // Source:
          // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/schema/SchemaManager.java#L1194-L1207
          // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/operation/AbstractFileStoreWrite.java#L249
          // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/operation/AbstractFileStoreWrite.java#L480-L485
          // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/operation/AbstractFileStoreWrite.java#L510-L525
          // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/table/sink/TableWriteImpl.java#L277-L279
          tableWrite.getWrite().withIgnoreNumBucketCheck(true);
          tableWrite.withCompactExecutor(compactExecutor);
        }
        for (PaimonBucketCompactionUnit unit : input.getUnits()) {
          if (inline) {
            checkActive(cancellation);
          } else if (cancellation.cancelled) {
            break;
          }
          BinaryRow partition = SerializationUtils.deserializeBinaryRow(unit.getPartitionBytes());
          write.compact(partition, unit.getBucket(), input.isFullCompaction());
          compactExecutor.rethrowIfFailed();
        }
        if (inline) {
          checkActive(cancellation);
        }
        List<CommitMessage> messages = write.prepareCommit();
        // Native abort can delete upgraded files which existing snapshots still reference.
        // Only the fallback tracks and discards its own unpublished index files.
        // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/operation/FileStoreCommitImpl.java#L632-L647
        checkActive(cancellation);
        PaimonPrimaryKeyReadDependency readDependency =
            restore.readDependency(table, fullScope == null ? null : fullScope.targetIdentity());
        if (PaimonPrimaryKeyReadDependency.required(table)) {
          // Let index writes finish so their returned metadata is available for cancellation
          // cleanup.
          cancellation.stopInterrupting();
          for (CommitMessage message : messages) {
            checkActive(cancellation);
            if (message instanceof CommitMessageImpl) {
              cancellation.rewriteDvFallback.apply(
                  compactTable, restore, (CommitMessageImpl) message);
            }
          }
        }
        // The Paimon serializer preserves both index increments alongside compactBefore.
        // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/table/sink/CommitMessageSerializer.java#L114-L119
        // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/table/sink/CommitMessageSerializer.java#L141-L157
        checkActive(cancellation);
        PaimonRewriteMetrics metrics = PaimonRewriteMetrics.collect(messages);
        PaimonPrimaryKeyCompactionOutput output =
            new PaimonPrimaryKeyCompactionOutput(
                CommitMessageSerializer.serializeAll(messages),
                input.getUnits().size(),
                metrics.inputFiles(),
                metrics.inputBytes(),
                metrics.inputRecords(),
                metrics.outputFiles(),
                metrics.outputBytes());
        output.setReadDependency(readDependency);
        output.setRewriteRecords(metrics.inputRecords(), metrics.outputRecords());
        LOG.info(
            "Paimon primary-key compaction produced commit messages: table={}, type={}, "
                + "identifier={}, bucketUnits={}, commitMessageCount={}, commitMessageBytes={}, "
                + "compactedFiles={}, compactedBytes={}, producedFiles={}, producedBytes={}",
            input.getTable().id(),
            input.getOptimizingType(),
            input.getCommitIdentifier(),
            input.getUnits().size(),
            output.commitMessageCount(),
            output.commitMessageBytesSize(),
            output.getCompactedFileCount(),
            output.getCompactedFileSize(),
            output.getProducedFileCount(),
            output.getProducedFileSize());
        checkActive(cancellation);
        return output;
      } finally {
        // The pool worker owns the writer, even after its caller returns. Allow native
        // cleanup to finish without carrying the compaction interrupt into deletion.
        cancellation.prepareCleanup();
      }
    } catch (Exception e) {
      throw executionFailure(e);
    }
  }

  private static BatchTableWrite configureWrite(
      BatchTableWrite raw, IOManager ioManager, Cancellation cancellation) {
    try {
      return Objects.requireNonNull(raw.withIOManager(ioManager), "Configured writer is null.");
    } catch (RuntimeException | Error configurationFailure) {
      // A successful fluent call transfers ownership to its return value. On failure
      // the raw writer is the only handle available for cleanup.
      cancellation.prepareCleanup();
      try {
        raw.close();
      } catch (Throwable closeFailure) {
        if (closeFailure != configurationFailure) {
          configurationFailure.addSuppressed(closeFailure);
        }
      }
      throw configurationFailure;
    }
  }

  private static void checkActive(Cancellation cancellation) {
    if (cancellation.cancelled || Thread.currentThread().isInterrupted()) {
      throw new CancellationException("Paimon primary-key compaction was cancelled.");
    }
  }

  private static IllegalStateException executionFailure(Throwable cause) {
    return new IllegalStateException("Failed to execute Paimon primary-key compaction.", cause);
  }

  private final class Attempt extends FutureTask<PaimonPrimaryKeyCompactionOutput> {
    private final UserGroupInformation user;
    private final ClassLoader loader;
    private final Cancellation cancellation;

    private Attempt(UserGroupInformation user, ClassLoader loader, Cancellation cancellation) {
      super(() -> executeAs(user, cancellation));
      this.user = user;
      this.loader = loader;
      this.cancellation = cancellation;
    }

    @Override
    public boolean cancel(boolean mayInterruptIfRunning) {
      synchronized (cancellation) {
        cancellation.cancelled = true;
        return super.cancel(mayInterruptIfRunning && cancellation.interruptible);
      }
    }

    @Override
    public void run() {
      Thread thread = Thread.currentThread();
      ClassLoader original = thread.getContextClassLoader();
      thread.setContextClassLoader(loader);
      try {
        super.run();
      } finally {
        try {
          // Cancellation can win after compact returns but before FutureTask publishes its result.
          if (isCancelled()) {
            discardFallbackIndexes();
          }
        } finally {
          Thread.interrupted();
          thread.setContextClassLoader(original);
          finish(this);
        }
      }
    }

    private void discardFallbackIndexes() {
      if (cancellation.rewriteDvFallback.hasWrittenIndexes()) {
        cancellation.prepareCleanup();
        user.doAs(
            (PrivilegedAction<Void>)
                () -> {
                  cancellation.rewriteDvFallback.discardIndexes();
                  return null;
                });
      }
    }
  }

  private static final class Cancellation {
    private final PaimonPrimaryKeyRewriteDvFallback rewriteDvFallback =
        new PaimonPrimaryKeyRewriteDvFallback();
    private volatile boolean cancelled;
    private boolean interruptible = true;

    private synchronized void stopInterrupting() {
      interruptible = false;
    }

    private void prepareCleanup() {
      stopInterrupting();
      Thread.interrupted();
    }
  }

  private void validateInput() {
    if (input == null || input.getTable() == null || input.getUnits() == null) {
      throw new IllegalStateException(
          "PaimonPrimaryKeyCompactionInput is missing required fields (table / units).");
    }
    if (input.getUnits().isEmpty()) {
      throw new IllegalStateException("PaimonPrimaryKeyCompactionInput has empty units.");
    }
    if (input.getCommitUser() == null || input.getCommitUser().isEmpty()) {
      throw new IllegalStateException("PaimonPrimaryKeyCompactionInput is missing commitUser.");
    }
    if (input.getCommitIdentifier() <= 0L) {
      throw new IllegalStateException(
          "PaimonPrimaryKeyCompactionInput has invalid commitIdentifier "
              + input.getCommitIdentifier()
              + ".");
    }
    if (input.getTargetSnapshotId() <= 0L) {
      throw new IllegalStateException(
          "PaimonPrimaryKeyCompactionInput has invalid targetSnapshotId "
              + input.getTargetSnapshotId()
              + ".");
    }
    if (input.getOptimizingType() == null) {
      throw new IllegalStateException("PaimonPrimaryKeyCompactionInput is missing optimizingType.");
    }
    switch (input.getOptimizingType()) {
      case MINOR:
      case MAJOR:
        if (input.isFullCompaction()) {
          throw new IllegalStateException(
              "Paimon primary-key "
                  + input.getOptimizingType()
                  + " compaction requires fullCompaction=false.");
        }
        break;
      case FULL:
        if (!input.isFullCompaction()) {
          throw new IllegalStateException(
              "Paimon primary-key FULL compaction requires fullCompaction=true.");
        }
        break;
      default:
        throw new IllegalStateException(
            "Unsupported Paimon primary-key optimizing type: " + input.getOptimizingType());
    }
  }

  private static String[] sanitizeSpillDirs(String[] candidateDirs) {
    if (candidateDirs == null || candidateDirs.length == 0) {
      return null;
    }
    List<String> cleaned = new ArrayList<>(candidateDirs.length);
    for (String dir : candidateDirs) {
      if (dir == null) {
        continue;
      }
      String trimmed = dir.trim();
      if (!trimmed.isEmpty()) {
        cleaned.add(trimmed);
      }
    }
    return cleaned.isEmpty() ? null : cleaned.toArray(new String[0]);
  }

  private static String[] resolveSpillDirs(String[] configuredDirs) {
    if (configuredDirs != null && configuredDirs.length > 0) {
      return configuredDirs;
    }
    return new String[] {System.getProperty("java.io.tmpdir")};
  }
}
