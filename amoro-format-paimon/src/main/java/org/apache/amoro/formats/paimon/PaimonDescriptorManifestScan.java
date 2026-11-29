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

package org.apache.amoro.formats.paimon;

import org.apache.amoro.shade.guava32.com.google.common.collect.Iterators;
import org.apache.hadoop.security.UserGroupInformation;
import org.apache.paimon.FileStore;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.manifest.BucketFilter;
import org.apache.paimon.manifest.FileEntry;
import org.apache.paimon.manifest.FileKind;
import org.apache.paimon.manifest.ManifestEntry;
import org.apache.paimon.manifest.ManifestEntrySerializer;
import org.apache.paimon.manifest.ManifestFile;
import org.apache.paimon.manifest.ManifestFileMeta;
import org.apache.paimon.operation.FileStoreScan;
import org.apache.paimon.partition.PartitionPredicate;
import org.apache.paimon.table.source.ScanMode;
import org.apache.paimon.utils.Filter;
import org.apache.paimon.utils.ManifestReadThreadPool;

import javax.annotation.Nullable;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.security.PrivilegedAction;
import java.util.ArrayDeque;
import java.util.Collections;
import java.util.Deque;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.FutureTask;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Function;

/** A single snapshot's active files, streamed in bounded manifest batches. */
final class PaimonDescriptorManifestScan implements AutoCloseable {
  private static final int MAX_BATCH_SIZE = 8;
  private static final Function<InternalRow, BinaryRow> PARTITION =
      ManifestEntrySerializer.partitionGetter();
  private static final Function<InternalRow, Integer> BUCKET =
      ManifestEntrySerializer.bucketGetter();

  private final ExecutorService executor;
  private final Deque<FutureTask<List<ManifestEntry>>> batch = new ArrayDeque<>();
  private final PaimonSnapshotReadDeadline deadline;
  private final int batchSize;
  private final UserGroupInformation user;
  private final ClassLoader loader = Thread.currentThread().getContextClassLoader();
  private Iterator<ManifestEntry> files = Collections.emptyIterator();

  private PaimonDescriptorManifestScan(
      PaimonSnapshotReadDeadline deadline, Integer parallelism, UserGroupInformation user) {
    this.deadline = deadline;
    int threads = parallelism == null ? Runtime.getRuntime().availableProcessors() : parallelism;
    this.batchSize = Math.max(1, Math.min(MAX_BATCH_SIZE, threads));
    this.executor = manifestExecutor(batchSize);
    this.user = user;
  }

  private static ExecutorService manifestExecutor(int batchSize) {
    ExecutorService shared = ManifestReadThreadPool.getExecutorService(null);
    if (shared instanceof ThreadPoolExecutor
        && ((ThreadPoolExecutor) shared).getMaximumPoolSize() < batchSize) {
      ManifestReadThreadPool.getExecutorService(batchSize);
      // Use the shared pool directly for non-blocking submission and removal of cancelled tasks.
      return ManifestReadThreadPool.getExecutorService(null);
    }
    return shared;
  }

  static PaimonDescriptorManifestScan open(
      FileStore<?> store,
      FileStoreScan scan,
      @Nullable Integer bucket,
      PaimonSnapshotReadDeadline deadline) {
    deadline.check();
    List<ManifestFileMeta> manifests =
        scan.manifestsReader().read(null, ScanMode.ALL).filteredManifests;
    // Capture the catalog identity from inside PaimonTable.doAs before entering the shared pool.
    PaimonDescriptorManifestScan result =
        new PaimonDescriptorManifestScan(deadline, scan.parallelism(), currentUser());
    try {
      if (!manifests.isEmpty()) {
        result.files =
            result.merge(
                store.manifestFileFactory(),
                manifests,
                scan.manifestsReader().partitionFilter(),
                bucket);
      }
      deadline.check();
      return result;
    } catch (RuntimeException | Error e) {
      result.close();
      throw e;
    }
  }

  Iterator<ManifestEntry> files() {
    return files;
  }

  private Iterator<ManifestEntry> merge(
      ManifestFile.Factory factory,
      List<ManifestFileMeta> manifests,
      @Nullable PartitionPredicate partitionFilter,
      @Nullable Integer bucket) {
    // The row filter is required for uncached reads. The native partition/bucket filters also
    // prune cached segments before decoding. Preserve the ALL scan's DELETE identifier semantics.
    // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/operation/AbstractFileStoreScan.java#L408-L433
    BucketFilter bucketFilter = BucketFilter.create(false, bucket, null, null);
    Filter<InternalRow> scope =
        row ->
            (bucket == null || bucket.equals(BUCKET.apply(row)))
                && (partitionFilter == null || partitionFilter.test(PARTITION.apply(row)));
    Filter<InternalRow> deleteRows = FileEntry.deletedFilter();
    Filter<InternalRow> addRows = FileEntry.addFilter();
    Set<FileEntry.Identifier> deleted = new HashSet<>();
    Iterator<ManifestEntry> deletes =
        readManifests(
            manifests,
            factory,
            partitionFilter,
            bucketFilter,
            row -> deleteRows.test(row) && scope.test(row),
            Filter.alwaysTrue(),
            FileKind.DELETE);
    while (deletes.hasNext()) {
      deadline.check();
      deleted.add(deletes.next().identifier());
    }

    return readManifests(
        manifests,
        factory,
        partitionFilter,
        bucketFilter,
        row -> addRows.test(row) && scope.test(row),
        entry -> deleted.isEmpty() || !deleted.contains(entry.identifier()),
        FileKind.ADD);
  }

  private Iterator<ManifestEntry> readManifests(
      List<ManifestFileMeta> manifests,
      ManifestFile.Factory factory,
      @Nullable PartitionPredicate partitionFilter,
      @Nullable BucketFilter bucketFilter,
      Filter<InternalRow> rowFilter,
      Filter<ManifestEntry> entryFilter,
      FileKind kind) {
    Iterator<ManifestFileMeta> pending =
        manifests.stream()
            .filter(
                manifest ->
                    kind == FileKind.ADD
                        ? manifest.numAddedFiles() > 0
                        : manifest.numDeletedFiles() > 0)
            .iterator();
    return Iterators.concat(
        new Iterator<Iterator<ManifestEntry>>() {
          @Override
          public boolean hasNext() {
            return !batch.isEmpty() || pending.hasNext();
          }

          @Override
          public Iterator<ManifestEntry> next() {
            if (!hasNext()) {
              throw new NoSuchElementException();
            }
            if (batch.isEmpty()) {
              for (int i = 0; i < batchSize && pending.hasNext(); i++) {
                deadline.check();
                ManifestFileMeta manifest = pending.next();
                FutureTask<List<ManifestEntry>> read =
                    new FutureTask<>(
                        () ->
                            readManifest(
                                factory,
                                manifest,
                                partitionFilter,
                                bucketFilter,
                                rowFilter,
                                entryFilter,
                                kind));
                batch.addLast(read);
                executor.execute(read);
              }
            }
            return awaitFirst().iterator();
          }
        });
  }

  private List<ManifestEntry> readManifest(
      ManifestFile.Factory factory,
      ManifestFileMeta manifest,
      @Nullable PartitionPredicate partitionFilter,
      @Nullable BucketFilter bucketFilter,
      Filter<InternalRow> rowFilter,
      Filter<ManifestEntry> entryFilter,
      FileKind kind) {
    Thread thread = Thread.currentThread();
    ClassLoader original = thread.getContextClassLoader();
    thread.setContextClassLoader(loader);
    try {
      return user.doAs(
          (PrivilegedAction<List<ManifestEntry>>)
              () -> {
                deadline.check();
                ManifestFile reader = factory.create();
                deadline.check();
                List<ManifestEntry> entries =
                    reader.read(
                        manifest.fileName(),
                        manifest.fileSize(),
                        partitionFilter,
                        bucketFilter,
                        rowFilter,
                        entryFilter);
                deadline.check();
                if (kind == FileKind.ADD) {
                  entries.replaceAll(ManifestEntry::copyWithoutStats);
                }
                return entries;
              });
    } finally {
      thread.setContextClassLoader(original);
    }
  }

  private List<ManifestEntry> awaitFirst() {
    try {
      List<ManifestEntry> entries =
          batch.getFirst().get(deadline.remainingNanos(), TimeUnit.NANOSECONDS);
      batch.removeFirst();
      deadline.check();
      return entries;
    } catch (TimeoutException e) {
      throw PaimonSnapshotReadDeadline.timedOut(e);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw PaimonSnapshotReadDeadline.interrupted(e);
    } catch (ExecutionException e) {
      Throwable cause = e.getCause();
      if (cause instanceof RuntimeException) {
        throw (RuntimeException) cause;
      }
      if (cause instanceof Error) {
        throw (Error) cause;
      }
      throw new RuntimeException(cause);
    }
  }

  private static UserGroupInformation currentUser() {
    try {
      return UserGroupInformation.getCurrentUser();
    } catch (IOException e) {
      throw new UncheckedIOException("Cannot get Paimon manifest reader identity", e);
    }
  }

  @Override
  public void close() {
    for (FutureTask<List<ManifestEntry>> read : batch) {
      read.cancel(true);
      if (executor instanceof ThreadPoolExecutor) {
        ((ThreadPoolExecutor) executor).remove(read);
      }
    }
    batch.clear();
  }
}
