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

import org.apache.amoro.api.CommitMetaProducer;
import org.apache.amoro.exception.OptimizingCommitException;
import org.apache.amoro.formats.iceberg.controlplane.IcebergCommitPublicationProbe;
import org.apache.amoro.formats.iceberg.spi.MixedHiveExtensionLoader;
import org.apache.amoro.iceberg.Constants;
import org.apache.amoro.op.SnapshotSummary;
import org.apache.amoro.optimizing.RewriteStageTask;
import org.apache.amoro.optimizing.TableOptimizingCommitter;
import org.apache.amoro.optimizing.TaskProperties;
import org.apache.amoro.shade.guava32.com.google.common.annotations.VisibleForTesting;
import org.apache.amoro.shade.guava32.com.google.common.collect.Sets;
import org.apache.amoro.table.MixedTable;
import org.apache.amoro.table.UnkeyedTable;
import org.apache.amoro.utils.ContentFiles;
import org.apache.amoro.utils.IcebergThreadPools;
import org.apache.amoro.utils.MixedTableUtil;
import org.apache.amoro.utils.PropertyUtil;
import org.apache.amoro.utils.TableFileUtil;
import org.apache.commons.collections.CollectionUtils;
import org.apache.iceberg.ContentFile;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.RewriteFiles;
import org.apache.iceberg.RowDelta;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.Transaction;
import org.apache.iceberg.exceptions.CommitStateUnknownException;
import org.apache.iceberg.util.SnapshotUtil;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayDeque;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.Deque;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Set;
import java.util.function.BiConsumer;
import java.util.stream.Collectors;

/**
 * Optimizing committer for unkeyed Iceberg and Mixed tables, optionally stamping deterministic
 * recovery commit tokens and delegating Mixed-Hive file moves via {@link MixedHiveExtensionLoader}.
 */
public class UnKeyedTableCommit implements TableOptimizingCommitter {
  private static final Logger LOG = LoggerFactory.getLogger(UnKeyedTableCommit.class);

  private final Long targetSnapshotId;
  private final MixedTable table;
  private final Collection<RewriteStageTask> tasks;
  private final long processId;
  private final String commitToken;

  public UnKeyedTableCommit(
      Long targetSnapshotId, MixedTable table, Collection<RewriteStageTask> tasks) {
    this(targetSnapshotId, table, tasks, 0L, null);
  }

  public UnKeyedTableCommit(
      Long targetSnapshotId,
      MixedTable table,
      Collection<RewriteStageTask> tasks,
      long processId,
      String commitToken) {
    this.targetSnapshotId = targetSnapshotId;
    this.table = table;
    this.tasks = tasks;
    this.processId = processId;
    this.commitToken = commitToken;
  }

  private Set<ContentFile<?>> getExcludedDeleteFiles(List<RewriteStageTask> successTasks) {
    Set<ContentFile<?>> excludedDeleteFiles = new HashSet<>();
    tasks.stream()
        .filter(task -> !successTasks.contains(task))
        .filter(task -> task.getInput().rewrittenDeleteFiles() != null)
        .forEach(
            task ->
                excludedDeleteFiles.addAll(
                    Arrays.stream(task.getInput().rewrittenDeleteFiles())
                        .collect(Collectors.toSet())));
    return excludedDeleteFiles;
  }

  private boolean needRemove(Set<ContentFile<?>> excludedDeleteFiles, ContentFile<?> deleteFile) {
    return !excludedDeleteFiles.contains(deleteFile);
  }

  protected List<DataFile> moveFile2HiveIfNeed() {
    if (!needMoveFile2Hive()) {
      return null;
    }
    return MixedHiveExtensionLoader.moveFilesToHiveIfNeeded(table, tasks, true);
  }

  @Override
  public void commit() throws OptimizingCommitException {
    List<RewriteStageTask> successTasks =
        tasks.stream().filter(task -> task.getOutput() != null).collect(Collectors.toList());
    if (successTasks.isEmpty()) {
      LOG.info("No tasks to commit for table {}", table.id());
      return;
    }

    long startTime = System.currentTimeMillis();
    LOG.info("Starting to commit table {} with {} tasks.", table.id(), tasks.size());

    Set<DataFile> addedDataFiles = Sets.newHashSet();
    Set<DataFile> removedDataFiles = Sets.newHashSet();
    Set<DeleteFile> addedDeleteFiles = Sets.newHashSet();
    Set<DeleteFile> removedDeleteFiles = Sets.newHashSet();
    try {
      Set<ContentFile<?>> excludedDeleteFiles = getExcludedDeleteFiles(successTasks);
      List<DataFile> hiveNewDataFiles = moveFile2HiveIfNeed();
      successTasks.forEach(
          task -> {
            if (CollectionUtils.isNotEmpty(hiveNewDataFiles)) {
              addedDataFiles.addAll(hiveNewDataFiles);
            } else if (task.getOutput().getDataFiles() != null) {
              addedDataFiles.addAll(Arrays.asList(task.getOutput().getDataFiles()));
            }
            if (task.getOutput().getDeleteFiles() != null) {
              addedDeleteFiles.addAll(Arrays.asList(task.getOutput().getDeleteFiles()));
            }
            if (task.getInput().rewrittenDataFiles() != null) {
              removedDataFiles.addAll(Arrays.asList(task.getInput().rewrittenDataFiles()));
            }
            if (task.getInput().rewrittenDeleteFiles() != null) {
              removedDeleteFiles.addAll(
                  Arrays.stream(task.getInput().rewrittenDeleteFiles())
                      .filter(deleteFile -> needRemove(excludedDeleteFiles, deleteFile))
                      .map(ContentFiles::asDeleteFile)
                      .collect(Collectors.toSet()));
            }
          });
    } catch (Exception e) {
      if (e instanceof OptimizingCommitException
          && ((OptimizingCommitException) e).isDefinitelyNotPublished()) {
        throw (OptimizingCommitException) e;
      }
      throw OptimizingCommitException.beforePublication(
          "Failed before Iceberg commit publication", e);
    }
    try {
      Transaction transaction = table.asUnkeyedTable().newTransaction();
      if (removedDeleteFiles.isEmpty() && !addedDeleteFiles.isEmpty()) {
        /* In order to avoid the validation in
        {@link org.apache.iceberg.BaseRewriteFiles#validateReplacedAndAddedFiles} which will throw
        an error "Delete files to add must be empty because there's no delete file to be rewritten",
        we split the rewrite into 2 steps, first rewrite the data files, then add the delete files.
         */
        rewriteDataFiles(transaction, removedDataFiles, addedDataFiles);
        addDeleteFiles(transaction, addedDeleteFiles);
      } else {
        rewriteFiles(
            transaction, removedDataFiles, addedDataFiles, removedDeleteFiles, addedDeleteFiles);
      }
      transaction.commitTransaction();
      LOG.info(
          "Successfully committed table {} in {} ms.",
          table.id(),
          System.currentTimeMillis() - startTime);
    } catch (Exception e) {
      if (needMoveFile2Hive() && !isCommitStateUnknown(e)) {
        correctHiveData(addedDataFiles, addedDeleteFiles);
      }
      LOG.warn("Failed to commit table {}.", table.id(), e);
      throw classifyCommitFailure(e);
    }
  }

  private void rewriteDataFiles(
      Transaction transaction, Set<DataFile> removedDataFiles, Set<DataFile> addedDataFiles) {
    rewriteFiles(
        transaction,
        removedDataFiles,
        addedDataFiles,
        Collections.emptySet(),
        Collections.emptySet());
  }

  private void rewriteFiles(
      Transaction transaction,
      Set<DataFile> removedDataFiles,
      Set<DataFile> addedDataFiles,
      Set<DeleteFile> removedDeleteFiles,
      Set<DeleteFile> addedDeleteFiles) {
    if (removedDataFiles.isEmpty()
        && addedDataFiles.isEmpty()
        && removedDeleteFiles.isEmpty()
        && addedDeleteFiles.isEmpty()) {
      return;
    }

    RewriteFiles rewriteFiles =
        transaction.newRewrite().scanManifestsWith(IcebergThreadPools.getCommitExecutor());
    if (targetSnapshotId != null && targetSnapshotId != Constants.INVALID_SNAPSHOT_ID) {
      long sequenceNumber = table.asUnkeyedTable().snapshot(targetSnapshotId).sequenceNumber();
      rewriteFiles.validateFromSnapshot(targetSnapshotId).dataSequenceNumber(sequenceNumber);
    }
    removedDataFiles.forEach(rewriteFiles::deleteFile);
    addedDataFiles.forEach(rewriteFiles::addFile);
    removedDeleteFiles.forEach(rewriteFiles::deleteFile);
    addedDeleteFiles.forEach(rewriteFiles::addFile);
    stampCommitMetadata(rewriteFiles::set);
    MixedHiveExtensionLoader.configureHiveCommitProperties(
        table, needMoveFile2Hive(), rewriteFiles::set);
    rewriteFiles.commit();
  }

  private void addDeleteFiles(Transaction transaction, Set<DeleteFile> addDeleteFiles) {
    RowDelta rowDelta =
        transaction.newRowDelta().scanManifestsWith(IcebergThreadPools.getCommitExecutor());
    addDeleteFiles.forEach(rowDelta::addDeletes);
    stampCommitMetadata(rowDelta::set);
    rowDelta.commit();
  }

  /**
   * Stamps the standard optimizing producer property plus fenced process/token summary entries used
   * by {@link IcebergCommitPublicationProbe}.
   */
  protected final void stampCommitMetadata(BiConsumer<String, String> propertySetter) {
    propertySetter.accept(SnapshotSummary.SNAPSHOT_PRODUCER, CommitMetaProducer.OPTIMIZE.name());
    if (processId > 0L) {
      propertySetter.accept(
          IcebergCommitPublicationProbe.PROCESS_ID_SUMMARY_KEY, Long.toString(processId));
    }
    if (commitToken != null && !commitToken.trim().isEmpty()) {
      propertySetter.accept(IcebergCommitPublicationProbe.COMMIT_TOKEN_SUMMARY_KEY, commitToken);
    }
  }

  protected boolean needMoveFile2Hive() {
    return PropertyUtil.propertyAsBoolean(
        tasks.stream()
            .findAny()
            .orElseThrow(() -> new RuntimeException("The tasks is empty"))
            .getProperties(),
        TaskProperties.MOVE_FILE_TO_HIVE_LOCATION,
        false);
  }

  @VisibleForTesting
  public static OptimizingCommitException classifyCommitFailure(Exception failure) {
    return IcebergCommitPublicationProbe.definitelyNotPublished(failure)
        ? OptimizingCommitException.beforePublication("Iceberg rejected the commit", failure)
        : new OptimizingCommitException("Unexpected Iceberg commit failure", failure);
  }

  protected static boolean isCommitStateUnknown(Throwable throwable) {
    if (throwable == null) {
      return false;
    }
    Set<Throwable> visited = Collections.newSetFromMap(new IdentityHashMap<>());
    Deque<Throwable> stack = new ArrayDeque<>();
    stack.push(throwable);
    while (!stack.isEmpty()) {
      Throwable current = stack.pop();
      if (current == null || !visited.add(current)) {
        continue;
      }
      if (current instanceof CommitStateUnknownException) {
        return true;
      }
      if (current.getCause() != null) {
        stack.push(current.getCause());
      }
      for (Throwable suppressed : current.getSuppressed()) {
        if (suppressed != null) {
          stack.push(suppressed);
        }
      }
    }
    return false;
  }

  protected void correctHiveData(Set<DataFile> addedDataFiles, Set<DeleteFile> addedDeleteFiles)
      throws OptimizingCommitException {
    try {
      UnkeyedTable baseStore = MixedTableUtil.baseStore(table);
      baseStore.refresh();
      LOG.warn(
          "Optimize commit table {} failed, give up commit and clear files in location.",
          table.id());
      // only delete data files are produced by major optimize, because the major optimize maybe
      // support hive and produce redundant data files in hive location.(don't produce DeleteFile)
      // minor produced files will be clean by orphan file clean
      Set<String> committedFilePath =
          getCommittedDataFilesFromSnapshotId(baseStore, targetSnapshotId);
      for (ContentFile<?> addedDataFile : addedDataFiles) {
        deleteUncommittedFile(committedFilePath, addedDataFile);
      }
      for (ContentFile<?> addedDeleteFile : addedDeleteFiles) {
        deleteUncommittedFile(committedFilePath, addedDeleteFile);
      }
    } catch (Exception ex) {
      throw new OptimizingCommitException(
          "An exception was encountered when the commit failed to clear the file", true);
    }
  }

  private void deleteUncommittedFile(Set<String> committedFilePath, ContentFile<?> majorAddFile) {
    String filePath = TableFileUtil.getUriPath(majorAddFile.path().toString());
    if (!committedFilePath.contains(filePath) && table.io().exists(filePath)) {
      table.io().deleteFile(filePath);
      LOG.warn("Delete orphan file {} when optimize commit failed", filePath);
    }
  }

  private static Set<String> getCommittedDataFilesFromSnapshotId(
      UnkeyedTable table, Long snapshotId) {
    Snapshot current = table.currentSnapshot();
    long currentSnapshotId = current != null ? current.snapshotId() : Constants.INVALID_SNAPSHOT_ID;
    if (currentSnapshotId == Constants.INVALID_SNAPSHOT_ID) {
      return Collections.emptySet();
    }

    if (snapshotId == null || snapshotId == Constants.INVALID_SNAPSHOT_ID) {
      snapshotId = null;
    }

    Set<String> committedFilePath = new HashSet<>();
    for (Snapshot snapshot :
        SnapshotUtil.ancestorsBetween(currentSnapshotId, snapshotId, table::snapshot)) {
      for (DataFile dataFile : snapshot.addedDataFiles(table.io())) {
        committedFilePath.add(TableFileUtil.getUriPath(dataFile.path().toString()));
      }
    }

    return committedFilePath;
  }
}
