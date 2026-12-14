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

import org.apache.amoro.exception.OptimizingCommitException;
import org.apache.amoro.formats.paimon.PaimonTable;
import org.apache.amoro.formats.paimon.controlplane.PaimonCommitPublicationProbe;
import org.apache.amoro.formats.paimon.optimizing.PaimonAppendCapabilities;
import org.apache.amoro.formats.paimon.optimizing.PaimonCommitFailure;
import org.apache.amoro.formats.paimon.optimizing.PaimonCommitOptions;
import org.apache.amoro.formats.paimon.optimizing.PaimonCompactionOutput;
import org.apache.amoro.formats.paimon.optimizing.PaimonCompactionTask;
import org.apache.amoro.formats.paimon.optimizing.PaimonFixedBucketCommitGuard;
import org.apache.amoro.formats.paimon.optimizing.PaimonSnapshotCommitTracker;
import org.apache.amoro.optimizing.TableOptimizingCommitter;
import org.apache.amoro.optimizing.TableOptimizingCommitter.CommitMode;
import org.apache.paimon.CoreOptions;
import org.apache.paimon.Snapshot;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.manifest.FileEntry;
import org.apache.paimon.manifest.FileKind;
import org.apache.paimon.manifest.ManifestEntry;
import org.apache.paimon.table.AppendOnlyFileStoreTable;
import org.apache.paimon.table.BucketMode;
import org.apache.paimon.table.sink.CommitMessage;
import org.apache.paimon.table.sink.CommitMessageImpl;
import org.apache.paimon.table.sink.CommitMessageSerializer;
import org.apache.paimon.table.sink.StreamTableCommit;
import org.apache.paimon.table.source.ScanMode;
import org.apache.paimon.utils.SnapshotManager;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.FileNotFoundException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.TimeUnit;

/**
 * AMS-side committer for Paimon Append compaction.
 *
 * <p>Deserialises every {@link CommitMessage} carried by {@link PaimonCompactionTask#getOutput()},
 * then performs a single atomic commit via Paimon's {@link
 * AppendOnlyFileStoreTable#newCommit(String)}. A normal first attempt uses {@link
 * StreamTableCommit#commit(long, List)} without scanning historical snapshots. Recovery replay, and
 * the single fallback after an ambiguous normal failure, use {@link
 * StreamTableCommit#filterAndCommit} to preserve idempotency for the same {@code (commitUser,
 * commitIdentifier)}.
 *
 * <p>This distinction is pinned to Apache Paimon 1.4.2 at immutable commit {@code
 * ac223f47d916f4c8e9c07fd1745db448e4e7d0d8}: {@code StreamTableCommit.commit} does not check
 * whether an identifier was already committed (<a
 * href="https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/table/sink/StreamTableCommit.java#L52-L76">source</a>).
 * Paimon's {@code StreamWriteBuilder} requires a stable {@code commitUser}, matching write/commit
 * identifiers, and {@code filterAndCommit} for recovery (<a
 * href="https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/table/sink/StreamWriteBuilder.java#L27-L37">source</a>).
 * In contrast, {@code filterAndCommit} filters committed identifiers before committing the
 * remainder (<a
 * href="https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/table/sink/TableCommitImpl.java#L277-L290">source</a>).
 * The filter reads the latest snapshot for the same {@code commitUser} and compares the {@code
 * commitIdentifier} (<a
 * href="https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/operation/FileStoreCommitImpl.java#L246-L284">source</a>).
 * Recheck these contracts before upgrading {@code paimon.version}; a successful normal commit must
 * not be replayed through another direct commit.
 *
 * <p>The caller is expected to pass the persisted plan commit identifier from {@link
 * org.apache.amoro.formats.paimon.optimizing.PaimonCompactionInput#getCommitIdentifier()}.
 *
 * <p>Behaviour:
 *
 * <ul>
 *   <li>Empty task collection → no-op, no snapshot created.
 *   <li>Every success task must carry a {@link PaimonCompactionOutput} with non-null commit message
 *       bytes; missing bytes indicate corrupted task state and fail the commit.
 *   <li>Any runtime exception from Paimon's commit path (conflict, IO, schema drift, …) is wrapped
 *       in {@link OptimizingCommitException} so the AMS optimizer queue marks this process as
 *       failed and re-plans on the next tick.
 * </ul>
 */
public class PaimonTableCommit implements TableOptimizingCommitter {

  private static final Logger LOG = LoggerFactory.getLogger(PaimonTableCommit.class);

  private final PaimonTable paimonTable;
  private final AppendOnlyFileStoreTable table;
  private final Collection<PaimonCompactionTask> successTasks;
  private final String commitUser;
  /**
   * Paimon commit identifier; must be monotonic per {@code commitUser} so that {@code
   * FileStoreCommitImpl.filterCommitted} can dedupe replayed commits. The caller (see {@code
   * PaimonFormatLifecyclePlugin.createCommitter}) validates that all success tasks carry the same
   * persisted value.
   */
  private final long commitIdentifier;

  public PaimonTableCommit(
      AppendOnlyFileStoreTable table,
      Collection<PaimonCompactionTask> successTasks,
      String commitUser,
      long commitIdentifier) {
    this(null, table, successTasks, commitUser, commitIdentifier);
  }

  public PaimonTableCommit(
      PaimonTable paimonTable,
      AppendOnlyFileStoreTable table,
      Collection<PaimonCompactionTask> successTasks,
      String commitUser,
      long commitIdentifier) {
    this.paimonTable = paimonTable;
    this.table = PaimonCommitOptions.appendCommitTable(table);
    this.successTasks = successTasks;
    this.commitUser = commitUser;
    this.commitIdentifier = commitIdentifier;
  }

  @Override
  public void commit() throws OptimizingCommitException {
    commit(CommitMode.NORMAL);
  }

  @Override
  public void commit(CommitMode mode) throws OptimizingCommitException {
    if (successTasks == null || successTasks.isEmpty()) {
      LOG.info(
          "PaimonTableCommit: no success tasks for table={} commitUser={} - skip commit.",
          table.name(),
          commitUser);
      return;
    }

    List<CommitMessage> messages = new ArrayList<>(successTasks.size());
    CommitMessageSerializer serializer = new CommitMessageSerializer();
    for (PaimonCompactionTask task : successTasks) {
      String partition = task == null ? "<null-task>" : task.getPartition();
      PaimonCompactionOutput output;
      try {
        output = task == null ? null : task.getOutput();
      } catch (RuntimeException failure) {
        throw preCommitFailure(
            mode, "Failed to load Paimon output for partition " + partition, failure);
      }
      if (output == null || output.getCommitMessageBytes() == null) {
        throw preCommitFailure(
            mode,
            "Paimon success task for partition " + partition + " has no Paimon CommitMessage",
            null);
      }
      try {
        messages.add(
            serializer.deserialize(
                output.getCommitMessageVersion(), output.getCommitMessageBytes()));
      } catch (Exception failure) {
        throw preCommitFailure(
            mode, "Failed to deserialize Paimon CommitMessage for partition " + partition, failure);
      }
    }
    if (messages.isEmpty()) {
      LOG.info(
          "PaimonTableCommit: empty CommitMessage list for table={} — skip commit.", table.name());
      return;
    }

    if (commitUser == null || commitUser.isEmpty()) {
      throw preCommitFailure(
          mode, "Paimon commit user must not be empty for table=" + table.name(), null);
    }
    if (commitIdentifier <= 0L) {
      throw preCommitFailure(
          mode,
          "Paimon commit identifier must be > 0, got "
              + commitIdentifier
              + " for table="
              + table.name(),
          null);
    }
    if (mode == null) {
      throw preCommitFailure(
          mode, "Paimon commit mode must not be null for table=" + table.name(), null);
    }
    try {
      if (paimonTable == null) {
        commitMessages(messages, mode);
      } else {
        paimonTable.doAs(
            () -> {
              commitMessages(messages, mode);
              return null;
            });
      }
    } catch (RuntimeException e) {
      if (e.getCause() instanceof OptimizingCommitException) {
        throw (OptimizingCommitException) e.getCause();
      }
      throw PaimonCommitFailure.classify(
          mode,
          "Paimon commit failed for table=" + table.name() + " identifier=" + commitIdentifier,
          e,
          PaimonCommitFailure.provesPrePublication(e));
    }
  }

  private static OptimizingCommitException preCommitFailure(
      CommitMode mode, String message, Throwable failure) {
    return PaimonCommitFailure.classify(mode, message, failure, true);
  }

  void commitMessages(List<CommitMessage> messages, CommitMode mode)
      throws OptimizingCommitException {
    PaimonFixedBucketCommitGuard guard;
    try {
      guard =
          PaimonFixedBucketCommitGuard.validate(
              table, successTasks, messages, commitUser, commitIdentifier);
      if (guard == null && !isUnawareTable()) {
        Optional<String> rejection =
            PaimonAppendCapabilities.dataEvolutionRejection(table.coreOptions());
        if (rejection.isPresent()) {
          throw new OptimizingCommitException(rejection.get(), false);
        }
      }
      validateUnawareDisjointDeletedIndexes(messages);
    } catch (OptimizingCommitException | RuntimeException failure) {
      throw PaimonCommitPublicationProbe.rejectBeforeCommit(mode, failure);
    }
    if (mode == CommitMode.RECOVERY_REPLAY) {
      if (guard == null && isUnawareTable()) {
        Optional<String> unawareRejection = unawareCommitRejection(messages);
        if (unawareRejection.isPresent()) {
          if (isUnawareCommitAlreadyPublished(messages)) {
            LOG.info(
                "PaimonTableCommit: commit already published before capability change mode={} "
                    + "table={} commitUser={} identifier={} rejection={}",
                mode,
                table.name(),
                commitUser,
                commitIdentifier,
                unawareRejection.get());
            return;
          }
          throw preCommitFailure(mode, unawareRejection.get(), null);
        }
      }
      try {
        filterAndCommitOnce(messages, mode, "recovery", guard, table);
      } catch (Exception failure) {
        throw filterFailure(mode, "recovery", failure);
      }
      return;
    }

    PaimonSnapshotCommitTracker tracker;
    try {
      if (guard == null && isUnawareTable()) {
        Optional<String> unawareRejection = unawareCommitRejection(messages);
        if (unawareRejection.isPresent()) {
          throw new OptimizingCommitException(unawareRejection.get(), false);
        }
      }
      if (guard != null) {
        guard.validateUncommitted();
      }
      tracker =
          guard == null
              ? PaimonSnapshotCommitTracker.forTable(table, commitUser, commitIdentifier)
              : null;
    } catch (OptimizingCommitException | RuntimeException failure) {
      throw PaimonCommitPublicationProbe.rejectBeforeCommit(mode, failure);
    }

    AppendOnlyFileStoreTable committingTable =
        tracker == null ? table : (AppendOnlyFileStoreTable) tracker.table();
    long directStartNanos = System.nanoTime();
    LOG.info(
        "PaimonTableCommit: commit start mode={} api=commit stage=direct table={} "
            + "commitUser={} identifier={} messageCount={}",
        mode,
        table.name(),
        commitUser,
        commitIdentifier,
        messages.size());
    Exception directFailure;
    try {
      directCommitOnce(messages, guard, committingTable);
      LOG.info(
          "PaimonTableCommit: commit success mode={} api=commit stage=direct table={} "
              + "commitUser={} identifier={} messageCount={} elapsedMs={}",
          mode,
          table.name(),
          commitUser,
          commitIdentifier,
          messages.size(),
          elapsedMillis(directStartNanos));
      return;
    } catch (Exception failure) {
      directFailure = failure;
      if (guard != null) {
        if (inspectFixedPublication(guard, failure)) {
          LOG.info(
              "PaimonTableCommit: confirmed published fixed COMPACT mode={} stage=direct "
                  + "table={} commitUser={} identifier={}",
              mode,
              table.name(),
              commitUser,
              commitIdentifier);
          return;
        }
        // Native conflict and pre-commit checks precede the write, but a previous retry
        // may already have reached it. Keep that uncertainty when reporting this rejection.
        // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/operation/FileStoreCommitImpl.java#L869-L884
        // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/operation/FileStoreCommitImpl.java#L1009-L1032
        RuntimeException rejection = guard.terminalRejection();
        if (rejection != null) {
          OptimizingCommitException terminalFailure =
              PaimonCommitFailure.classify(
                  mode,
                  "Paimon fixed COMPACT rejected for table="
                      + table.name()
                      + " identifier="
                      + commitIdentifier
                      + ": "
                      + rejection.getMessage(),
                  rejection,
                  !guard.publicationUncertain());
          if (directFailure != rejection) {
            terminalFailure.addSuppressed(directFailure);
          }
          throw terminalFailure;
        }
      }
      LOG.warn(
          "PaimonTableCommit: commit failed mode={} api=commit stage=direct table={} "
              + "commitUser={} identifier={} messageCount={} elapsedMs={}, "
              + "trying one idempotent fallback",
          mode,
          table.name(),
          commitUser,
          commitIdentifier,
          messages.size(),
          elapsedMillis(directStartNanos),
          failure);
    }

    String fallbackMessage =
        "Paimon commit failed: direct commit and idempotent fallback failed for table="
            + table.name()
            + " identifier="
            + commitIdentifier;
    try {
      if (guard == null && isUnawareTable()) {
        Optional<String> fallbackRejection = unawareCommitRejection(messages);
        if (fallbackRejection.isPresent()) {
          if (isUnawareCommitAlreadyPublished(messages)) {
            LOG.info(
                "PaimonTableCommit: commit already published before capability change mode={} "
                    + "stage=fallback table={} commitUser={} identifier={} rejection={}",
                mode,
                table.name(),
                commitUser,
                commitIdentifier,
                fallbackRejection.get());
            return;
          }
          fallbackMessage = fallbackRejection.get();
          throw new IllegalStateException(fallbackMessage);
        }
      }
      filterAndCommitOnce(messages, mode, "fallback", guard, committingTable);
    } catch (Exception fallbackFailure) {
      if (PaimonCommitFailure.isUnresolved(fallbackFailure)) {
        fallbackFailure.addSuppressed(directFailure);
        throw (OptimizingCommitException) fallbackFailure;
      }
      if (guard == null) {
        PaimonSnapshotCommitTracker.finishFailedFallback(
            tracker, fallbackMessage, directFailure, fallbackFailure);
        return;
      }
      OptimizingCommitException finalFailure =
          PaimonCommitFailure.classify(
              mode, fallbackMessage, fallbackFailure, !guard.publicationUncertain());
      finalFailure.addSuppressed(directFailure);
      throw finalFailure;
    }
  }

  private boolean inspectFixedPublication(
      PaimonFixedBucketCommitGuard guard, Exception attemptFailure)
      throws OptimizingCommitException {
    try {
      return guard.isPublished();
    } catch (RuntimeException inspectionFailure) {
      OptimizingCommitException unresolved =
          PaimonCommitFailure.unresolved(
              "Cannot establish fixed Paimon publication", inspectionFailure);
      if (attemptFailure != null && attemptFailure != inspectionFailure) {
        unresolved.addSuppressed(attemptFailure);
      }
      throw unresolved;
    }
  }

  private boolean isUnawareTable() {
    BucketMode bucketMode = table.bucketMode();
    if (bucketMode != null) {
      return bucketMode == BucketMode.BUCKET_UNAWARE;
    }
    CoreOptions options = table.coreOptions();
    return options != null && options.bucket() == BucketMode.UNAWARE_BUCKET;
  }

  private Optional<String> unawareCommitRejection(List<CommitMessage> messages) {
    // Enforce the unified unaware capability gate (Data Evolution and incremental clustering) plus
    // residual clustered-level protection on unpublished commits:
    // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-flink/paimon-flink-common/src/main/java/org/apache/paimon/flink/sink/AppendTableSink.java#L98-L102
    // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/append/cluster/IncrementalClusterManager.java#L287-L292
    Optional<String> capabilityRejection =
        PaimonAppendCapabilities.latestUnawareAppendRejection(table);
    if (capabilityRejection.isPresent()) {
      return capabilityRejection;
    }
    for (CommitMessage message : messages) {
      if (message instanceof CommitMessageImpl) {
        CommitMessageImpl nativeMessage = (CommitMessageImpl) message;
        Optional<String> levelRejection =
            PaimonAppendCapabilities.unawareInputFilesRejection(
                nativeMessage.compactIncrement().compactBefore());
        if (levelRejection.isPresent()) {
          return levelRejection;
        }
      }
    }
    return Optional.empty();
  }

  private boolean isUnawareCommitAlreadyPublished(List<CommitMessage> messages)
      throws OptimizingCommitException {
    // Recovery after a capability change can only acknowledge an existing publication. Require
    // the exact COMPACT identity and DELTA:
    // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/operation/commit/ManifestEntryChanges.java#L96-L140
    int defaultNumBucket = table.coreOptions().bucket();
    Map<FileEntry.Identifier, Integer> expectedBefore = new HashMap<>();
    Map<FileEntry.Identifier, Integer> expectedAfter = new HashMap<>();
    for (CommitMessage message : messages) {
      if (!(message instanceof CommitMessageImpl)) {
        return false;
      }
      CommitMessageImpl nativeMessage = (CommitMessageImpl) message;
      if (!nativeMessage.newFilesIncrement().isEmpty()
          || !nativeMessage.compactIncrement().changelogFiles().isEmpty()) {
        return false;
      }
      int totalBuckets =
          nativeMessage.totalBuckets() == null ? defaultNumBucket : nativeMessage.totalBuckets();
      for (DataFileMeta beforeFile : nativeMessage.compactIncrement().compactBefore()) {
        FileEntry.Identifier key =
            ManifestEntry.create(
                    FileKind.DELETE,
                    nativeMessage.partition(),
                    nativeMessage.bucket(),
                    totalBuckets,
                    beforeFile)
                .identifier();
        if (expectedBefore.put(key, totalBuckets) != null) {
          return false;
        }
      }
      for (DataFileMeta afterFile : nativeMessage.compactIncrement().compactAfter()) {
        FileEntry.Identifier key =
            ManifestEntry.create(
                    FileKind.ADD,
                    nativeMessage.partition(),
                    nativeMessage.bucket(),
                    totalBuckets,
                    afterFile)
                .identifier();
        if (expectedAfter.put(key, totalBuckets) != null) {
          return false;
        }
      }
    }
    if (expectedBefore.isEmpty()) {
      return false;
    }

    long lowerExclusive = 0L;
    if (successTasks != null) {
      for (PaimonCompactionTask task : successTasks) {
        if (task != null
            && task.getInput() != null
            && task.getInput().getTargetSnapshotId() >= Snapshot.FIRST_SNAPSHOT_ID) {
          long targetSnapshotId = task.getInput().getTargetSnapshotId();
          lowerExclusive =
              lowerExclusive == 0L ? targetSnapshotId : Math.min(lowerExclusive, targetSnapshotId);
        }
      }
    }

    try {
      SnapshotManager snapshotManager = table.snapshotManager();
      Snapshot latest = snapshotManager.latestSnapshot();
      if (latest == null || latest.id() < lowerExclusive) {
        throw unknownUnawarePublication("latest snapshot is unavailable or behind the task", null);
      }
      if (latest.id() == lowerExclusive) {
        return false;
      }
      Long earliestRetained = snapshotManager.earliestSnapshotId();
      if (earliestRetained == null || earliestRetained > latest.id()) {
        throw unknownUnawarePublication("retained snapshot range is unavailable", null);
      }
      // Follow Paimon's backwards lookup order across the retained range. A task's output can
      // only be published after its planned snapshot. A gap in that range leaves the outcome
      // unknown, even if no matching snapshot was found in the remaining history.
      // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/utils/SnapshotManager.java#L667-L700
      for (long id = latest.id(); id > lowerExclusive && id >= earliestRetained; id--) {
        Snapshot candidate = id == latest.id() ? latest : snapshotManager.tryGetSnapshot(id);
        if (candidate == null) {
          throw unknownUnawarePublication("snapshot " + id + " is unavailable", null);
        }
        if (!commitUser.equals(candidate.commitUser())) {
          continue;
        }
        if (candidate.commitIdentifier() < commitIdentifier) {
          return false;
        }
        if (candidate.commitIdentifier() > commitIdentifier) {
          continue;
        }
        if (candidate.commitKind() != Snapshot.CommitKind.COMPACT) {
          return false;
        }
        Map<FileEntry.Identifier, Integer> remainingBefore = new HashMap<>(expectedBefore);
        Map<FileEntry.Identifier, Integer> remainingAfter = new HashMap<>(expectedAfter);
        Iterator<ManifestEntry> entries =
            table
                .store()
                .newScan()
                .withSnapshot(candidate)
                .withKind(ScanMode.DELTA)
                .dropStats()
                .readFileIterator();
        while (entries.hasNext()) {
          ManifestEntry entry = entries.next();
          Map<FileEntry.Identifier, Integer> expected =
              entry.kind() == FileKind.DELETE ? remainingBefore : remainingAfter;
          if (!Integer.valueOf(entry.totalBuckets()).equals(expected.remove(entry.identifier()))) {
            return false;
          }
        }
        return remainingBefore.isEmpty() && remainingAfter.isEmpty();
      }
      if (earliestRetained - 1 > lowerExclusive) {
        throw unknownUnawarePublication(
            "retained history starts at snapshot " + earliestRetained + " after the task", null);
      }
      return false;
    } catch (FileNotFoundException | RuntimeException e) {
      throw unknownUnawarePublication("could not read the snapshot history or COMPACT delta", e);
    }
  }

  private OptimizingCommitException unknownUnawarePublication(String detail, Throwable cause) {
    return PaimonCommitFailure.unresolved(
        "Prior Paimon COMPACT publication is unknown for table="
            + table.name()
            + " commitUser="
            + commitUser
            + " identifier="
            + commitIdentifier
            + ": "
            + detail,
        cause);
  }

  private void directCommitOnce(
      List<CommitMessage> messages,
      PaimonFixedBucketCommitGuard guard,
      AppendOnlyFileStoreTable committingTable)
      throws Exception {
    AppendOnlyFileStoreTable bound = guard == null ? committingTable : guard.commitTable();
    try (StreamTableCommit directCommit = bound.newCommit(commitUser)) {
      directCommit.commit(commitIdentifier, messages);
      if (guard != null) {
        guard.verifyPublication();
      }
    }
  }

  private void validateUnawareDisjointDeletedIndexes(List<CommitMessage> messages)
      throws OptimizingCommitException {
    if (table.bucketMode() != org.apache.paimon.table.BucketMode.BUCKET_UNAWARE) {
      return;
    }
    // Paimon 1.4.2 IndexManifestFileHandler.GlobalCombiner and ConflictDetection combine unaware
    // index entries globally by fileName and fail with IllegalStateException if two CommitMessages
    // in the same batch delete the same DV index file:
    // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/manifest/IndexManifestFileHandler.java#L117-L165
    // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/operation/commit/ConflictDetection.java#L525-L586
    java.util.Set<String> seenDeletedIndexFiles = new java.util.HashSet<>();
    for (CommitMessage message : messages) {
      if (!(message instanceof org.apache.paimon.table.sink.CommitMessageImpl)) {
        continue;
      }
      org.apache.paimon.table.sink.CommitMessageImpl nativeMessage =
          (org.apache.paimon.table.sink.CommitMessageImpl) message;
      java.util.List<org.apache.paimon.index.IndexFileMeta> deleted =
          nativeMessage.compactIncrement().deletedIndexFiles();
      if (deleted.isEmpty()) {
        continue;
      }
      for (org.apache.paimon.index.IndexFileMeta indexFile : deleted) {
        if (!seenDeletedIndexFiles.add(indexFile.fileName())) {
          throw new OptimizingCommitException(
              "Duplicate deleted deletion-vector index file '"
                  + indexFile.fileName()
                  + "' across unaware append tasks for table="
                  + table.name()
                  + " identifier="
                  + commitIdentifier,
              true);
        }
      }
    }
  }

  private int filterAndCommitOnce(
      List<CommitMessage> messages,
      CommitMode mode,
      String stage,
      PaimonFixedBucketCommitGuard guard,
      AppendOnlyFileStoreTable committingTable)
      throws Exception {
    if (guard != null) {
      if (inspectFixedPublication(guard, null)) {
        return 0;
      }
      guard.validateUncommitted();
    }
    long startNanos = System.nanoTime();
    LOG.info(
        "PaimonTableCommit: commit start mode={} api=filterAndCommit stage={} table={} "
            + "commitUser={} identifier={} messageCount={}",
        mode,
        stage,
        table.name(),
        commitUser,
        commitIdentifier,
        messages.size());
    int committed;
    AppendOnlyFileStoreTable bound = guard == null ? committingTable : guard.commitTable();
    try (StreamTableCommit commit = bound.newCommit(commitUser)) {
      committed = commit.filterAndCommit(Collections.singletonMap(commitIdentifier, messages));
    } catch (Exception failure) {
      if (guard != null && inspectFixedPublication(guard, failure)) {
        return 0;
      }
      LOG.warn(
          "PaimonTableCommit: commit failed mode={} api=filterAndCommit stage={} table={} "
              + "commitUser={} identifier={} messageCount={} elapsedMs={}",
          mode,
          stage,
          table.name(),
          commitUser,
          commitIdentifier,
          messages.size(),
          elapsedMillis(startNanos),
          failure);
      throw failure;
    }
    if (committed != 0 && committed != 1) {
      IllegalStateException failure =
          new IllegalStateException(
              "filterAndCommit returned "
                  + committed
                  + " for one commit identity; expected 0 or 1");
      LOG.warn(
          "PaimonTableCommit: commit failed mode={} api=filterAndCommit stage={} table={} "
              + "commitUser={} identifier={} messageCount={} elapsedMs={}",
          mode,
          stage,
          table.name(),
          commitUser,
          commitIdentifier,
          messages.size(),
          elapsedMillis(startNanos),
          failure);
      throw failure;
    }
    // Native filtering and the native retry shortcut check identity. If no guarded CAS
    // succeeded, require the exact persisted COMPACT delta before accepting their response.
    // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/operation/FileStoreCommitImpl.java#L246-L284
    // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/operation/FileStoreCommitImpl.java#L784-L804
    if (guard != null && !inspectFixedPublication(guard, null)) {
      throw PaimonCommitFailure.unresolved(
          "Fixed COMPACT publication has no matching delta evidence", null);
    }
    LOG.info(
        "PaimonTableCommit: commit success mode={} api=filterAndCommit stage={} table={} "
            + "commitUser={} identifier={} messageCount={} committedIdentifiers={} elapsedMs={}",
        mode,
        stage,
        table.name(),
        commitUser,
        commitIdentifier,
        messages.size(),
        committed,
        elapsedMillis(startNanos));
    return committed;
  }

  private OptimizingCommitException filterFailure(
      CommitMode mode, String stage, Exception failure) {
    return PaimonCommitFailure.classify(
        mode,
        "Paimon filterAndCommit failed in mode="
            + mode
            + " stage="
            + stage
            + " for table="
            + table.name()
            + " identifier="
            + commitIdentifier
            + ": "
            + failure.getMessage(),
        failure,
        false);
  }

  private static long elapsedMillis(long startNanos) {
    return TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);
  }
}
