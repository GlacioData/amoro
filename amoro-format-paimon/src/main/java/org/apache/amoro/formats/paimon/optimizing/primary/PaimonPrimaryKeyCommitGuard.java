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

import org.apache.amoro.formats.paimon.optimizing.PaimonCommitFailure;
import org.apache.amoro.optimizing.OptimizingType;
import org.apache.paimon.CoreOptions;
import org.apache.paimon.KeyValue;
import org.apache.paimon.KeyValueFileStore;
import org.apache.paimon.Snapshot;
import org.apache.paimon.catalog.RenamingSnapshotCommit;
import org.apache.paimon.catalog.SnapshotCommit;
import org.apache.paimon.catalog.TableRollback;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.fs.FileIO;
import org.apache.paimon.fs.Path;
import org.apache.paimon.iceberg.IcebergCommitCallback;
import org.apache.paimon.iceberg.IcebergOptions;
import org.apache.paimon.index.IndexFileHandler;
import org.apache.paimon.index.IndexFileMeta;
import org.apache.paimon.manifest.IndexManifestEntry;
import org.apache.paimon.manifest.ManifestEntry;
import org.apache.paimon.manifest.SimpleFileEntry;
import org.apache.paimon.mergetree.compact.LookupMergeFunction;
import org.apache.paimon.mergetree.compact.MergeFunctionFactory;
import org.apache.paimon.metastore.AddPartitionCommitCallback;
import org.apache.paimon.metastore.AddPartitionTagCallback;
import org.apache.paimon.metastore.ChainTableCommitPreCallback;
import org.apache.paimon.metastore.ChainTableOverwriteCommitCallback;
import org.apache.paimon.metastore.TagPreviewCommitCallback;
import org.apache.paimon.metastore.VisibilityWaitCallback;
import org.apache.paimon.operation.FileStoreCommitImpl;
import org.apache.paimon.operation.Lock;
import org.apache.paimon.operation.commit.CommitRollback;
import org.apache.paimon.operation.commit.CommitScanner;
import org.apache.paimon.operation.commit.ConflictDetection;
import org.apache.paimon.partition.PartitionStatistics;
import org.apache.paimon.schema.KeyValueFieldsExtractor;
import org.apache.paimon.schema.SchemaManager;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.shade.caffeine2.com.github.benmanes.caffeine.cache.Cache;
import org.apache.paimon.stats.Statistics;
import org.apache.paimon.table.BucketMode;
import org.apache.paimon.table.CatalogEnvironment;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.PartitionModification;
import org.apache.paimon.table.PrimaryKeyFileStoreTable;
import org.apache.paimon.table.PrimaryKeyTableUtils;
import org.apache.paimon.table.sink.CallbackUtils;
import org.apache.paimon.table.sink.CommitCallback;
import org.apache.paimon.table.sink.CommitMessage;
import org.apache.paimon.table.sink.CommitMessageImpl;
import org.apache.paimon.table.sink.CommitPreCallback;
import org.apache.paimon.tag.TagPreview;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.DVMetaCache;
import org.apache.paimon.utils.FileStorePathFactory;
import org.apache.paimon.utils.Pair;
import org.apache.paimon.utils.SerializationUtils;
import org.apache.paimon.utils.SnapshotManager;

import java.io.FileNotFoundException;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;

/**
 * Enforces executor read dependencies across the 5-stage native {@code COMPACT} attempt pipeline in
 * Apache Paimon 1.4.2 ({@code ac223f47d916f4c8e9c07fd1745db448e4e7d0d8}):
 *
 * <ol>
 *   <li><b>Publication identity recognition</b>: Paimon's {@code FileStoreCommitImpl.tryCommitOnce}
 *       checks {@code CommitFailRetryResult} first (<a
 *       href="https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/operation/FileStoreCommitImpl.java#L784-L804">L784-L804</a>),
 *       and this guard also checks {@link #inspectPublication()} whenever a prior {@code
 *       SnapshotCommit} attempt left publication uncertain so our own published {@code COMPACT}
 *       snapshot is never misclassified as a {@link ReadConflict}.
 *   <li><b>Read-set validation before manifest construction</b>: {@link ConflictDetection} runs at
 *       <a
 *       href="https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/operation/FileStoreCommitImpl.java#L835-L884">L835-L884</a>
 *       with {@code allowRollback == false} for {@code CommitKind.COMPACT} (<a
 *       href="https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/operation/FileStoreCommitImpl.java#L345-L358">L345-L358</a>).
 *       Returning {@link ReadConflict} here aborts {@code tryCommit} immediately at {@code L882}
 *       before any temporary manifest or index-manifest is written and without entering the {@code
 *       commit.max-retries} retry loop.
 *   <li><b>Manifest construction &amp; pre-CAS validation</b>: Paimon writes temporary manifests at
 *       <a
 *       href="https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/operation/FileStoreCommitImpl.java#L913-L998">L913-L998</a>.
 *       A {@link CommitPreCallback} at <a
 *       href="https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/operation/FileStoreCommitImpl.java#L1009-L1011">L1009-L1011</a>
 *       (outside {@code L1014}'s retry {@code catch}) guards empty-table rollbacks ({@code
 *       latestSnapshot == null}, where {@code L835} skips {@code ConflictDetection}) and concurrent
 *       head conflicts occurring during manifest preparation. Paimon orphan-file maintenance
 *       reclaims unreferenced manifests after the configured retention period.
 *   <li><b>Final parent-snapshot defense</b>: {@link #wrap(SnapshotCommit, SnapshotManager)}
 *       validates {@code candidate.id() - 1} right before atomic publication.
 *   <li><b>CAS publication</b>: {@code delegate.commit(candidate, branch, statistics)} executes
 *       atomic publication; if it throws, publication becomes uncertain and temporary manifests are
 *       preserved on disk for recovery.
 * </ol>
 */
final class PaimonPrimaryKeyCommitGuard {
  enum Publication {
    PUBLISHED,
    ABSENT,
    UNKNOWN
  }

  private final FileStoreTable table;
  private final Collection<PaimonPrimaryKeyCompactionTask> tasks;
  private final String user;
  private final long identifier;
  private final long plannedSnapshot;
  private final boolean full;
  private PaimonPrimaryKeyFullScope fullScope;
  private boolean legacyFullDvEvidence;
  private final Map<Pair<BinaryRow, Integer>, PaimonPrimaryKeyReadDependency.Bucket> buckets =
      new HashMap<>();
  private String verifiedSnapshot;
  private String fullAttemptParent;
  private ReadConflict rejected;
  private boolean uncertain;
  private boolean published;
  private int conflictChecks;
  private int preCommitChecks;
  private int snapshotCommitAttempts;

  PaimonPrimaryKeyCommitGuard(
      FileStoreTable table,
      Collection<PaimonPrimaryKeyCompactionTask> tasks,
      String user,
      long identifier,
      long plannedSnapshot) {
    this.table = table;
    this.tasks = tasks;
    this.user = user;
    this.identifier = identifier;
    this.plannedSnapshot = plannedSnapshot;
    this.full =
        tasks != null
            && tasks.stream()
                .anyMatch(
                    task ->
                        task != null
                            && task.getInput() != null
                            && task.getInput().getOptimizingType() == OptimizingType.FULL);
  }

  static boolean applies(FileStoreTable table, Collection<PaimonPrimaryKeyCompactionTask> tasks) {
    // Guard null task entries and missing task outputs before inspecting readDependency: Thrift
    // OptimizingTaskResult.taskOutput is optional (amoro_optimizing_service.thrift), so legacy or
    // corrupted persisted rows must not trigger a raw NullPointerException outside try blocks.
    return PaimonPrimaryKeyReadDependency.required(table)
        || (tasks != null
            && tasks.stream()
                .anyMatch(
                    t ->
                        t != null
                            && t.getOutput() != null
                            && t.getOutput().getReadDependency() != null
                            && !Boolean.FALSE.equals(
                                t.getOutput().getReadDependency().fullDeletionVectors)));
  }

  boolean publicationUncertain() {
    return uncertain;
  }

  boolean rejected() {
    return rejected != null;
  }

  int conflictChecks() {
    return conflictChecks;
  }

  int preCommitChecks() {
    return preCommitChecks;
  }

  int snapshotCommitAttempts() {
    return snapshotCommitAttempts;
  }

  Publication inspectPublication() throws IOException {
    return inspectPublication(full);
  }

  Publication inspectPublication(boolean searchRetainedHistory) throws IOException {
    if (published) {
      return Publication.PUBLISHED;
    }
    if (tasks == null || tasks.isEmpty()) {
      return Publication.UNKNOWN;
    }
    long lower = lowerBound();
    boolean missingOutput =
        tasks.stream().anyMatch(task -> task == null || task.getOutput() == null);
    SnapshotManager manager = table.snapshotManager();
    Snapshot latest = full ? table.latestSnapshot().orElse(null) : manager.latestSnapshot();
    if (latest == null || latest.id() < lower) {
      return full && !missingOutput && !uncertain ? Publication.ABSENT : Publication.UNKNOWN;
    }
    if (lower < 1) {
      return Publication.UNKNOWN;
    }
    // Paimon 1.4.2 FileStoreCommitImpl#tryCommitOnce establishes idempotent completion by matching
    // (commitUser, commitIdentifier, CommitKind.COMPACT) across snapshots in
    // [startCheckSnapshot, latestSnapshot.id()]. Read-only recovery with unavailable output
    // searches all retained snapshots in its range so repeated recovery can reach old evidence.
    // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/operation/FileStoreCommitImpl.java#L784-L803
    // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/utils/SnapshotManager.java#L124-L146
    // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-api/src/main/java/org/apache/paimon/Snapshot.java#L331-L344
    for (long id = latest.id(); id > lower; id--) {
      if (!searchRetainedHistory
          && latest.id() - id >= PaimonPrimaryKeyTableCommit.MAX_IDENTITY_SNAPSHOT_PROBES) {
        return Publication.UNKNOWN;
      }
      Snapshot snapshot;
      try {
        snapshot = id == latest.id() ? latest : manager.tryGetSnapshot(id);
      } catch (FileNotFoundException expired) {
        return Publication.UNKNOWN;
      }
      if (snapshot == null) {
        return Publication.UNKNOWN;
      }
      if (matchesCompactIdentity(snapshot)) {
        published = true;
        uncertain = false;
        return Publication.PUBLISHED;
      }
    }
    // When a task is missing its compaction output, absence in (plannedSnapshot, latest.id()]
    // lacks task-level execution/skip/read-dependency evidence and must remain UNKNOWN.
    return missingOutput ? Publication.UNKNOWN : Publication.ABSENT;
  }

  private long lowerBound() {
    String uuid = table.uuid();
    long lower = Long.MAX_VALUE;
    for (PaimonPrimaryKeyCompactionTask task : tasks) {
      if (task == null || task.getOutput() == null) {
        lower = Math.min(lower, plannedSnapshot);
        continue;
      }
      PaimonPrimaryKeyReadDependency dependency = task.getOutput().getReadDependency();
      if (dependency != null) {
        validateContext(task, dependency, uuid);
      }
      lower = Math.min(lower, dependency == null ? plannedSnapshot : dependency.snapshotId);
    }
    return lower;
  }

  private boolean matchesCompactIdentity(Snapshot snapshot) {
    return snapshot != null
        && user.equals(snapshot.commitUser())
        && identifier == snapshot.commitIdentifier()
        && snapshot.commitKind() == Snapshot.CommitKind.COMPACT;
  }

  /**
   * Resolves publication identity before any read-set rejection when a prior {@code SnapshotCommit}
   * call left publication uncertain. Because {@code observed} is read before {@link
   * #inspectPublication()} queries {@code latestSnapshot()}, returning {@code false} proves {@code
   * observed} does not include our own published {@code COMPACT} snapshot.
   */
  private boolean checkUncertainPublication(Snapshot observed) {
    if (!uncertain) {
      return false;
    }
    if (published) {
      uncertain = false;
      return true;
    }
    if (observed != null && matchesCompactIdentity(observed) && observed.id() > lowerBound()) {
      published = true;
      uncertain = false;
      return true;
    }
    Publication status;
    try {
      status = inspectPublication();
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
    if (status == Publication.PUBLISHED) {
      return true;
    }
    if (status == Publication.UNKNOWN) {
      throw new IllegalStateException(
          "Insufficient history to establish protected COMPACT publication");
    }
    return false;
  }

  void prepare(List<CommitMessage> messages) {
    boolean deletionVectors = PaimonPrimaryKeyReadDependency.required(table);
    require(full || deletionVectors, "Table no longer supports the captured DV mode");
    require(tasks != null && !tasks.isEmpty(), "Missing compaction tasks");
    String uuid = table.uuid();
    String targetIdentity = null;
    List<PaimonBucketCompactionUnit> units = new ArrayList<>();
    Set<Pair<BinaryRow, Integer>> plannedBuckets = new HashSet<>();
    for (PaimonPrimaryKeyCompactionTask task : tasks) {
      require(
          task != null && task.getOutput() != null,
          "Missing executor compaction output; re-execute the task");
      PaimonPrimaryKeyReadDependency d = task.getOutput().getReadDependency();
      require(
          full && !deletionVectors || d != null,
          "Missing executor read dependency; re-execute the old task");
      if (d != null) {
        validateContext(task, d, uuid);
      }
      require(
          task.getInput() != null && task.getInput().getUnits() != null,
          "Missing compaction units");
      Set<Pair<BinaryRow, Integer>> expected = new HashSet<>();
      for (PaimonBucketCompactionUnit unit : task.getInput().getUnits()) {
        require(
            expected.add(
                Pair.of(
                    SerializationUtils.deserializeBinaryRow(unit.getPartitionBytes()),
                    unit.getBucket())),
            "Duplicate input bucket");
      }
      if (full) {
        units.addAll(task.getInput().getUnits());
        require(Collections.disjoint(plannedBuckets, expected), "Duplicate process bucket");
        plannedBuckets.addAll(expected);
        String plannedIdentity = task.getInput().getFullTargetSnapshotIdentity();
        if (plannedIdentity != null) {
          require(
              targetIdentity == null || targetIdentity.equals(plannedIdentity),
              "FULL tasks refer to different target snapshots");
          targetIdentity = plannedIdentity;
        }
      }
      // Legacy non-DV FULL outputs have no execution evidence. Their executor required the
      // planned snapshot as the head. Validate their scope from that snapshot on every attempt.
      if (d == null) {
        continue;
      }
      if (full) {
        // DV mode can be altered when explicitly enabled. Compaction outputs depend on it.
        // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/schema/SchemaManager.java#L1209-L1229
        require(
            deletionVectors == (d.fullDeletionVectors == null || d.fullDeletionVectors),
            "Table no longer supports the captured DV mode");
      }
      if (full && d.fullTargetIdentity != null) {
        require(
            targetIdentity == null || targetIdentity.equals(d.fullTargetIdentity),
            "FULL tasks refer to different target snapshots");
        targetIdentity = d.fullTargetIdentity;
      } else if (full) {
        require(
            d.snapshotId == plannedSnapshot, "Legacy FULL did not restore the planned snapshot");
      }
      for (PaimonPrimaryKeyReadDependency.Bucket bucket : d.buckets) {
        Pair<BinaryRow, Integer> key = Pair.of(bucket.partition(), bucket.bucket);
        require(
            expected.remove(key) && buckets.putIfAbsent(key, bucket) == null,
            "Duplicate or unexpected dependency bucket " + key);
      }
      require(expected.isEmpty(), "Incomplete executor read dependency");
    }
    if (full) {
      fullScope = new PaimonPrimaryKeyFullScope(table, plannedSnapshot, units, targetIdentity);
      legacyFullDvEvidence = deletionVectors && targetIdentity == null;
    }
    Set<Pair<BinaryRow, Integer>> active = new HashSet<>();
    for (CommitMessage message : messages) {
      require(message instanceof CommitMessageImpl, "Unsupported native commit message");
      CommitMessageImpl nativeMessage = (CommitMessageImpl) message;
      // Paimon 1.4.2 DynamicBucketIndexMaintainer marks modified only on notifyNewRecord, never
      // on compact(), so HASH_DYNAMIC compaction also keeps newFilesIncrement empty:
      // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/index/DynamicBucketIndexMaintainer.java#L66-L108
      require(nativeMessage.newFilesIncrement().isEmpty(), "Expected only COMPACT increments");
      if (nativeMessage.isEmpty()) {
        continue;
      }
      Pair<BinaryRow, Integer> key = Pair.of(message.partition(), message.bucket());
      PaimonPrimaryKeyReadDependency.Bucket bucket = buckets.get(key);
      require(
          (bucket != null || full && plannedBuckets.contains(key)) && active.add(key),
          "Missing or duplicate commit bucket " + key);
      if (bucket == null) {
        continue;
      }
      require(
          Objects.equals(message.totalBuckets(), bucket.totalBuckets),
          "Bucket count changed: " + key);
      nativeMessage
          .compactIncrement()
          .compactBefore()
          .forEach(
              file ->
                  require(
                      bucket.files.contains(PaimonPrimaryKeyReadDependency.fileIdentity(file)),
                      "Compacted file was not restored: " + file.fileName()));
    }
    buckets.keySet().retainAll(active);
  }

  void preflight() {
    Snapshot snapshot = table.snapshotManager().latestSnapshot();
    if (checkUncertainPublication(snapshot)) {
      return;
    }
    require(snapshot != null, "Missing parent snapshot");
    validate(snapshot);
  }

  private void validateContext(
      PaimonPrimaryKeyCompactionTask task, PaimonPrimaryKeyReadDependency dependency, String uuid) {
    require(
        task.getInput() != null
            && dependency.version == 1
            && dependency.snapshotId >= task.getInput().getTargetSnapshotId(),
        "Invalid read dependency version or snapshot");
    require(
        Objects.equals(uuid, dependency.uuid)
            && table.location().toString().equals(dependency.location)
            && table.snapshotManager().branch().equals(dependency.branch),
        "Read dependency belongs to another table or branch");
  }

  FileStoreTable commitTable() {
    CatalogEnvironment env = table.catalogEnvironment();
    if (!(env instanceof PaimonPrimaryKeyCommitEnvironment)) {
      env = new PaimonPrimaryKeyCommitEnvironment(env, this);
    }
    GuardedPrimaryKeyFileStoreTable guarded =
        new GuardedPrimaryKeyFileStoreTable(
            table.fileIO(), table.location(), table.schema(), env, this);
    if (table.getManifestCache() != null) {
      guarded.setManifestCache(table.getManifestCache());
    }
    return guarded;
  }

  private ConflictDetection conflictDetection(
      String tableName,
      String commitUser,
      RowType partitionType,
      FileStorePathFactory pathFactory,
      Comparator<InternalRow> keyComparator,
      BucketMode bucketMode,
      boolean deletionVectorsEnabled,
      boolean dataEvolutionEnabled,
      boolean pkClusteringOverride,
      IndexFileHandler indexFileHandler,
      SnapshotManager snapshotManager,
      CommitScanner scanner) {
    // Stage 2: FileStoreCommitImpl.tryCommitOnce invokes ConflictDetection.checkConflicts at
    // L870-L883 AFTER duplicate publication recognition (L784-L804) and BEFORE manifest merging and
    // writing (L913-L991). For CommitKind.COMPACT, allowRollback is false (L345-L358), so returning
    // Optional.of(conflict) throws immediately at L882 with 0 retries and 0 temporary manifests.
    // Source:
    // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/operation/FileStoreCommitImpl.java#L784-L884
    return new ConflictDetection(
        tableName,
        commitUser,
        partitionType,
        pathFactory,
        keyComparator,
        bucketMode,
        deletionVectorsEnabled,
        dataEvolutionEnabled,
        pkClusteringOverride,
        indexFileHandler,
        snapshotManager,
        scanner) {
      @Override
      public Optional<RuntimeException> checkConflicts(
          Snapshot latestSnapshot,
          List<SimpleFileEntry> baseEntries,
          List<SimpleFileEntry> deltaEntries,
          List<IndexManifestEntry> deltaIndexEntries,
          Snapshot.CommitKind commitKind) {
        conflictChecks++;
        if (!full) {
          Optional<RuntimeException> nativeConflict =
              super.checkConflicts(
                  latestSnapshot, baseEntries, deltaEntries, deltaIndexEntries, commitKind);
          if (nativeConflict.isPresent()) {
            return nativeConflict;
          }
        }
        try {
          require(
              commitKind == Snapshot.CommitKind.COMPACT
                  && user.equals(commitUser)
                  && table.snapshotManager().branch().equals(snapshotManager.branch()),
              "Unexpected publication identity");
          if (checkUncertainPublication(latestSnapshot)) {
            return Optional.of(new AlreadyPublished());
          }
          validate(latestSnapshot);
          if (full) {
            // Classify stale FULL before native conflicts such as a missing compact-before file.
            // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/operation/FileStoreCommitImpl.java#L869-L883
            fullAttemptParent = verifiedSnapshot;
            return super.checkConflicts(
                latestSnapshot, baseEntries, deltaEntries, deltaIndexEntries, commitKind);
          }
          return Optional.empty();
        } catch (RuntimeException conflict) {
          return Optional.of(conflict);
        }
      }
    };
  }

  private CommitPreCallback preCallback(SnapshotManager snapshotManager) {
    // This callback can reject before the native retry catch even if the head changes during
    // manifest construction or an empty head bypasses ConflictDetection. The candidate can reuse
    // published manifests, and rollback can reuse its parent's snapshot ID. Paimon orphan-file
    // maintenance determines which manifests are unreferenced across branches.
    // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/operation/FileStoreCommitImpl.java#L992-L1018
    return new CommitPreCallback() {
      @Override
      public void call(
          List<SimpleFileEntry> baseFiles,
          List<ManifestEntry> deltaFiles,
          List<IndexManifestEntry> indexFiles,
          Snapshot newSnapshot) {
        preCommitChecks++;
        require(
            newSnapshot.commitKind() == Snapshot.CommitKind.COMPACT
                && user.equals(newSnapshot.commitUser())
                && identifier == newSnapshot.commitIdentifier()
                && table.snapshotManager().branch().equals(snapshotManager.branch()),
            "Unexpected publication identity");
        if (checkUncertainPublication(null)) {
          throw new AlreadyPublished();
        }
        require(newSnapshot.id() > Snapshot.FIRST_SNAPSHOT_ID, "Missing parent snapshot");
        Snapshot parent = parentSnapshot(snapshotManager, newSnapshot.id() - 1);
        if (checkUncertainPublication(parent)) {
          throw new AlreadyPublished();
        }
        validateParent(parent);
        Snapshot latest = snapshotManager.latestSnapshot();
        if (latest != null && latest.id() >= newSnapshot.id()) {
          if (checkUncertainPublication(latest)) {
            throw new AlreadyPublished();
          }
          validate(latest);
        }
      }

      @Override
      public void close() {}
    };
  }

  SnapshotCommit wrap(SnapshotCommit delegate, SnapshotManager manager) {
    return new SnapshotCommit() {
      @Override
      public boolean commit(Snapshot candidate, String branch, List<PartitionStatistics> statistics)
          throws Exception {
        snapshotCommitAttempts++;
        require(
            candidate.commitKind() == Snapshot.CommitKind.COMPACT
                && user.equals(candidate.commitUser())
                && identifier == candidate.commitIdentifier()
                && table.snapshotManager().branch().equals(branch),
            "Unexpected publication identity");
        // Stage 4 & 5: Final parent-snapshot defense right before atomic CAS publication.
        // Paimon 1.4.2 chooses parent + 1, catches SnapshotCommit exceptions at L1014 without
        // cleaning temporary manifests (because publication outcome is uncertain), and retries up
        // to commit.max-retries. Resolving uncertain publication before checking rejected/parent
        // prevents misclassifying an already published COMPACT snapshot as ReadConflict.
        // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/operation/FileStoreCommitImpl.java#L696-L735
        // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/operation/FileStoreCommitImpl.java#L1006-L1032
        if (checkUncertainPublication(null)) {
          return false;
        }
        if (rejected != null) {
          throw rejected;
        }
        require(candidate.id() > Snapshot.FIRST_SNAPSHOT_ID, "Missing parent snapshot");
        Snapshot parent = parentSnapshot(manager, candidate.id() - 1);
        if (checkUncertainPublication(parent)) {
          return false;
        }
        validateParent(parent);
        boolean previousUncertainty = uncertain;
        uncertain = true;
        boolean success;
        try {
          success = delegate.commit(candidate, branch, statistics);
        } catch (Exception failure) {
          if (PaimonCommitFailure.isPreWriteLockFailure(failure)) {
            uncertain = !published && previousUncertainty;
          }
          throw failure;
        }
        published |= success;
        uncertain = !published && previousUncertainty;
        return success;
      }

      @Override
      public void close() throws Exception {
        delegate.close();
      }
    };
  }

  private Snapshot parentSnapshot(SnapshotManager manager, long parentId) {
    if (!full) {
      return manager.snapshot(parentId);
    }
    // Bypass the path-keyed snapshot cache when the parent ID may have been reused after rollback.
    // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/utils/SnapshotManager.java#L124-L146
    try {
      return SnapshotManager.tryFromPath(manager.fileIO(), manager.snapshotPath(parentId));
    } catch (FileNotFoundException missing) {
      throw reject("Missing parent snapshot " + parentId);
    }
  }

  private void validateParent(Snapshot parent) {
    validate(parent);
    // The candidate's manifests are built from the parent used by ConflictDetection.
    // A rollback that reuses that ID must not publish a candidate built from the old parent.
    // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/operation/FileStoreCommitImpl.java#L913-L961
    if (full && !Objects.equals(fullAttemptParent, verifiedSnapshot)) {
      throw new IllegalStateException("Paimon FULL parent snapshot was replaced: " + parent.id());
    }
  }

  private void validate(Snapshot snapshot) {
    if (rejected != null) {
      throw rejected;
    }
    String identity = snapshot.toJson();
    if (identity.equals(verifiedSnapshot)) {
      return;
    }
    if (full) {
      require(fullScope.isFresh(snapshot), "FULL scope changed: parent=" + snapshot.id());
      if (!legacyFullDvEvidence) {
        verifiedSnapshot = identity;
        return;
      }
      // An older DV output only identifies the restored files and indexes. Its snapshot ID
      // alone cannot prove these are still valid if a rollback reused that ID.
    }
    Set<BinaryRow> partitions = new HashSet<>();
    Map<Pair<BinaryRow, Integer>, Set<String>> missing = new HashMap<>();
    buckets.forEach(
        (key, bucket) -> {
          partitions.add(key.getKey());
          missing.put(key, new HashSet<>(bucket.files));
        });
    if (!buckets.isEmpty()) {
      Iterator<ManifestEntry> entries =
          table
              .store()
              .newScan()
              .withSnapshot(snapshot)
              .withPartitionFilter(new ArrayList<>(partitions))
              .withTotalAwareBucketFilter(
                  (partition, bucket, total) -> buckets.containsKey(Pair.of(partition, bucket)))
              .dropStats()
              .readFileIterator();
      while (entries.hasNext()) {
        ManifestEntry entry = entries.next();
        Pair<BinaryRow, Integer> key = Pair.of(entry.partition(), entry.bucket());
        Set<String> remaining = missing.get(key);
        if (remaining != null) {
          require(
              Objects.equals(buckets.get(key).totalBuckets, entry.totalBuckets()),
              "Bucket count changed: " + key);
          boolean wasRestored =
              remaining.remove(PaimonPrimaryKeyReadDependency.fileIdentity(entry.file()));
          require(!legacyFullDvEvidence || wasRestored, "New file in legacy FULL bucket: " + key);
        }
      }
      Map<Pair<BinaryRow, Integer>, List<IndexFileMeta>> indexes =
          table.store().newIndexFileHandler().scan(snapshot, DELETION_VECTORS_INDEX, partitions);
      for (Map.Entry<Pair<BinaryRow, Integer>, PaimonPrimaryKeyReadDependency.Bucket> entry :
          buckets.entrySet()) {
        Pair<BinaryRow, Integer> key = entry.getKey();
        require(
            missing.get(key).isEmpty(),
            "Read files changed: bucket=" + key + " parent=" + snapshot.id());
        require(
            entry
                .getValue()
                .deletionVectors
                .equals(
                    PaimonPrimaryKeyReadDependency.dvIdentities(
                        indexes.getOrDefault(key, Collections.emptyList()))),
            "Deletion vectors changed: bucket=" + key + " parent=" + snapshot.id());
      }
    }
    verifiedSnapshot = identity;
  }

  private void require(boolean condition, String reason) {
    if (!condition) {
      throw reject(reason);
    }
  }

  private ReadConflict reject(String reason) {
    if (rejected == null) {
      rejected =
          new ReadConflict(
              "Paimon primary-key read dependency rejected: table="
                  + table.name()
                  + " branch="
                  + table.snapshotManager().branch()
                  + " user="
                  + user
                  + " identifier="
                  + identifier
                  + " executionSnapshots="
                  + (tasks == null
                      ? "missing"
                      : tasks.stream()
                          .map(
                              task ->
                                  task == null || task.getOutput() == null
                                      ? null
                                      : task.getOutput().getReadDependency())
                          .map(
                              dependency ->
                                  dependency == null
                                      ? "missing"
                                      : String.valueOf(dependency.snapshotId))
                          .distinct()
                          .collect(java.util.stream.Collectors.joining(",")))
                  + ": "
                  + reason);
    }
    return rejected;
  }

  static final class ReadConflict extends IllegalStateException
      implements PaimonCommitFailure.PrePublicationRejection {
    private static final long serialVersionUID = 1L;

    private ReadConflict(String message) {
      super(message);
    }
  }

  static final class AlreadyPublished extends IllegalStateException {
    private static final long serialVersionUID = 1L;

    private AlreadyPublished() {
      super("Protected Paimon COMPACT commit is already published");
    }
  }

  /**
   * {@link PrimaryKeyFileStoreTable} subclass that installs {@link GuardedKeyValueFileStore} and
   * preserves guard wiring across {@link #copy(TableSchema)} and {@link #switchToBranch(String)}.
   *
   * <p>Matches {@code PrimaryKeyFileStoreTable.store()} and {@code AbstractFileStoreTable.copy} /
   * {@code switchToBranch} in Paimon 1.4.2: <a
   * href="https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/table/PrimaryKeyFileStoreTable.java#L73-L104">PrimaryKeyFileStoreTable
   * L73-L104</a>, <a
   * href="https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/table/AbstractFileStoreTable.java#L395-L413">AbstractFileStoreTable
   * L395-L413</a>, <a
   * href="https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/table/AbstractFileStoreTable.java#L755-L778">L755-L778</a>.
   */
  private static final class GuardedPrimaryKeyFileStoreTable extends PrimaryKeyFileStoreTable {
    private static final long serialVersionUID = 1L;

    private final PaimonPrimaryKeyCommitGuard guard;
    private transient GuardedKeyValueFileStore lazyGuardedStore;
    private transient Cache<Path, Snapshot> trackedSnapshotCache;
    private transient Cache<String, Statistics> trackedStatsCache;
    private transient DVMetaCache trackedDvMetaCache;

    private GuardedPrimaryKeyFileStoreTable(
        FileIO fileIO,
        Path path,
        TableSchema tableSchema,
        CatalogEnvironment catalogEnvironment,
        PaimonPrimaryKeyCommitGuard guard) {
      super(fileIO, path, tableSchema, catalogEnvironment);
      this.guard = guard;
    }

    @Override
    public KeyValueFileStore store() {
      if (lazyGuardedStore == null) {
        TableSchema schema = schema();
        RowType rowType = schema.logicalRowType();
        CoreOptions options = CoreOptions.fromMap(schema.options());
        KeyValueFieldsExtractor extractor =
            PrimaryKeyTableUtils.PrimaryKeyFieldsExtractor.EXTRACTOR;
        RowType keyType = new RowType(extractor.keyFields(schema));
        MergeFunctionFactory<KeyValue> mfFactory =
            PrimaryKeyTableUtils.createMergeFunctionFactory(schema);
        if (options.needLookup()) {
          mfFactory = LookupMergeFunction.wrap(mfFactory, options, keyType, rowType);
        }
        lazyGuardedStore =
            new GuardedKeyValueFileStore(
                fileIO(),
                schemaManager(),
                schema,
                schema.crossPartitionUpdate(),
                options,
                schema.logicalPartitionType(),
                keyType,
                rowType,
                extractor,
                mfFactory,
                name(),
                catalogEnvironment(),
                guard);
      }
      return lazyGuardedStore;
    }

    @Override
    public void setSnapshotCache(Cache<Path, Snapshot> cache) {
      this.trackedSnapshotCache = cache;
      super.setSnapshotCache(cache);
    }

    @Override
    public void setStatsCache(Cache<String, Statistics> cache) {
      this.trackedStatsCache = cache;
      super.setStatsCache(cache);
    }

    @Override
    public void setDVMetaCache(DVMetaCache cache) {
      this.trackedDvMetaCache = cache;
      super.setDVMetaCache(cache);
    }

    @Override
    public FileStoreTable copy(TableSchema newTableSchema) {
      FileStoreTable copied = super.copy(newTableSchema);
      if (!(copied instanceof PrimaryKeyFileStoreTable)) {
        return copied;
      }
      GuardedPrimaryKeyFileStoreTable guarded =
          new GuardedPrimaryKeyFileStoreTable(
              copied.fileIO(),
              copied.location(),
              copied.schema(),
              copied.catalogEnvironment(),
              guard);
      if (getManifestCache() != null) {
        guarded.setManifestCache(getManifestCache());
      }
      if (trackedSnapshotCache != null) {
        guarded.setSnapshotCache(trackedSnapshotCache);
      }
      if (trackedStatsCache != null) {
        guarded.setStatsCache(trackedStatsCache);
      }
      if (trackedDvMetaCache != null) {
        guarded.setDVMetaCache(trackedDvMetaCache);
      }
      return guarded;
    }

    @Override
    public FileStoreTable switchToBranch(String branchName) {
      FileStoreTable switched = super.switchToBranch(branchName);
      if (switched == this || !(switched instanceof PrimaryKeyFileStoreTable)) {
        return switched;
      }
      GuardedPrimaryKeyFileStoreTable guarded =
          new GuardedPrimaryKeyFileStoreTable(
              switched.fileIO(),
              switched.location(),
              switched.schema(),
              switched.catalogEnvironment(),
              guard);
      if (getManifestCache() != null) {
        guarded.setManifestCache(getManifestCache());
      }
      return guarded;
    }
  }

  /**
   * {@link KeyValueFileStore} subclass that wires guarded {@link ConflictDetection}, {@link
   * CommitPreCallback}, and {@link SnapshotCommit} into {@link FileStoreCommitImpl} while
   * preserving all native Paimon 1.4.2 commit callbacks and rollback hooks (<a
   * href="https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/AbstractFileStore.java#L274-L321">AbstractFileStore
   * L274-L321</a>, <a
   * href="https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/AbstractFileStore.java#L379-L433">L379-L433</a>).
   */
  private static final class GuardedKeyValueFileStore extends KeyValueFileStore {
    private final FileIO storeFileIO;
    private final SchemaManager storeSchemaManager;
    private final TableSchema storeSchema;
    private final String storeTableName;
    private final CatalogEnvironment storeEnv;
    private final PaimonPrimaryKeyCommitGuard guard;

    private GuardedKeyValueFileStore(
        FileIO fileIO,
        SchemaManager schemaManager,
        TableSchema schema,
        boolean crossPartitionUpdate,
        CoreOptions options,
        RowType partitionType,
        RowType keyType,
        RowType valueType,
        KeyValueFieldsExtractor keyValueFieldsExtractor,
        MergeFunctionFactory<KeyValue> mfFactory,
        String tableName,
        CatalogEnvironment catalogEnvironment,
        PaimonPrimaryKeyCommitGuard guard) {
      super(
          fileIO,
          schemaManager,
          schema,
          crossPartitionUpdate,
          options,
          partitionType,
          keyType,
          valueType,
          keyValueFieldsExtractor,
          mfFactory,
          tableName,
          catalogEnvironment);
      this.storeFileIO = fileIO;
      this.storeSchemaManager = schemaManager;
      this.storeSchema = schema;
      this.storeTableName = tableName;
      this.storeEnv = catalogEnvironment;
      this.guard = guard;
    }

    @Override
    public FileStoreCommitImpl newCommit(String commitUser, FileStoreTable table) {
      SnapshotManager snapshotManager = snapshotManager();
      SnapshotCommit snapshotCommit = storeEnv.snapshotCommit(snapshotManager);
      if (snapshotCommit == null) {
        snapshotCommit =
            guard.wrap(new RenamingSnapshotCommit(snapshotManager, Lock.empty()), snapshotManager);
      }
      ConflictDetection.Factory conflictDetectFactory =
          scanner ->
              guard.conflictDetection(
                  storeTableName,
                  commitUser,
                  partitionType(),
                  pathFactory(),
                  newKeyComparator(),
                  bucketMode(),
                  options().deletionVectorsEnabled(),
                  options().dataEvolutionEnabled(),
                  options().pkClusteringOverride(),
                  newIndexFileHandler(),
                  snapshotManager,
                  scanner);
      CommitRollback rollback = null;
      TableRollback tableRollback = storeEnv.catalogTableRollback();
      if (tableRollback != null) {
        rollback = new CommitRollback(tableRollback);
      }
      return new FileStoreCommitImpl(
          snapshotCommit,
          storeFileIO,
          storeSchemaManager,
          storeTableName,
          commitUser,
          partitionType(),
          options(),
          pathFactory(),
          snapshotManager,
          manifestFileFactory(),
          manifestListFactory(),
          indexManifestFileFactory(),
          this::newScan,
          newStatsFileHandler(),
          bucketMode(),
          createGuardedPreCallbacks(table, snapshotManager),
          createNativeCommitCallbacks(commitUser, table),
          conflictDetectFactory,
          rollback);
    }

    private List<CommitPreCallback> createGuardedPreCallbacks(
        FileStoreTable table, SnapshotManager snapshotManager) {
      List<CommitPreCallback> callbacks = new ArrayList<>();
      if (options().isChainTable()) {
        callbacks.add(new ChainTableCommitPreCallback(table));
      }
      callbacks.add(guard.preCallback(snapshotManager));
      return callbacks;
    }

    private List<CommitCallback> createNativeCommitCallbacks(
        String commitUser, FileStoreTable table) {
      CoreOptions options = options();
      List<CommitCallback> callbacks = new ArrayList<>();
      if (options.partitionedTableInMetastore() && !storeSchema.partitionKeys().isEmpty()) {
        PartitionModification partitionModification = storeEnv.partitionModification();
        if (partitionModification != null) {
          callbacks.add(new AddPartitionCommitCallback(partitionModification, partitionComputer()));
        }
      }
      TagPreview tagPreview = TagPreview.create(options);
      if (options.tagToPartitionField() != null
          && tagPreview != null
          && storeSchema.partitionKeys().isEmpty()) {
        PartitionModification partitionModification = storeEnv.partitionModification();
        if (partitionModification != null) {
          callbacks.add(
              new TagPreviewCommitCallback(
                  new AddPartitionTagCallback(partitionModification, options.tagToPartitionField()),
                  tagPreview));
        }
      }
      if (options.toConfiguration().get(IcebergOptions.METADATA_ICEBERG_STORAGE)
          != IcebergOptions.StorageType.DISABLED) {
        callbacks.add(new IcebergCommitCallback(table, commitUser));
      }
      if (options.isChainTable()) {
        callbacks.add(new ChainTableOverwriteCommitCallback(table));
      }
      if (options.visibilityCallbackEnabled() && !storeSchema.primaryKeys().isEmpty()) {
        if (table.bucketMode() == BucketMode.POSTPONE_MODE || options.deletionVectorsEnabled()) {
          callbacks.add(new VisibilityWaitCallback(table));
        }
      }
      callbacks.addAll(CallbackUtils.loadCommitCallbacks(options, table));
      return callbacks;
    }
  }
}
