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

package org.apache.amoro.formats.paimon.optimizing;

import static org.apache.paimon.deletionvectors.DeletionVectorsIndexFile.DELETION_VECTORS_INDEX;

import org.apache.amoro.formats.paimon.PaimonTable;
import org.apache.amoro.formats.paimon.optimizing.plan.PaimonAppendUnitKey;
import org.apache.paimon.CoreOptions;
import org.apache.paimon.Snapshot;
import org.apache.paimon.catalog.SnapshotCommit;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.fs.Path;
import org.apache.paimon.io.CompactIncrement;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.io.DataFilePathFactory;
import org.apache.paimon.manifest.FileEntry;
import org.apache.paimon.manifest.FileKind;
import org.apache.paimon.manifest.ManifestEntry;
import org.apache.paimon.partition.PartitionStatistics;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.table.AppendOnlyFileStoreTable;
import org.apache.paimon.table.sink.CommitMessage;
import org.apache.paimon.table.sink.CommitMessageImpl;
import org.apache.paimon.table.source.ScanMode;
import org.apache.paimon.utils.FileStorePathFactory;
import org.apache.paimon.utils.SnapshotManager;

import javax.annotation.Nullable;

import java.io.FileNotFoundException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

/**
 * Guards fixed-bucket append rewrites against schema changes and parent snapshot conflicts.
 *
 * <p>External Spark/Flink ALTER TABLE persists schema-N separately from SnapshotCommit CAS.
 * Operators using deletion-vectors.modifiable=true must pause Amoro optimizing and drain in-flight
 * tasks before toggling deletion vectors.
 *
 * @see <a
 *     href="https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/schema/SchemaManager.java#L1082-L1088">Paimon
 *     schema publication</a>
 */
public final class PaimonFixedBucketCommitGuard {
  private final AppendOnlyFileStoreTable table;
  private final AppendOnlyFileStoreTable current;
  private final long sourceSnapshot;
  private final String branch;
  private final String user;
  private final long identifier;
  private final Map<BinaryRow, Set<Integer>> units = new HashMap<>();
  private final Map<FileEntry.Identifier, ManifestEntry> before = new HashMap<>();
  private final Map<FileEntry.Identifier, ManifestEntry> after = new HashMap<>();
  private final Set<Path> outputPaths = new HashSet<>();

  private long firstUncertainSnapshot;
  private boolean uncertain;
  private boolean published;
  private RuntimeException rejected;

  private PaimonFixedBucketCommitGuard(
      AppendOnlyFileStoreTable bound,
      AppendOnlyFileStoreTable current,
      long sourceSnapshot,
      String user,
      long identifier) {
    this.table = bound;
    this.current = current;
    this.sourceSnapshot = sourceSnapshot;
    this.branch = current.snapshotManager().branch();
    this.user = user;
    this.identifier = identifier;
  }

  @Nullable
  public static PaimonFixedBucketCommitGuard validate(
      AppendOnlyFileStoreTable current,
      Collection<PaimonCompactionTask> tasks,
      List<CommitMessage> messages,
      String user,
      long identifier) {
    boolean fixed = tasks.stream().anyMatch(t -> isFixed(t.getInput()));
    if (!fixed) {
      return null;
    }
    require(tasks.size() == messages.size(), "Fixed task/message count mismatch");
    PaimonFixedBucketCommitGuard guard = null;
    AliasPathFactories validationPaths = null;
    Iterator<CommitMessage> outputs = messages.iterator();
    Map<PaimonTable, PaimonFixedBucketTask.Binding> bindings = new IdentityHashMap<>();
    for (PaimonCompactionTask task : tasks) {
      PaimonCompactionInput input = task.getInput();
      require(isFixed(input), "Mixed fixed/unaware commit tasks");
      require(
          user.equals(input.getCommitUser()) && identifier == input.getCommitIdentifier(),
          "Fixed task commit identity mismatch");
      PaimonFixedBucketTask payload =
          new PaimonFixedBucketTaskSerializer()
              .deserialize(input.getSerializerVersion(), input.getTaskBytes());
      payload.validateBinding(
          bindings.computeIfAbsent(input.getTable(), PaimonFixedBucketTask::binding));
      require(payload.snapshotId() == input.getTargetSnapshotId(), "Fixed snapshot mismatch");
      require(payload.tablePath().equals(current.location().toString()), "Fixed table mismatch");
      AppendOnlyFileStoreTable bound = (AppendOnlyFileStoreTable) input.getTable().originalTable();
      require(
          bound.snapshotManager().branch().equals(current.snapshotManager().branch()),
          "Fixed task belongs to another branch");
      if (guard == null) {
        // Keep the bound schema for layout and message interpretation. The commit guard reads
        // persisted options independently because copyWithLatestSchema retains bound options.
        // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/table/AbstractFileStoreTable.java#L382-L393
        guard =
            new PaimonFixedBucketCommitGuard(
                bound, current, payload.snapshotId(), user, identifier);
        validationPaths = new AliasPathFactories(guard.table);
      } else {
        require(
            guard.sourceSnapshot == payload.snapshotId()
                && guard.table.schema().equals(bound.schema()),
            "Fixed tasks must share one snapshot and bound schema/options");
      }
      CommitMessage output = outputs.next();
      require(output instanceof CommitMessageImpl, "Unsupported fixed commit message");
      CommitMessageImpl message = (CommitMessageImpl) output;
      CompactIncrement compact = message.compactIncrement();
      require(
          payload.partition().equals(message.partition())
              && payload.bucket() == message.bucket()
              && Integer.valueOf(payload.totalBuckets()).equals(message.totalBuckets())
              && payload.files().equals(compact.compactBefore()),
          "Fixed output partition/bucket/totalBuckets/compactBefore mismatch");
      require(
          message.newFilesIncrement().isEmpty()
              && compact.changelogFiles().isEmpty()
              && compact.newIndexFiles().isEmpty()
              && compact.deletedIndexFiles().isEmpty()
              && !compact.compactAfter().isEmpty(),
          "Fixed output must contain only an ordinary nonempty rewrite");
      PaimonFixedBucketOutputValidator.validate(
          bound, payload, task.getOutput(), message, validationPaths);
      guard
          .units
          .computeIfAbsent(message.partition(), ignored -> new HashSet<>())
          .add(message.bucket());
      guard.addFiles(message, FileKind.DELETE, compact.compactBefore(), guard.before);
      guard.addFiles(message, FileKind.ADD, compact.compactAfter(), guard.after);
      DataFilePathFactory paths = validationPaths.forBucket(message.partition(), message.bucket());
      for (DataFileMeta file : compact.compactAfter()) {
        for (Path path : file.collectFiles(paths)) {
          require(guard.outputPaths.add(path), "Duplicate fixed output data/index path");
        }
      }
    }
    require(
        java.util.Collections.disjoint(guard.before.keySet(), guard.after.keySet()),
        "Fixed rewrite cannot reuse input files as output");
    return guard;
  }

  private static boolean isFixed(PaimonCompactionInput input) {
    return input != null && input.getSerializerVersion() == PaimonFixedBucketTaskSerializer.VERSION;
  }

  private void addFiles(
      CommitMessage message,
      FileKind kind,
      List<DataFileMeta> files,
      Map<FileEntry.Identifier, ManifestEntry> destination) {
    for (DataFileMeta file : files) {
      // Defense-in-depth at commit boundary: verify every compactBefore/compactAfter file obeys
      // the shared fixed-bucket append file contract before native manifest publication.
      // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/io/DataFileMeta.java#L96-L132
      // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/operation/BaseAppendFileStoreWrite.java#L187-L223
      Optional<String> fileIssue = PaimonFixedBucketTask.validateFileMetadata(file);
      require(
          !fileIssue.isPresent(), "Invalid fixed commit file metadata: " + fileIssue.orElse(""));
      ManifestEntry entry =
          ManifestEntry.create(
              kind, message.partition(), message.bucket(), message.totalBuckets(), file);
      require(destination.put(entry.identifier(), entry) == null, "Duplicate fixed file owner");
    }
  }

  public AppendOnlyFileStoreTable commitTable() {
    return new PaimonFixedBucketCommitTable(
        PaimonCommitOptions.appendCommitTable(table), current, this);
  }

  public void validateUncommitted() {
    SnapshotManager manager = current.snapshotManager();
    Snapshot parent = manager.latestSnapshot();
    checkAttempt(parent, manager);
    // Retain the source snapshot alias check even if the aliased file was removed concurrently.
    if (parent.id() != sourceSnapshot) {
      checkFiles(manager.snapshot(sourceSnapshot), false);
    }
  }

  void checkAttempt(@Nullable Snapshot parent, SnapshotManager manager) {
    checkUncertainPublication();
    try {
      checkParentIdentity(parent, manager);
      checkLatestSchema();
      checkParentFiles(parent);
    } catch (RuntimeException conflict) {
      rejected = conflict;
      throw conflict;
    }
  }

  @Nullable
  public RuntimeException terminalRejection() {
    return rejected;
  }

  private void checkParentIdentity(@Nullable Snapshot parent, SnapshotManager manager) {
    if (rejected != null) {
      throw rejected;
    }
    require(manager.branch().equals(branch), "Fixed commit branch changed");
    require(parent != null && parent.id() >= sourceSnapshot, "Missing fixed parent snapshot");
    require(manager.snapshotExists(sourceSnapshot), "Fixed source snapshot expired");
  }

  private void checkLatestSchema() {
    // DDL may publish a newer schema without advancing the data snapshot.
    // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/schema/SchemaManager.java#L135-L143
    // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/schema/SchemaManager.java#L252-L280
    TableSchema latest =
        current
            .schemaManager()
            .latest()
            .orElseThrow(() -> new IllegalArgumentException("Missing fixed table schema"));
    require(latest.primaryKeys().isEmpty(), "FIXED_APPEND_REQUIRED");
    AppendOnlyFileStoreTable live =
        new AppendOnlyFileStoreTable(
            current.fileIO(), current.location(), latest, current.catalogEnvironment());
    Optional<String> rejection = PaimonAppendCapabilities.fixedBucketRejection(live);
    require(!rejection.isPresent(), rejection.orElse(""));
    CoreOptions options = live.coreOptions();
    // Reject incremental clustering even for a schema with incompatible ordered/DV flags.
    // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/schema/SchemaValidation.java#L753-L769
    // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-api/src/main/java/org/apache/paimon/CoreOptions.java#L3642-L3658
    require(!options.clusteringIncrementalEnabled(), "FIXED_APPEND_CLUSTERING_UNSUPPORTED");
    require(
        options.bucket() == table.coreOptions().bucket()
            && options.bucketFunctionType() == table.coreOptions().bucketFunctionType()
            && latest.bucketKeys().equals(table.schema().bucketKeys()),
        "Fixed bucket layout changed");
  }

  private void checkParentFiles(Snapshot parent) {
    // The index manifest holds the active indexes even when the latest schema has DV disabled.
    // Spark bucketed DELETE can publish them without removing any data manifest entries.
    // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/manifest/IndexManifestFileHandler.java#L58-L82
    // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/index/IndexFileHandler.java#L113-L124
    // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-spark/paimon-spark-common/src/main/scala/org/apache/paimon/spark/commands/PaimonSparkWriter.scala#L352-L401
    // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/operation/commit/ConflictDetection.java#L150-L178
    require(
        table
            .store()
            .newIndexFileHandler()
            .scan(
                parent,
                entry ->
                    DELETION_VECTORS_INDEX.equals(entry.indexFile().indexType())
                        && containsUnit(entry.partition(), entry.bucket()))
            .isEmpty(),
        "Active deletion vectors in fixed rewrite bucket");
    checkFiles(parent, true);
  }

  private boolean containsUnit(BinaryRow partition, int bucket) {
    Set<Integer> selected = units.get(partition);
    return selected != null && selected.contains(bucket);
  }

  private void checkFiles(Snapshot snapshot, boolean checkInputs) {
    AliasPathFactories factories = new AliasPathFactories(table);
    Map<FileEntry.Identifier, ManifestEntry> remaining = checkInputs ? new HashMap<>(before) : null;
    // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/manifest/FileEntry.java#L79-L138
    // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/io/DataFileMeta.java#L332-L336
    // Compare all physical paths: altered metadata must not disguise retained data or indexes
    // as fresh outputs. Only task-sized path sets are retained while scanning affected units.
    Iterator<ManifestEntry> active =
        table
            .store()
            .newScan()
            .withSnapshot(snapshot)
            .withPartitionFilter(new ArrayList<>(units.keySet()))
            // Source:
            // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/operation/FileStoreScan.java#L66-L70
            // Preserve exact partition/bucket pairs, not their Cartesian product. Do not filter
            // totalBuckets here: aliases from an older bucket layout must remain detectable.
            .withKind(ScanMode.ALL)
            .withTotalAwareBucketFilter(
                (partition, bucket, total) -> containsUnit(partition, bucket))
            .readFileIterator();
    while (active.hasNext()) {
      ManifestEntry file = active.next();
      if (remaining != null) {
        ManifestEntry expected = remaining.remove(file.identifier());
        require(
            expected == null || expected.totalBuckets() == file.totalBuckets(),
            "Fixed input totalBuckets changed");
      }
      DataFilePathFactory paths = factories.forBucket(file.partition(), file.bucket());
      for (Path path : file.file().collectFiles(paths)) {
        require(!outputPaths.contains(path), "Fixed rewrite output reuses active data/index path");
      }
    }
    // ALL merges manifest ADD/DELETE entries to give the active files of the pinned snapshot.
    // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/operation/AbstractFileStoreScan.java#L390-L405
    require(remaining == null || remaining.isEmpty(), "Fixed input files are no longer active");
  }

  static final class AliasPathFactories {
    private final AppendOnlyFileStoreTable table;
    private final Map<PaimonAppendUnitKey, DataFilePathFactory> buckets = new HashMap<>();
    private FileStorePathFactory tablePaths;

    AliasPathFactories(AppendOnlyFileStoreTable table) {
      this.table = table;
    }

    FileStorePathFactory tablePaths() {
      if (tablePaths == null) {
        // Source:
        // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/AbstractFileStore.java#L126-L147
        // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/utils/FileStorePathFactory.java#L108
        // Reuse one factory per single-threaded validation pass instead of allocating per task;
        // FileStorePathFactory.getPartitionString (#L251) is not thread-safe.
        tablePaths = table.store().pathFactory();
      }
      return tablePaths;
    }

    DataFilePathFactory forBucket(BinaryRow partition, int bucket) {
      DataFilePathFactory paths = buckets.get(PaimonAppendUnitKey.lookupView(partition, bucket));
      if (paths == null) {
        PaimonAppendUnitKey key = new PaimonAppendUnitKey(partition, bucket);
        paths = tablePaths().createDataFilePathFactory(key.partition(), bucket);
        buckets.put(key, paths);
      }
      return paths;
    }
  }

  SnapshotCommit wrap(SnapshotCommit delegate, SnapshotManager manager) {
    return new SnapshotCommit() {
      @Override
      public boolean commit(Snapshot candidate, String branch, List<PartitionStatistics> statistics)
          throws Exception {
        // The candidate ID is parent + 1. CAS failure causes Paimon to load a new parent.
        // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/operation/FileStoreCommitImpl.java#L784-L810
        // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/operation/FileStoreCommitImpl.java#L1009-L1032
        checkCandidate(candidate, branch);
        try {
          Snapshot parent = manager.snapshot(candidate.id() - 1);
          checkParentIdentity(parent, manager);
          checkParentFiles(parent);
          // Read the live schema last to minimize the interval before the native CAS.
          checkLatestSchema();
        } catch (RuntimeException conflict) {
          // Paimon catches SnapshotCommit exceptions. Re-throw on the next pre-manifest check
          // outside the retry catch even if the capability is changed back in the meantime.
          rejected = conflict;
          throw conflict;
        }
        boolean previousUncertainty = uncertain;
        uncertain = true;
        if (firstUncertainSnapshot == 0) {
          firstUncertainSnapshot = candidate.id();
        }
        boolean committed;
        try {
          committed = delegate.commit(candidate, branch, statistics);
        } catch (Exception failure) {
          if (PaimonCommitFailure.isPreWriteLockFailure(failure)) {
            restoreUncertainty(previousUncertainty);
          }
          throw failure;
        }
        published |= committed;
        restoreUncertainty(previousUncertainty);
        return committed;
      }

      @Override
      public void close() throws Exception {
        delegate.close();
      }
    };
  }

  public boolean publicationUncertain() {
    return uncertain;
  }

  private void restoreUncertainty(boolean previousUncertainty) {
    uncertain = !published && previousUncertainty;
    if (!uncertain) {
      firstUncertainSnapshot = 0;
    }
  }

  void checkCandidate(Snapshot candidate, String commitBranch) {
    // An empty head skips ConflictDetection, including its uncertain-publication check.
    // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/operation/FileStoreCommitImpl.java#L832-L835
    checkUncertainPublication();
    if (rejected != null) {
      throw rejected;
    }
    try {
      require(candidate.id() != Snapshot.FIRST_SNAPSHOT_ID, "Missing fixed parent snapshot");
      require(
          user.equals(candidate.commitUser())
              && identifier == candidate.commitIdentifier()
              && candidate.commitKind() == Snapshot.CommitKind.COMPACT
              && branch.equals(commitBranch),
          "Unexpected fixed COMPACT identity or branch");
    } catch (RuntimeException conflict) {
      rejected = conflict;
      throw conflict;
    }
  }

  public void verifyPublication() {
    // Native retry can return success after matching only user, identifier and kind. Require
    // exact DELTA evidence if our CAS did not return success.
    // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/operation/FileStoreCommitImpl.java#L784-L804
    require(isPublished(), "Fixed COMPACT publication has no matching delta evidence");
  }

  public boolean isPublished() {
    if (published) {
      return true;
    }
    SnapshotManager manager = current.snapshotManager();
    Snapshot snapshot;
    if (firstUncertainSnapshot != 0) {
      snapshot = findUncertainPublication(manager);
    } else {
      // Follow Paimon's user lookup for persisted replays. Amoro assigns a unique user per plan.
      // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/operation/FileStoreCommitImpl.java#L246-L284
      snapshot = manager.latestSnapshotOfUser(user).orElse(null);
    }
    if (snapshot == null) {
      return false;
    }
    require(
        snapshot.id() > sourceSnapshot
            && snapshot.commitIdentifier() == identifier
            && snapshot.commitKind() == Snapshot.CommitKind.COMPACT,
        "Fixed commit identity was reused");
    Map<FileEntry.Identifier, ManifestEntry> remainingBefore = new HashMap<>(before);
    Map<FileEntry.Identifier, ManifestEntry> remainingAfter = new HashMap<>(after);
    // DELTA exposes the exact DELETE and ADD entries written from the original commit message.
    // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/operation/commit/ManifestEntryChanges.java#L96-L103
    // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/manifest/PojoManifestEntry.java#L153-L164
    // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/operation/ManifestsReader.java#L138-L149
    // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/operation/AbstractFileStoreScan.java#L390-L405
    Iterator<ManifestEntry> entries =
        table.store().newScan().withSnapshot(snapshot).withKind(ScanMode.DELTA).readFileIterator();
    while (entries.hasNext()) {
      ManifestEntry entry = entries.next();
      Map<FileEntry.Identifier, ManifestEntry> expected =
          entry.kind() == FileKind.DELETE ? remainingBefore : remainingAfter;
      require(
          entry.equals(expected.remove(entry.identifier())),
          "Fixed committed delta differs from replay input/output");
    }
    require(
        remainingBefore.isEmpty() && remainingAfter.isEmpty(),
        "Fixed committed delta does not cover replay input/output");
    published = true;
    restoreUncertainty(false);
    return true;
  }

  private void checkUncertainPublication() {
    if (firstUncertainSnapshot != 0 && isPublished()) {
      throw new AlreadyPublished();
    }
  }

  @Nullable
  private Snapshot findUncertainPublication(SnapshotManager manager) {
    // Search the IDs this commit could have published, as Paimon does after a CAS failure.
    // A missing snapshot in that range leaves publication unresolved.
    // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/operation/FileStoreCommitImpl.java#L784-L804
    // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/utils/SnapshotManager.java#L136-L146
    Snapshot head = manager.latestSnapshot();
    if (head == null) {
      throw new IllegalStateException("Missing head after uncertain fixed COMPACT publication");
    }
    for (long id = head.id(); id >= firstUncertainSnapshot; id--) {
      Snapshot snapshot;
      try {
        snapshot = id == head.id() ? head : manager.tryGetSnapshot(id);
      } catch (FileNotFoundException missing) {
        throw new IllegalStateException(
            "Missing snapshot after uncertain fixed COMPACT publication", missing);
      }
      if (user.equals(snapshot.commitUser())) {
        return snapshot;
      }
    }
    return null;
  }

  private static final class AlreadyPublished extends IllegalStateException {}

  private static void require(boolean condition, String message) {
    if (!condition) {
      throw new IllegalArgumentException(message);
    }
  }
}
