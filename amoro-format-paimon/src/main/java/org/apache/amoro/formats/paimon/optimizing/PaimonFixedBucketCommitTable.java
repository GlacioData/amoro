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

import org.apache.paimon.AppendOnlyFileStore;
import org.apache.paimon.CoreOptions;
import org.apache.paimon.Snapshot;
import org.apache.paimon.catalog.RenamingSnapshotCommit;
import org.apache.paimon.catalog.SnapshotCommit;
import org.apache.paimon.catalog.TableRollback;
import org.apache.paimon.iceberg.IcebergCommitCallback;
import org.apache.paimon.iceberg.IcebergOptions;
import org.apache.paimon.manifest.IndexManifestEntry;
import org.apache.paimon.manifest.ManifestEntry;
import org.apache.paimon.manifest.SimpleFileEntry;
import org.apache.paimon.metastore.AddPartitionCommitCallback;
import org.apache.paimon.metastore.AddPartitionTagCallback;
import org.apache.paimon.metastore.ChainTableCommitPreCallback;
import org.apache.paimon.metastore.ChainTableOverwriteCommitCallback;
import org.apache.paimon.metastore.TagPreviewCommitCallback;
import org.apache.paimon.operation.FileStoreCommitImpl;
import org.apache.paimon.operation.Lock;
import org.apache.paimon.operation.commit.CommitRollback;
import org.apache.paimon.operation.commit.CommitScanner;
import org.apache.paimon.operation.commit.ConflictDetection;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.table.AppendOnlyFileStoreTable;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.PartitionModification;
import org.apache.paimon.table.sink.CallbackUtils;
import org.apache.paimon.table.sink.CommitCallback;
import org.apache.paimon.table.sink.CommitPreCallback;
import org.apache.paimon.tag.TagPreview;
import org.apache.paimon.utils.SnapshotManager;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

/** Installs fixed-bucket commit checks on the native append table and store. */
final class PaimonFixedBucketCommitTable extends AppendOnlyFileStoreTable {
  private static final long serialVersionUID = 1L;

  private final PaimonFixedBucketCommitGuard guard;
  private transient AppendOnlyFileStore guardedStore;

  PaimonFixedBucketCommitTable(
      AppendOnlyFileStoreTable bound,
      AppendOnlyFileStoreTable current,
      PaimonFixedBucketCommitGuard guard) {
    super(current.fileIO(), current.location(), bound.schema(), current.catalogEnvironment());
    this.guard = guard;
    if (current.getManifestCache() != null) {
      setManifestCache(current.getManifestCache());
    }
  }

  @Override
  public AppendOnlyFileStore store() {
    // Mirror the native append store construction and retain the catalog environment itself.
    // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/table/AppendOnlyFileStoreTable.java#L71-L87
    if (guardedStore == null) {
      guardedStore = new GuardedStore(this, guard);
    }
    return guardedStore;
  }

  @Override
  public FileStoreTable copy(TableSchema schema) {
    return preserveGuard(super.copy(schema));
  }

  @Override
  public FileStoreTable switchToBranch(String branch) {
    // Let Paimon load the branch schema and copy the catalog environment with its branch
    // identifier. The new native environment supplies its own lock, CAS and SnapshotLoader.
    // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/table/AbstractFileStoreTable.java#L247-L255
    // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/table/AbstractFileStoreTable.java#L755-L778
    return preserveGuard(super.switchToBranch(branch));
  }

  private FileStoreTable preserveGuard(FileStoreTable copied) {
    if (copied == this || !(copied instanceof AppendOnlyFileStoreTable)) {
      return copied;
    }
    AppendOnlyFileStoreTable append = (AppendOnlyFileStoreTable) copied;
    return new PaimonFixedBucketCommitTable(append, append, guard);
  }

  private static final class GuardedStore extends AppendOnlyFileStore {
    private final PaimonFixedBucketCommitGuard guard;

    private GuardedStore(AppendOnlyFileStoreTable table, PaimonFixedBucketCommitGuard guard) {
      super(
          table.fileIO(),
          table.schemaManager(),
          table.schema(),
          CoreOptions.fromMap(table.schema().options()),
          table.schema().logicalPartitionType(),
          table.schema().logicalBucketKeyType(),
          table.schema().logicalRowType().notNull(),
          table.name(),
          table.catalogEnvironment());
      this.guard = guard;
    }

    @Override
    public FileStoreCommitImpl newCommit(String user, FileStoreTable table) {
      // Use Paimon's catalog-selected CAS (including its lock) and the native SnapshotManager.
      // SnapshotLoader stays untouched so native lost-reply recognition precedes the guard.
      // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/table/CatalogEnvironment.java#L125-L139
      // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/AbstractFileStore.java#L184-L192
      // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/AbstractFileStore.java#L274-L321
      SnapshotManager manager = snapshotManager();
      SnapshotCommit delegate = catalogEnvironment.snapshotCommit(manager);
      if (delegate == null) {
        delegate = new RenamingSnapshotCommit(manager, Lock.empty());
      }
      TableRollback rollback = catalogEnvironment.catalogTableRollback();
      return new FileStoreCommitImpl(
          guard.wrap(delegate, manager),
          fileIO,
          schemaManager,
          tableName,
          user,
          partitionType,
          options,
          pathFactory(),
          manager,
          manifestFileFactory(),
          manifestListFactory(),
          indexManifestFileFactory(),
          this::newScan,
          newStatsFileHandler(),
          bucketMode(),
          preCallbacks(table, manager),
          callbacks(user, table),
          scanner -> conflictDetection(user, manager, scanner),
          rollback == null ? null : new CommitRollback(rollback));
    }

    private ConflictDetection conflictDetection(
        String user, SnapshotManager manager, CommitScanner scanner) {
      return new ConflictDetection(
          tableName,
          user,
          partitionType,
          pathFactory(),
          newKeyComparator(),
          bucketMode(),
          options.deletionVectorsEnabled(),
          options.dataEvolutionEnabled(),
          options.pkClusteringOverride(),
          newIndexFileHandler(),
          manager,
          scanner) {
        @Override
        public Optional<RuntimeException> checkConflicts(
            Snapshot parent,
            List<SimpleFileEntry> baseFiles,
            List<SimpleFileEntry> deltaFiles,
            List<IndexManifestEntry> indexFiles,
            Snapshot.CommitKind kind) {
          // Runs on each COMPACT attempt before manifest construction, outside the CAS retry catch.
          // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/operation/FileStoreCommitImpl.java#L835-L884
          guard.checkAttempt(parent, manager);
          return super.checkConflicts(parent, baseFiles, deltaFiles, indexFiles, kind);
        }
      };
    }

    private List<CommitPreCallback> preCallbacks(FileStoreTable table, SnapshotManager manager) {
      List<CommitPreCallback> callbacks = new ArrayList<>();
      callbacks.add(
          new CommitPreCallback() {
            @Override
            public void call(
                List<SimpleFileEntry> baseFiles,
                List<ManifestEntry> deltaFiles,
                List<IndexManifestEntry> indexFiles,
                Snapshot candidate) {
              // A null head bypasses ConflictDetection. Reject a candidate without a parent
              // outside the CAS retry catch, before running the native chain callback.
              // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/operation/FileStoreCommitImpl.java#L1006-L1018
              guard.checkCandidate(candidate, manager.branch());
            }

            @Override
            public void close() {}
          });
      if (options.isChainTable()) {
        callbacks.add(new ChainTableCommitPreCallback(table));
      }
      return callbacks;
    }

    private List<CommitCallback> callbacks(String user, FileStoreTable table) {
      // Preserve the native append callbacks and their order. The visibility wait callback
      // applies only to primary-key tables.
      // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/AbstractFileStore.java#L379-L433
      List<CommitCallback> callbacks = new ArrayList<>();
      if (options.partitionedTableInMetastore() && !schema.partitionKeys().isEmpty()) {
        PartitionModification modification = catalogEnvironment.partitionModification();
        if (modification != null) {
          callbacks.add(new AddPartitionCommitCallback(modification, partitionComputer()));
        }
      }
      TagPreview tagPreview = TagPreview.create(options);
      if (options.tagToPartitionField() != null
          && tagPreview != null
          && schema.partitionKeys().isEmpty()) {
        PartitionModification modification = catalogEnvironment.partitionModification();
        if (modification != null) {
          callbacks.add(
              new TagPreviewCommitCallback(
                  new AddPartitionTagCallback(modification, options.tagToPartitionField()),
                  tagPreview));
        }
      }
      if (options.toConfiguration().get(IcebergOptions.METADATA_ICEBERG_STORAGE)
          != IcebergOptions.StorageType.DISABLED) {
        callbacks.add(new IcebergCommitCallback(table, user));
      }
      if (options.isChainTable()) {
        callbacks.add(new ChainTableOverwriteCommitCallback(table));
      }
      callbacks.addAll(CallbackUtils.loadCommitCallbacks(options, table));
      return callbacks;
    }
  }
}
