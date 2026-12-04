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

import org.apache.paimon.CoreOptions;
import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.catalog.CatalogLoader;
import org.apache.paimon.catalog.CatalogLockContext;
import org.apache.paimon.catalog.CatalogLockFactory;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.catalog.RenamingSnapshotCommit;
import org.apache.paimon.catalog.SnapshotCommit;
import org.apache.paimon.catalog.TableRollback;
import org.apache.paimon.operation.Lock;
import org.apache.paimon.table.CatalogEnvironment;
import org.apache.paimon.table.PartitionMarkDone;
import org.apache.paimon.table.PartitionModification;
import org.apache.paimon.table.SchemaModification;
import org.apache.paimon.table.source.TableQueryAuth;
import org.apache.paimon.utils.SnapshotLoader;
import org.apache.paimon.utils.SnapshotManager;

import java.util.function.LongConsumer;

/**
 * Preserves catalog locks, branch copying, and snapshot loading while installing the final parent
 * snapshot defense on {@link SnapshotCommit}.
 *
 * <p>Pinned to Apache Paimon 1.4.2 ({@code ac223f47d916f4c8e9c07fd1745db448e4e7d0d8}):
 *
 * <ul>
 *   <li>{@code FileStoreCommitImpl.tryCommit} loads {@code snapshotManager.latestSnapshot()} (<a
 *       href="https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/operation/FileStoreCommitImpl.java#L699-L701">L699-L701</a>)
 *       <i>before</i> {@code tryCommitOnce} checks {@code CommitFailRetryResult} for an already
 *       published {@code (commitUser, identifier, commitKind)} snapshot (<a
 *       href="https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/operation/FileStoreCommitImpl.java#L784-L804">L784-L804</a>).
 *       Therefore {@link #snapshotLoader()} must delegate unaltered without read-set validation;
 *       validating inside {@link SnapshotLoader#load()} would misclassify our own published {@code
 *       COMPACT} snapshot as a missing read-set conflict after a lost commit reply, and must keep
 *       native {@link SnapshotLoader#copyWithBranch(String)} and {@link
 *       UnsupportedOperationException} filesystem fallback intact (<a
 *       href="https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/utils/SnapshotManager.java#L89-L95">SnapshotManager
 *       L89-L95</a>, <a
 *       href="https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/utils/SnapshotManager.java#L167-L203">L167-L203</a>).
 *   <li>{@link #copy(Identifier)} re-wraps the copied environment so branch-switched tables (<a
 *       href="https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/table/AbstractFileStoreTable.java#L247-L255">AbstractFileStoreTable
 *       L247-L255</a>, <a
 *       href="https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/table/CatalogEnvironment.java#L199-L209">CatalogEnvironment
 *       L199-L209</a>) retain {@link PaimonPrimaryKeyCommitGuard} protection.
 * </ul>
 */
final class PaimonPrimaryKeyCommitEnvironment extends CatalogEnvironment {
  private static final long serialVersionUID = 1L;
  private final CatalogEnvironment delegate;
  private final PaimonPrimaryKeyCommitGuard guard;

  PaimonPrimaryKeyCommitEnvironment(
      CatalogEnvironment delegate, PaimonPrimaryKeyCommitGuard guard) {
    super(null, null, null, null, null, null, false, false);
    this.delegate = delegate == null ? CatalogEnvironment.empty() : delegate;
    this.guard = guard;
  }

  @Override
  public SnapshotCommit snapshotCommit(SnapshotManager manager) {
    SnapshotCommit commit = delegate.snapshotCommit(manager);
    // Match AbstractFileStore.newCommit's RenamingSnapshotCommit fallback while preserving
    // configured catalog locks:
    // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/table/CatalogEnvironment.java#L125-L139
    // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/AbstractFileStore.java#L277-L280
    return guard.wrap(
        commit == null ? new RenamingSnapshotCommit(manager, Lock.empty()) : commit, manager);
  }

  @Override
  public CatalogEnvironment copy(Identifier identifier) {
    CatalogEnvironment copied = delegate.copy(identifier);
    return copied instanceof PaimonPrimaryKeyCommitEnvironment
        ? copied
        : new PaimonPrimaryKeyCommitEnvironment(copied, guard);
  }

  @Override
  public Identifier identifier() {
    return delegate.identifier();
  }

  @Override
  public String uuid() {
    return delegate.uuid();
  }

  @Override
  public PartitionModification partitionModification() {
    return delegate.partitionModification();
  }

  @Override
  public PartitionMarkDone partitionMarkDone() {
    return delegate.partitionMarkDone();
  }

  @Override
  public boolean supportsVersionManagement() {
    return delegate.supportsVersionManagement();
  }

  @Override
  public SchemaModification schemaModification() {
    return delegate.schemaModification();
  }

  @Override
  public TableRollback catalogTableRollback() {
    return delegate.catalogTableRollback();
  }

  @Override
  public LongConsumer catalogSchemaRollback() {
    return delegate.catalogSchemaRollback();
  }

  @Override
  public SnapshotLoader snapshotLoader() {
    return delegate.snapshotLoader();
  }

  @Override
  public CatalogLockFactory lockFactory() {
    return delegate.lockFactory();
  }

  @Override
  public CatalogLockContext lockContext() {
    return delegate.lockContext();
  }

  @Override
  public CatalogLoader catalogLoader() {
    return delegate.catalogLoader();
  }

  @Override
  public CatalogContext catalogContext() {
    return delegate.catalogContext();
  }

  @Override
  public TableQueryAuth tableQueryAuth(CoreOptions options) {
    return delegate.tableQueryAuth(options);
  }
}
