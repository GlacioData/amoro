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

import org.apache.amoro.formats.paimon.optimizing.PaimonCommitEnvironment;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.catalog.SnapshotCommit;
import org.apache.paimon.table.CatalogEnvironment;
import org.apache.paimon.utils.SnapshotLoader;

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
final class PaimonPrimaryKeyCommitEnvironment extends PaimonCommitEnvironment {
  private static final long serialVersionUID = 1L;
  private final PaimonPrimaryKeyCommitGuard guard;

  PaimonPrimaryKeyCommitEnvironment(
      CatalogEnvironment delegate, PaimonPrimaryKeyCommitGuard guard) {
    super(delegate, guard::wrap);
    this.guard = guard;
  }

  @Override
  protected CatalogEnvironment withDelegate(CatalogEnvironment copied) {
    return copied instanceof PaimonPrimaryKeyCommitEnvironment
        ? copied
        : new PaimonPrimaryKeyCommitEnvironment(copied, guard);
  }
}
