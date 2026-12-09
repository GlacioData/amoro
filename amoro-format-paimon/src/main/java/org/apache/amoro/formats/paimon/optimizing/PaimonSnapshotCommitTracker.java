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

import org.apache.amoro.exception.OptimizingCommitException;
import org.apache.amoro.formats.paimon.controlplane.PaimonCommitPublicationProbe;
import org.apache.amoro.optimizing.TableOptimizingCommitter.CommitMode;
import org.apache.commons.lang3.reflect.FieldUtils;
import org.apache.paimon.Snapshot;
import org.apache.paimon.catalog.SnapshotCommit;
import org.apache.paimon.partition.PartitionStatistics;
import org.apache.paimon.table.AppendOnlyFileStoreTable;
import org.apache.paimon.table.CatalogEnvironment;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.PrimaryKeyFileStoreTable;
import org.apache.paimon.utils.SnapshotManager;

import java.io.IOException;
import java.lang.reflect.Field;
import java.util.List;

/** Tracks one NORMAL commit identity across Paimon retries and the idempotent fallback. */
public final class PaimonSnapshotCommitTracker {
  private final FileStoreTable table;
  private final String commitUser;
  private final long commitIdentifier;

  private int snapshotCommitAttempts;
  private long firstCandidate = Long.MAX_VALUE;
  private boolean published;
  private boolean uncertain;

  private PaimonSnapshotCommitTracker(FileStoreTable table, String commitUser, long identifier) {
    this.commitUser = commitUser;
    this.commitIdentifier = identifier;
    // Native table construction and store.newCommit use the supplied catalog environment.
    // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/table/AbstractFileStoreTable.java#L104-L118
    // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/AbstractFileStore.java#L274-L280
    CatalogEnvironment environment =
        new PaimonCommitEnvironment(
            table.catalogEnvironment(), (delegate, manager) -> wrap(delegate));
    this.table =
        table.getClass() == AppendOnlyFileStoreTable.class
            ? new AppendOnlyFileStoreTable(
                table.fileIO(), table.location(), table.schema(), environment)
            : new PrimaryKeyFileStoreTable(
                table.fileIO(), table.location(), table.schema(), environment);
    copyCaches(table, this.table);
  }

  public static PaimonSnapshotCommitTracker forTable(
      FileStoreTable table, String commitUser, long identifier) {
    if ((table.getClass() != AppendOnlyFileStoreTable.class
            && table.getClass() != PrimaryKeyFileStoreTable.class)
        || table.fileIO() == null
        || table.location() == null
        || table.schema() == null) {
      return null;
    }
    return new PaimonSnapshotCommitTracker(table, commitUser, identifier);
  }

  public FileStoreTable table() {
    return table;
  }

  private SnapshotCommit wrap(SnapshotCommit delegate) {
    return new SnapshotCommit() {
      @Override
      public boolean commit(Snapshot candidate, String branch, List<PartitionStatistics> statistics)
          throws Exception {
        snapshotCommitAttempts++;
        firstCandidate = Math.min(firstCandidate, candidate.id());
        boolean previousUncertainty = uncertain;
        uncertain = true;
        boolean committed;
        try {
          committed = delegate.commit(candidate, branch, statistics);
        } catch (Exception failure) {
          if (PaimonCommitFailure.isPreWriteLockFailure(failure)) {
            uncertain = !published && previousUncertainty;
          }
          throw failure;
        }
        // Paimon treats a false return as a clean CAS miss and may retry from a newer parent.
        // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/operation/FileStoreCommitImpl.java#L1009-L1048
        published |= committed && matchesCompact(candidate);
        uncertain = !published && (committed || previousUncertainty);
        return committed;
      }

      @Override
      public void close() throws Exception {
        delegate.close();
      }
    };
  }

  /** Returns only when the identity was published, otherwise throws with both attempt failures. */
  public static void finishFailedFallback(
      PaimonSnapshotCommitTracker tracker, String message, Exception direct, Exception fallback)
      throws OptimizingCommitException {
    boolean definitelyNotPublished = false;
    Exception inspectionFailure = null;
    if (tracker == null) {
      definitelyNotPublished =
          !PaimonCommitFailure.hasAmbiguousCause(direct)
              && !PaimonCommitFailure.hasAmbiguousCause(fallback);
    } else {
      try {
        Publication publication = tracker.inspectPublication();
        if (publication == Publication.PUBLISHED) {
          return;
        }
        definitelyNotPublished = publication == Publication.ABSENT && !tracker.uncertain;
      } catch (Exception failure) {
        inspectionFailure = failure;
      }
    }
    OptimizingCommitException failure =
        PaimonCommitFailure.classify(CommitMode.NORMAL, message, fallback, definitelyNotPublished);
    failure.addSuppressed(direct);
    if (inspectionFailure != null) {
      failure.addSuppressed(inspectionFailure);
    }
    throw failure;
  }

  private Publication inspectPublication() throws IOException {
    if (published) {
      return Publication.PUBLISHED;
    }
    if (snapshotCommitAttempts == 0) {
      return Publication.ABSENT;
    }
    SnapshotManager manager = table.snapshotManager();
    Snapshot latest = manager.latestSnapshot();
    if (latest == null) {
      return Publication.UNKNOWN;
    }
    // Follow Paimon's exact identity check. Bound the read and bypass path-keyed cache entries
    // for historical IDs that may have been reused after rollback.
    // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/operation/FileStoreCommitImpl.java#L784-L804
    // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/utils/SnapshotManager.java#L124-L146
    int remaining = PaimonCommitPublicationProbe.DEFAULT_MAX_SNAPSHOT_PROBES;
    for (long id = latest.id(); id >= firstCandidate; id--) {
      if (remaining-- == 0) {
        return Publication.UNKNOWN;
      }
      Snapshot candidate =
          id == latest.id()
              ? latest
              : SnapshotManager.tryFromPath(manager.fileIO(), manager.snapshotPath(id));
      // A snapshot file that decodes to JSON null leaves a gap in publication history.
      // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/utils/SnapshotManager.java#L760-L775
      // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-api/src/main/java/org/apache/paimon/utils/JsonSerdeUtil.java#L137-L143
      if (candidate == null) {
        return Publication.UNKNOWN;
      }
      if (matchesCompact(candidate)) {
        return Publication.PUBLISHED;
      }
    }
    return Publication.ABSENT;
  }

  private boolean matchesCompact(Snapshot snapshot) {
    return snapshot != null
        && snapshot.commitKind() == Snapshot.CommitKind.COMPACT
        && commitIdentifier == snapshot.commitIdentifier()
        && commitUser.equals(snapshot.commitUser());
  }

  private static void copyCaches(FileStoreTable source, FileStoreTable target) {
    if (source.getManifestCache() != null) {
      target.setManifestCache(source.getManifestCache());
    }
    target.setSnapshotCache(readCache(CacheFields.SNAPSHOT, source));
    target.setStatsCache(readCache(CacheFields.STATS, source));
    target.setDVMetaCache(readCache(CacheFields.DV, source));
  }

  @SuppressWarnings("unchecked")
  private static <T> T readCache(Field field, FileStoreTable table) {
    try {
      return (T) field.get(table);
    } catch (IllegalAccessException e) {
      throw new IllegalStateException("Cannot share Paimon cache " + field.getName(), e);
    }
  }

  private static final class CacheFields {
    // Paimon exposes setters but no public getters for these three caches. Its native copy
    // shares snapshot and stats caches, but does not transfer DV metadata or change environments.
    // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/table/AbstractFileStoreTable.java#L99-L102
    // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/table/AbstractFileStoreTable.java#L125-L151
    // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/table/AbstractFileStoreTable.java#L395-L413
    private static final Field SNAPSHOT = cacheField("snapshotCache");
    private static final Field STATS = cacheField("statsCache");
    private static final Field DV = cacheField("dvmetaCache");

    private static Field cacheField(String name) {
      Field field = FieldUtils.getField(AppendOnlyFileStoreTable.class, name, true);
      if (field == null) {
        throw new IllegalStateException("Missing Paimon cache " + name);
      }
      return field;
    }
  }

  private enum Publication {
    PUBLISHED,
    ABSENT,
    UNKNOWN
  }
}
