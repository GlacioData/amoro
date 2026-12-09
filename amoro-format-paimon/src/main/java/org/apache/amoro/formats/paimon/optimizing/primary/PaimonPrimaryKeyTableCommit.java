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

import org.apache.amoro.exception.OptimizingCommitException;
import org.apache.amoro.exception.OptimizingCommitSkippedException;
import org.apache.amoro.formats.paimon.PaimonTable;
import org.apache.amoro.formats.paimon.controlplane.PaimonCommitPublicationProbe;
import org.apache.amoro.formats.paimon.optimizing.PaimonCommitFailure;
import org.apache.amoro.formats.paimon.optimizing.PaimonCommitOptions;
import org.apache.amoro.formats.paimon.optimizing.PaimonSnapshotCommitTracker;
import org.apache.amoro.optimizing.OptimizingType;
import org.apache.amoro.optimizing.TableOptimizingCommitter;
import org.apache.amoro.optimizing.TableOptimizingCommitter.CommitMode;
import org.apache.commons.lang3.exception.ExceptionUtils;
import org.apache.paimon.Snapshot;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.sink.CommitMessage;
import org.apache.paimon.table.sink.CommitMessageSerializer;
import org.apache.paimon.table.sink.StreamTableCommit;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.FileNotFoundException;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Optional;

/**
 * AMS-side committer for Paimon primary-key table compaction.
 *
 * <p>A normal first attempt uses {@link StreamTableCommit#commit(long, List)}. Recovery replay and
 * the single fallback after an ambiguous normal failure use {@link
 * StreamTableCommit#filterAndCommit} with the same persisted {@code (commitUser,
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
 */
public class PaimonPrimaryKeyTableCommit implements TableOptimizingCommitter {

  private static final Logger LOG = LoggerFactory.getLogger(PaimonPrimaryKeyTableCommit.class);

  static final int MAX_IDENTITY_SNAPSHOT_PROBES = 256;

  private final Logger timingLogger;
  private final PaimonTable paimonTable;
  private final FileStoreTable table;
  private final Collection<PaimonPrimaryKeyCompactionTask> successTasks;
  private PaimonPrimaryKeyCommitGuard lastGuard;

  public PaimonPrimaryKeyTableCommit(
      FileStoreTable table, Collection<PaimonPrimaryKeyCompactionTask> successTasks) {
    this(null, table, successTasks);
  }

  public PaimonPrimaryKeyTableCommit(
      PaimonTable paimonTable,
      FileStoreTable table,
      Collection<PaimonPrimaryKeyCompactionTask> successTasks) {
    this(paimonTable, table, successTasks, LOG);
  }

  PaimonPrimaryKeyTableCommit(
      PaimonTable paimonTable,
      FileStoreTable table,
      Collection<PaimonPrimaryKeyCompactionTask> successTasks,
      Logger timingLogger) {
    this.timingLogger = timingLogger;
    this.paimonTable = paimonTable;
    // This copy only publishes prepared messages. Keep compaction enabled on the executor copy.
    // Paimon 1.4.2 skips snapshot/changelog, tag, partition and consumer maintenance when
    // write-only, and avoids spawning expire-main-thread when snapshot.expire.execution-mode=sync.
    // Use copyWithoutTimeTravel so constructor option overrides never perform unauthenticated
    // snapshot/tag I/O outside paimonTable.doAs.
    // Source:
    // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/table/AbstractFileStoreTable.java#L328-L379
    // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/table/sink/TableCommitImpl.java#L118-L124
    this.table = PaimonCommitOptions.commitOnlyCopy(table);
    this.successTasks = successTasks;
  }

  @Override
  public void commit() throws OptimizingCommitException {
    commit(CommitMode.NORMAL);
  }

  @Override
  public ReconciliationResult reconcile() throws OptimizingCommitException {
    long start = System.nanoTime();
    PaimonCommitObservation observation = observation("RECONCILE");
    try {
      ReconciliationResult result = reconcileObserved(observation);
      observation.outcome =
          result == ReconciliationResult.PUBLISHED ? "already_published" : "replan";
      return result;
    } finally {
      observation.record("committer_total", "reconcile", start, observation.outcome);
    }
  }

  private ReconciliationResult reconcileObserved(PaimonCommitObservation observation)
      throws OptimizingCommitException {
    if (successTasks == null || successTasks.isEmpty()) {
      return ReconciliationResult.REPLAN;
    }
    CommitIdentity identity;
    long prepareStart = System.nanoTime();
    boolean prepared = false;
    try {
      identity = extractCommitIdentity(observation);
      prepared = true;
    } finally {
      observation.record(
          "prepare_messages",
          "reconcile_identity_only",
          prepareStart,
          prepared ? "returned" : "failed");
    }
    if (table == null || identity.optimizingType != OptimizingType.FULL) {
      throw new OptimizingCommitException(
          "Read-only reconciliation requires a FULL table process", false);
    }
    boolean skippedBeforeExecute = hasSkippedOutput(identity);
    boolean missingOutput = hasMissingOutput();
    boolean missingRequiredReadDependency =
        PaimonPrimaryKeyReadDependency.required(table) && hasMissingReadDependency();
    if (PaimonPrimaryKeyCommitGuard.applies(table, successTasks)) {
      try {
        java.util.concurrent.Callable<ReconciliationResult> inspect =
            () -> {
              PaimonPrimaryKeyCommitGuard.Publication publication =
                  new PaimonPrimaryKeyCommitGuard(
                          table,
                          successTasks,
                          identity.commitUser,
                          identity.commitIdentifier,
                          identity.targetSnapshotId)
                      .inspectPublication(missingOutput || missingRequiredReadDependency);
              if (publication == PaimonPrimaryKeyCommitGuard.Publication.PUBLISHED) {
                if (skippedBeforeExecute) {
                  throw new OptimizingCommitException(
                      "Paimon FULL output conflicts with its published identity: "
                          + identity.commitIdentifier,
                      false);
                }
                observation.outcome = "already_published";
                return ReconciliationResult.PUBLISHED;
              }
              if (missingOutput) {
                throw new OptimizingCommitException(
                    "Cannot reconcile protected Paimon FULL publication for table="
                        + name()
                        + " identifier="
                        + identity.commitIdentifier
                        + ": task output is missing so publication remains UNKNOWN",
                    false);
              }
              if (publication == PaimonPrimaryKeyCommitGuard.Publication.UNKNOWN) {
                throw new IllegalStateException(
                    "Insufficient history to establish protected COMPACT publication");
              }
              if (missingRequiredReadDependency) {
                throw new OptimizingCommitException(
                    "Cannot reconcile protected Paimon FULL publication for table="
                        + name()
                        + " identifier="
                        + identity.commitIdentifier
                        + ": executor readDependency evidence is missing so publication remains "
                        + "UNKNOWN",
                    false);
              }
              return ReconciliationResult.REPLAN;
            };
        return paimonTable == null ? inspect.call() : paimonTable.doAs(inspect);
      } catch (OptimizingCommitException commitFailure) {
        throw commitFailure;
      } catch (RuntimeException runtimeFailure) {
        if (runtimeFailure.getCause() instanceof OptimizingCommitException) {
          throw (OptimizingCommitException) runtimeFailure.getCause();
        }
        throw new OptimizingCommitException(
            "Cannot reconcile protected Paimon publication", runtimeFailure);
      } catch (Exception failure) {
        throw new OptimizingCommitException(
            "Cannot reconcile protected Paimon publication", failure);
      }
    }
    // Paimon 1.4.2 StreamTableCommit#filterAndCommit publishes unfiltered messages and is not
    // read-only reconciliation.
    // FileStoreCommitImpl#filterCommitted returns all messages when history expires and cannot
    // prove non-publication.
    // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/operation/FileStoreCommitImpl.java#L246-L284
    if (missingOutput) {
      // When a non-DV FULL success task is missing its output (for example, from an older Thrift
      // completion without taskOutput), only an exact COMPACT snapshot match in
      // (targetSnapshotId, latest.id()] per Paimon 1.4.2 FileStoreCommitImpl#tryCommitOnce can
      // prove publication; otherwise publication remains UNKNOWN and must never be downgraded to
      // REPLAN.
      // Source:
      // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/operation/FileStoreCommitImpl.java#L784-L803
      try {
        java.util.concurrent.Callable<Boolean> exactProbe =
            () -> inspectExactCompactPublication(identity, observation, "reconcile");
        boolean alreadyPublished =
            paimonTable == null ? exactProbe.call() : paimonTable.doAs(exactProbe);
        if (alreadyPublished) {
          if (skippedBeforeExecute) {
            throw new OptimizingCommitException(
                "Paimon FULL output conflicts with its published identity: "
                    + identity.commitIdentifier,
                false);
          }
          return ReconciliationResult.PUBLISHED;
        }
      } catch (OptimizingCommitException commitFailure) {
        throw commitFailure;
      } catch (RuntimeException runtimeFailure) {
        if (runtimeFailure.getCause() instanceof OptimizingCommitException) {
          throw (OptimizingCommitException) runtimeFailure.getCause();
        }
        throw new OptimizingCommitException(
            "Failed to reconcile Paimon FULL publication for table=" + name(), runtimeFailure);
      } catch (Exception failure) {
        throw new OptimizingCommitException(
            "Failed to reconcile Paimon FULL publication for table=" + name(), failure);
      }
      throw new OptimizingCommitException(
          "Cannot reconcile Paimon FULL publication for table="
              + name()
              + " identifier="
              + identity.commitIdentifier
              + ": task output is missing so publication remains UNKNOWN",
          false);
    }
    try {
      FullStatus status =
          paimonTable == null
              ? inspectFull(identity, observation, "reconcile", false)
              : paimonTable.doAs(() -> inspectFull(identity, observation, "reconcile", false));
      if (status == FullStatus.ALREADY_PUBLISHED) {
        if (skippedBeforeExecute) {
          throw new OptimizingCommitException(
              "Paimon FULL output conflicts with its published identity: "
                  + identity.commitIdentifier,
              false);
        }
        return ReconciliationResult.PUBLISHED;
      }
      return ReconciliationResult.REPLAN;
    } catch (OptimizingCommitException commitFailure) {
      throw commitFailure;
    } catch (RuntimeException failure) {
      throw new OptimizingCommitException(
          "Failed to reconcile Paimon FULL publication for table=" + name(), failure);
    }
  }

  @Override
  public void commit(CommitMode mode) throws OptimizingCommitException {
    long start = System.nanoTime();
    PaimonCommitObservation observation = observation(String.valueOf(mode));
    try {
      commitObserved(mode, observation);
    } catch (OptimizingCommitSkippedException skipped) {
      observation.outcome = skipped.isPublicationUncertain() ? "publication_uncertain" : "skipped";
      throw skipped;
    } finally {
      observation.record("committer_total", "commit", start, observation.outcome);
    }
  }

  private PaimonCommitObservation observation(String mode) {
    return new PaimonCommitObservation(
        timingLogger, table, mode, successTasks == null ? 0 : successTasks.size());
  }

  private void commitObserved(CommitMode mode, PaimonCommitObservation observation)
      throws OptimizingCommitException {
    if (successTasks == null || successTasks.isEmpty()) {
      observation.outcome = "no_tasks";
      return;
    }
    if (table == null) {
      throw PaimonCommitFailure.classify(
          mode, "Paimon primary-key success tasks have no Paimon table", null, true);
    }

    CommitIdentity identity;
    List<CommitMessage> messages;
    boolean skippedBeforeExecute;
    long prepareStart = System.nanoTime();
    boolean prepared = false;
    try {
      identity = extractCommitIdentity(observation);
      messages = collectCommitMessages(observation);
      skippedBeforeExecute = hasSkippedOutput(identity);
      prepared = true;
    } catch (OptimizingCommitException | RuntimeException failure) {
      throw PaimonCommitPublicationProbe.rejectBeforeCommit(mode, failure);
    } finally {
      observation.record(
          "prepare_messages", "prepare", prepareStart, prepared ? "returned" : "failed");
    }
    if (mode == null) {
      throw new OptimizingCommitException(
          "Paimon primary-key commit mode must not be null for table=" + name(), false);
    }

    try {
      if (paimonTable == null) {
        commitInScope(messages, identity, mode, skippedBeforeExecute, observation);
      } else {
        paimonTable.doAs(
            () -> {
              commitInScope(messages, identity, mode, skippedBeforeExecute, observation);
              return null;
            });
      }
    } catch (RuntimeException e) {
      if (e.getCause() instanceof OptimizingCommitException) {
        throw (OptimizingCommitException) e.getCause();
      }
      throw PaimonCommitFailure.classify(
          mode,
          "Paimon primary-key commit failed for table=" + name(),
          e,
          PaimonCommitFailure.provesPrePublication(e));
    }
  }

  private void commitInScope(
      List<CommitMessage> messages,
      CommitIdentity identity,
      CommitMode mode,
      boolean skippedBeforeExecute,
      PaimonCommitObservation observation)
      throws OptimizingCommitException {
    boolean protectedCommit;
    try {
      protectedCommit =
          !skippedBeforeExecute
              && !messages.isEmpty()
              && (identity.optimizingType == OptimizingType.FULL
                  || PaimonPrimaryKeyCommitGuard.applies(table, successTasks));
    } catch (RuntimeException failure) {
      throw PaimonCommitPublicationProbe.rejectBeforeCommit(mode, failure);
    }
    if (protectedCommit) {
      commitProtected(messages, identity, mode, observation);
      return;
    }
    FullStatus fullStatus;
    try {
      fullStatus = inspectFull(identity, observation, "preflight", !skippedBeforeExecute);
    } catch (RuntimeException failure) {
      // Only this NORMAL preflight is known not to have attempted publication. Do not apply
      // this conversion to reconciliation, recovery replay, or the post-commit identity probe.
      if (mode != CommitMode.NORMAL
          || identity.optimizingType != OptimizingType.FULL
          || ExceptionUtils.indexOfType(failure, IOException.class) < 0) {
        throw PaimonCommitPublicationProbe.rejectBeforeCommit(mode, failure);
      }
      OptimizingCommitSkippedException skipped =
          staleFull(identity, "PRE_COMMIT_SNAPSHOT_READ_FAILED");
      skipped.initCause(failure);
      LOG.warn(
          "Paimon FULL skipped before publication: table={} target={} commitUser={} identifier={} "
              + "reason=PRE_COMMIT_SNAPSHOT_READ_FAILED",
          name(),
          identity.targetSnapshotId,
          identity.commitUser,
          identity.commitIdentifier,
          failure);
      throw skipped;
    }
    if (skippedBeforeExecute && fullStatus == FullStatus.ALREADY_PUBLISHED) {
      throw new OptimizingCommitException(
          "Paimon FULL output conflicts with its published identity: " + identity.commitIdentifier,
          false);
    }
    if (skippedBeforeExecute
        || (fullStatus != FullStatus.FRESH && fullStatus != FullStatus.ALREADY_PUBLISHED)) {
      throw staleFull(
          identity, skippedBeforeExecute ? "executor skipped a bucket" : fullStatus.name());
    }
    if (fullStatus == FullStatus.ALREADY_PUBLISHED) {
      observation.outcome = "already_published";
      return;
    }
    if (messages.isEmpty()) {
      observation.outcome = "no_messages";
      return;
    }
    commitMessages(
        messages, identity.commitUser, identity.commitIdentifier, mode, identity, observation);
  }

  PaimonPrimaryKeyCommitGuard lastGuard() {
    return lastGuard;
  }

  private void commitProtected(
      List<CommitMessage> messages,
      CommitIdentity identity,
      CommitMode mode,
      PaimonCommitObservation observation)
      throws OptimizingCommitException {
    PaimonPrimaryKeyCommitGuard guard =
        new PaimonPrimaryKeyCommitGuard(
            table,
            successTasks,
            identity.commitUser,
            identity.commitIdentifier,
            identity.targetSnapshotId);
    this.lastGuard = guard;
    boolean preCommitValidation = false;
    try {
      // FULL uses the same guarded Paimon COMPACT pipeline with or without deletion vectors.
      // Native retries reconstruct the candidate from the new parent before checking conflicts.
      // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/operation/FileStoreCommitImpl.java#L784-L884
      try {
        if (inspectProtected(guard, observation)) {
          return;
        }
      } catch (Exception failure) {
        if (mode == CommitMode.NORMAL
            && identity.optimizingType == OptimizingType.FULL
            && !PaimonPrimaryKeyReadDependency.required(table)
            && ExceptionUtils.indexOfType(failure, IOException.class) >= 0) {
          OptimizingCommitSkippedException skipped =
              staleFull(identity, "PRE_COMMIT_SNAPSHOT_READ_FAILED");
          skipped.initCause(failure);
          throw skipped;
        }
        throw failure;
      }
      preCommitValidation = true;
      guard.prepare(messages);
      guard.preflight();
      FileStoreTable committingTable = guard.commitTable();
      preCommitValidation = false;
      try {
        protectedAttempt(
            committingTable,
            messages,
            identity,
            mode == CommitMode.RECOVERY_REPLAY,
            mode == CommitMode.RECOVERY_REPLAY ? "recovery" : "direct",
            guard,
            observation);
        return;
      } catch (Exception failure) {
        if (mode == CommitMode.RECOVERY_REPLAY) {
          throw failure;
        }
        observation.directFailure(failure);
        try {
          if (inspectProtected(guard, observation)) {
            return;
          }
        } catch (Exception unresolved) {
          throw unresolvedProtectedPublication(unresolved, failure);
        }
        // A rejected read set cannot become usable by replaying the same output.
        if (guard.rejected()) {
          throw failure;
        }
        try {
          guard.preflight();
          protectedAttempt(
              committingTable, messages, identity, true, "fallback", guard, observation);
          return;
        } catch (Exception fallback) {
          if (fallback != failure) {
            fallback.addSuppressed(failure);
          }
          throw fallback;
        }
      }
    } catch (OptimizingCommitSkippedException skipped) {
      if (skipped.isPublicationUncertain()) {
        try {
          if (inspectProtected(guard, observation)) {
            return;
          }
        } catch (Exception unresolved) {
          throw unresolvedProtectedPublication(unresolved, skipped);
        }
      }
      throw skipped;
    } catch (Exception failure) {
      if (preCommitValidation) {
        if (guard.rejected() && identity.optimizingType == OptimizingType.FULL) {
          OptimizingCommitSkippedException skipped = staleFull(identity, failure.getMessage());
          skipped.initCause(failure);
          throw skipped;
        }
        throw PaimonCommitPublicationProbe.rejectBeforeCommit(mode, failure);
      }
      try {
        if (inspectProtected(guard, observation)) {
          return;
        }
      } catch (Exception unresolved) {
        throw unresolvedProtectedPublication(unresolved, failure);
      }
      if (PaimonCommitFailure.isUnresolved(failure)) {
        throw (OptimizingCommitException) failure;
      }
      if (guard.rejected() && identity.optimizingType == OptimizingType.FULL) {
        OptimizingCommitSkippedException skipped =
            staleFull(identity, failure.getMessage(), guard.publicationUncertain());
        skipped.initCause(failure);
        throw skipped;
      }
      // A native retry may surface a pre-commit conflict after an earlier ambiguous write.
      // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/operation/FileStoreCommitImpl.java#L784-L804
      // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/operation/FileStoreCommitImpl.java#L869-L884
      throw PaimonCommitFailure.classify(
          mode,
          "Protected Paimon primary-key commit failed: table="
              + name()
              + " identifier="
              + identity.commitIdentifier,
          failure,
          !guard.publicationUncertain());
    }
  }

  private static OptimizingCommitException unresolvedProtectedPublication(
      Exception inspectionFailure, Exception attemptFailure) {
    OptimizingCommitException unresolved =
        PaimonCommitFailure.unresolved(
            "Cannot establish protected Paimon publication", inspectionFailure);
    if (attemptFailure != inspectionFailure) {
      unresolved.addSuppressed(attemptFailure);
    }
    return unresolved;
  }

  private boolean inspectProtected(
      PaimonPrimaryKeyCommitGuard guard, PaimonCommitObservation observation) throws IOException {
    PaimonPrimaryKeyCommitGuard.Publication publication = guard.inspectPublication();
    if (publication == PaimonPrimaryKeyCommitGuard.Publication.UNKNOWN) {
      throw new IllegalStateException(
          "Insufficient history to establish protected COMPACT publication");
    }
    if (publication == PaimonPrimaryKeyCommitGuard.Publication.PUBLISHED) {
      observation.outcome = "already_published";
      return true;
    }
    return false;
  }

  private void protectedAttempt(
      FileStoreTable committingTable,
      List<CommitMessage> messages,
      CommitIdentity identity,
      boolean filter,
      String stage,
      PaimonPrimaryKeyCommitGuard guard,
      PaimonCommitObservation observation)
      throws Exception {
    long start = System.nanoTime();
    boolean returned = false;
    try {
      int committed = 1;
      try (StreamTableCommit commit = committingTable.newCommit(identity.commitUser)) {
        if (filter) {
          committed =
              commit.filterAndCommit(Collections.singletonMap(identity.commitIdentifier, messages));
        } else {
          commit.commit(identity.commitIdentifier, messages);
        }
      }
      if (committed == 0) {
        if (!inspectProtected(guard, observation)) {
          throw new IllegalStateException(
              "Native identifier filtering did not prove COMPACT publication");
        }
      } else if (committed != 1) {
        throw new IllegalStateException("Unexpected protected snapshot count: " + committed);
      } else {
        observation.outcome = "returned";
      }
      returned = true;
    } finally {
      observation.record(
          "native_attempt",
          stage + (filter ? ":filterAndCommit" : ":commit"),
          start,
          returned ? "returned" : "failed");
    }
  }

  private boolean hasSkippedOutput(CommitIdentity identity) throws OptimizingCommitException {
    boolean skipped = false;
    for (PaimonPrimaryKeyCompactionTask task : successTasks) {
      PaimonPrimaryKeyCompactionOutput output = task == null ? null : task.getOutput();
      if (output == null) {
        continue;
      }
      String reason = output.getSkipReason();
      if (reason == null) {
        continue;
      }
      if (!PaimonPrimaryKeyCompactionOutput.STALE_FULL_BEFORE_EXECUTE.equals(reason)
          || identity.optimizingType != OptimizingType.FULL
          || !output.getCommitMessageBytesList().isEmpty()) {
        throw new OptimizingCommitException(
            "Invalid Paimon primary-key skip output: " + reason, false);
      }
      skipped = true;
    }
    return skipped;
  }

  private boolean hasMissingOutput() {
    for (PaimonPrimaryKeyCompactionTask task : successTasks) {
      if (task == null || task.getOutput() == null) {
        return true;
      }
    }
    return false;
  }

  private boolean hasMissingReadDependency() {
    for (PaimonPrimaryKeyCompactionTask task : successTasks) {
      if (task == null || task.getOutput() == null) {
        return true;
      }
      PaimonPrimaryKeyCompactionOutput output = task.getOutput();
      if (PaimonPrimaryKeyCompactionOutput.STALE_FULL_BEFORE_EXECUTE.equals(
          output.getSkipReason())) {
        continue;
      }
      if (output.getReadDependency() == null) {
        return true;
      }
    }
    return false;
  }

  private List<CommitMessage> collectCommitMessages(PaimonCommitObservation observation)
      throws OptimizingCommitException {
    List<CommitMessage> messages = new ArrayList<>();
    for (PaimonPrimaryKeyCompactionTask task : successTasks) {
      PaimonPrimaryKeyCompactionOutput output = task == null ? null : task.getOutput();
      if (output == null) {
        throw new OptimizingCommitException(
            "Paimon primary-key success task for partition "
                + partition(task)
                + " has no Paimon CommitMessage list",
            false);
      }
      List<byte[]> bytesList = output.getCommitMessageBytesList();
      if (bytesList.isEmpty()) {
        LOG.info(
            "PaimonPrimaryKeyTableCommit: success task for partition {} has empty CommitMessage "
                + "list - skip task.",
            partition(task));
        continue;
      }
      observation.output(output);
      try {
        messages.addAll(CommitMessageSerializer.deserializeAll(bytesList));
      } catch (Exception e) {
        throw new OptimizingCommitException(
            "Failed to deserialize Paimon primary-key CommitMessage list for partition "
                + partition(task),
            e);
      }
    }
    observation.messageCount = messages.size();
    return messages;
  }

  private CommitIdentity extractCommitIdentity(PaimonCommitObservation observation)
      throws OptimizingCommitException {
    String commitUser = null;
    Long commitIdentifier = null;
    OptimizingType optimizingType = null;
    Long targetSnapshotId = null;
    for (PaimonPrimaryKeyCompactionTask task : successTasks) {
      PaimonPrimaryKeyCompactionInput input = task == null ? null : task.getInput();
      if (input == null) {
        throw new OptimizingCommitException(
            "Paimon primary-key success task for partition "
                + partition(task)
                + " has no PaimonPrimaryKeyCompactionInput",
            false);
      }
      observation.input(input);
      String taskCommitUser = input.getCommitUser();
      if (taskCommitUser == null || taskCommitUser.isEmpty()) {
        throw new OptimizingCommitException(
            "Paimon primary-key success task for partition "
                + partition(task)
                + " has no commitUser",
            false);
      }
      long taskCommitIdentifier = input.getCommitIdentifier();
      if (taskCommitIdentifier <= 0L) {
        throw new OptimizingCommitException(
            "Paimon primary-key success task for partition "
                + partition(task)
                + " has invalid commitIdentifier "
                + taskCommitIdentifier,
            false);
      }
      OptimizingType taskOptimizingType = input.getOptimizingType();
      if (taskOptimizingType == null) {
        throw new OptimizingCommitException(
            "Paimon primary-key success task for partition "
                + partition(task)
                + " has no optimizingType",
            false);
      }
      long taskTargetSnapshotId = input.getTargetSnapshotId();
      if (taskTargetSnapshotId <= 0L) {
        throw new OptimizingCommitException(
            "Paimon primary-key success task for partition "
                + partition(task)
                + " has invalid targetSnapshotId "
                + taskTargetSnapshotId,
            false);
      }
      if (commitUser == null) {
        commitUser = taskCommitUser;
      } else if (!commitUser.equals(taskCommitUser)) {
        throw new OptimizingCommitException(
            "Paimon primary-key success tasks have inconsistent commitUser", false);
      }
      if (commitIdentifier == null) {
        commitIdentifier = taskCommitIdentifier;
      } else if (commitIdentifier.longValue() != taskCommitIdentifier) {
        throw new OptimizingCommitException(
            "Paimon primary-key success tasks have inconsistent commitIdentifier", false);
      }
      if (optimizingType == null) {
        optimizingType = taskOptimizingType;
      } else if (optimizingType != taskOptimizingType) {
        throw new OptimizingCommitException(
            "Paimon primary-key success tasks have inconsistent optimizingType", false);
      }
      if (targetSnapshotId == null) {
        targetSnapshotId = taskTargetSnapshotId;
      } else if (targetSnapshotId.longValue() != taskTargetSnapshotId) {
        throw new OptimizingCommitException(
            "Paimon primary-key success tasks have inconsistent targetSnapshotId", false);
      }
    }
    observation.inputsComplete = true;
    observation.user = commitUser;
    observation.identifier = commitIdentifier;
    observation.type = optimizingType;
    observation.target = targetSnapshotId;
    return new CommitIdentity(commitUser, commitIdentifier, optimizingType, targetSnapshotId);
  }

  /**
   * Paimon 1.4.2 FileStoreCommitImpl#filterCommitted uses the latest user's identifier as a
   * watermark, and returns unfiltered messages when the history has expired. Therefore it cannot
   * prove an old FULL was published. SnapshotManager#latestSnapshotOfUser stops at a missing
   * snapshot and propagates other I/O errors; retain that distinction with a bounded exact search.
   * Source: https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/
   * paimon-core/src/main/java/org/apache/paimon/operation/FileStoreCommitImpl.java#L246-L284 and
   * utils/SnapshotManager.java#L599-L629. No abort: native abort can delete compactAfter files
   * including level-up files (FileStoreCommitImpl#abort, L633), so cleanup belongs elsewhere.
   *
   * @return the freshness or bounded exact-identity result; never publishes messages
   */
  private FullStatus inspectFull(
      CommitIdentity identity,
      PaimonCommitObservation observation,
      String phase,
      boolean checkScope) {
    if (identity == null || identity.optimizingType != OptimizingType.FULL) {
      observation.record("full_inspection", phase, -1, "not_applicable");
      return FullStatus.FRESH;
    }
    long start = System.nanoTime();
    String result = "failed";
    try {
      FullStatus status = inspectFull(identity, checkScope);
      result = status.name();
      return status;
    } finally {
      observation.record("full_inspection", phase, start, result);
    }
  }

  private FullStatus inspectFull(CommitIdentity identity, boolean checkScope) {
    if (identity == null || identity.optimizingType != OptimizingType.FULL) {
      return FullStatus.FRESH;
    }
    Optional<Snapshot> latest = table.latestSnapshot();
    if (latest.isPresent() && latest.get().id() == identity.targetSnapshotId) {
      return !checkScope || noMessageScopeFresh(identity, latest.get())
          ? FullStatus.FRESH
          : FullStatus.NOT_FOUND;
    }
    long latestId = latest.map(Snapshot::id).orElse(0L);
    int probes = 0;
    FullStatus result = FullStatus.NOT_FOUND;
    for (long id = latestId;
        id > identity.targetSnapshotId && probes < MAX_IDENTITY_SNAPSHOT_PROBES;
        id--) {
      probes++;
      Snapshot snapshot;
      try {
        snapshot = id == latestId ? latest.get() : table.snapshotManager().tryGetSnapshot(id);
      } catch (FileNotFoundException expired) {
        result = FullStatus.EXPIRED;
        break;
      }
      if (identity.commitUser.equals(snapshot.commitUser())
          && identity.commitIdentifier == snapshot.commitIdentifier()) {
        LOG.info(
            "Paimon FULL already published: table={} user={} identifier={} snapshot={} probes={}",
            name(),
            identity.commitUser,
            identity.commitIdentifier,
            id,
            probes);
        return FullStatus.ALREADY_PUBLISHED;
      }
    }
    if (probes == MAX_IDENTITY_SNAPSHOT_PROBES) {
      result = FullStatus.BUDGET_EXHAUSTED;
    }
    if (checkScope && latest.isPresent() && noMessageScopeFresh(identity, latest.get())) {
      return FullStatus.FRESH;
    }
    LOG.info(
        "Paimon FULL stale: table={} user={} identifier={} target={} latest={} probes={} result={}",
        name(),
        identity.commitUser,
        identity.commitIdentifier,
        identity.targetSnapshotId,
        latestId,
        probes,
        result);
    return result;
  }

  private boolean noMessageScopeFresh(CommitIdentity identity, Snapshot observed) {
    List<PaimonBucketCompactionUnit> units = new ArrayList<>();
    String targetIdentity = null;
    for (PaimonPrimaryKeyCompactionTask task : successTasks) {
      PaimonPrimaryKeyCompactionInput input = task.getInput();
      units.addAll(input.getUnits());
      PaimonPrimaryKeyReadDependency dependency = task.getOutput().getReadDependency();
      String capturedIdentity =
          dependency == null || dependency.fullTargetIdentity == null
              ? input.getFullTargetSnapshotIdentity()
              : dependency.fullTargetIdentity;
      if (capturedIdentity != null) {
        if (targetIdentity != null && !targetIdentity.equals(capturedIdentity)) {
          return false;
        }
        targetIdentity = capturedIdentity;
      }
    }
    if (units.isEmpty()) {
      return observed.id() == identity.targetSnapshotId;
    }
    return new PaimonPrimaryKeyFullScope(table, identity.targetSnapshotId, units, targetIdentity)
        .isFresh(observed);
  }

  /**
   * Probes {@code (identity.targetSnapshotId, latest.id()]} for an exact {@code CommitKind.COMPACT}
   * publication matching {@code (commitUser, commitIdentifier)} when task output evidence is
   * missing. Search up to the plan boundary or first expired snapshot. A fixed probe limit would
   * hide exact, retained publication evidence on every recovery retry.
   *
   * <p>Source: Paimon 1.4.2 {@code FileStoreCommitImpl#tryCommitOnce} and {@code
   * SnapshotManager#tryGetSnapshot}:
   * https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/operation/FileStoreCommitImpl.java#L784-L803
   * https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/utils/SnapshotManager.java#L124-L146
   */
  private boolean inspectExactCompactPublication(
      CommitIdentity identity, PaimonCommitObservation observation, String phase)
      throws IOException {
    long start = System.nanoTime();
    String result = "failed";
    try {
      Optional<Snapshot> latest = table.latestSnapshot();
      if (!latest.isPresent() && table.snapshotManager() != null) {
        latest = Optional.ofNullable(table.snapshotManager().latestSnapshot());
      }
      if (!latest.isPresent()
          || identity.targetSnapshotId < 1L
          || latest.get().id() < identity.targetSnapshotId) {
        result = "UNKNOWN";
        return false;
      }
      long latestId = latest.get().id();
      for (long id = latestId; id > identity.targetSnapshotId; id--) {
        Snapshot snapshot;
        try {
          snapshot = id == latestId ? latest.get() : table.snapshotManager().tryGetSnapshot(id);
        } catch (FileNotFoundException expired) {
          result = FullStatus.EXPIRED.name();
          return false;
        }
        if (snapshot == null) {
          result = "UNKNOWN";
          return false;
        }
        if (identity.commitUser.equals(snapshot.commitUser())
            && identity.commitIdentifier == snapshot.commitIdentifier()
            && snapshot.commitKind() == Snapshot.CommitKind.COMPACT) {
          result = FullStatus.ALREADY_PUBLISHED.name();
          LOG.info(
              "Paimon FULL already published (exact COMPACT): table={} user={} identifier={} "
                  + "snapshot={} probes={}",
              name(),
              identity.commitUser,
              identity.commitIdentifier,
              id,
              latestId - id + 1);
          return true;
        }
      }
      result = "UNKNOWN_MISSING_OUTPUT";
      return false;
    } finally {
      observation.record("full_inspection", phase, start, result);
    }
  }

  private enum FullStatus {
    FRESH,
    ALREADY_PUBLISHED,
    NOT_FOUND,
    EXPIRED,
    BUDGET_EXHAUSTED
  }

  private OptimizingCommitSkippedException staleFull(CommitIdentity identity, String detail) {
    return staleFull(identity, detail, false);
  }

  private OptimizingCommitSkippedException staleFull(
      CommitIdentity identity, String detail, boolean publicationUncertain) {
    return new OptimizingCommitSkippedException(
        OptimizingCommitSkippedException.Reason.STALE_FULL,
        "Paimon FULL skipped: table="
            + name()
            + " target="
            + identity.targetSnapshotId
            + " identifier="
            + identity.commitIdentifier
            + " reason="
            + detail,
        publicationUncertain);
  }

  void commitMessages(
      List<CommitMessage> messages, String commitUser, long commitIdentifier, CommitMode mode)
      throws OptimizingCommitException {
    PaimonCommitObservation observation = observation(String.valueOf(mode));
    observation.user = commitUser;
    observation.identifier = commitIdentifier;
    observation.messageCount = messages.size();
    if (paimonTable == null) {
      commitMessages(messages, commitUser, commitIdentifier, mode, null, observation);
      return;
    }
    try {
      paimonTable.doAs(
          () -> {
            commitMessages(messages, commitUser, commitIdentifier, mode, null, observation);
            return null;
          });
    } catch (RuntimeException e) {
      if (e.getCause() instanceof OptimizingCommitException) {
        throw (OptimizingCommitException) e.getCause();
      }
      throw PaimonCommitFailure.classify(
          mode,
          "Paimon primary-key commit failed for table=" + name(),
          e,
          PaimonCommitFailure.provesPrePublication(e));
    }
  }

  private void commitMessages(
      List<CommitMessage> messages,
      String commitUser,
      long commitIdentifier,
      CommitMode mode,
      CommitIdentity identity,
      PaimonCommitObservation observation)
      throws OptimizingCommitException {
    if (mode == CommitMode.RECOVERY_REPLAY) {
      try {
        filterAndCommitOnce(table, messages, commitUser, commitIdentifier, "recovery", observation);
      } catch (Exception failure) {
        throw filterFailure(commitIdentifier, mode, "recovery", failure);
      }
      return;
    }

    PaimonSnapshotCommitTracker tracker;
    try {
      tracker = PaimonSnapshotCommitTracker.forTable(table, commitUser, commitIdentifier);
    } catch (RuntimeException failure) {
      throw PaimonCommitPublicationProbe.rejectBeforeCommit(mode, failure);
    }
    FileStoreTable committingTable = tracker == null ? table : tracker.table();
    Exception directFailure;
    try {
      directCommitOnce(committingTable, messages, commitUser, commitIdentifier, observation);
      observation.outcome = "returned";
      return;
    } catch (Exception failure) {
      directFailure = failure;
      observation.directFailure(failure);
    }

    // A direct attempt may publish and then fail while closing, or race with another writer.
    // Recheck under the same doAs before allowing native fallback to publish anything.
    try {
      FullStatus fullStatus = inspectFull(identity, observation, "before_fallback", false);
      if (fullStatus == FullStatus.ALREADY_PUBLISHED) {
        observation.outcome = "already_published";
        return;
      }
      if (fullStatus != FullStatus.FRESH) {
        throw staleFull(identity, fullStatus.name());
      }
    } catch (OptimizingCommitSkippedException skipped) {
      OptimizingCommitSkippedException unresolved =
          new OptimizingCommitSkippedException(skipped.getReason(), skipped.getMessage(), true);
      unresolved.addSuppressed(directFailure);
      throw unresolved;
    }
    try {
      filterAndCommitOnce(
          committingTable, messages, commitUser, commitIdentifier, "fallback", observation);
    } catch (Exception fallbackFailure) {
      PaimonSnapshotCommitTracker.finishFailedFallback(
          tracker,
          "Paimon primary-key direct commit and idempotent fallback failed for table="
              + name()
              + " identifier="
              + commitIdentifier,
          directFailure,
          fallbackFailure);
      observation.outcome = "already_published";
    }
  }

  private void directCommitOnce(
      FileStoreTable committingTable,
      List<CommitMessage> messages,
      String commitUser,
      long commitIdentifier,
      PaimonCommitObservation observation)
      throws Exception {
    long start = System.nanoTime();
    boolean returned = false;
    try {
      try (StreamTableCommit directCommit = committingTable.newCommit(commitUser)) {
        directCommit.commit(commitIdentifier, messages);
      }
      returned = true;
    } finally {
      observation.record(
          "native_attempt", "direct:commit", start, returned ? "returned" : "failed");
    }
  }

  private int filterAndCommitOnce(
      FileStoreTable committingTable,
      List<CommitMessage> messages,
      String commitUser,
      long commitIdentifier,
      String stage,
      PaimonCommitObservation observation)
      throws Exception {
    long start = System.nanoTime();
    String result = "failed";
    try {
      int committed;
      try (StreamTableCommit commit = committingTable.newCommit(commitUser)) {
        committed = commit.filterAndCommit(Collections.singletonMap(commitIdentifier, messages));
      }
      if (committed != 0 && committed != 1) {
        throw new IllegalStateException(
            "filterAndCommit returned " + committed + " for one commit identity; expected 0 or 1");
      }
      result = committed == 0 ? "already_committed" : "returned";
      observation.outcome = result;
      return committed;
    } finally {
      observation.record("native_attempt", stage + ":filterAndCommit", start, result);
    }
  }

  private OptimizingCommitException filterFailure(
      long commitIdentifier, CommitMode mode, String stage, Exception failure) {
    return PaimonCommitFailure.classify(
        mode,
        "Paimon primary-key filterAndCommit failed in mode="
            + mode
            + " stage="
            + stage
            + " for table="
            + name()
            + " identifier="
            + commitIdentifier
            + ": "
            + failure.getMessage(),
        failure,
        false);
  }

  private String name() {
    return table == null ? "<unknown>" : table.name();
  }

  private static String partition(PaimonPrimaryKeyCompactionTask task) {
    return task == null ? "<null-task>" : task.getPartition();
  }

  private static class CommitIdentity {
    private final String commitUser;
    private final long commitIdentifier;
    private final OptimizingType optimizingType;
    private final long targetSnapshotId;

    private CommitIdentity(
        String commitUser,
        long commitIdentifier,
        OptimizingType optimizingType,
        long targetSnapshotId) {
      this.commitUser = commitUser;
      this.commitIdentifier = commitIdentifier;
      this.optimizingType = optimizingType;
      this.targetSnapshotId = targetSnapshotId;
    }
  }
}
