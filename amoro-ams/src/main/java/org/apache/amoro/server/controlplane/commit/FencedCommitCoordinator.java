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

package org.apache.amoro.server.controlplane.commit;

import org.apache.amoro.AmoroTable;
import org.apache.amoro.api.BlockableOperation;
import org.apache.amoro.controlplane.TerminalState;
import org.apache.amoro.controlplane.spi.CommitPublicationProbe;
import org.apache.amoro.controlplane.spi.CommitPublicationProbe.ProbeOutcome;
import org.apache.amoro.controlplane.spi.CommitReceipt;
import org.apache.amoro.controlplane.spi.CommitReceipt.State;
import org.apache.amoro.exception.OptimizingCommitSkippedException;
import org.apache.amoro.exception.RuntimeStateConflictException;
import org.apache.amoro.optimizing.TableOptimizingCommitter;
import org.apache.amoro.optimizing.TableOptimizingCommitter.CommitMode;
import org.apache.amoro.process.ProcessStatus;
import org.apache.amoro.server.controlplane.persistence.ActionLaneStore;
import org.apache.amoro.server.controlplane.persistence.CommitReceiptStore;
import org.apache.amoro.server.controlplane.persistence.VersionPinStore;
import org.apache.amoro.server.controlplane.reconcile.TableTransitions;
import org.apache.amoro.server.persistence.NestedSqlSession;
import org.apache.amoro.server.persistence.PersistentBase;
import org.apache.amoro.server.persistence.mapper.TableBlockerMapper;
import org.apache.amoro.server.persistence.mapper.TableProcessMapper;
import org.apache.amoro.server.process.TableProcessMeta;
import org.apache.amoro.server.table.FullCompactionCompletion;
import org.apache.amoro.server.table.blocker.TableBlocker;
import org.apache.amoro.table.TableIdentifier;
import org.apache.amoro.utils.ExceptionUtil;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BooleanSupplier;
import java.util.function.Function;
import java.util.function.LongSupplier;

/** Durable, shard-fenced publication intent and atomic process finalization. */
public final class FencedCommitCoordinator extends PersistentBase {
  public static final long IN_FLIGHT_RECONCILE_TIMEOUT_MILLIS = TimeUnit.MINUTES.toMillis(15);
  private static final Logger LOG = LoggerFactory.getLogger(FencedCommitCoordinator.class);
  private static final String CANCELED_RECONCILIATION =
      "In-flight commit reconciliation canceled before publication was observed";

  private final CommitReceiptStore receipts;
  private final VersionPinStore pins;
  private final ActionLaneStore lanes;
  private final FencedTableTransaction transaction = new FencedTableTransaction();
  private final Map<Long, AtomicBoolean> publishing = new ConcurrentHashMap<>();
  private final Map<Long, KnownPublication> pendingPublication = new ConcurrentHashMap<>();
  private final LongSupplier clock;
  private final long inFlightReconcileTimeoutMillis;

  public FencedCommitCoordinator(
      CommitReceiptStore receipts, VersionPinStore pins, ActionLaneStore lanes) {
    this(receipts, pins, lanes, System::currentTimeMillis);
  }

  public FencedCommitCoordinator(
      CommitReceiptStore receipts,
      VersionPinStore pins,
      ActionLaneStore lanes,
      LongSupplier clock) {
    this(receipts, pins, lanes, clock, IN_FLIGHT_RECONCILE_TIMEOUT_MILLIS);
  }

  public FencedCommitCoordinator(
      CommitReceiptStore receipts,
      VersionPinStore pins,
      ActionLaneStore lanes,
      long timeoutMillis) {
    this(receipts, pins, lanes, System::currentTimeMillis, timeoutMillis);
  }

  public FencedCommitCoordinator(
      CommitReceiptStore receipts,
      VersionPinStore pins,
      ActionLaneStore lanes,
      LongSupplier clock,
      long timeoutMillis) {
    if (timeoutMillis <= 0) {
      throw new IllegalArgumentException(
          "self-optimizing.commit-reconcile-timeout must be positive");
    }
    this.receipts = Objects.requireNonNull(receipts, "receipts");
    this.pins = Objects.requireNonNull(pins, "pins");
    this.lanes = Objects.requireNonNull(lanes, "lanes");
    this.clock = Objects.requireNonNull(clock, "clock");
    this.inFlightReconcileTimeoutMillis = timeoutMillis;
  }

  public long inFlightReconcileTimeoutMillis() {
    return inFlightReconcileTimeoutMillis;
  }

  @FunctionalInterface
  public interface TerminalWriter {
    void write(NestedSqlSession session, ProcessStatus status, String reason);
  }

  @FunctionalInterface
  public interface RecoveryCommitter {
    Optional<TableOptimizingCommitter> load(AmoroTable<?> table, CommitReceipt receipt);
  }

  public enum CommitOutcome {
    COMMITTED,
    SEALED_ABORTED,
    BLOCKED_RETRY,
    STALE_FULL_SKIPPED,
    RECONCILE_REQUIRED,
    RECONCILED_PUBLISHED,
    RECONCILED_NOT_PUBLISHED,
    DEFINITELY_NOT_PUBLISHED,
    CONCURRENT_PUBLISH_RETRY,
    RETRY_NORMAL_COMMIT,
    INDETERMINATE_RETRY
  }

  public CommitOutcome commit(
      long tableId,
      long processId,
      long shardEpoch,
      String commitToken,
      AmoroTable<?> table,
      BooleanSupplier draining,
      TableOptimizingCommitter committer,
      CommitPublicationProbe probe) {
    return commit(
        tableId, processId, shardEpoch, commitToken, table, draining, committer, probe, null);
  }

  public CommitOutcome commit(
      long tableId,
      long processId,
      long shardEpoch,
      String commitToken,
      AmoroTable<?> table,
      BooleanSupplier draining,
      TableOptimizingCommitter committer,
      CommitPublicationProbe probe,
      TerminalWriter finish) {
    requireIndependentTransaction();
    Objects.requireNonNull(committer, "committer");
    Objects.requireNonNull(probe, "probe");
    if (publishing.putIfAbsent(tableId, new AtomicBoolean()) != null) {
      return CommitOutcome.CONCURRENT_PUBLISH_RETRY;
    }
    try {
      TableIdentifier id = table.id();
      CommitOutcome admission =
          transaction.execute(
              tableId,
              shardEpoch,
              id,
              session -> {
                TableProcessMeta process = process(session, tableId, processId);
                CommitReceipt receipt = freshReceipt(tableId);
                if (receipt.isBound() && receipt.getProcessId() != processId) {
                  throw new RuntimeStateConflictException(tableId, CommitReceiptStore.STATE_KEY);
                }
                if (process.getStatus() != ProcessStatus.RUNNING) {
                  return receipt.getState() == State.COMMITTED
                      ? CommitOutcome.COMMITTED
                      : terminalOutcome(process);
                }
                switch (receipt.getState()) {
                  case IN_FLIGHT:
                    return CommitOutcome.RECONCILE_REQUIRED;
                  case SEALED:
                    if (finish != null) {
                      finish.write(
                          session, ProcessStatus.CLOSED, "Commit sealed before publication");
                    }
                    return CommitOutcome.SEALED_ABORTED;
                  case COMMITTED:
                    return CommitOutcome.COMMITTED;
                  default:
                    break;
                }
                long intentEpoch = receipt.isBound() ? receipt.getShardEpoch() : shardEpoch;
                long now = clock.getAsLong();
                boolean cancel =
                    draining.getAsBoolean()
                        || TableTransitions.blocksManagedCommit(session, tableId, processId);
                boolean blocked =
                    TableBlocker.conflict(
                        BlockableOperation.OPTIMIZE,
                        getMapper(session, TableBlockerMapper.class)
                            .selectBlockers(
                                id.getCatalog(), id.getDatabase(), id.getTableName(), now));
                if (blocked && !cancel && finish != null) {
                  return CommitOutcome.BLOCKED_RETRY;
                }
                if (cancel || blocked) {
                  receipts.markSealed(
                      tableId, processId, intentEpoch, commitToken, now, shardEpoch);
                  if (finish != null) {
                    finish.write(session, ProcessStatus.CLOSED, "Commit sealed before publication");
                  }
                  return CommitOutcome.SEALED_ABORTED;
                }
                receipts.markInFlight(
                    tableId, processId, intentEpoch, commitToken, now, shardEpoch);
                return null;
              });
      if (admission != null) {
        return admission;
      }

      CommitOutcome outcome =
          publish(tableId, processId, shardEpoch, committer, CommitMode.NORMAL, probe, finish);
      return outcome == CommitOutcome.INDETERMINATE_RETRY
          ? probeAndFinalize(
              tableId, processId, shardEpoch, receipt -> table, probe, null, null, finish)
          : outcome;
    } catch (TerminalState detached) {
      pendingPublication.remove(tableId);
      throw detached;
    } finally {
      publishing.remove(tableId);
    }
  }

  /** A new shard owner may resolve older intent using the original receipt's epoch and token. */
  public CommitOutcome reconcileInFlightCommit(
      long tableId,
      long processId,
      long shardEpoch,
      AmoroTable<?> table,
      CommitPublicationProbe probe) {
    return reconcileInFlightCommit(tableId, processId, shardEpoch, table, probe, null);
  }

  public CommitOutcome reconcileInFlightCommit(
      long tableId,
      long processId,
      long shardEpoch,
      AmoroTable<?> table,
      CommitPublicationProbe probe,
      TerminalWriter finish) {
    return reconcileInFlightCommit(
        tableId, processId, shardEpoch, receipt -> table, probe, () -> false, null, finish);
  }

  public CommitOutcome reconcileInFlightCommit(
      long tableId,
      long processId,
      long shardEpoch,
      Function<CommitReceipt, AmoroTable<?>> loadTable,
      CommitPublicationProbe probe,
      BooleanSupplier cancelRequested,
      RecoveryCommitter replay,
      TerminalWriter finish) {
    requireIndependentTransaction();
    if (publishing.putIfAbsent(tableId, new AtomicBoolean()) != null) {
      return CommitOutcome.CONCURRENT_PUBLISH_RETRY;
    }
    try {
      return probeAndFinalize(
          tableId, processId, shardEpoch, loadTable, probe, cancelRequested, replay, finish);
    } catch (TerminalState detached) {
      pendingPublication.remove(tableId);
      throw detached;
    } finally {
      publishing.remove(tableId);
    }
  }

  private CommitOutcome probeAndFinalize(
      long tableId,
      long processId,
      long shardEpoch,
      Function<CommitReceipt, AmoroTable<?>> loadTable,
      CommitPublicationProbe probe,
      BooleanSupplier cancelRequested,
      RecoveryCommitter replay,
      TerminalWriter finish) {
    CommitReceipt receipt =
        transaction.execute(tableId, shardEpoch, session -> freshReceipt(tableId));
    if (receipt.isBound()
        && receipt.getProcessId() == processId
        && receipt.getState() == State.SEALED) {
      return CommitOutcome.SEALED_ABORTED;
    }
    if (receipt.isBound()
        && receipt.getProcessId() == processId
        && receipt.getState() == State.COMMITTED) {
      return CommitOutcome.COMMITTED;
    }
    if (!receipt.isInFlight() || receipt.getProcessId() != processId) {
      pendingPublication.remove(tableId);
      TableProcessMeta process =
          getAs(TableProcessMapper.class, mapper -> mapper.getProcessMeta(processId));
      if (receipt.getState() == State.EMPTY
          && (!receipt.isBound() || receipt.getProcessId() == processId)
          && process != null
          && process.getTableId() == tableId
          && process.getStatus() == ProcessStatus.RUNNING) {
        return CommitOutcome.RETRY_NORMAL_COMMIT;
      }
      return terminalOutcome(process);
    }
    KnownPublication pending = pendingPublication.get(tableId);
    if (pending != null) {
      if (pending.processId == processId && pending.shardEpoch == shardEpoch) {
        return finalizeReceipt(tableId, pending, finish);
      }
      pendingPublication.remove(tableId, pending);
    }
    AmoroTable<?> table = loadTable.apply(receipt);
    ProbeOutcome outcome = ProbeOutcome.INDETERMINATE;
    if (table != null) {
      try {
        outcome = probe.probe(table, receipt);
      } catch (VirtualMachineError | ThreadDeath fatal) {
        throw fatal;
      } catch (RuntimeException | Error failure) {
        LOG.warn("Publication probe failed for table {} process {}", tableId, processId, failure);
      }
    }
    if (outcome == ProbeOutcome.PUBLISHED) {
      return finalizeReceipt(
          tableId, processId, shardEpoch, true, CommitOutcome.RECONCILED_PUBLISHED, finish);
    }
    if (outcome == ProbeOutcome.NOT_PUBLISHED) {
      return finalizeReceipt(
          tableId, processId, shardEpoch, false, CommitOutcome.RECONCILED_NOT_PUBLISHED, finish);
    }
    if (cancelRequested != null) {
      TableProcessMeta process =
          getAs(TableProcessMapper.class, mapper -> mapper.getProcessMeta(processId));
      if (cancelRequested.getAsBoolean() || isCanceling(process)) {
        return cancelReconciliation(tableId, processId, shardEpoch, finish);
      }
      if (table != null
          && replay != null
          && process != null
          && process.getStatus() == ProcessStatus.RUNNING) {
        Optional<TableOptimizingCommitter> committer = loadReplay(replay, table, receipt, tableId);
        if (committer.isPresent()) {
          // Recheck ownership and durable intent after reading task payloads, before native I/O.
          ProcessStatus admissionStatus =
              transaction.execute(
                  tableId,
                  shardEpoch,
                  session -> {
                    TableProcessMeta current = process(session, tableId, processId);
                    if (!receipt.equals(freshReceipt(tableId))) {
                      throw new RuntimeStateConflictException(
                          tableId, CommitReceiptStore.STATE_KEY);
                    }
                    return TableTransitions.hasManagedCancellation(session, tableId, processId)
                        ? ProcessStatus.CANCELING
                        : current.getStatus();
                  });
          if (admissionStatus == ProcessStatus.CANCELING
              || admissionStatus == ProcessStatus.CANCELED
              || cancelRequested.getAsBoolean()) {
            return cancelReconciliation(tableId, processId, shardEpoch, finish);
          }
          if (admissionStatus == ProcessStatus.RUNNING) {
            CommitOutcome replayed =
                publish(
                    tableId,
                    processId,
                    shardEpoch,
                    committer.get(),
                    CommitMode.RECOVERY_REPLAY,
                    probe,
                    finish);
            if (replayed != CommitOutcome.INDETERMINATE_RETRY) {
              return replayed;
            }
            // An uncertain replay may have published. A new cancel must go through another probe.
            if (cancelRequested.getAsBoolean()) {
              return CommitOutcome.INDETERMINATE_RETRY;
            }
          }
        } else if (cancelRequested.getAsBoolean()) {
          return cancelReconciliation(tableId, processId, shardEpoch, finish);
        }
      }
    }
    long updatedAt = receipt.getUpdatedAt();
    long elapsedMillis = updatedAt > 0L ? clock.getAsLong() - updatedAt : 0L;
    if (updatedAt > 0L && elapsedMillis >= inFlightReconcileTimeoutMillis) {
      LOG.warn(
          "In-flight commit reconciliation timed out for table {} process {} after {} ms (token={})",
          tableId,
          processId,
          elapsedMillis,
          receipt.getCommitToken());
      return finalizeReceipt(
          tableId,
          processId,
          shardEpoch,
          false,
          CommitOutcome.RECONCILED_NOT_PUBLISHED,
          finish,
          null,
          "In-flight commit reconciliation timed out after "
              + elapsedMillis
              + " ms without observed publication");
    }
    return CommitOutcome.INDETERMINATE_RETRY;
  }

  private Optional<TableOptimizingCommitter> loadReplay(
      RecoveryCommitter replay, AmoroTable<?> table, CommitReceipt receipt, long tableId) {
    try {
      return replay.load(table, receipt);
    } catch (VirtualMachineError | ThreadDeath fatal) {
      throw fatal;
    } catch (TerminalState | RuntimeStateConflictException fencingFailure) {
      throw fencingFailure;
    } catch (RuntimeException | Error failure) {
      LOG.warn(
          "Cannot prepare recovery replay for table {} process {}",
          tableId,
          receipt.getProcessId(),
          failure);
      return Optional.empty();
    }
  }

  private CommitOutcome publish(
      long tableId,
      long processId,
      long shardEpoch,
      TableOptimizingCommitter committer,
      CommitMode mode,
      CommitPublicationProbe probe,
      TerminalWriter finish) {
    try {
      if (mode == CommitMode.RECOVERY_REPLAY) {
        committer.commit(mode);
      } else {
        committer.commit();
      }
    } catch (OptimizingCommitSkippedException skip) {
      if (!skip.isPublicationUncertain()
          && skip.getReason() == OptimizingCommitSkippedException.Reason.STALE_FULL) {
        return finalizeReceipt(
            tableId, processId, shardEpoch, false, CommitOutcome.STALE_FULL_SKIPPED, finish);
      }
      return CommitOutcome.INDETERMINATE_RETRY;
    } catch (VirtualMachineError | ThreadDeath fatal) {
      throw fatal;
    } catch (Exception | Error failure) {
      if (failure instanceof Exception && probe.isDefinitelyNotPublished((Exception) failure)) {
        return finalizeReceipt(
            tableId,
            processId,
            shardEpoch,
            false,
            CommitOutcome.DEFINITELY_NOT_PUBLISHED,
            finish,
            null,
            "Commit publication ruled out: " + ExceptionUtil.getErrorMessage(failure));
      }
      LOG.warn(
          "Publication uncertain for table {} process {} in mode {}",
          tableId,
          processId,
          mode,
          failure);
      return CommitOutcome.INDETERMINATE_RETRY;
    }
    if (mode == CommitMode.RECOVERY_REPLAY) {
      return finalizeReceipt(
          tableId, processId, shardEpoch, true, CommitOutcome.RECONCILED_PUBLISHED, finish);
    }
    return finalizeReceipt(tableId, processId, shardEpoch, true, CommitOutcome.COMMITTED, finish);
  }

  private CommitOutcome cancelReconciliation(
      long tableId, long processId, long shardEpoch, TerminalWriter finish) {
    return finalizeReceipt(
        tableId,
        processId,
        shardEpoch,
        false,
        CommitOutcome.RECONCILED_NOT_PUBLISHED,
        finish,
        ProcessStatus.CLOSED,
        CANCELED_RECONCILIATION);
  }

  private static boolean isCanceling(TableProcessMeta process) {
    return process != null
        && (process.getStatus() == ProcessStatus.CANCELED
            || process.getStatus() == ProcessStatus.CANCELING);
  }

  /**
   * Fence an unstarted attempt. IN_FLIGHT already bars a second commit and must be resolved before
   * a terminal seal, since a definitive publication may still be recorded.
   */
  public CommitOutcome sealOnDrain(
      long tableId, long processId, long shardEpoch, String commitToken) {
    return transaction.execute(
        tableId,
        shardEpoch,
        session -> {
          CommitReceipt receipt = freshReceipt(tableId);
          if (receipt.isBound() && receipt.getProcessId() != processId) {
            throw new RuntimeStateConflictException(tableId, CommitReceiptStore.STATE_KEY);
          }
          if (receipt.isInFlight()) {
            return CommitOutcome.RECONCILE_REQUIRED;
          }
          if (receipt.getState() == State.COMMITTED) {
            return CommitOutcome.COMMITTED;
          }
          if (receipt.getState() == State.EMPTY) {
            long intentEpoch = receipt.isBound() ? receipt.getShardEpoch() : shardEpoch;
            String token = receipt.isBound() ? receipt.getCommitToken() : commitToken;
            if (token == null) {
              token = CommitReceipt.defaultCommitToken(processId);
            }
            receipts.markSealed(
                tableId, processId, intentEpoch, token, clock.getAsLong(), shardEpoch);
          }
          return CommitOutcome.SEALED_ABORTED;
        });
  }

  private CommitOutcome finalizeReceipt(
      long tableId,
      long processId,
      long shardEpoch,
      boolean published,
      CommitOutcome outcome,
      TerminalWriter finish) {
    String reason =
        outcome == CommitOutcome.STALE_FULL_SKIPPED
            ? FullCompactionCompletion.REASON
            : published ? null : "Commit publication ruled out";
    return finalizeReceipt(
        tableId, processId, shardEpoch, published, outcome, finish, null, reason);
  }

  private CommitOutcome finalizeReceipt(
      long tableId,
      long processId,
      long shardEpoch,
      boolean published,
      CommitOutcome outcome,
      TerminalWriter finish,
      ProcessStatus statusOverride,
      String reason) {
    return finalizeReceipt(
        tableId,
        new KnownPublication(processId, shardEpoch, published, outcome, statusOverride, reason),
        finish);
  }

  private CommitOutcome finalizeReceipt(
      long tableId, KnownPublication known, TerminalWriter finish) {
    // The current owner already knows the publication outcome. If SQL rolls back, it can retry
    // the terminal writes even if the format's metadata is temporarily unavailable.
    long processId = known.processId;
    long shardEpoch = known.shardEpoch;
    CommitOutcome outcome = known.outcome;
    boolean published = known.published;
    String reason = known.reason;
    pendingPublication.put(tableId, known);
    if (publishing.get(tableId).get()) {
      pendingPublication.remove(tableId, known);
    }
    CommitOutcome result =
        transaction.execute(
            tableId,
            shardEpoch,
            session -> {
              TableProcessMeta process =
                  getMapper(session, TableProcessMapper.class).getProcessMeta(processId);
              if (process != null && process.getTableId() != tableId) {
                throw new RuntimeStateConflictException(tableId, "table_process");
              }
              CommitReceipt receipt = freshReceipt(tableId);
              if (receipt.isBound()
                  && receipt.getProcessId() == processId
                  && receipt.getState() == State.COMMITTED) {
                return CommitOutcome.COMMITTED;
              }
              if (!receipt.isInFlight() || receipt.getProcessId() != processId) {
                throw new RuntimeStateConflictException(tableId, CommitReceiptStore.STATE_KEY);
              }
              long now = clock.getAsLong();
              long intentEpoch = receipt.getShardEpoch();
              if (published) {
                receipts.markCommitted(tableId, processId, intentEpoch, now, shardEpoch);
              } else {
                receipts.markSealed(
                    tableId, processId, intentEpoch, receipt.getCommitToken(), now, shardEpoch);
              }
              boolean staleFull = outcome == CommitOutcome.STALE_FULL_SKIPPED;
              Map<String, String> parameters =
                  process == null ? null : process.getProcessParameters();
              if (staleFull) {
                parameters = parameters == null ? new HashMap<>() : new HashMap<>(parameters);
                parameters.put(
                    FullCompactionCompletion.REASON_KEY, FullCompactionCompletion.REASON);
                parameters.put(FullCompactionCompletion.TIME_KEY, Long.toString(now));
              }
              ProcessStatus status = completionStatus(session, tableId, known);
              TableProcessMapper mapper = getMapper(session, TableProcessMapper.class);
              if (process != null
                  && (process.getStatus() == ProcessStatus.RUNNING
                      || (isCanceling(process)
                          && (outcome == CommitOutcome.RECONCILED_PUBLISHED
                              || known.statusOverride == ProcessStatus.CLOSED)))
                  && mapper.updateProcessIfVersion(
                          tableId,
                          processId,
                          process.getExternalProcessIdentifier(),
                          status,
                          "committing",
                          process.getRetryNumber(),
                          now,
                          reason,
                          parameters,
                          process.getSummary(),
                          process.getStateVersion())
                      != 1) {
                throw new RuntimeStateConflictException(tableId, "table_process");
              }
              if (finish != null) {
                finish.write(session, status, reason);
              } else {
                pins.removePin(tableId, processId, shardEpoch);
                lanes.removeLane(tableId, processId, shardEpoch);
                if (!TableTransitions.hasManagedCheckpoint(session, tableId, processId)) {
                  receipts.clearTerminalReceipt(tableId, processId, intentEpoch, shardEpoch);
                }
              }
              return outcome;
            });
    pendingPublication.remove(tableId);
    return result;
  }

  private static ProcessStatus completionStatus(
      NestedSqlSession session, long tableId, KnownPublication known) {
    if (known.statusOverride != null) {
      return known.statusOverride;
    }
    if (known.outcome == CommitOutcome.STALE_FULL_SKIPPED) {
      return ProcessStatus.CLOSED;
    }
    if (known.published) {
      return TableTransitions.committedStatus(session, tableId, known.processId);
    }
    return TableTransitions.unpublishedStatus(
        session, tableId, known.processId, ProcessStatus.FAILED);
  }

  public void forget(long tableId) {
    AtomicBoolean detached = publishing.get(tableId);
    if (detached != null) {
      detached.set(true);
    }
    pendingPublication.remove(tableId);
  }

  private static final class KnownPublication {
    private final long processId;
    private final long shardEpoch;
    private final boolean published;
    private final CommitOutcome outcome;
    private final ProcessStatus statusOverride;
    private final String reason;

    private KnownPublication(
        long processId,
        long shardEpoch,
        boolean published,
        CommitOutcome outcome,
        ProcessStatus statusOverride,
        String reason) {
      this.processId = processId;
      this.shardEpoch = shardEpoch;
      this.published = published;
      this.outcome = outcome;
      this.statusOverride = statusOverride;
      this.reason = reason;
    }
  }

  private CommitReceipt freshReceipt(long tableId) {
    receipts.evictCache(tableId);
    return receipts.loadOrGetReceipt(tableId);
  }

  private static TableProcessMeta process(NestedSqlSession session, long tableId, long processId) {
    TableProcessMeta process =
        getMapper(session, TableProcessMapper.class).getProcessMeta(processId);
    if (process == null || process.getTableId() != tableId) {
      throw new RuntimeStateConflictException(tableId, "table_process");
    }
    return process;
  }

  private static CommitOutcome terminalOutcome(TableProcessMeta process) {
    if (process != null && process.getStatus() == ProcessStatus.SUCCESS) {
      return CommitOutcome.COMMITTED;
    }
    if (process != null && process.getStatus() != ProcessStatus.RUNNING) {
      return CommitOutcome.SEALED_ABORTED;
    }
    return CommitOutcome.INDETERMINATE_RETRY;
  }

  private static void requireIndependentTransaction() {
    if (NestedSqlSession.hasActiveSession()) {
      throw new IllegalStateException("Publication requires an independent transaction");
    }
  }
}
