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
import org.apache.amoro.controlplane.spi.CommitPublicationProbe;
import org.apache.amoro.controlplane.spi.CommitPublicationProbe.ProbeOutcome;
import org.apache.amoro.controlplane.spi.CommitReceipt;
import org.apache.amoro.controlplane.spi.CommitReceipt.State;
import org.apache.amoro.exception.RuntimeStateConflictException;
import org.apache.amoro.optimizing.TableOptimizingCommitter;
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
import org.apache.amoro.server.table.blocker.TableBlocker;
import org.apache.amoro.table.TableIdentifier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.BooleanSupplier;
import java.util.function.LongSupplier;

/** Durable, shard-fenced publication intent and atomic process finalization. */
public final class FencedCommitCoordinator extends PersistentBase {
  private static final Logger LOG = LoggerFactory.getLogger(FencedCommitCoordinator.class);

  private final CommitReceiptStore receipts;
  private final VersionPinStore pins;
  private final ActionLaneStore lanes;
  private final FencedTableTransaction transaction = new FencedTableTransaction();
  private final Set<Long> publishing = ConcurrentHashMap.newKeySet();
  private final LongSupplier clock;

  public FencedCommitCoordinator(
      CommitReceiptStore receipts, VersionPinStore pins, ActionLaneStore lanes) {
    this(receipts, pins, lanes, System::currentTimeMillis);
  }

  public FencedCommitCoordinator(
      CommitReceiptStore receipts,
      VersionPinStore pins,
      ActionLaneStore lanes,
      LongSupplier clock) {
    this.receipts = Objects.requireNonNull(receipts, "receipts");
    this.pins = Objects.requireNonNull(pins, "pins");
    this.lanes = Objects.requireNonNull(lanes, "lanes");
    this.clock = Objects.requireNonNull(clock, "clock");
  }

  public enum CommitOutcome {
    COMMITTED,
    SEALED_ABORTED,
    RECONCILE_REQUIRED,
    RECONCILED_PUBLISHED,
    RECONCILED_NOT_PUBLISHED,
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
    requireIndependentTransaction();
    Objects.requireNonNull(committer, "committer");
    Objects.requireNonNull(probe, "probe");
    if (!publishing.add(tableId)) {
      return CommitOutcome.INDETERMINATE_RETRY;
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
                    return CommitOutcome.SEALED_ABORTED;
                  case COMMITTED:
                    return CommitOutcome.COMMITTED;
                  default:
                    break;
                }
                long intentEpoch = receipt.isBound() ? receipt.getShardEpoch() : shardEpoch;
                long now = clock.getAsLong();
                if (draining.getAsBoolean()
                    || TableTransitions.blocksManagedCommit(session, tableId, processId)
                    || TableBlocker.conflict(
                        BlockableOperation.OPTIMIZE,
                        getMapper(session, TableBlockerMapper.class)
                            .selectBlockers(
                                id.getCatalog(), id.getDatabase(), id.getTableName(), now))) {
                  receipts.markSealed(
                      tableId, processId, intentEpoch, commitToken, now, shardEpoch);
                  return CommitOutcome.SEALED_ABORTED;
                }
                receipts.markInFlight(
                    tableId, processId, intentEpoch, commitToken, now, shardEpoch);
                return null;
              });
      if (admission != null) {
        return admission;
      }

      try {
        committer.commit();
      } catch (Exception failure) {
        LOG.debug("Publication uncertain for table {} process {}", tableId, processId, failure);
        return probeAndFinalize(tableId, processId, shardEpoch, table, probe);
      }
      return finalizeReceipt(tableId, processId, shardEpoch, true, CommitOutcome.COMMITTED);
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
    requireIndependentTransaction();
    if (!publishing.add(tableId)) {
      return CommitOutcome.INDETERMINATE_RETRY;
    }
    try {
      return probeAndFinalize(tableId, processId, shardEpoch, table, probe);
    } finally {
      publishing.remove(tableId);
    }
  }

  private CommitOutcome probeAndFinalize(
      long tableId,
      long processId,
      long shardEpoch,
      AmoroTable<?> table,
      CommitPublicationProbe probe) {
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
      return terminalOutcome(
          getAs(TableProcessMapper.class, mapper -> mapper.getProcessMeta(processId)));
    }
    ProbeOutcome outcome;
    try {
      outcome = probe.probe(table, receipt);
    } catch (RuntimeException failure) {
      LOG.debug("Publication probe failed for table {} process {}", tableId, processId, failure);
      return CommitOutcome.INDETERMINATE_RETRY;
    }
    switch (outcome) {
      case PUBLISHED:
        return finalizeReceipt(
            tableId, processId, shardEpoch, true, CommitOutcome.RECONCILED_PUBLISHED);
      case NOT_PUBLISHED:
        return finalizeReceipt(
            tableId, processId, shardEpoch, false, CommitOutcome.RECONCILED_NOT_PUBLISHED);
      default:
        return CommitOutcome.INDETERMINATE_RETRY;
    }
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
      long tableId, long processId, long shardEpoch, boolean published, CommitOutcome outcome) {
    return transaction.execute(
        tableId,
        shardEpoch,
        session -> {
          TableProcessMeta process = process(session, tableId, processId);
          if (process.getStatus() != ProcessStatus.RUNNING) {
            return terminalOutcome(process);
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
          TableProcessMapper mapper = getMapper(session, TableProcessMapper.class);
          if (mapper.updateProcessIfVersion(
                  tableId,
                  processId,
                  process.getExternalProcessIdentifier(),
                  published
                      ? TableTransitions.committedStatus(session, tableId, processId)
                      : TableTransitions.unpublishedStatus(
                          session, tableId, processId, ProcessStatus.FAILED),
                  "committing",
                  process.getRetryNumber(),
                  now,
                  published ? null : "Commit publication ruled out",
                  process.getProcessParameters(),
                  process.getSummary(),
                  process.getStateVersion())
              != 1) {
            throw new RuntimeStateConflictException(tableId, "table_process");
          }
          pins.removePin(tableId, processId, shardEpoch);
          lanes.removeLane(tableId, processId, shardEpoch);
          if (!TableTransitions.hasManagedCheckpoint(session, tableId, processId)) {
            receipts.clearTerminalReceipt(tableId, processId, intentEpoch, shardEpoch);
          }
          return outcome;
        });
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
