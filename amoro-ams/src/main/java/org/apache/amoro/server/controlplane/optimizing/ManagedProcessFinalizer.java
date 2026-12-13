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

package org.apache.amoro.server.controlplane.optimizing;

import org.apache.amoro.controlplane.spi.CommitReceipt;
import org.apache.amoro.controlplane.spi.TableActionClass;
import org.apache.amoro.exception.RuntimeStateConflictException;
import org.apache.amoro.optimizing.OptimizingType;
import org.apache.amoro.process.ProcessStatus;
import org.apache.amoro.server.controlplane.commit.FencedCommitCoordinator;
import org.apache.amoro.server.controlplane.commit.FencedCommitCoordinator.CommitOutcome;
import org.apache.amoro.server.controlplane.envelope.TableControlEnvelope;
import org.apache.amoro.server.controlplane.persistence.ActionLaneStore;
import org.apache.amoro.server.controlplane.persistence.CommitReceiptStore;
import org.apache.amoro.server.controlplane.persistence.VersionPinStore;
import org.apache.amoro.server.controlplane.reconcile.TableTransitions;
import org.apache.amoro.server.persistence.NestedSqlSession;
import org.apache.amoro.server.persistence.PersistentBase;
import org.apache.amoro.server.persistence.mapper.OptimizingProcessMapper;
import org.apache.amoro.server.persistence.mapper.TableProcessMapper;
import org.apache.amoro.server.persistence.mapper.TableRuntimeMapper;
import org.apache.amoro.server.process.TableProcessMeta;

import java.util.Collections;
import java.util.function.Consumer;

/** Settles the durable owner, tasks and publication fence in one transaction. */
public final class ManagedProcessFinalizer extends PersistentBase {
  private final FencedOptimizingTransaction transaction = new FencedOptimizingTransaction();
  private final FencedCommitCoordinator commits;
  private final CommitReceiptStore receipts;
  private final VersionPinStore pins;
  private final ActionLaneStore lanes;

  public ManagedProcessFinalizer(
      FencedCommitCoordinator commits,
      CommitReceiptStore receipts,
      VersionPinStore pins,
      ActionLaneStore lanes) {
    this.commits = commits;
    this.receipts = receipts;
    this.pins = pins;
    this.lanes = lanes;
  }

  /** Called after locking the table identifier and runtime in the drop transaction. */
  public static void closeDroppedTable(NestedSqlSession session, long tableId) {
    TableProcessMapper processes = getMapper(session, TableProcessMapper.class);
    OptimizingProcessMapper tasks = getMapper(session, OptimizingProcessMapper.class);
    long now = System.currentTimeMillis();
    String reason = "Table dropped";
    for (TableProcessMeta process :
        processes.selectActiveProcesses(Collections.singletonList(tableId))) {
      if (process
          .resolveActionClassOptional()
          .map(TableActionClass::isOptimizingLane)
          .orElse(false)) {
        tasks.cancelUnfinishedTasksFenced(tableId, process.getProcessId(), now, reason);
        OwnerReconciler.updateProcess(session, process, ProcessStatus.CLOSED, now, reason);
      }
    }
  }

  CommitOutcome settleOutcome(
      TableControlEnvelope envelope,
      long pid,
      long epoch,
      CommitOutcome outcome,
      ProcessStatus status,
      Runnable afterCommit) {
    if (outcome == CommitOutcome.INDETERMINATE_RETRY
        || outcome == CommitOutcome.RECONCILE_REQUIRED
        || outcome == CommitOutcome.CONCURRENT_PUBLISH_RETRY
        || outcome == CommitOutcome.RETRY_NORMAL_COMMIT) {
      return outcome;
    }
    CommitOutcome settled =
        settle(envelope, pid, epoch, status, "Optimizing lifecycle settled", afterCommit);
    return settled == CommitOutcome.RECONCILE_REQUIRED ? settled : outcome;
  }

  boolean checkpointRecoveryDrain(
      TableControlEnvelope envelope,
      long pid,
      long epoch,
      OptimizingType type,
      ProcessStatus outcome) {
    long id = envelope.getTableId();
    return transaction.execute(
        id,
        epoch,
        session -> {
          receipts.evictCache(id);
          CommitReceipt receipt = receipts.loadOrGetReceipt(id);
          if (receipt.isInFlight()) {
            return false;
          }
          if (receipt.isBound() && receipt.getProcessId() != pid) {
            throw new RuntimeStateConflictException(id, CommitReceiptStore.STATE_KEY);
          }
          TableRuntimeMapper mapper = getMapper(session, TableRuntimeMapper.class);
          if (mapper.getCurrentState(id, TableTransitions.STATE_KEY) == null
              && OwnerReconciler.ownerId(mapper.getCurrentState(id, OwnerReconciler.OWNER_KEY))
                  != pid) {
            throw new RuntimeStateConflictException(id, OwnerReconciler.OWNER_KEY);
          }
          TableTransitions.checkpointRecoveredDrain(session, envelope, pid, epoch, type, outcome);
          return true;
        });
  }

  public CommitOutcome settle(
      TableControlEnvelope envelope,
      long pid,
      long epoch,
      ProcessStatus drainStatus,
      String reason,
      Runnable afterCommit) {
    return settleInternal(
        envelope, pid, epoch, drainStatus, reason, false, null, null, afterCommit);
  }

  CommitOutcome settleWithOwnerGuard(
      TableControlEnvelope envelope,
      long pid,
      long epoch,
      ProcessStatus drainStatus,
      String reason,
      Consumer<NestedSqlSession> ownerGuard,
      Runnable afterCommit) {
    return settleInternal(
        envelope, pid, epoch, drainStatus, reason, false, ownerGuard, null, afterCommit);
  }

  CommitOutcome settle(
      TableControlEnvelope envelope,
      long pid,
      long epoch,
      ProcessStatus drainStatus,
      String reason,
      Consumer<NestedSqlSession> beforeIdle,
      Runnable afterCommit) {
    return settleInternal(
        envelope, pid, epoch, drainStatus, reason, false, null, beforeIdle, afterCommit);
  }

  CommitOutcome settleMissingProcess(
      TableControlEnvelope envelope, long pid, long epoch, Runnable afterCommit) {
    return settleInternal(
        envelope,
        pid,
        epoch,
        ProcessStatus.CLOSED,
        "Missing optimizing process record",
        true,
        null,
        null,
        afterCommit);
  }

  void normalizePlanningWithoutProcess(TableControlEnvelope envelope, long epoch) {
    long tableId = envelope.getTableId();
    transaction.execute(
        tableId,
        epoch,
        session -> {
          TableTransitions.projectManagedIdle(session, tableId, 0L, epoch, 0, envelope);
          return null;
        });
  }

  private CommitOutcome settleInternal(
      TableControlEnvelope envelope,
      long pid,
      long epoch,
      ProcessStatus drainStatus,
      String reason,
      boolean allowMissingProcess,
      Consumer<NestedSqlSession> ownerGuard,
      Consumer<NestedSqlSession> beforeIdle,
      Runnable afterCommit) {
    long tableId = envelope.getTableId();
    return transaction.execute(
        tableId,
        epoch,
        session -> {
          if (ownerGuard != null) {
            ownerGuard.accept(session);
          }
          TableProcessMeta process =
              getMapper(session, TableProcessMapper.class).getProcessMeta(pid);
          if (process == null) {
            if (!allowMissingProcess) {
              throw new RuntimeStateConflictException(tableId, "table_process");
            }
          } else if (process.getTableId() != tableId) {
            throw new RuntimeStateConflictException(tableId, "table_process");
          }
          receipts.evictCache(tableId);
          CommitReceipt receipt = receipts.loadOrGetReceipt(tableId);
          boolean active = process != null && OwnerReconciler.isActive(process.getStatus());
          CommitOutcome outcome = CommitOutcome.SEALED_ABORTED;
          if (active || receipt.isBound()) {
            String token =
                receipt.isBound()
                    ? receipt.getCommitToken()
                    : CommitReceipt.defaultCommitToken(pid);
            outcome = commits.sealOnDrain(tableId, pid, epoch, token);
            if (outcome == CommitOutcome.RECONCILE_REQUIRED) {
              return outcome;
            }
            receipts.clearTerminalReceipt(
                tableId, pid, receipt.isBound() ? receipt.getShardEpoch() : epoch, epoch);
          }
          if (active) {
            long now = System.currentTimeMillis();
            getMapper(session, OptimizingProcessMapper.class)
                .cancelUnfinishedTasksFenced(tableId, pid, now, reason);
            OwnerReconciler.updateProcess(
                session,
                process,
                TableTransitions.unpublishedStatus(session, tableId, pid, drainStatus),
                now,
                reason);
          }
          if (beforeIdle != null) {
            beforeIdle.accept(session);
          }
          pins.removePin(tableId, pid, epoch);
          lanes.removeLane(tableId, pid, epoch);
          OwnerReconciler.clearOwner(session, tableId, pid);
          TableTransitions.projectManagedIdle(session, tableId, pid, epoch, 0, envelope);
          NestedSqlSession.registerAfterCommit(afterCommit);
          return outcome;
        });
  }
}
