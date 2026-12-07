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
import org.apache.amoro.exception.RuntimeStateConflictException;
import org.apache.amoro.process.ProcessStatus;
import org.apache.amoro.server.controlplane.persistence.CommitReceiptStore;
import org.apache.amoro.server.controlplane.reconcile.TableTransitions;
import org.apache.amoro.server.optimizing.OptimizingStatus;
import org.apache.amoro.server.persistence.NestedSqlSession;
import org.apache.amoro.server.persistence.PersistentBase;
import org.apache.amoro.server.persistence.TableRuntimeState;
import org.apache.amoro.server.persistence.mapper.OptimizingProcessMapper;
import org.apache.amoro.server.persistence.mapper.TableProcessMapper;
import org.apache.amoro.server.persistence.mapper.TableRuntimeMapper;
import org.apache.amoro.server.process.TableProcessMeta;

import java.util.concurrent.TimeUnit;
import java.util.function.LongSupplier;

/** Normalizes the legacy optimizing owner row before a new process may be planned. */
public final class OwnerReconciler extends PersistentBase {
  static final String OWNER_KEY = "process_id";
  private static final long STALE_MILLIS = TimeUnit.MINUTES.toMillis(15);
  private final FencedOptimizingTransaction transaction = new FencedOptimizingTransaction();
  private final CommitReceiptStore receipts;
  private final LongSupplier clock;

  public OwnerReconciler(CommitReceiptStore receipts, LongSupplier clock) {
    this.receipts = receipts;
    this.clock = clock;
  }

  public boolean normalize(long tableId, long epoch) {
    for (int attempt = 0; attempt < 3; attempt++) {
      try {
        return transaction.execute(
            tableId, epoch, session -> normalizeLocked(session, tableId, epoch));
      } catch (OwnerChanged retry) {
        // Reread both the owner and the process in a fresh transaction.
      }
    }
    return false;
  }

  private boolean normalizeLocked(NestedSqlSession session, long tableId, long epoch) {
    TableRuntimeMapper runtime = getMapper(session, TableRuntimeMapper.class);
    TableRuntimeState owner = runtime.getCurrentState(tableId, OWNER_KEY);
    long pid = ownerId(owner);
    if (pid == 0) {
      return true;
    }
    receipts.evictCache(tableId);
    CommitReceipt receipt = receipts.loadOrGetReceipt(tableId);
    if (receipt.isBound()
        || TableTransitions.hasManagedCheckpoint(session, tableId, pid)
        || OptimizingStatus.COMMITTING.getCode()
            == runtime.selectRuntime(tableId).getStatusCode()) {
      return false;
    }
    TableProcessMeta process = getMapper(session, TableProcessMapper.class).getProcessMeta(pid);
    if (process != null && process.getTableId() != tableId) {
      return false;
    }
    boolean stale = process != null && isActive(process.getStatus());
    if (stale) {
      long now = clock.getAsLong();
      if (now - process.getCreateTime() < STALE_MILLIS
          || getMapper(session, OptimizingProcessMapper.class).countUnfinishedTasks(tableId, pid)
              != 0) {
        return false;
      }
      updateProcess(session, process, ProcessStatus.FAILED, now, "Stale optimizing owner");
    }
    clearOwner(session, tableId, pid);
    TableTransitions.projectManagedIdle(session, tableId, pid, epoch, stale ? 1 : 0, null);
    return true;
  }

  static long ownerId(TableRuntimeState owner) {
    return owner == null || owner.getStateValue() == null
        ? 0
        : Long.parseLong(owner.getStateValue());
  }

  public static void clearOwner(NestedSqlSession session, long tableId, long pid) {
    TableRuntimeMapper mapper = getMapper(session, TableRuntimeMapper.class);
    TableRuntimeState owner = mapper.getCurrentState(tableId, OWNER_KEY);
    if (ownerId(owner) != 0
        && (ownerId(owner) != pid
            || mapper.setStateValueIfVersion(tableId, OWNER_KEY, owner.getStateVersion(), "0")
                != 1)) {
      throw new OwnerChanged(tableId, OWNER_KEY);
    }
  }

  static void updateProcess(
      NestedSqlSession session,
      TableProcessMeta process,
      ProcessStatus status,
      long time,
      String reason) {
    if (getMapper(session, TableProcessMapper.class)
            .updateProcessIfVersion(
                process.getTableId(),
                process.getProcessId(),
                process.getExternalProcessIdentifier(),
                status,
                process.getProcessStage(),
                process.getRetryNumber(),
                time,
                reason,
                process.getProcessParameters(),
                process.getSummary(),
                process.getStateVersion())
        != 1) {
      throw new OwnerChanged(process.getTableId(), "table_process");
    }
  }

  static boolean isActive(ProcessStatus state) {
    return state == ProcessStatus.RUNNING
        || state == ProcessStatus.PENDING
        || state == ProcessStatus.SUBMITTED
        || state == ProcessStatus.CANCELING;
  }

  private static final class OwnerChanged extends RuntimeStateConflictException {
    private OwnerChanged(long tableId, String stateKey) {
      super(tableId, stateKey);
    }
  }
}
