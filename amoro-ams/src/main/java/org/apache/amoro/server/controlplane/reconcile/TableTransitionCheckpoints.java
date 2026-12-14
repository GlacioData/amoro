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

package org.apache.amoro.server.controlplane.reconcile;

import static org.apache.amoro.server.controlplane.optimizing.OptimizingRecoveryCoordinator.projectStatusCode;
import static org.apache.amoro.server.controlplane.optimizing.OptimizingRecoveryCoordinator.updateCheckpoint;

import org.apache.amoro.controlplane.spi.ActionDescriptor;
import org.apache.amoro.controlplane.spi.ActionUrgency;
import org.apache.amoro.controlplane.spi.ExecutionMode;
import org.apache.amoro.controlplane.spi.TableActionClass;
import org.apache.amoro.controlplane.spi.TableVersionStamp;
import org.apache.amoro.exception.RuntimeStateConflictException;
import org.apache.amoro.optimizing.OptimizingType;
import org.apache.amoro.process.ProcessStatus;
import org.apache.amoro.server.controlplane.commit.FencedTableTransaction;
import org.apache.amoro.server.controlplane.envelope.ControlPhase;
import org.apache.amoro.server.controlplane.envelope.TableControlEnvelope;
import org.apache.amoro.server.controlplane.optimizing.ManagedOptimizingProcess;
import org.apache.amoro.server.controlplane.optimizing.OptimizingProjectionPolicy;
import org.apache.amoro.server.controlplane.optimizing.OptimizingRecoveryCoordinator;
import org.apache.amoro.server.persistence.NestedSqlSession;
import org.apache.amoro.server.persistence.PersistentBase;
import org.apache.amoro.server.persistence.TableRuntimeState;
import org.apache.amoro.server.persistence.mapper.TableProcessMapper;
import org.apache.amoro.server.persistence.mapper.TableRuntimeMapper;

import javax.annotation.Nullable;

/** Package-private managed checkpoint and projection helpers for {@link TableTransitions}. */
final class TableTransitionCheckpoints extends PersistentBase {

  private TableTransitionCheckpoints() {}

  static boolean requestPlanningCancellation(TableControlEnvelope envelope, long processId) {
    long tableId = envelope.getTableId();
    long epoch = envelope.getShardEpoch();
    return new FencedTableTransaction()
        .execute(
            tableId,
            epoch,
            session -> {
              if (envelope.isDetached() || envelope.getShardEpoch() != epoch) {
                return false;
              }
              TableRuntimeMapper mapper = getMapper(session, TableRuntimeMapper.class);
              TableRuntimeState state = mapper.getCurrentState(tableId, TableTransitions.STATE_KEY);
              if (state == null) {
                return false;
              }
              LifecycleCheckpoint current = LifecycleCheckpoint.decode(state);
              if (current.processId != processId || current.phase != ControlPhase.PLANNING) {
                return false;
              }
              if (!current.cancelRequested) {
                LifecycleCheckpoint requested = current.at(current.phase);
                requested.cancelRequested = true;
                updateCheckpoint(mapper, tableId, state, requested);
              }
              return true;
            });
  }

  static void writeManagedPhase(
      NestedSqlSession session,
      ManagedOptimizingProcess process,
      ControlPhase phase,
      boolean cancelRequested,
      ProcessStatus outcome) {
    writeManagedPhase(session, process, phase, cancelRequested, outcome, false);
  }

  static void writeManagedPhase(
      NestedSqlSession session,
      ManagedOptimizingProcess process,
      ControlPhase phase,
      boolean cancelRequested,
      ProcessStatus outcome,
      boolean recoveryReplay) {
    writeManagedPhase(
        session,
        process,
        phase,
        cancelRequested,
        outcome,
        recoveryReplay,
        process.canCommitCanceled());
  }

  static void writeManagedCancellation(
      NestedSqlSession session, ManagedOptimizingProcess process, boolean commitPartial) {
    writeManagedPhase(session, process, process.getPhase(), true, null, false, commitPartial);
  }

  private static void writeManagedPhase(
      NestedSqlSession session,
      ManagedOptimizingProcess process,
      ControlPhase phase,
      boolean cancelRequested,
      ProcessStatus outcome,
      boolean recoveryReplay,
      boolean commitPartial) {
    TableControlEnvelope envelope = process.getEnvelope();
    long id = envelope.getTableId();
    long pid = process.getProcessId();
    TableRuntimeMapper mapper = getMapper(session, TableRuntimeMapper.class);
    TableRuntimeState saved = mapper.getCurrentState(id, TableTransitions.STATE_KEY);
    LifecycleCheckpoint current =
        saved == null ? LifecycleCheckpoint.initial(envelope) : LifecycleCheckpoint.decode(saved);
    if (current.processId != pid && current.phase.isBusy()) {
      throw new RuntimeStateConflictException(id, TableTransitions.STATE_KEY);
    }
    TableActionClass transitionActionClass = process.getActionClass();
    boolean optimizing = OptimizingProjectionPolicy.allowStatusProjection(transitionActionClass);
    LifecycleCheckpoint next =
        current.processId == pid
            ? current.at(phase)
            : current.recovered(
                phase,
                pid,
                ActionDescriptor.builder(
                        process.getActionClass(),
                        optimizing
                            ? process.getOptimizingType().name()
                            : transitionActionClass.defaultActionName(),
                        ActionUrgency.REWRITE)
                    .requiredCapability(process.getCapabilityTag())
                    .build(),
                TableVersionStamp.empty(),
                ExecutionMode.OPTIMIZER_TASKS);
    next.cancelRequested = cancelRequested;
    next.commitOnCancel = commitPartial;
    next.recoveryReplay |= recoveryReplay;
    next.optimizingType = optimizing ? process.getOptimizingType() : null;
    if (outcome != null) {
      next.commitStatus = outcome;
    }
    updateCheckpoint(mapper, id, saved, next);
    if (!optimizing) {
      projectNonOptimizingAfterCommit(session, envelope, process.getShardEpoch(), pid, phase);
      return;
    }
    projectStatusCode(
        session, mapper, id, process.getShardEpoch(), phase, next.optimizingType, 0, envelope);
    NestedSqlSession.registerAfterCommit(
        () ->
            envelope.projectManagedProcess(
                process.getSpecGeneration(),
                process.getShardEpoch(),
                pid,
                phase,
                next.optimizingType));
  }

  static void checkpointRecoveredDrain(
      NestedSqlSession session,
      TableControlEnvelope envelope,
      long pid,
      long epoch,
      OptimizingType type,
      ProcessStatus outcome) {
    long tableId = envelope.getTableId();
    TableRuntimeMapper mapper = getMapper(session, TableRuntimeMapper.class);
    TableRuntimeState saved = mapper.getCurrentState(tableId, TableTransitions.STATE_KEY);
    LifecycleCheckpoint next;
    if (saved == null) {
      next =
          LifecycleCheckpoint.initial(envelope)
              .recovered(
                  ControlPhase.DRAINING,
                  pid,
                  null,
                  TableVersionStamp.empty(),
                  ExecutionMode.OPTIMIZER_TASKS);
    } else {
      LifecycleCheckpoint current = LifecycleCheckpoint.decode(saved);
      if (current.processId != pid) {
        throw new RuntimeStateConflictException(tableId, TableTransitions.STATE_KEY);
      }
      next = current.at(ControlPhase.DRAINING);
    }
    TableActionClass transitionActionClass = resolveProcessActionClass(session, next, pid);
    boolean optimizing = OptimizingProjectionPolicy.allowStatusProjection(transitionActionClass);
    next.optimizingType = optimizing ? type : null;
    next.commitStatus = outcome;
    updateCheckpoint(mapper, tableId, saved, next);
    if (!optimizing) {
      projectNonOptimizingAfterCommit(session, envelope, epoch, pid, ControlPhase.DRAINING);
      return;
    }
    projectStatusCode(session, mapper, tableId, epoch, ControlPhase.DRAINING, type, 0, envelope);
    NestedSqlSession.registerAfterCommit(
        () -> {
          envelope.setActiveProcessId(pid);
          envelope.projectOptimizingState(ControlPhase.DRAINING, type, 0);
        });
  }

  static void projectManagedIdle(
      NestedSqlSession session,
      long tableId,
      long pid,
      long epoch,
      int urgency,
      TableControlEnvelope envelope) {
    TableRuntimeMapper mapper = getMapper(session, TableRuntimeMapper.class);
    TableRuntimeState saved = mapper.getCurrentState(tableId, TableTransitions.STATE_KEY);
    LifecycleCheckpoint current = saved == null ? null : LifecycleCheckpoint.decode(saved);
    TableActionClass transitionActionClass =
        pid == 0 && (current == null || current.action == null)
            ? TableActionClass.REWRITE_DATA
            : resolveProcessActionClass(session, current, pid);
    if (current != null) {
      if (current.phase.isBusy() && current.processId != pid) {
        throw new RuntimeStateConflictException(tableId, TableTransitions.STATE_KEY);
      }
      updateCheckpoint(mapper, tableId, saved, current.idle(false));
    }
    if (!OptimizingProjectionPolicy.allowStatusProjection(transitionActionClass)) {
      projectNonOptimizingAfterCommit(session, envelope, epoch, 0L, ControlPhase.IDLE);
      return;
    }
    projectStatusCode(session, mapper, tableId, epoch, ControlPhase.IDLE, null, urgency, envelope);
    if (envelope != null) {
      NestedSqlSession.registerAfterCommit(
          () -> {
            envelope.setActiveProcessId(0);
            envelope.setActiveExecutionMode(null);
            envelope.projectOptimizingState(ControlPhase.IDLE, null, urgency);
          });
    }
  }

  static boolean blocksManagedCommit(NestedSqlSession session, long tableId, long pid) {
    LifecycleCheckpoint current = readCheckpoint(session, tableId);
    return current != null
        && current.processId == pid
        && (current.phase == ControlPhase.DRAINING || current.discardsCommit());
  }

  static boolean hasManagedCheckpoint(NestedSqlSession session, long tableId, long pid) {
    LifecycleCheckpoint current = readCheckpoint(session, tableId);
    return current != null && current.processId == pid && current.optimizingType != null;
  }

  static boolean hasManagedCancellation(NestedSqlSession session, long tableId, long pid) {
    LifecycleCheckpoint current = readCheckpoint(session, tableId);
    return current != null && current.processId == pid && current.discardsCommit();
  }

  static ProcessStatus committedStatus(NestedSqlSession session, long tableId, long pid) {
    LifecycleCheckpoint current = readCheckpoint(session, tableId);
    return current != null && current.processId == pid
        ? current.commitStatus
        : ProcessStatus.SUCCESS;
  }

  static ProcessStatus unpublishedStatus(
      NestedSqlSession session, long tableId, long pid, ProcessStatus fallback) {
    LifecycleCheckpoint current = readCheckpoint(session, tableId);
    if (current == null || current.processId != pid) {
      return fallback;
    }
    if (current.cancelRequested) {
      return ProcessStatus.CLOSED;
    }
    return current.commitStatus == ProcessStatus.SUCCESS ? fallback : current.commitStatus;
  }

  static LifecycleCheckpoint readCheckpoint(NestedSqlSession session, long tableId) {
    TableRuntimeState state =
        getMapper(session, TableRuntimeMapper.class)
            .getCurrentState(tableId, TableTransitions.STATE_KEY);
    return state == null ? null : LifecycleCheckpoint.decode(state);
  }

  private static void projectNonOptimizingAfterCommit(
      NestedSqlSession session,
      @Nullable TableControlEnvelope envelope,
      long epoch,
      long pid,
      ControlPhase phase) {
    if (envelope != null) {
      long generation = envelope.getSpecGeneration();
      ExecutionMode mode = pid > 0L ? ExecutionMode.OPTIMIZER_TASKS : null;
      session.afterCommit(
          () -> envelope.projectManagedNonOptimizingProcess(generation, epoch, pid, phase, mode));
    }
  }

  static LifecycleCheckpoint cancelCheckpoint(
      LifecycleCheckpoint current, ControlPhase phase, boolean forceCancel) {
    LifecycleCheckpoint next = current.at(phase);
    if (forceCancel) {
      next.cancelRequested = true;
    }
    next.commitOnCancel = false;
    return next;
  }

  private static TableActionClass resolveProcessActionClass(
      NestedSqlSession session, @Nullable LifecycleCheckpoint checkpoint, long pid) {
    return TableTransitions.actionClass(
        checkpoint,
        pid > 0 && (checkpoint == null || checkpoint.action == null)
            ? getMapper(session, TableProcessMapper.class).getProcessMeta(pid)
            : null);
  }

  static void recordCommitStage(
      TableLifecycleController table,
      LifecycleCheckpoint current,
      String stage,
      long startNanos,
      String outcome,
      long committingSince,
      boolean completed) {
    OptimizingRecoveryCoordinator.recordCommitStage(
        TableTransitions.LOG,
        table.runtime,
        current.processId,
        current.optimizingType,
        current.recoveryReplay,
        TableTransitions.actionClass(current, null),
        stage,
        startNanos,
        outcome,
        committingSince,
        completed,
        "process_lock_wait".equals(stage) ? System.currentTimeMillis() : -1L);
  }
}
