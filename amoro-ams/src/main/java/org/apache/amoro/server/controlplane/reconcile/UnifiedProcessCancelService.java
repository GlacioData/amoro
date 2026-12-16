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

import org.apache.amoro.ServerTableIdentifier;
import org.apache.amoro.TableFormat;
import org.apache.amoro.controlplane.spi.ExecutionMode;
import org.apache.amoro.controlplane.spi.VersionPin;
import org.apache.amoro.exception.ObjectNotExistsException;
import org.apache.amoro.exception.RuntimeStateConflictException;
import org.apache.amoro.process.ProcessStatus;
import org.apache.amoro.server.AmoroManagementConf;
import org.apache.amoro.server.controlplane.commit.FencedTableTransaction;
import org.apache.amoro.server.controlplane.envelope.ControlPhase;
import org.apache.amoro.server.controlplane.persistence.ActionLaneEntry;
import org.apache.amoro.server.controlplane.persistence.ActionLaneStore;
import org.apache.amoro.server.controlplane.persistence.ProcessChannelResolver;
import org.apache.amoro.server.controlplane.persistence.ProcessRecoveryEvidence;
import org.apache.amoro.server.controlplane.persistence.VersionPinStore;
import org.apache.amoro.server.controlplane.scheduler.AsyncExternalActionTracker;
import org.apache.amoro.server.persistence.NestedSqlSession;
import org.apache.amoro.server.persistence.PersistentBase;
import org.apache.amoro.server.persistence.TableRuntimeMeta;
import org.apache.amoro.server.persistence.TableRuntimeState;
import org.apache.amoro.server.persistence.mapper.TableMetaMapper;
import org.apache.amoro.server.persistence.mapper.TableProcessMapper;
import org.apache.amoro.server.persistence.mapper.TableRuntimeMapper;
import org.apache.amoro.server.process.TableProcessMeta;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * Unified 3-channel, epoch-fenced cancellation orchestrator shared by Dashboard REST and Thrift RPC
 * entrypoints.
 *
 * <p>Enforces ownership verification prior to idempotency, rejects non-local shard mutations
 * outside {@link FencedTableTransaction}, handles pre-row {@code PLANNING}, single-owner 3-channel
 * states ({@code OPTIMIZER_TASKS}, {@code LOCAL_AMS_MAINTENANCE}, {@code EXTERNAL_ASYNC_ENGINE}),
 * and preserves per-PID isolation when {@code legacyRecoveryBarrierActive} is set.
 */
public class UnifiedProcessCancelService extends PersistentBase {

  private static final Logger LOG = LoggerFactory.getLogger(UnifiedProcessCancelService.class);
  private static final int MAX_CAS_RETRIES = 3;
  private static final String CANCELING_STAGE = "canceling";
  private static final String FINISHED_STAGE = "finished";

  public static final String DEFAULT_CANCEL_REASON = "Cancellation requested";
  public static final String PREPARED_CANCEL_REASON = "Canceled before dispatch";

  private final FencedTableTransaction transaction = new FencedTableTransaction();
  private final ShardOwnershipVerifier shardOwnershipVerifier;
  private final ActionLaneStore actionLaneStore;
  private final VersionPinStore versionPinStore;
  private final OptimizingCanceller optimizingCanceller;
  private final LocalMaintenanceCanceller localMaintenanceCanceller;
  private final RemoteProcessCanceller remoteProcessCanceller;
  private final TableMailboxWaker tableMailboxWaker;
  private final PlanningProcessMatcher planningProcessMatcher;
  private final ProcessTableLocator processTableLocator;
  private final int maxRetryCount;

  public UnifiedProcessCancelService() {
    this(builder());
  }

  private UnifiedProcessCancelService(Builder builder) {
    this.shardOwnershipVerifier = builder.shardOwnershipVerifier;
    this.actionLaneStore = builder.actionLaneStore;
    this.versionPinStore = builder.versionPinStore;
    this.optimizingCanceller = builder.optimizingCanceller;
    this.localMaintenanceCanceller = builder.localMaintenanceCanceller;
    this.remoteProcessCanceller = builder.remoteProcessCanceller;
    this.tableMailboxWaker = builder.tableMailboxWaker;
    this.planningProcessMatcher = builder.planningProcessMatcher;
    this.processTableLocator =
        builder.processTableLocator != null
            ? builder.processTableLocator
            : this::findPlanningTableIdFromPersistedStates;
    this.maxRetryCount = builder.maxRetryCount;
  }

  public static Builder builder() {
    return new Builder();
  }

  /**
   * Cancels {@code processId} after strictly verifying ownership against {@code tableId} and local
   * shard ownership.
   */
  public void cancel(long tableId, long processId) {
    if (tableId <= 0L) {
      throw new IllegalArgumentException("tableId must be positive: " + tableId);
    }
    if (processId <= 0L) {
      throw new IllegalArgumentException("processId must be positive: " + processId);
    }

    // Ownership verification MUST precede shard checks and terminal idempotency so a foreign
    // processId (even already terminal) is always rejected.
    actionLaneStore.evictCache(tableId);
    TableProcessMeta initialMeta =
        getAs(TableProcessMapper.class, mapper -> mapper.getProcessMeta(processId));
    LifecycleCheckpoint initialCheckpoint = loadCheckpoint(tableId);
    List<ActionLaneEntry> initialLanes = actionLaneStore.loadOrGetActiveLanes(tableId);

    if (initialMeta != null) {
      if (initialMeta.getTableId() != tableId) {
        throw new IllegalArgumentException(
            String.format(
                "Process %d belongs to table %d, not table %d",
                processId, initialMeta.getTableId(), tableId));
      }
    } else if (!ownsPreRowPlanning(tableId, processId, initialCheckpoint, initialLanes)) {
      throw new ObjectNotExistsException(
          String.format("Process %d for table %d", processId, tableId));
    }

    // Shard ownership MUST be verified outside FencedTableTransaction before locking table_runtime
    // and before any idempotent terminal short-circuit.
    verifyLocalShard(tableId);

    if (initialMeta != null && isTerminalForCancel(initialMeta, initialCheckpoint, initialLanes)) {
      return;
    }

    ServerTableIdentifier tableIdentifier =
        getAs(TableMetaMapper.class, mapper -> mapper.getTableIdentifier(tableId));
    TableFormat tableFormat = tableIdentifier == null ? null : tableIdentifier.getFormat();

    for (int attempt = 0; attempt < MAX_CAS_RETRIES; attempt++) {
      TableRuntimeMeta runtimeMeta =
          getAs(TableRuntimeMapper.class, mapper -> mapper.selectRuntime(tableId));
      if (runtimeMeta == null) {
        throw new ObjectNotExistsException("Table runtime " + tableId);
      }
      long expectedEpoch = runtimeMeta.getShardEpoch();
      verifyLocalShard(tableId);
      try {
        boolean completed =
            transaction.execute(
                tableId,
                expectedEpoch,
                session ->
                    executeCancelInTransaction(
                        session, tableId, processId, expectedEpoch, tableFormat));
        if (completed) {
          return;
        }
      } catch (RuntimeStateConflictException conflict) {
        verifyLocalShard(tableId);
        if (attempt == MAX_CAS_RETRIES - 1) {
          throw conflict;
        }
      }
    }
  }

  /**
   * Resolves the owning table and cancels {@code processId} for Thrift RPC callers that only supply
   * a process ID. Returns {@code false} if {@code processId} cannot be located in persisted process
   * or planning state.
   */
  public boolean cancelByProcessId(long processId) {
    if (processId <= 0L) {
      throw new IllegalArgumentException("processId must be positive: " + processId);
    }
    TableProcessMeta meta =
        getAs(TableProcessMapper.class, mapper -> mapper.getProcessMeta(processId));
    if (meta != null) {
      cancel(meta.getTableId(), processId);
      return true;
    }
    Long planningTableId = processTableLocator.findTableIdByPlanningProcess(processId);
    if (planningTableId == null || planningTableId <= 0L) {
      return false;
    }
    cancel(planningTableId, processId);
    return true;
  }

  private boolean executeCancelInTransaction(
      NestedSqlSession session,
      long tableId,
      long processId,
      long expectedEpoch,
      @Nullable TableFormat tableFormat) {
    TableRuntimeMapper runtimeMapper = getMapper(session, TableRuntimeMapper.class);
    TableProcessMapper processMapper = getMapper(session, TableProcessMapper.class);

    actionLaneStore.evictCache(tableId);
    versionPinStore.evictCache(tableId);

    TableRuntimeState checkpointRow =
        runtimeMapper.getCurrentState(tableId, TableTransitions.STATE_KEY);
    LifecycleCheckpoint checkpoint =
        checkpointRow == null ? null : LifecycleCheckpoint.decode(checkpointRow);
    TableProcessMeta meta = processMapper.getProcessMeta(processId);
    List<ActionLaneEntry> lanes = actionLaneStore.loadOrGetActiveLanes(tableId);

    if (meta != null) {
      if (meta.getTableId() != tableId) {
        throw new IllegalArgumentException(
            String.format(
                "Process %d belongs to table %d, not table %d",
                processId, meta.getTableId(), tableId));
      }
      if (isTerminalForCancel(meta, checkpoint, lanes)) {
        return true;
      }
      return cancelExistingProcessInTransaction(
          runtimeMapper,
          processMapper,
          tableId,
          expectedEpoch,
          tableFormat,
          checkpointRow,
          checkpoint,
          meta,
          lanes);
    }

    if (!ownsPreRowPlanning(tableId, processId, checkpoint, lanes)) {
      throw new ObjectNotExistsException(
          String.format("Process %d for table %d", processId, tableId));
    }
    return cancelPreRowPlanningInTransaction(
        runtimeMapper, tableId, processId, expectedEpoch, checkpointRow, checkpoint, lanes);
  }

  private boolean cancelPreRowPlanningInTransaction(
      TableRuntimeMapper runtimeMapper,
      long tableId,
      long processId,
      long expectedEpoch,
      @Nullable TableRuntimeState checkpointRow,
      @Nullable LifecycleCheckpoint checkpoint,
      List<ActionLaneEntry> lanes) {
    boolean optimizingPlan = isOptimizingPlanning(checkpoint, lanes, processId);
    if (checkpoint != null
        && checkpoint.getProcessId() == processId
        && (checkpoint.getPhase() == ControlPhase.PLANNING
            || (checkpoint.getPhase() == ControlPhase.IDLE
                && processId > 0L
                && checkpoint.getMode() == null))) {
      LifecycleCheckpoint idle =
          checkpoint.getAction() != null ? checkpoint.afterAction(true) : checkpoint.idle(true);
      idle.cancelRequested = false;
      idle.commitOnCancel = false;
      updateCheckpoint(runtimeMapper, tableId, checkpointRow, idle);
    }
    releaseLaneAndPins(tableId, processId, expectedEpoch, lanes);
    NestedSqlSession.registerAfterCommit(
        () -> {
          if (optimizingPlan) {
            invokeOptimizingCanceller(tableId, processId);
          }
          tableMailboxWaker.wakeUp(tableId);
        });
    return true;
  }

  private boolean cancelExistingProcessInTransaction(
      TableRuntimeMapper runtimeMapper,
      TableProcessMapper processMapper,
      long tableId,
      long expectedEpoch,
      @Nullable TableFormat tableFormat,
      @Nullable TableRuntimeState checkpointRow,
      @Nullable LifecycleCheckpoint checkpoint,
      TableProcessMeta meta,
      List<ActionLaneEntry> lanes) {
    long processId = meta.getProcessId();
    boolean barrierActive = checkpoint != null && checkpoint.isLegacyRecoveryBarrierActive();
    boolean singleOwnerOwnsCheckpoint =
        !barrierActive && checkpoint != null && checkpoint.getProcessId() == processId;

    ProcessRecoveryEvidence evidence =
        singleOwnerOwnsCheckpoint
            ? checkpoint.toRecoveryEvidence(meta.getRetryNumber())
            : ProcessRecoveryEvidence.none();
    ExecutionMode mode =
        resolveExecutionMode(
            meta, tableFormat, evidence, singleOwnerOwnsCheckpoint ? checkpoint : null, lanes);

    // Multi-PID legacy barrier (or a process not owning the active single-owner checkpoint):
    // persist per-PID cancel intent solely on that process row so sibling PIDs stay running across
    // AMS restarts.
    if (!singleOwnerOwnsCheckpoint) {
      if (meta.getStatus() == ProcessStatus.PENDING
          && meta.normalizedExternalProcessIdentifier() == null
          && "unknown_submit_hold".equals(meta.getProcessStage())) {
        finishUnboundProcess(processMapper, meta, expectedEpoch, lanes, holdCancelMessage(meta));
        if (barrierActive
            && processMapper
                .selectNonTerminalProcesses(
                    Collections.singletonList(tableId), tableId, Long.MIN_VALUE, 1)
                .isEmpty()) {
          updateCheckpoint(
              runtimeMapper,
              tableId,
              checkpointRow,
              checkpoint.withLegacyRecoveryBarrierActive(false));
        }
        notifyRemoteCancel(tableId, processId, false);
        return true;
      }
      if (meta.getStatus() != ProcessStatus.CANCELING) {
        persistCancelingStatus(processMapper, tableId, meta);
      }
      NestedSqlSession.registerAfterCommit(
          () -> dispatchChannelCancel(mode, tableId, processId, DEFAULT_CANCEL_REASON));
      return true;
    }

    if (mode == ExecutionMode.EXTERNAL_ASYNC_ENGINE) {
      return cancelSingleOwnerExternalProcess(
          runtimeMapper,
          processMapper,
          tableId,
          expectedEpoch,
          checkpointRow,
          checkpoint,
          meta,
          lanes);
    }

    if (mode == ExecutionMode.LOCAL_AMS_MAINTENANCE) {
      persistCheckpointCancelRequested(runtimeMapper, tableId, checkpointRow, checkpoint, true);
      if (meta.getStatus() != ProcessStatus.CANCELING) {
        persistCancelingStatus(processMapper, tableId, meta);
      }
      NestedSqlSession.registerAfterCommit(
          () ->
              dispatchChannelCancel(
                  ExecutionMode.LOCAL_AMS_MAINTENANCE, tableId, processId, DEFAULT_CANCEL_REASON));
      return true;
    }

    if (mode == ExecutionMode.OPTIMIZER_TASKS) {
      boolean clearCommitOnCancel = checkpoint.getPhase() != ControlPhase.EXECUTING;
      persistCheckpointCancelRequested(
          runtimeMapper, tableId, checkpointRow, checkpoint, clearCommitOnCancel);
      NestedSqlSession.registerAfterCommit(
          () ->
              dispatchChannelCancel(
                  ExecutionMode.OPTIMIZER_TASKS, tableId, processId, DEFAULT_CANCEL_REASON));
      return true;
    }

    persistCheckpointCancelRequested(runtimeMapper, tableId, checkpointRow, checkpoint, true);
    if (meta.getStatus() != ProcessStatus.CANCELING) {
      persistCancelingStatus(processMapper, tableId, meta);
    }
    NestedSqlSession.registerAfterCommit(
        () -> dispatchChannelCancel(null, tableId, processId, DEFAULT_CANCEL_REASON));
    return true;
  }

  private boolean cancelSingleOwnerExternalProcess(
      TableRuntimeMapper runtimeMapper,
      TableProcessMapper processMapper,
      long tableId,
      long expectedEpoch,
      TableRuntimeState checkpointRow,
      LifecycleCheckpoint checkpoint,
      TableProcessMeta meta,
      List<ActionLaneEntry> lanes) {
    long processId = meta.getProcessId();
    String externalId = meta.normalizedExternalProcessIdentifier();
    String remoteState = checkpoint.getRemoteSubmitState();

    if (externalId != null || ProcessRecoveryEvidence.DISPATCHING.equals(remoteState)) {
      // Only the submit worker (or its recovery probe) can settle an in-flight dispatch.
      persistCheckpointCancelRequested(runtimeMapper, tableId, checkpointRow, checkpoint, true);
      boolean alreadyCanceling = meta.getStatus() == ProcessStatus.CANCELING;
      if (externalId != null && !alreadyCanceling) {
        persistCancelingStatus(processMapper, tableId, meta);
      }
      boolean releaseHold =
          alreadyCanceling && ProcessRecoveryEvidence.UNKNOWN_SUBMIT_HOLD.equals(remoteState);
      notifyRemoteCancel(tableId, processId, releaseHold);
      return true;
    }

    String expectedIntentKey =
        ProcessRecoveryEvidence.intentKey(tableId, processId, meta.getRetryNumber());
    boolean prepared =
        meta.getStatus() == ProcessStatus.PENDING
            && ProcessRecoveryEvidence.PREPARED.equals(remoteState)
            && expectedIntentKey.equals(checkpoint.getSubmitIntentKey());
    if (prepared || ProcessRecoveryEvidence.UNKNOWN_SUBMIT_HOLD.equals(remoteState)) {
      finishUnboundProcess(
          processMapper,
          meta,
          expectedEpoch,
          lanes,
          prepared ? PREPARED_CANCEL_REASON : holdCancelMessage(meta));
      LifecycleCheckpoint idle =
          checkpoint.getAction() != null ? checkpoint.afterAction(true) : checkpoint.idle(true);
      idle.cancelRequested = false;
      idle.commitOnCancel = false;
      updateCheckpoint(runtimeMapper, tableId, checkpointRow, idle);
      if (prepared) {
        NestedSqlSession.registerAfterCommit(() -> tableMailboxWaker.wakeUp(tableId));
      } else {
        notifyRemoteCancel(tableId, processId, false);
      }
      return true;
    }

    // Untrusted/mismatched PREPARED or non-PENDING/keyed NONE without externalId:
    // latch cancellation and move to UNKNOWN_SUBMIT_HOLD while preserving submitIntentKey so
    // recovery can probe or hold without replaying or resubmitting.
    LifecycleCheckpoint updated = checkpoint.withCancelRequested(true);
    updated.commitOnCancel = false;
    boolean moveToUnknownSubmitHold =
        ProcessRecoveryEvidence.PREPARED.equals(remoteState)
            || checkpoint.getSubmitIntentKey() != null
            || meta.getStatus() != ProcessStatus.PENDING;
    if (moveToUnknownSubmitHold) {
      updated =
          updated.withRemoteSubmission(
              checkpoint.getSubmitIntentKey(),
              ProcessRecoveryEvidence.UNKNOWN_SUBMIT_HOLD,
              checkpoint.getNextRetryAtMs(),
              System.currentTimeMillis());
    }
    if (!checkpoint.isCancelRequested()
        || checkpoint.commitOnCancel
        || !Objects.equals(checkpoint.getRemoteSubmitState(), updated.getRemoteSubmitState())) {
      updateCheckpoint(runtimeMapper, tableId, checkpointRow, updated);
    }
    if (meta.getStatus() != ProcessStatus.PENDING && meta.getStatus() != ProcessStatus.CANCELING) {
      persistCancelingStatus(processMapper, tableId, meta);
    }
    notifyRemoteCancel(tableId, processId, false);
    return true;
  }

  private void notifyRemoteCancel(long tableId, long processId, boolean releaseHold) {
    String reason =
        releaseHold
            ? AsyncExternalActionTracker.RELEASE_UNKNOWN_HOLD_REASON
            : DEFAULT_CANCEL_REASON;
    NestedSqlSession.registerAfterCommit(
        () ->
            dispatchChannelCancel(ExecutionMode.EXTERNAL_ASYNC_ENGINE, tableId, processId, reason));
  }

  private static String holdCancelMessage(TableProcessMeta meta) {
    String message = meta.getFailMessage();
    return message == null || message.trim().isEmpty()
        ? "Canceled while in unknown submit hold"
        : message;
  }

  private void finishUnboundProcess(
      TableProcessMapper mapper,
      TableProcessMeta meta,
      long expectedEpoch,
      List<ActionLaneEntry> lanes,
      String message) {
    long tableId = meta.getTableId();
    long processId = meta.getProcessId();
    if (mapper.updateProcessIfVersion(
            tableId,
            processId,
            null,
            ProcessStatus.CANCELED,
            FINISHED_STAGE,
            meta.getRetryNumber(),
            System.currentTimeMillis(),
            message,
            safeMap(meta.getProcessParameters()),
            safeMap(meta.getSummary()),
            meta.getStateVersion())
        != 1) {
      throw new RuntimeStateConflictException(tableId, "table_process");
    }
    releaseLaneAndPins(tableId, processId, expectedEpoch, lanes);
  }

  private void releaseLaneAndPins(
      long tableId, long processId, long expectedEpoch, List<ActionLaneEntry> lanes) {
    if (lanes.stream().anyMatch(entry -> entry.getProcessId() == processId)) {
      actionLaneStore.removeLane(tableId, processId, expectedEpoch);
    }
    List<VersionPin> pins = versionPinStore.loadOrGetActivePins(tableId);
    if (pins.stream().anyMatch(pin -> pin.getProcessId() == processId)) {
      versionPinStore.removePin(tableId, processId, expectedEpoch);
    }
  }

  private void dispatchChannelCancel(
      @Nullable ExecutionMode mode, long tableId, long processId, String reason) {
    if (mode == ExecutionMode.OPTIMIZER_TASKS) {
      invokeOptimizingCanceller(tableId, processId);
    } else if (mode == ExecutionMode.LOCAL_AMS_MAINTENANCE) {
      localMaintenanceCanceller.cancel(tableId, processId, reason);
    } else {
      remoteProcessCanceller.cancel(tableId, processId, reason);
    }
    tableMailboxWaker.wakeUp(tableId);
  }

  private void invokeOptimizingCanceller(long tableId, long processId) {
    boolean canceled = optimizingCanceller.cancel(tableId, processId);
    if (!canceled) {
      LOG.warn(
          "Optimizing cancel hook returned false after persisting cancel intent for table {} process {}",
          tableId,
          processId);
    }
  }

  private void verifyLocalShard(long tableId) {
    if (!shardOwnershipVerifier.isLocallyOwned(tableId)) {
      throw new NonLocalShardException(
          tableId, "Table " + tableId + " is not owned by this AMS shard");
    }
  }

  private boolean ownsPreRowPlanning(
      long tableId,
      long processId,
      @Nullable LifecycleCheckpoint checkpoint,
      List<ActionLaneEntry> lanes) {
    if (checkpoint != null) {
      ControlPhase phase = checkpoint.getPhase();
      if (phase == ControlPhase.PLANNING) {
        return checkpoint.getProcessId() == processId;
      }
      if (phase == ControlPhase.IDLE) {
        if (checkpoint.getProcessId() == processId
            && processId > 0L
            && checkpoint.getMode() == null) {
          return true;
        }
        if (checkpoint.getProcessId() > 0L && checkpoint.getProcessId() != processId) {
          return false;
        }
        return planningProcessMatcher.ownsPlanningProcess(tableId, processId);
      }
      return false;
    }
    return planningProcessMatcher.ownsPlanningProcess(tableId, processId);
  }

  private static boolean isOptimizingPlanning(
      @Nullable LifecycleCheckpoint checkpoint, List<ActionLaneEntry> lanes, long processId) {
    if (checkpoint != null
        && checkpoint.getProcessId() == processId
        && checkpoint.getAction() != null) {
      return checkpoint.getAction().getActionClass().isOptimizingLane();
    }
    for (ActionLaneEntry lane : lanes) {
      if (lane.getProcessId() == processId) {
        return "AMORO".equalsIgnoreCase(lane.getExecutionEngine())
            || lane.getActionClass().isOptimizingLane();
      }
    }
    return true;
  }

  private boolean isTerminalForCancel(
      TableProcessMeta meta,
      @Nullable LifecycleCheckpoint checkpoint,
      List<ActionLaneEntry> lanes) {
    ProcessStatus status = meta.getStatus();
    if (status == ProcessStatus.SUCCESS
        || status == ProcessStatus.CLOSED
        || status == ProcessStatus.CANCELED
        || status == ProcessStatus.KILLED) {
      return true;
    }
    if (status == ProcessStatus.FAILED) {
      if (TableProcessMeta.FAILED_TERMINAL_STAGE.equals(meta.getProcessStage())
          || meta.getRetryNumber() >= maxRetryCount) {
        return true;
      }
      // Distributed optimizer tasks never retry via table_process.retry_number. Treat historical
      // non-owning AMORO FAILED rows (no checkpoint/lane slot) as already terminal.
      if ("AMORO".equalsIgnoreCase(meta.getExecutionEngine())) {
        long pid = meta.getProcessId();
        boolean checkpointOwns = checkpoint != null && checkpoint.getProcessId() == pid;
        boolean laneOwns = lanes.stream().anyMatch(entry -> entry.getProcessId() == pid);
        return !checkpointOwns && !laneOwns;
      }
    }
    return false;
  }

  @Nullable
  private static ExecutionMode resolveExecutionMode(
      TableProcessMeta meta,
      @Nullable TableFormat tableFormat,
      ProcessRecoveryEvidence evidence,
      @Nullable LifecycleCheckpoint checkpoint,
      List<ActionLaneEntry> lanes) {
    ProcessChannelResolver.Resolution resolution =
        ProcessChannelResolver.resolve(meta, tableFormat, evidence);
    if (resolution.getExecutionMode() != null) {
      return resolution.getExecutionMode();
    }
    if (checkpoint != null && checkpoint.getMode() != null) {
      return checkpoint.getMode();
    }
    for (ActionLaneEntry lane : lanes) {
      if (lane.getProcessId() == meta.getProcessId()) {
        String engine = lane.getExecutionEngine();
        if ("AMORO".equalsIgnoreCase(engine)) {
          return ExecutionMode.OPTIMIZER_TASKS;
        }
        if ("LOCAL_AMS".equalsIgnoreCase(engine) || "local".equalsIgnoreCase(engine)) {
          return ExecutionMode.LOCAL_AMS_MAINTENANCE;
        }
        if (engine != null && !engine.trim().isEmpty()) {
          return ExecutionMode.EXTERNAL_ASYNC_ENGINE;
        }
      }
    }
    return null;
  }

  @Nullable
  private LifecycleCheckpoint loadCheckpoint(long tableId) {
    TableRuntimeState state =
        getAs(
            TableRuntimeMapper.class,
            mapper -> mapper.getCurrentState(tableId, TableTransitions.STATE_KEY));
    return state == null ? null : LifecycleCheckpoint.decode(state);
  }

  private static void persistCheckpointCancelRequested(
      TableRuntimeMapper runtimeMapper,
      long tableId,
      TableRuntimeState checkpointRow,
      LifecycleCheckpoint checkpoint,
      boolean clearCommitOnCancel) {
    if (checkpoint.isCancelRequested() && (!clearCommitOnCancel || !checkpoint.commitOnCancel)) {
      return;
    }
    LifecycleCheckpoint updated = checkpoint.withCancelRequested(true);
    if (clearCommitOnCancel) {
      updated.commitOnCancel = false;
    }
    updateCheckpoint(runtimeMapper, tableId, checkpointRow, updated);
  }

  private static void updateCheckpoint(
      TableRuntimeMapper mapper,
      long tableId,
      @Nullable TableRuntimeState saved,
      LifecycleCheckpoint next) {
    if (saved == null) {
      mapper.saveState(tableId, TableTransitions.STATE_KEY, next.encode());
    } else if (mapper.setStateValueIfVersion(
            tableId, TableTransitions.STATE_KEY, saved.getStateVersion(), next.encode())
        != 1) {
      throw new RuntimeStateConflictException(tableId, TableTransitions.STATE_KEY);
    }
  }

  private static void persistCancelingStatus(
      TableProcessMapper processMapper, long tableId, TableProcessMeta meta) {
    String failMessage = meta.getFailMessage();
    if (failMessage == null || failMessage.trim().isEmpty()) {
      failMessage = DEFAULT_CANCEL_REASON;
    }
    int updated =
        processMapper.updateProcessIfVersion(
            tableId,
            meta.getProcessId(),
            meta.getExternalProcessIdentifier(),
            ProcessStatus.CANCELING,
            CANCELING_STAGE,
            meta.getRetryNumber(),
            meta.getFinishTime(),
            failMessage,
            safeMap(meta.getProcessParameters()),
            safeMap(meta.getSummary()),
            meta.getStateVersion());
    if (updated != 1) {
      throw new RuntimeStateConflictException(tableId, "table_process");
    }
  }

  private static Map<String, String> safeMap(@Nullable Map<String, String> map) {
    return map == null ? Collections.emptyMap() : map;
  }

  @Nullable
  private Long findPlanningTableIdFromPersistedStates(long processId) {
    List<TableRuntimeState> states =
        getAs(TableRuntimeMapper.class, TableRuntimeMapper::selectAllStates);
    for (TableRuntimeState state : states) {
      if (TableTransitions.STATE_KEY.equals(state.getStateKey())) {
        LifecycleCheckpoint checkpoint;
        try {
          checkpoint = LifecycleCheckpoint.decode(state);
        } catch (RuntimeException e) {
          LOG.warn("Skipping invalid lifecycle checkpoint for table {}", state.getTableId(), e);
          continue;
        }
        if (checkpoint.getProcessId() == processId
            && (checkpoint.getPhase() == ControlPhase.PLANNING
                || (checkpoint.getPhase() == ControlPhase.IDLE
                    && processId > 0L
                    && checkpoint.getMode() == null))) {
          return state.getTableId();
        }
      }
    }
    return null;
  }

  @FunctionalInterface
  public interface ShardOwnershipVerifier {
    /** Returns {@code true} iff {@code tableId} is owned by this AMS shard. */
    boolean isLocallyOwned(long tableId);
  }

  @FunctionalInterface
  public interface OptimizingCanceller {
    boolean cancel(long tableId, long processId);
  }

  @FunctionalInterface
  public interface LocalMaintenanceCanceller {
    void cancel(long tableId, long processId, String reason);
  }

  @FunctionalInterface
  public interface RemoteProcessCanceller {
    void cancel(long tableId, long processId, String reason);
  }

  @FunctionalInterface
  public interface TableMailboxWaker {
    void wakeUp(long tableId);
  }

  @FunctionalInterface
  public interface PlanningProcessMatcher {
    boolean ownsPlanningProcess(long tableId, long processId);
  }

  @FunctionalInterface
  public interface ProcessTableLocator {
    @Nullable
    Long findTableIdByPlanningProcess(long processId);
  }

  /** Thrown when cancellation is directed at an AMS shard that does not own the target table. */
  public static final class NonLocalShardException extends IllegalStateException {
    private static final long serialVersionUID = 1L;
    private final long tableId;

    public NonLocalShardException(long tableId, String message) {
      super(message);
      this.tableId = tableId;
    }

    public long getTableId() {
      return tableId;
    }
  }

  public static final class Builder {
    private ShardOwnershipVerifier shardOwnershipVerifier = tableId -> true;
    private ActionLaneStore actionLaneStore = new ActionLaneStore();
    private VersionPinStore versionPinStore = new VersionPinStore();
    private OptimizingCanceller optimizingCanceller = (tableId, processId) -> true;
    private LocalMaintenanceCanceller localMaintenanceCanceller =
        (tableId, processId, reason) -> {};
    private RemoteProcessCanceller remoteProcessCanceller = (tableId, processId, reason) -> {};
    private TableMailboxWaker tableMailboxWaker = tableId -> {};
    private PlanningProcessMatcher planningProcessMatcher = (tableId, processId) -> false;
    @Nullable private ProcessTableLocator processTableLocator;
    private int maxRetryCount =
        AmoroManagementConf.LIFECYCLE_REMOTE_MAINTENANCE_MAX_RETRY_COUNT.defaultValue();

    private Builder() {}

    public Builder shardOwnershipVerifier(ShardOwnershipVerifier shardOwnershipVerifier) {
      this.shardOwnershipVerifier =
          Objects.requireNonNull(shardOwnershipVerifier, "shardOwnershipVerifier");
      return this;
    }

    public Builder actionLaneStore(ActionLaneStore actionLaneStore) {
      this.actionLaneStore = Objects.requireNonNull(actionLaneStore, "actionLaneStore");
      return this;
    }

    public Builder versionPinStore(VersionPinStore versionPinStore) {
      this.versionPinStore = Objects.requireNonNull(versionPinStore, "versionPinStore");
      return this;
    }

    public Builder optimizingCanceller(OptimizingCanceller optimizingCanceller) {
      this.optimizingCanceller = Objects.requireNonNull(optimizingCanceller, "optimizingCanceller");
      return this;
    }

    public Builder localMaintenanceCanceller(LocalMaintenanceCanceller localMaintenanceCanceller) {
      this.localMaintenanceCanceller =
          Objects.requireNonNull(localMaintenanceCanceller, "localMaintenanceCanceller");
      return this;
    }

    public Builder remoteProcessCanceller(RemoteProcessCanceller remoteProcessCanceller) {
      this.remoteProcessCanceller =
          Objects.requireNonNull(remoteProcessCanceller, "remoteProcessCanceller");
      return this;
    }

    public Builder tableMailboxWaker(TableMailboxWaker tableMailboxWaker) {
      this.tableMailboxWaker = Objects.requireNonNull(tableMailboxWaker, "tableMailboxWaker");
      return this;
    }

    public Builder planningProcessMatcher(PlanningProcessMatcher planningProcessMatcher) {
      this.planningProcessMatcher =
          Objects.requireNonNull(planningProcessMatcher, "planningProcessMatcher");
      return this;
    }

    public Builder processTableLocator(ProcessTableLocator processTableLocator) {
      this.processTableLocator = Objects.requireNonNull(processTableLocator, "processTableLocator");
      return this;
    }

    public Builder maxRetryCount(int maxRetryCount) {
      if (maxRetryCount < 0) {
        throw new IllegalArgumentException("maxRetryCount must be >= 0: " + maxRetryCount);
      }
      this.maxRetryCount = maxRetryCount;
      return this;
    }

    public UnifiedProcessCancelService build() {
      return new UnifiedProcessCancelService(this);
    }
  }
}
