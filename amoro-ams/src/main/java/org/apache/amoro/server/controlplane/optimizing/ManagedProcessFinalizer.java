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
import org.apache.amoro.controlplane.spi.ExecutionMode;
import org.apache.amoro.controlplane.spi.TableActionClass;
import org.apache.amoro.controlplane.spi.VersionPin;
import org.apache.amoro.exception.RuntimeStateConflictException;
import org.apache.amoro.optimizing.OptimizingType;
import org.apache.amoro.process.ProcessStatus;
import org.apache.amoro.server.controlplane.commit.FencedCommitCoordinator;
import org.apache.amoro.server.controlplane.commit.FencedCommitCoordinator.CommitOutcome;
import org.apache.amoro.server.controlplane.commit.FencedTableTransaction;
import org.apache.amoro.server.controlplane.envelope.ControlPhase;
import org.apache.amoro.server.controlplane.envelope.TableControlEnvelope;
import org.apache.amoro.server.controlplane.persistence.ActionLaneEntry;
import org.apache.amoro.server.controlplane.persistence.ActionLaneStore;
import org.apache.amoro.server.controlplane.persistence.CommitReceiptStore;
import org.apache.amoro.server.controlplane.persistence.VersionPinStore;
import org.apache.amoro.server.controlplane.reconcile.LifecycleCheckpoint;
import org.apache.amoro.server.controlplane.reconcile.TableTransitions;
import org.apache.amoro.server.controlplane.sharding.EpochShardCoordinator;
import org.apache.amoro.server.persistence.NestedSqlSession;
import org.apache.amoro.server.persistence.PersistentBase;
import org.apache.amoro.server.persistence.TableRuntimeState;
import org.apache.amoro.server.persistence.mapper.OptimizingProcessMapper;
import org.apache.amoro.server.persistence.mapper.TableProcessMapper;
import org.apache.amoro.server.persistence.mapper.TableRuntimeMapper;
import org.apache.amoro.server.process.TableProcessMeta;
import org.apache.amoro.shade.jackson2.com.fasterxml.jackson.core.JsonParser;
import org.apache.amoro.shade.jackson2.com.fasterxml.jackson.databind.DeserializationFeature;
import org.apache.amoro.shade.jackson2.com.fasterxml.jackson.databind.JsonNode;
import org.apache.amoro.shade.jackson2.com.fasterxml.jackson.databind.ObjectMapper;

import javax.annotation.Nullable;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.function.Consumer;

/** Settles the durable owner, tasks and publication fence in one transaction. */
public final class ManagedProcessFinalizer extends PersistentBase {
  private static final int DROP_PROCESS_PAGE_SIZE = 500;
  private static final String OPTIMIZER_ENGINE = "AMORO";
  private static final ObjectMapper DROP_INSPECT_JSON =
      new ObjectMapper()
          .enable(JsonParser.Feature.STRICT_DUPLICATE_DETECTION)
          .enable(DeserializationFeature.FAIL_ON_READING_DUP_TREE_KEY)
          .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
          .enable(DeserializationFeature.FAIL_ON_NUMBERS_FOR_ENUMS);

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
    closeDroppedTableInternal(session, tableId, -1L, false);
  }

  /**
   * Verifies the expected shard epoch fence and ensures zero blocking non-terminal processes,
   * active lanes, version pins, busy checkpoints, active local worker bindings, or uncommitted
   * receipts remain before closing optimizing processes in the drop transaction.
   */
  public static void closeDroppedTable(
      NestedSqlSession session, long tableId, long expectedShardEpoch) {
    closeDroppedTableInternal(session, tableId, expectedShardEpoch, true);
  }

  /**
   * Verifies within an active drop transaction that no blocking non-terminal process, active lane,
   * version pin, busy lifecycle checkpoint, active local worker binding, or bound/in-flight commit
   * receipt remains on {@code tableId}.
   */
  public static void verifySafeToDropInTransaction(NestedSqlSession session, long tableId) {
    Objects.requireNonNull(session, "session must not be null");
    DropInspection inspection = inspectDropBlockers(session, tableId);
    if (inspection.isBlocked()) {
      throw new RuntimeStateConflictException(tableId, inspection.getBlockingStateKey());
    }
  }

  /**
   * Returns {@code true} iff {@code inspection} shows zero non-terminal processes, zero active
   * lanes, zero active version pins, zero bound/in-flight/committed commit receipts, zero local
   * worker bindings, and a non-busy lifecycle checkpoint.
   */
  public static boolean isStrictlyQuiescent(DropInspection inspection) {
    return strictQuiescenceBlocker(inspection) == null;
  }

  /** Verifies within an active drop transaction that {@code tableId} remains strictly quiescent. */
  public static void verifyStrictlyQuiescentInTransaction(NestedSqlSession session, long tableId) {
    Objects.requireNonNull(session, "session must not be null");
    DropInspection inspection = inspectDropBlockers(session, tableId);
    String blockingKey = strictQuiescenceBlocker(inspection);
    if (blockingKey != null) {
      throw new RuntimeStateConflictException(tableId, blockingKey);
    }
  }

  @Nullable
  private static String strictQuiescenceBlocker(DropInspection inspection) {
    Objects.requireNonNull(inspection, "inspection must not be null");
    if (inspection.isBlocked()) {
      return inspection.getBlockingStateKey();
    }
    if (!inspection.getNonTerminalProcesses().isEmpty()) {
      return "table_process";
    }
    if (!inspection.getActiveLanes().isEmpty()) {
      return ActionLaneStore.STATE_KEY;
    }
    if (!inspection.getActivePins().isEmpty()) {
      return VersionPinStore.STATE_KEY;
    }
    CommitReceipt receipt = inspection.getReceipt();
    if (receipt != null
        && (receipt.isBound()
            || receipt.isInFlight()
            || receipt.getState() == CommitReceipt.State.COMMITTED)) {
      return CommitReceiptStore.STATE_KEY;
    }
    LifecycleCheckpoint checkpoint = inspection.getCheckpoint();
    if (checkpoint != null && (checkpoint.getPhase().isBusy() || checkpoint.getProcessId() > 0L)) {
      return TableTransitions.STATE_KEY;
    }
    return null;
  }

  /**
   * Disposes persisted runtime and control-plane rows for a table without an active {@code
   * DefaultTableRuntimeStore} wrapper (for example, external-catalog or metadata-only drop paths)
   * under strict epoch and non-terminal-process verification.
   */
  public static void disposeUnloadedTableInTransaction(
      NestedSqlSession session, long tableId, long expectedShardEpoch) {
    Objects.requireNonNull(session, "session must not be null");
    TableRuntimeMapper runtimeMapper = getMapper(session, TableRuntimeMapper.class);
    closeDroppedTable(session, tableId, expectedShardEpoch);
    if (expectedShardEpoch >= 0L) {
      runtimeMapper.deleteRuntime(tableId);
    }
    runtimeMapper.removeAllTableStates(tableId);
  }

  /**
   * Reads all non-terminal processes and control-plane state rows for {@code tableId} inside {@code
   * session} and classifies any drop blockers consistently across prepare, catalog drop, and final
   * runtime disposal.
   */
  public static DropInspection inspectDropBlockers(NestedSqlSession session, long tableId) {
    Objects.requireNonNull(session, "session must not be null");
    List<TableProcessMeta> nonTerminal = selectAllNonTerminalProcesses(session, tableId);
    TableRuntimeMapper runtimeMapper = getMapper(session, TableRuntimeMapper.class);

    String blockingKey = null;
    CommitReceipt receipt = null;
    TableRuntimeState receiptState =
        runtimeMapper.getCurrentState(tableId, CommitReceiptStore.STATE_KEY);
    if (receiptState != null) {
      try {
        JsonNode tree = DROP_INSPECT_JSON.readTree(receiptState.getStateValue());
        if (tree == null || tree.isNull()) {
          blockingKey = CommitReceiptStore.STATE_KEY;
        } else {
          receipt = DROP_INSPECT_JSON.convertValue(tree, CommitReceipt.class);
        }
      } catch (Exception failure) {
        blockingKey = CommitReceiptStore.STATE_KEY;
      }
    }

    List<ActionLaneEntry> activeLanes = Collections.emptyList();
    TableRuntimeState laneState = runtimeMapper.getCurrentState(tableId, ActionLaneStore.STATE_KEY);
    if (laneState != null) {
      try {
        activeLanes = readJsonList(laneState.getStateValue(), "active", ActionLaneEntry.class);
      } catch (Exception failure) {
        if (blockingKey == null) {
          blockingKey = ActionLaneStore.STATE_KEY;
        }
      }
    }

    List<VersionPin> activePins = Collections.emptyList();
    TableRuntimeState pinState = runtimeMapper.getCurrentState(tableId, VersionPinStore.STATE_KEY);
    if (pinState != null) {
      try {
        activePins = readJsonList(pinState.getStateValue(), "pins", VersionPin.class);
      } catch (Exception failure) {
        if (blockingKey == null) {
          blockingKey = VersionPinStore.STATE_KEY;
        }
      }
    }

    LifecycleCheckpoint checkpoint = null;
    TableRuntimeState checkpointState =
        runtimeMapper.getCurrentState(tableId, TableTransitions.STATE_KEY);
    if (checkpointState != null) {
      try {
        checkpoint = LifecycleCheckpoint.decode(checkpointState);
      } catch (Exception failure) {
        if (blockingKey == null) {
          blockingKey = TableTransitions.STATE_KEY;
        }
      }
    }

    TableRuntimeState localWorkerState =
        runtimeMapper.getCurrentState(tableId, EpochShardCoordinator.LOCAL_WORKER_KEY);
    boolean activeLocalWorkerBinding =
        localWorkerState != null && localWorkerState.getStateVersion() == 0L;

    boolean commitBusy =
        receipt != null
            && (receipt.isInFlight() || receipt.getState() == CommitReceipt.State.COMMITTED);
    boolean checkpointCommitOrDrain =
        checkpoint != null
            && (checkpoint.getPhase().isCommitPhase()
                || checkpoint.getPhase() == ControlPhase.DRAINING);

    List<TableProcessMeta> closableOptimizing = new ArrayList<>();
    List<TableProcessMeta> blockingProcesses = new ArrayList<>();
    Set<Long> closableOptimizingPids = new HashSet<>();
    for (TableProcessMeta process : nonTerminal) {
      if (!commitBusy && !checkpointCommitOrDrain && isClosableOptimizingProcess(process)) {
        closableOptimizing.add(process);
        closableOptimizingPids.add(process.getProcessId());
      } else {
        blockingProcesses.add(process);
      }
    }

    if (blockingKey == null
        && receipt != null
        && receipt.isBound()
        && (receipt.isInFlight()
            || receipt.getState() == CommitReceipt.State.COMMITTED
            || !closableOptimizingPids.contains(receipt.getProcessId()))) {
      blockingKey = CommitReceiptStore.STATE_KEY;
    }
    if (blockingKey == null && !blockingProcesses.isEmpty()) {
      blockingKey = "table_process";
    }
    if (blockingKey == null && activeLocalWorkerBinding) {
      blockingKey = EpochShardCoordinator.LOCAL_WORKER_KEY;
    }
    if (blockingKey == null) {
      for (ActionLaneEntry lane : activeLanes) {
        if (!lane.getActionClass().isOptimizingLane()
            || !OPTIMIZER_ENGINE.equalsIgnoreCase(lane.getExecutionEngine())
            || !closableOptimizingPids.contains(lane.getProcessId())) {
          blockingKey = ActionLaneStore.STATE_KEY;
          break;
        }
      }
    }
    if (blockingKey == null) {
      for (VersionPin pin : activePins) {
        if (!pin.getActionClass().isOptimizingLane()
            || !closableOptimizingPids.contains(pin.getProcessId())) {
          blockingKey = VersionPinStore.STATE_KEY;
          break;
        }
      }
    }
    if (blockingKey == null && checkpoint != null && checkpoint.getPhase().isBusy()) {
      boolean closableCheckpoint =
          checkpoint.getPhase() == ControlPhase.EXECUTING
              && checkpoint.getMode() == ExecutionMode.OPTIMIZER_TASKS
              && checkpoint.getProcessId() > 0L
              && closableOptimizingPids.contains(checkpoint.getProcessId());
      if (!closableCheckpoint) {
        blockingKey = TableTransitions.STATE_KEY;
      }
    }

    return new DropInspection(
        Collections.unmodifiableList(nonTerminal),
        Collections.unmodifiableList(closableOptimizing),
        Collections.unmodifiableList(blockingProcesses),
        checkpoint,
        receipt,
        activeLanes,
        activePins,
        blockingKey);
  }

  private static void closeDroppedTableInternal(
      NestedSqlSession session, long tableId, long expectedShardEpoch, boolean strict) {
    Objects.requireNonNull(session, "session must not be null");
    TableRuntimeMapper runtimeMapper = getMapper(session, TableRuntimeMapper.class);
    if (strict) {
      verifyRuntimeRowFence(runtimeMapper, session, tableId, expectedShardEpoch);
    }
    DropInspection inspection = inspectDropBlockers(session, tableId);
    if (strict && inspection.isBlocked()) {
      throw new RuntimeStateConflictException(tableId, inspection.getBlockingStateKey());
    }
    OptimizingProcessMapper tasks = getMapper(session, OptimizingProcessMapper.class);
    long now = System.currentTimeMillis();
    String reason = "Table dropped";
    List<TableProcessMeta> toClose =
        strict
            ? inspection.getClosableOptimizingProcesses()
            : selectLegacyClosableOptimizingProcesses(inspection.getNonTerminalProcesses());
    for (TableProcessMeta process : toClose) {
      tasks.cancelUnfinishedTasksFenced(tableId, process.getProcessId(), now, reason);
      OwnerReconciler.updateProcess(session, process, ProcessStatus.CLOSED, now, reason);
    }
  }

  private static List<TableProcessMeta> selectLegacyClosableOptimizingProcesses(
      List<TableProcessMeta> processes) {
    List<TableProcessMeta> result = new ArrayList<>();
    for (TableProcessMeta process : processes) {
      if (process.getStatus() != ProcessStatus.UNKNOWN
          && process.getStatus() != ProcessStatus.CANCELING
          && process
              .resolveActionClassOptional()
              .map(TableActionClass::isOptimizingLane)
              .orElse(false)) {
        result.add(process);
      }
    }
    return result;
  }

  private static void verifyRuntimeRowFence(
      TableRuntimeMapper runtimeMapper,
      NestedSqlSession session,
      long tableId,
      long expectedShardEpoch) {
    if (FencedTableTransaction.hasRuntimeLock()) {
      if (expectedShardEpoch < 0L) {
        throw new RuntimeStateConflictException(tableId, "table_runtime");
      }
      FencedTableTransaction.requireFence(session, tableId, expectedShardEpoch);
      return;
    }
    if (expectedShardEpoch >= 0L) {
      runtimeMapper.lockRuntimeRow(tableId);
      Long actualEpoch = runtimeMapper.selectShardEpoch(tableId);
      if (actualEpoch == null || actualEpoch.longValue() != expectedShardEpoch) {
        throw new RuntimeStateConflictException(tableId, "table_runtime");
      }
    } else if (runtimeMapper.selectShardEpoch(tableId) != null) {
      throw new RuntimeStateConflictException(tableId, "table_runtime");
    }
  }

  private static List<TableProcessMeta> selectAllNonTerminalProcesses(
      NestedSqlSession session, long tableId) {
    TableProcessMapper mapper = getMapper(session, TableProcessMapper.class);
    List<Long> singleton = Collections.singletonList(tableId);
    List<TableProcessMeta> all = new ArrayList<>();
    long afterTableId = 0L;
    long afterProcessId = 0L;
    while (true) {
      List<TableProcessMeta> page =
          mapper.selectNonTerminalProcesses(
              singleton, afterTableId, afterProcessId, DROP_PROCESS_PAGE_SIZE);
      if (page.isEmpty()) {
        return all;
      }
      all.addAll(page);
      if (page.size() < DROP_PROCESS_PAGE_SIZE) {
        return all;
      }
      TableProcessMeta last = page.get(page.size() - 1);
      afterTableId = last.getTableId();
      afterProcessId = last.getProcessId();
    }
  }

  private static boolean isClosableOptimizingProcess(TableProcessMeta process) {
    ProcessStatus status = process.getStatus();
    if (status != ProcessStatus.PENDING
        && status != ProcessStatus.SUBMITTED
        && status != ProcessStatus.RUNNING) {
      return false;
    }
    if (!process
        .resolveActionClassOptional()
        .map(TableActionClass::isOptimizingLane)
        .orElse(false)) {
      return false;
    }
    return isOptimizerEngineOrBlank(process.getExecutionEngine());
  }

  private static boolean isOptimizerEngineOrBlank(@Nullable String executionEngine) {
    return executionEngine == null
        || executionEngine.trim().isEmpty()
        || OPTIMIZER_ENGINE.equalsIgnoreCase(executionEngine.trim());
  }

  private static <E> List<E> readJsonList(String stateValue, String field, Class<E> elementType)
      throws Exception {
    JsonNode json = DROP_INSPECT_JSON.readTree(stateValue);
    if (json == null || json.isNull()) {
      throw new IllegalArgumentException("Expected persisted JSON for " + field);
    }
    JsonNode array = json.isArray() ? json : json.get(field);
    if (array == null || !array.isArray()) {
      throw new IllegalArgumentException("Expected a JSON array for " + field);
    }
    List<E> values = new ArrayList<>(array.size());
    for (JsonNode node : array) {
      if (node == null || node.isNull()) {
        throw new IllegalArgumentException("Missing control-plane state element");
      }
      values.add(DROP_INSPECT_JSON.convertValue(node, elementType));
    }
    return Collections.unmodifiableList(values);
  }

  /** Immutable snapshot of non-terminal processes and control-plane drop guards for a table. */
  public static final class DropInspection {
    private final List<TableProcessMeta> nonTerminalProcesses;
    private final List<TableProcessMeta> closableOptimizingProcesses;
    private final List<TableProcessMeta> blockingProcesses;
    @Nullable private final LifecycleCheckpoint checkpoint;
    @Nullable private final CommitReceipt receipt;
    private final List<ActionLaneEntry> activeLanes;
    private final List<VersionPin> activePins;
    @Nullable private final String blockingStateKey;

    private DropInspection(
        List<TableProcessMeta> nonTerminalProcesses,
        List<TableProcessMeta> closableOptimizingProcesses,
        List<TableProcessMeta> blockingProcesses,
        @Nullable LifecycleCheckpoint checkpoint,
        @Nullable CommitReceipt receipt,
        List<ActionLaneEntry> activeLanes,
        List<VersionPin> activePins,
        @Nullable String blockingStateKey) {
      this.nonTerminalProcesses = nonTerminalProcesses;
      this.closableOptimizingProcesses = closableOptimizingProcesses;
      this.blockingProcesses = blockingProcesses;
      this.checkpoint = checkpoint;
      this.receipt = receipt;
      this.activeLanes = activeLanes;
      this.activePins = activePins;
      this.blockingStateKey = blockingStateKey;
    }

    public boolean isBlocked() {
      return blockingStateKey != null;
    }

    @Nullable
    public String getBlockingStateKey() {
      return blockingStateKey;
    }

    public List<TableProcessMeta> getNonTerminalProcesses() {
      return nonTerminalProcesses;
    }

    public List<TableProcessMeta> getClosableOptimizingProcesses() {
      return closableOptimizingProcesses;
    }

    public List<TableProcessMeta> getBlockingProcesses() {
      return blockingProcesses;
    }

    @Nullable
    public LifecycleCheckpoint getCheckpoint() {
      return checkpoint;
    }

    @Nullable
    public CommitReceipt getReceipt() {
      return receipt;
    }

    public List<ActionLaneEntry> getActiveLanes() {
      return activeLanes;
    }

    public List<VersionPin> getActivePins() {
      return activePins;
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
