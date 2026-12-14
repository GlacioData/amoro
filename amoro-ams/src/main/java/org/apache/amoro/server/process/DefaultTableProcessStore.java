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

package org.apache.amoro.server.process;

import org.apache.amoro.Action;
import org.apache.amoro.TableRuntime;
import org.apache.amoro.exception.AmoroRuntimeException;
import org.apache.amoro.exception.PersistenceException;
import org.apache.amoro.exception.RuntimeStateConflictException;
import org.apache.amoro.process.ExternalProcessIds;
import org.apache.amoro.process.ProcessEvent;
import org.apache.amoro.process.ProcessStatus;
import org.apache.amoro.process.TableProcessStore;
import org.apache.amoro.server.persistence.NestedSqlSession;
import org.apache.amoro.server.persistence.PersistentBase;
import org.apache.amoro.server.persistence.mapper.TableProcessMapper;
import org.apache.amoro.shade.guava32.com.google.common.collect.Lists;
import org.apache.commons.lang3.StringUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;
import java.util.Map;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReentrantLock;

/** Versioned table process store with transaction-local projections. */
public class DefaultTableProcessStore extends PersistentBase implements TableProcessStore {
  public static final String FAILED_TERMINAL_STAGE = TableProcessMeta.FAILED_TERMINAL_STAGE;

  private static final Logger LOG = LoggerFactory.getLogger(DefaultTableProcessStore.class);
  private final Lock tableProcessLock = new ReentrantLock();
  private final TableProcessMeta meta;
  private final NestedSqlSession.TransactionLocal<TableProcessMeta> pendingMeta =
      new NestedSqlSession.TransactionLocal<>();
  private final Action action;

  private volatile long processId;
  private TableRuntime tableRuntime;

  private final int maxRetryTime;

  // Concurrency guards for status transitions
  private final java.util.concurrent.locks.ReentrantLock transitionLock =
      new java.util.concurrent.locks.ReentrantLock();
  private final java.util.concurrent.atomic.AtomicInteger highestPriority =
      new java.util.concurrent.atomic.AtomicInteger(0);
  private volatile boolean terminalRequested = false;

  /**
   * Create a store for a table process with initial metadata.
   *
   * @param tableRuntime table runtime
   * @param meta process metadata
   * @param action action type
   */
  public DefaultTableProcessStore(TableRuntime tableRuntime, TableProcessMeta meta, Action action) {
    this(
        meta.getProcessId(),
        tableRuntime,
        meta,
        action,
        ExecuteEngineManager.DEFAULT_REMOTE_MAINTENANCE_MAX_RETRY_COUNT);
  }

  /**
   * Create a store for a table process with explicit identifiers and retry settings.
   *
   * @param processId process id
   * @param tableRuntime table runtime
   * @param meta process metadata
   * @param action action type
   * @param maxRetryTime maximum retry times allowed
   */
  public DefaultTableProcessStore(
      long processId,
      TableRuntime tableRuntime,
      TableProcessMeta meta,
      Action action,
      int maxRetryTime) {
    this.processId = processId;
    this.meta = meta;
    this.tableRuntime = tableRuntime;
    this.action = action;
    this.maxRetryTime = Math.max(0, maxRetryTime);
  }

  /**
   * Get process id.
   *
   * @return process id
   */
  @Override
  public long getProcessId() {
    return meta.getProcessId();
  }

  /**
   * Get table id.
   *
   * @return table id
   */
  @Override
  public long getTableId() {
    return meta.getTableId();
  }

  /**
   * Get external process identifier (e.g., job id on engine).
   *
   * @return external process identifier
   */
  @Override
  public String getExternalProcessIdentifier() {
    return currentMeta().getExternalProcessIdentifier();
  }

  /**
   * Get current process status.
   *
   * @return status
   */
  @Override
  public ProcessStatus getStatus() {
    return currentMeta().getStatus();
  }

  /**
   * Get process type (action name).
   *
   * @return process type
   */
  @Override
  public String getProcessType() {
    return meta.getProcessType();
  }

  /**
   * Get process stage description.
   *
   * @return process stage
   */
  @Override
  public String getProcessStage() {
    // Read the stage only after a concurrent snapshot publication has finished.
    tableProcessLock.lock();
    try {
      return currentMeta().getProcessStage();
    } finally {
      tableProcessLock.unlock();
    }
  }

  /**
   * Get execution engine name.
   *
   * @return execution engine
   */
  @Override
  public String getExecutionEngine() {
    return meta.getExecutionEngine();
  }

  /**
   * Get retry number of this process.
   *
   * @return retry number
   */
  @Override
  public int getRetryNumber() {
    return currentMeta().getRetryNumber();
  }

  /**
   * Get process create time.
   *
   * @return create time in milliseconds
   */
  @Override
  public long getCreateTime() {
    return currentMeta().getCreateTime();
  }

  /**
   * Get process finish time.
   *
   * @return finish time in milliseconds
   */
  @Override
  public long getFinishTime() {
    return currentMeta().getFinishTime();
  }

  /**
   * Get fail message if process failed.
   *
   * @return fail message
   */
  @Override
  public String getFailMessage() {
    return currentMeta().getFailMessage();
  }

  /**
   * Get process parameters.
   *
   * @return process parameters
   */
  @Override
  public Map<String, String> getProcessParameters() {
    return currentMeta().getProcessParameters();
  }

  /**
   * Get process summary.
   *
   * @return summary map
   */
  @Override
  public Map<String, String> getSummary() {
    return currentMeta().getSummary();
  }

  /**
   * Get {@link Action} of this process.
   *
   * @return action
   */
  @Override
  public Action getAction() {
    return action;
  }

  private TableProcessMeta currentMeta() {
    TableProcessMeta pending = pendingMeta.get();
    return pending == null ? meta : pending;
  }

  /**
   * Refreshes the cached snapshot when persistence advanced on another holder (e.g. after
   * failover).
   */
  public void syncFromPersisted(TableProcessMeta persisted) {
    if (persisted == null || persisted.getProcessId() != getProcessId()) {
      return;
    }
    tableProcessLock.lock();
    try {
      boolean newerVersion = persisted.getStateVersion() > meta.getStateVersion();
      boolean newlyPersistedExternalId =
          persisted.getStateVersion() == meta.getStateVersion()
              && StringUtils.isBlank(meta.getExternalProcessIdentifier())
              && StringUtils.isNotBlank(persisted.getExternalProcessIdentifier());
      if (newerVersion || newlyPersistedExternalId) {
        applyMetaLocked(persisted);
      }
    } finally {
      tableProcessLock.unlock();
    }
  }

  private void applyMetaLocked(TableProcessMeta committed) {
    meta.setExternalProcessIdentifier(committed.getExternalProcessIdentifier());
    meta.setFailMessage(committed.getFailMessage());
    meta.setRetryNumber(committed.getRetryNumber());
    meta.setCreateTime(committed.getCreateTime());
    meta.setFinishTime(committed.getFinishTime());
    meta.setProcessParameters(committed.getProcessParameters());
    meta.setSummary(committed.getSummary());
    meta.setProcessStage(committed.getProcessStage());
    meta.setStatus(committed.getStatus());
    meta.setStateVersion(committed.getStateVersion());
  }

  /** Dispose this store and clean persisted state. */
  @Override
  public void dispose() {
    doAsTransaction(
        () ->
            doAs(
                TableProcessMapper.class,
                m -> m.deleteBefore(tableRuntime.getTableIdentifier().getId(), processId)));
  }

  /**
   * Check whether the given status is terminal.
   *
   * @param base snapshot supplying the stage and retry count
   * @param s process status
   * @return true if terminal
   */
  private boolean isTerminal(TableProcessMeta base, ProcessStatus s) {
    return s == ProcessStatus.SUCCESS
        || (s == ProcessStatus.FAILED
            && (FAILED_TERMINAL_STAGE.equals(base.getProcessStage())
                || base.getRetryNumber() >= maxRetryTime))
        || s == ProcessStatus.KILLED
        || s == ProcessStatus.CLOSED
        || s == ProcessStatus.CANCELED;
  }

  /**
   * Validate whether a transition is allowed under state machine rules.
   *
   * @param base snapshot whose version will fence the write
   * @param processEvent process event
   * @param newStatus target status
   * @return true if valid transition
   */
  protected boolean validTransition(
      TableProcessMeta base, ProcessEvent processEvent, ProcessStatus newStatus) {
    ProcessStatus current = base.getStatus();
    if (!processEvent.acceptsTarget(newStatus) || isTerminal(base, current)) {
      return false;
    }
    boolean canceling = current == ProcessStatus.CANCELING;
    if (!canceling && (terminalRequested || highestPriority.get() > processEvent.getPriority())) {
      return false;
    }
    boolean active =
        current == ProcessStatus.PENDING
            || current == ProcessStatus.SUBMITTED
            || current == ProcessStatus.RUNNING;
    switch (processEvent) {
      case SUBMIT_REQUESTED:
        return active || current == ProcessStatus.UNKNOWN;
      case COMPLETE_SUCCESS:
      case COMPLETE_FAILED:
        return active || canceling;
      case CANCEL_REQUESTED:
      case KILL_REQUESTED:
        return active || canceling || current == ProcessStatus.UNKNOWN;
      case RETRY_REQUESTED:
        return current == ProcessStatus.FAILED;
      default:
        return false;
    }
  }

  /**
   * Try to transit the process state and persist the changes atomically.
   *
   * @param newStatus target status
   * @param processEvent process event
   * @param externalProcessIdentifier external identifier from engine
   * @param reason message or reason
   * @param processParameters process parameters
   * @param summary summary map
   * @return true if transition succeeds
   */
  @Override
  public boolean tryTransitState(
      ProcessStatus newStatus,
      ProcessEvent processEvent,
      String externalProcessIdentifier,
      String reason,
      Map<String, String> processParameters,
      Map<String, String> summary) {
    transitionLock.lock();
    try {
      TableProcessMeta base = copyCurrentMetaLocked();
      if (!validTransition(base, processEvent, newStatus)) {
        LOG.debug(
            "Rejected {} for process {} from {} to {}",
            processEvent,
            getProcessId(),
            base.getStatus(),
            newStatus);
        return false;
      }

      switch (processEvent) {
        case SUBMIT_REQUESTED:
          TableProcessOperation submit = begin(base).updateTableProcessStatus(newStatus);
          // An empty status notification must not erase the identifier of a running attempt.
          String identifier = ExternalProcessIds.normalize(externalProcessIdentifier);
          if (identifier != null) {
            submit.updateExternalProcessIdentifier(identifier);
          }
          if (isTerminal(base, newStatus)) {
            submit.updateSummary(summary);
          }
          submit.commit();
          break;
        case COMPLETE_SUCCESS:
        case COMPLETE_FAILED:
        case CANCEL_REQUESTED:
        case KILL_REQUESTED:
          updateTableProcessStatus(base, newStatus, reason, summary);
          break;
        case RETRY_REQUESTED:
          updateTableProcessRetryTimes(base, summary);
          break;
        default:
          return false;
      }
      int priority = processEvent.getPriority();
      if (priority >= ProcessEvent.KILL_REQUESTED.getPriority() && isTerminal(base, newStatus)) {
        // The transaction-local status guards subsequent nested transitions. Publish the shared
        // latch only after persistence succeeds, so a rollback cannot poison future transitions.
        NestedSqlSession.registerAfterCommit(
            () -> {
              highestPriority.updateAndGet(current -> Math.max(current, priority));
              terminalRequested = true;
            });
      }
    } finally {
      transitionLock.unlock();
    }
    return true;
  }

  private void updateTableProcessStatus(
      TableProcessMeta base, ProcessStatus status, String message, Map<String, String> summary) {
    ProcessOperation operation = begin(base).updateTableProcessStatus(status);
    if (status == ProcessStatus.CANCELING) {
      operation.updateProcessStage("canceling");
    } else {
      if (base.getStatus() == ProcessStatus.CANCELING) {
        // A remote failure after cancellation cannot create another attempt, even after restart.
        operation.updateProcessStage(
            status == ProcessStatus.FAILED ? FAILED_TERMINAL_STAGE : "finished");
        if (status == ProcessStatus.SUCCESS) {
          operation.updateTableProcessFailMessage("");
        }
      }
      operation.updateFinishTime(System.currentTimeMillis()).updateSummary(summary);
    }
    if (status == ProcessStatus.FAILED || (status != ProcessStatus.SUCCESS && message != null)) {
      operation.updateTableProcessFailMessage(message);
    }
    operation.commit();
  }

  private void updateTableProcessRetryTimes(TableProcessMeta base, Map<String, String> summary) {
    begin(base)
        .updateTableProcessStatus(ProcessStatus.PENDING)
        .updateRetryNumber(base.getRetryNumber() + 1)
        .updateExternalProcessIdentifier(null)
        .updateSummary(summary)
        .commit();
  }

  /** AMS callers can persist the stage and status with the same state-version check. */
  public interface ProcessOperation extends TableProcessOperation {
    ProcessOperation updateProcessStage(String stage);

    @Override
    ProcessOperation updateTableProcessStatus(ProcessStatus status);
  }

  @Override
  public ProcessOperation begin() {
    return begin(copyCurrentMetaLocked());
  }

  private TableProcessMeta copyCurrentMetaLocked() {
    tableProcessLock.lock();
    try {
      return currentMeta().copy();
    } finally {
      tableProcessLock.unlock();
    }
  }

  private ProcessOperation begin(TableProcessMeta baseSnapshot) {
    return new TableProcessOperationImpl(baseSnapshot);
  }

  private class TableProcessOperationImpl implements ProcessOperation {

    private final TableProcessMeta oldMeta;
    private final List<Runnable> operations = Lists.newArrayList();
    private boolean metaOperation = false;

    private TableProcessOperationImpl(TableProcessMeta baseSnapshot) {
      this.oldMeta = baseSnapshot;
    }

    /**
     * Set external process identifier.
     *
     * @param externalProcessIdentifier identifier from engine
     * @return this operation
     */
    @Override
    public TableProcessOperation updateExternalProcessIdentifier(String externalProcessIdentifier) {
      operations.add(
          () -> {
            oldMeta.setExternalProcessIdentifier(externalProcessIdentifier);
          });
      metaOperation = true;
      return this;
    }

    /**
     * Set process status.
     *
     * @param status new status
     * @return this operation
     */
    @Override
    public ProcessOperation updateTableProcessStatus(ProcessStatus status) {
      operations.add(
          () -> {
            oldMeta.setStatus(status);
          });
      metaOperation = true;
      return this;
    }

    @Override
    public ProcessOperation updateProcessStage(String stage) {
      if (StringUtils.isBlank(stage)) {
        throw new IllegalArgumentException("Process stage must not be blank");
      }
      operations.add(() -> oldMeta.setProcessStage(stage));
      metaOperation = true;
      return this;
    }

    /**
     * Set fail message for the process.
     *
     * @param failMessage message
     * @return this operation
     */
    @Override
    public TableProcessOperation updateTableProcessFailMessage(String failMessage) {
      operations.add(
          () -> {
            oldMeta.setFailMessage(failMessage);
          });
      metaOperation = true;
      return this;
    }

    /**
     * Set create time.
     *
     * @param createTime milliseconds
     * @return this operation
     */
    @Override
    public TableProcessOperation updateCreateTime(long createTime) {
      operations.add(
          () -> {
            oldMeta.setCreateTime(createTime);
          });
      metaOperation = true;
      return this;
    }

    /**
     * Set finish time.
     *
     * @param finishTime milliseconds
     * @return this operation
     */
    @Override
    public TableProcessOperation updateFinishTime(long finishTime) {
      operations.add(
          () -> {
            oldMeta.setFinishTime(finishTime);
          });
      metaOperation = true;
      return this;
    }

    /**
     * Set process parameters.
     *
     * @param processParameters parameters
     * @return this operation
     */
    @Override
    public TableProcessOperation updateProcessParameters(Map<String, String> processParameters) {
      operations.add(
          () -> {
            oldMeta.setProcessParameters(processParameters);
          });
      metaOperation = true;
      return this;
    }

    /**
     * Set process summary.
     *
     * @param summary summary map
     * @return this operation
     */
    @Override
    public TableProcessOperation updateSummary(Map<String, String> summary) {
      if (summary != null) {
        operations.add(
            () -> {
              oldMeta.setSummary(summary);
            });
        metaOperation = true;
      }
      return this;
    }

    /**
     * Set retry number.
     *
     * @param retryNumber retry count
     * @return this operation
     */
    @Override
    public TableProcessOperation updateRetryNumber(int retryNumber) {
      operations.add(
          () -> {
            oldMeta.setRetryNumber(retryNumber);
          });
      metaOperation = true;
      return this;
    }

    /** Commit all staged operations atomically. */
    @Override
    public void commit() {
      if (!metaOperation) {
        return;
      }
      try (NestedSqlSession session = beginSession()) {
        try {
          operations.forEach(Runnable::run);
          persist(session);
          oldMeta.setStateVersion(oldMeta.getStateVersion() + 1);
          TableProcessMeta projection = oldMeta.copy();
          if (session.isNested()) {
            pendingMeta.set(projection);
          }
          session.afterCommit(() -> visitable(projection));
          session.commit();
        } catch (Throwable t) {
          LOG.error("failed to commit operations", t);
          rollbackAfterFailure(session, t);
          throw AmoroRuntimeException.wrap(t, PersistenceException::new);
        }
      }
    }

    /** Persist current metadata changes to storage. */
    private void persist(NestedSqlSession session) {
      int updated =
          getMapper(session, TableProcessMapper.class)
              .updateProcessIfVersion(
                  oldMeta.getTableId(),
                  oldMeta.getProcessId(),
                  oldMeta.getExternalProcessIdentifier(),
                  oldMeta.getStatus(),
                  oldMeta.getProcessStage(),
                  oldMeta.getRetryNumber(),
                  oldMeta.getFinishTime(),
                  oldMeta.getFailMessage(),
                  oldMeta.getProcessParameters(),
                  oldMeta.getSummary(),
                  oldMeta.getStateVersion());
      if (updated != 1) {
        throw new RuntimeStateConflictException(
            oldMeta.getTableId(), "table_process:" + oldMeta.getProcessId());
      }
    }

    /** Publish the committed version without regressing a newer projection. */
    private void visitable(TableProcessMeta committed) {
      tableProcessLock.lock();
      try {
        if (meta.getStateVersion() >= committed.getStateVersion()) {
          return;
        }
        applyMetaLocked(committed);
      } finally {
        tableProcessLock.unlock();
      }
    }
  }
}
