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

import org.apache.amoro.controlplane.spi.TableActionClass;
import org.apache.amoro.process.ExternalProcessIds;
import org.apache.amoro.process.ProcessStatus;
import org.apache.amoro.process.TableProcess;
import org.apache.amoro.process.TableProcessStore;
import org.apache.amoro.server.controlplane.persistence.ProcessChannelResolver;
import org.apache.amoro.utils.SnowflakeIdGenerator;

import javax.annotation.Nullable;

import java.util.HashMap;
import java.util.Map;
import java.util.Optional;

public class TableProcessMeta {

  public static final String FAILED_TERMINAL_STAGE = "failed_terminal";

  private long processId;
  private long tableId;
  private volatile String externalProcessIdentifier;
  private volatile ProcessStatus status;
  private String processType;
  private volatile String processStage;
  private String executionEngine;
  private volatile int retryNumber;
  private volatile long stateVersion;
  private volatile String actionClass;
  private volatile long createTime;
  private transient Long recoveryTargetSnapshotId;
  private transient Long recoveryTargetChangeSnapshotId;

  @com.fasterxml.jackson.annotation.JsonIgnore
  public Long getRecoveryTargetSnapshotId() {
    return recoveryTargetSnapshotId;
  }

  public void setRecoveryTargetSnapshotId(Long snapshotId) {
    recoveryTargetSnapshotId = snapshotId;
  }

  @com.fasterxml.jackson.annotation.JsonIgnore
  public Long getRecoveryTargetChangeSnapshotId() {
    return recoveryTargetChangeSnapshotId;
  }

  public void setRecoveryTargetChangeSnapshotId(Long snapshotId) {
    recoveryTargetChangeSnapshotId = snapshotId;
  }

  private volatile long finishTime;
  private volatile String failMessage;
  private volatile Map<String, String> processParameters;
  private volatile Map<String, String> summary;

  public long getProcessId() {
    return processId;
  }

  public void setProcessId(long processId) {
    this.processId = processId;
  }

  public long getTableId() {
    return tableId;
  }

  public void setTableId(long tableId) {
    this.tableId = tableId;
  }

  public ProcessStatus getStatus() {
    return status;
  }

  public void setStatus(ProcessStatus status) {
    this.status = status;
  }

  public String getProcessType() {
    return processType;
  }

  public void setProcessType(String processType) {
    this.processType = processType;
  }

  public String getProcessStage() {
    return processStage;
  }

  public void setProcessStage(String processStage) {
    this.processStage = processStage;
  }

  public String getExecutionEngine() {
    return executionEngine;
  }

  public void setExecutionEngine(String executionEngine) {
    this.executionEngine = executionEngine;
  }

  public long getCreateTime() {
    return createTime;
  }

  public void setCreateTime(long createTime) {
    this.createTime = createTime;
  }

  public String getFailMessage() {
    return failMessage;
  }

  public void setFailMessage(String failMessage) {
    this.failMessage = failMessage;
  }

  public long getFinishTime() {
    return finishTime;
  }

  public void setFinishTime(long finishTime) {
    this.finishTime = finishTime;
  }

  public Map<String, String> getSummary() {
    return summary;
  }

  public void setSummary(Map<String, String> summary) {
    this.summary = summary;
  }

  @Nullable
  public String getExternalProcessIdentifier() {
    return externalProcessIdentifier;
  }

  /** Preserve the raw value for legacy stores while treating blank IDs as absent on recovery. */
  @Nullable
  public String normalizedExternalProcessIdentifier() {
    return ExternalProcessIds.normalize(externalProcessIdentifier);
  }

  public void setExternalProcessIdentifier(@Nullable String externalProcessIdentifier) {
    this.externalProcessIdentifier = externalProcessIdentifier;
  }

  public int getRetryNumber() {
    return retryNumber;
  }

  public void setRetryNumber(int retryNumber) {
    this.retryNumber = retryNumber;
  }

  public Map<String, String> getProcessParameters() {
    return processParameters;
  }

  public void setProcessParameters(Map<String, String> processParameters) {
    this.processParameters = processParameters;
  }

  public long getStateVersion() {
    return stateVersion;
  }

  public void setStateVersion(long stateVersion) {
    this.stateVersion = stateVersion;
  }

  public String getActionClass() {
    return actionClass;
  }

  public void setActionClass(String actionClass) {
    this.actionClass = actionClass;
  }

  public Optional<TableActionClass> resolveActionClassOptional() {
    return ProcessChannelResolver.resolveActionClass(actionClass, processType);
  }

  /** For callers requiring a known action. Recovery must handle unresolved rows explicitly. */
  public TableActionClass resolveActionClass() {
    return resolveActionClassOptional()
        .orElseThrow(
            () ->
                new IllegalArgumentException(
                    "Unresolved action for process "
                        + processId
                        + " (action_class="
                        + actionClass
                        + ", process_type="
                        + processType
                        + ")"));
  }

  public TableProcessMeta copy() {
    TableProcessMeta meta = new TableProcessMeta();

    meta.setProcessId(this.processId);
    meta.setTableId(this.tableId);
    meta.setRetryNumber(this.retryNumber);
    meta.setStateVersion(this.stateVersion);
    meta.setActionClass(this.actionClass);
    meta.setCreateTime(this.createTime);
    meta.setFinishTime(this.finishTime);

    meta.setExternalProcessIdentifier(this.externalProcessIdentifier);
    meta.setProcessType(this.processType);
    meta.setProcessStage(this.processStage);
    meta.setExecutionEngine(this.executionEngine);
    meta.setFailMessage(this.failMessage);

    meta.setStatus(this.status);

    if (this.processParameters != null) {
      meta.setProcessParameters(new HashMap<>(this.processParameters));
    }
    if (this.summary != null) {
      meta.setSummary(new HashMap<>(this.summary));
    }

    return meta;
  }

  public static TableProcessMeta fromTableProcessStore(TableProcessStore tableProcessStore) {
    TableProcessMeta tableProcessMeta = new TableProcessMeta();
    tableProcessMeta.setProcessId(tableProcessStore.getProcessId());
    tableProcessMeta.setTableId(tableProcessStore.getTableId());
    tableProcessMeta.setExternalProcessIdentifier(tableProcessStore.getExternalProcessIdentifier());
    tableProcessMeta.setStatus(tableProcessStore.getStatus());
    tableProcessMeta.setProcessType(tableProcessStore.getProcessType());
    tableProcessMeta.setProcessStage(tableProcessStore.getProcessStage());
    tableProcessMeta.setExecutionEngine(tableProcessStore.getExecutionEngine());
    tableProcessMeta.setRetryNumber(tableProcessStore.getRetryNumber());
    tableProcessMeta.setCreateTime(tableProcessStore.getCreateTime());
    tableProcessMeta.setFinishTime(tableProcessStore.getFinishTime());
    tableProcessMeta.setFailMessage(tableProcessStore.getFailMessage());
    tableProcessMeta.setProcessParameters(tableProcessStore.getProcessParameters());
    tableProcessMeta.setSummary(tableProcessStore.getSummary());
    return tableProcessMeta;
  }

  public static TableProcessMeta createProcessMeta(TableProcess process) {
    TableProcessMeta tableProcessMeta = new TableProcessMeta();
    tableProcessMeta.setProcessId(SnowflakeIdGenerator.INSTANCE.generateId());
    tableProcessMeta.setTableId(process.getTableIdentifier().getId());
    tableProcessMeta.setExternalProcessIdentifier("");
    tableProcessMeta.setStatus(ProcessStatus.PENDING);
    tableProcessMeta.setProcessType(process.getAction().getName());
    tableProcessMeta.setProcessStage(process.getProcessStage());
    tableProcessMeta.setExecutionEngine(process.getExecutionEngine());
    tableProcessMeta.setRetryNumber(0);
    tableProcessMeta.setCreateTime(System.currentTimeMillis());
    tableProcessMeta.setFinishTime(0);
    tableProcessMeta.setFailMessage("");
    tableProcessMeta.setProcessParameters(process.getProcessParameters());
    tableProcessMeta.setSummary(process.getSummary());
    return tableProcessMeta;
  }

  public static TableProcessMeta of(
      long processId,
      long tableId,
      String actionName,
      String executionEngine,
      Map<String, String> processParameters) {
    TableProcessMeta tableProcessMeta = new TableProcessMeta();
    tableProcessMeta.setProcessId(processId);
    tableProcessMeta.setTableId(tableId);
    tableProcessMeta.setExternalProcessIdentifier("");
    tableProcessMeta.setStatus(ProcessStatus.UNKNOWN);
    tableProcessMeta.setProcessType(actionName);
    tableProcessMeta.setProcessStage(ProcessStatus.UNKNOWN.name());
    tableProcessMeta.setExecutionEngine(executionEngine);
    tableProcessMeta.setRetryNumber(0);
    tableProcessMeta.setCreateTime(System.currentTimeMillis());
    tableProcessMeta.setFinishTime(0);
    tableProcessMeta.setFailMessage("");
    tableProcessMeta.setProcessParameters(processParameters);
    tableProcessMeta.setSummary(new HashMap<>());
    return tableProcessMeta;
  }
}
