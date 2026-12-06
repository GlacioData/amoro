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

package org.apache.amoro.server.controlplane.persistence;

import org.apache.amoro.controlplane.spi.ActionUrgency;
import org.apache.amoro.controlplane.spi.TableActionClass;
import org.apache.amoro.shade.guava32.com.google.common.base.Preconditions;
import org.apache.amoro.shade.jackson2.com.fasterxml.jackson.annotation.JsonAlias;
import org.apache.amoro.shade.jackson2.com.fasterxml.jackson.annotation.JsonCreator;
import org.apache.amoro.shade.jackson2.com.fasterxml.jackson.annotation.JsonProperty;

import java.util.Objects;

/** An active process occupying a table action lane. */
public final class ActionLaneEntry {
  private final long processId;
  private final TableActionClass actionClass;
  private final String actionName;
  private final ActionUrgency urgency;
  private final String executionEngine;
  private final String scopeKey;
  private final long createdAt;

  @JsonCreator
  public ActionLaneEntry(
      @JsonProperty(value = "processId", required = true) long processId,
      @JsonProperty(value = "actionClass", required = true) TableActionClass actionClass,
      @JsonProperty(value = "actionName", required = true) String actionName,
      @JsonProperty(value = "urgency", required = true) ActionUrgency urgency,
      @JsonProperty(value = "engine", required = true) @JsonAlias("executionEngine")
          String executionEngine,
      @JsonProperty("scopeKey") String scopeKey,
      @JsonProperty("createdAt") long createdAt) {
    Preconditions.checkArgument(processId > 0, "processId must be positive");
    Preconditions.checkArgument(createdAt >= 0, "createdAt must be non-negative");
    this.processId = processId;
    this.actionClass = Objects.requireNonNull(actionClass, "actionClass");
    this.actionName = Objects.requireNonNull(actionName, "actionName");
    this.urgency = Objects.requireNonNull(urgency, "urgency");
    this.executionEngine = Objects.requireNonNull(executionEngine, "executionEngine");
    this.scopeKey = scopeKey;
    this.createdAt = createdAt;
  }

  public long getProcessId() {
    return processId;
  }

  public TableActionClass getActionClass() {
    return actionClass;
  }

  public String getActionName() {
    return actionName;
  }

  public ActionUrgency getUrgency() {
    return urgency;
  }

  @JsonProperty("engine")
  public String getExecutionEngine() {
    return executionEngine;
  }

  public String getScopeKey() {
    return scopeKey;
  }

  public long getCreatedAt() {
    return createdAt;
  }
}
