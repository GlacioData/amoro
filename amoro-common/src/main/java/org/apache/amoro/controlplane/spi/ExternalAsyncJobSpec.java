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

package org.apache.amoro.controlplane.spi;

import org.apache.amoro.process.TableProcess;
import org.apache.amoro.shade.guava32.com.google.common.base.Preconditions;
import org.apache.amoro.shade.jackson2.com.fasterxml.jackson.annotation.JsonCreator;
import org.apache.amoro.shade.jackson2.com.fasterxml.jackson.annotation.JsonIgnore;
import org.apache.amoro.shade.jackson2.com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import org.apache.amoro.shade.jackson2.com.fasterxml.jackson.annotation.JsonProperty;
import org.apache.amoro.shade.jackson2.com.fasterxml.jackson.databind.JsonNode;

import javax.annotation.Nullable;

import java.io.Serializable;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;

/**
 * Durable specification for an action delegated to an asynchronous external or local {@link
 * TableProcess} execution engine.
 *
 * <p>Persisted fields ({@code actionName}, {@code executionEngine}, {@code parameters}, {@code
 * maxRetries}) enable cross-node shard adoption via {@link
 * FormatLifecyclePlugin#recoverExternalAction}, while {@code preparedProcess} holds the optional
 * transient handle constructed on the originating planner node.
 */
@JsonIgnoreProperties(ignoreUnknown = true)
public final class ExternalAsyncJobSpec implements Serializable {

  private static final long serialVersionUID = 1L;

  private final String actionName;
  private final String executionEngine;
  private final Map<String, String> parameters;
  private final int maxRetries;
  @Nullable private final transient TableProcess preparedProcess;

  private ExternalAsyncJobSpec(
      String actionName,
      String executionEngine,
      @Nullable Map<String, String> parameters,
      int maxRetries,
      @Nullable TableProcess preparedProcess) {
    Preconditions.checkArgument(
        actionName != null && !actionName.trim().isEmpty(), "actionName must not be blank");
    Preconditions.checkArgument(
        executionEngine != null && !executionEngine.trim().isEmpty(),
        "executionEngine must not be blank");
    Preconditions.checkArgument(maxRetries >= 0, "maxRetries must be >= 0, got %s", maxRetries);
    this.actionName = actionName.trim();
    this.executionEngine = executionEngine.trim();
    this.parameters = immutableParameters(parameters);
    this.maxRetries = maxRetries;
    this.preparedProcess = preparedProcess;
  }

  /** Strict JSON creator for persisted external job specifications without transient handles. */
  @JsonCreator
  public static ExternalAsyncJobSpec fromJson(
      @JsonProperty(value = "actionName", required = true) JsonNode actionNameNode,
      @JsonProperty(value = "executionEngine", required = true) JsonNode executionEngineNode,
      @JsonProperty("parameters") @Nullable Map<String, String> parameters,
      @JsonProperty(value = "maxRetries", required = true) JsonNode maxRetriesNode) {
    String parsedActionName = VersionPin.parseRequiredText(actionNameNode, "actionName");
    String parsedEngine = VersionPin.parseRequiredText(executionEngineNode, "executionEngine");
    int parsedMaxRetries = VersionPin.parseRequiredInt(maxRetriesNode, "maxRetries");
    return new ExternalAsyncJobSpec(
        parsedActionName, parsedEngine, parameters, parsedMaxRetries, null);
  }

  /** Creates a durable specification from a newly constructed {@link TableProcess}. */
  public static ExternalAsyncJobSpec fromProcess(TableProcess process, int maxRetries) {
    Objects.requireNonNull(process, "TableProcess must not be null");
    Objects.requireNonNull(process.getAction(), "TableProcess action must not be null");
    return new ExternalAsyncJobSpec(
        process.getAction().getName(),
        process.getExecutionEngine(),
        process.getProcessParameters(),
        maxRetries,
        process);
  }

  /** Creates a durable specification without a pre-built {@link TableProcess} handle. */
  public static ExternalAsyncJobSpec of(
      String actionName,
      String executionEngine,
      @Nullable Map<String, String> parameters,
      int maxRetries) {
    return new ExternalAsyncJobSpec(actionName, executionEngine, parameters, maxRetries, null);
  }

  /** Creates a specification optionally carrying a prepared {@link TableProcess} handle. */
  public static ExternalAsyncJobSpec of(
      String actionName,
      String executionEngine,
      @Nullable Map<String, String> parameters,
      int maxRetries,
      @Nullable TableProcess preparedProcess) {
    return new ExternalAsyncJobSpec(
        actionName, executionEngine, parameters, maxRetries, preparedProcess);
  }

  private static Map<String, String> immutableParameters(@Nullable Map<String, String> source) {
    if (source == null || source.isEmpty()) {
      return Collections.emptyMap();
    }
    Map<String, String> copy = new LinkedHashMap<>(source.size());
    source.forEach(
        (key, value) ->
            copy.put(
                Objects.requireNonNull(key, "parameter key must not be null"),
                Objects.requireNonNull(value, "parameter value must not be null")));
    return Collections.unmodifiableMap(copy);
  }

  @JsonProperty("actionName")
  public String getActionName() {
    return actionName;
  }

  @JsonProperty("executionEngine")
  public String getExecutionEngine() {
    return executionEngine;
  }

  @JsonProperty("parameters")
  public Map<String, String> getParameters() {
    return parameters;
  }

  @JsonProperty("maxRetries")
  public int getMaxRetries() {
    return maxRetries;
  }

  @Nullable
  @JsonIgnore
  public TableProcess getPreparedProcess() {
    return preparedProcess;
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) {
      return true;
    }
    if (!(o instanceof ExternalAsyncJobSpec)) {
      return false;
    }
    ExternalAsyncJobSpec that = (ExternalAsyncJobSpec) o;
    return maxRetries == that.maxRetries
        && actionName.equals(that.actionName)
        && executionEngine.equals(that.executionEngine)
        && parameters.equals(that.parameters);
  }

  @Override
  public int hashCode() {
    return Objects.hash(actionName, executionEngine, parameters, maxRetries);
  }

  @Override
  public String toString() {
    return "ExternalAsyncJobSpec{"
        + "actionName='"
        + actionName
        + '\''
        + ", executionEngine='"
        + executionEngine
        + '\''
        + ", maxRetries="
        + maxRetries
        + ", hasPreparedProcess="
        + (preparedProcess != null)
        + '}';
  }
}
