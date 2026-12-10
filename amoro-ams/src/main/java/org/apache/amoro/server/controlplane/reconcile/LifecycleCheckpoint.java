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

import org.apache.amoro.controlplane.spi.ActionDescriptor;
import org.apache.amoro.controlplane.spi.ActionUrgency;
import org.apache.amoro.controlplane.spi.CapabilityTag;
import org.apache.amoro.controlplane.spi.ExecutionMode;
import org.apache.amoro.controlplane.spi.TableActionClass;
import org.apache.amoro.controlplane.spi.TableVersionStamp;
import org.apache.amoro.optimizing.FormatTableAnalysis;
import org.apache.amoro.optimizing.OptimizingType;
import org.apache.amoro.process.ProcessStatus;
import org.apache.amoro.server.controlplane.envelope.ControlPhase;
import org.apache.amoro.server.controlplane.envelope.TableControlEnvelope;
import org.apache.amoro.server.persistence.TableRuntimeState;
import org.apache.amoro.shade.jackson2.com.fasterxml.jackson.databind.JsonNode;
import org.apache.amoro.shade.jackson2.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.amoro.shade.jackson2.com.fasterxml.jackson.databind.node.ArrayNode;
import org.apache.amoro.shade.jackson2.com.fasterxml.jackson.databind.node.ObjectNode;

import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.Set;

/** Durable lifecycle cursor. Reusable format analysis remains local to the planning step. */
final class LifecycleCheckpoint {
  private static final ObjectMapper JSON = new ObjectMapper();

  long version = -1;
  final ControlPhase phase;
  final long processId;
  final ActionDescriptor action;
  final TableVersionStamp pin;
  final long observedBase;
  final long observedChange;
  final long reconciledBase;
  final long reconciledChange;
  final ExecutionMode mode;
  final boolean requiresCommit;
  final boolean pendingSiblings;
  boolean cancelRequested;
  boolean commitOnCancel;
  boolean recoveryReplay;
  OptimizingType optimizingType;
  ProcessStatus commitStatus = ProcessStatus.SUCCESS;
  private final Set<String> resolvedActions;
  FormatTableAnalysis analysis;
  boolean forceEvaluation;
  boolean persistedEvaluating;
  long evaluationRequestVersion;

  private LifecycleCheckpoint(
      ControlPhase phase,
      long processId,
      ActionDescriptor action,
      TableVersionStamp pin,
      long observedBase,
      long observedChange,
      long reconciledBase,
      long reconciledChange,
      ExecutionMode mode,
      boolean requiresCommit,
      boolean pendingSiblings,
      Set<String> resolvedActions) {
    this.phase = phase;
    this.processId = processId;
    this.action = action;
    this.pin = pin;
    this.observedBase = observedBase;
    this.observedChange = observedChange;
    this.reconciledBase = reconciledBase;
    this.reconciledChange = reconciledChange;
    this.mode = mode;
    this.requiresCommit = requiresCommit;
    this.pendingSiblings = pendingSiblings;
    this.resolvedActions = resolvedActions;
  }

  static LifecycleCheckpoint initial(TableControlEnvelope envelope) {
    return new LifecycleCheckpoint(
        ControlPhase.IDLE,
        0,
        null,
        TableVersionStamp.empty(),
        envelope.getObservedVersionId(),
        envelope.getObservedChangeVersionId(),
        envelope.getLastReconciledVersionId(),
        envelope.getLastReconciledChangeVersionId(),
        null,
        false,
        false,
        Collections.emptySet());
  }

  LifecycleCheckpoint recovered(
      ControlPhase recoveredPhase,
      long id,
      ActionDescriptor descriptor,
      TableVersionStamp pinned,
      ExecutionMode executionMode) {
    return new LifecycleCheckpoint(
        recoveredPhase,
        id,
        descriptor,
        pinned,
        reconciledBase,
        reconciledChange,
        reconciledBase,
        reconciledChange,
        executionMode,
        executionMode == ExecutionMode.OPTIMIZER_TASKS,
        false,
        Collections.emptySet());
  }

  LifecycleCheckpoint at(ControlPhase next) {
    LifecycleCheckpoint nextCheckpoint =
        new LifecycleCheckpoint(
            next,
            processId,
            action,
            pin,
            observedBase,
            observedChange,
            reconciledBase,
            reconciledChange,
            mode,
            requiresCommit,
            pendingSiblings,
            resolvedActions);
    nextCheckpoint.cancelRequested = cancelRequested;
    nextCheckpoint.commitOnCancel = commitOnCancel;
    nextCheckpoint.recoveryReplay = recoveryReplay;
    nextCheckpoint.optimizingType = optimizingType;
    nextCheckpoint.analysis = analysis;
    nextCheckpoint.commitStatus = commitStatus;
    return nextCheckpoint;
  }

  boolean discardsCommit() {
    return cancelRequested && !commitOnCancel;
  }

  LifecycleCheckpoint evaluating(TableControlEnvelope envelope) {
    long nextBase = envelope.getObservedVersionId();
    long nextChange = envelope.getObservedChangeVersionId();
    boolean sameVersion = observedBase == nextBase && observedChange == nextChange;
    return new LifecycleCheckpoint(
        ControlPhase.EVALUATING,
        0,
        null,
        TableVersionStamp.empty(),
        nextBase,
        nextChange,
        reconciledBase,
        reconciledChange,
        null,
        false,
        sameVersion && pendingSiblings,
        sameVersion ? resolvedActions : Collections.emptySet());
  }

  LifecycleCheckpoint planning(
      long id, ActionDescriptor descriptor, TableVersionStamp pinVersion, boolean moreActions) {
    return new LifecycleCheckpoint(
        ControlPhase.PLANNING,
        id,
        descriptor,
        pinVersion,
        observedBase,
        observedChange,
        reconciledBase,
        reconciledChange,
        null,
        false,
        moreActions,
        resolvedActions);
  }

  LifecycleCheckpoint unpinnedPending() {
    LifecycleCheckpoint pending =
        planning(processId, action, TableVersionStamp.empty(), pendingSiblings)
            .at(ControlPhase.IDLE);
    pending.cancelRequested = cancelRequested;
    return pending;
  }

  LifecycleCheckpoint executing(
      long plannedProcessId,
      TableVersionStamp effectivePin,
      ExecutionMode executionMode,
      boolean centralCommit,
      OptimizingType type) {
    LifecycleCheckpoint executing =
        new LifecycleCheckpoint(
            ControlPhase.EXECUTING,
            plannedProcessId,
            action,
            effectivePin,
            observedBase,
            observedChange,
            reconciledBase,
            reconciledChange,
            executionMode,
            centralCommit,
            pendingSiblings,
            resolvedActions);
    executing.optimizingType = type;
    return executing;
  }

  LifecycleCheckpoint idle(boolean reconciled) {
    return idle(reconciled, pendingSiblings, resolvedActions);
  }

  /** Settle an action without losing the rest of the evaluation for the same observed version. */
  LifecycleCheckpoint afterAction(boolean resolved) {
    if (resolved && !pendingSiblings) {
      return idle(true);
    }
    Set<String> completed = resolvedActions;
    if (resolved) {
      completed = new LinkedHashSet<>(resolvedActions);
      completed.add(actionKey(action));
    }
    return idle(false, pendingSiblings || !completed.isEmpty(), completed);
  }

  boolean isResolved(ActionDescriptor descriptor) {
    return !resolvedActions.isEmpty() && resolvedActions.contains(actionKey(descriptor));
  }

  // Urgency and creation time can change between evaluations of the same logical action.
  private static String actionKey(ActionDescriptor descriptor) {
    String name = descriptor.getActionName();
    String scope = descriptor.getScopeKey();
    return descriptor.getActionClass().name()
        + ":"
        + name.length()
        + ":"
        + name
        + (scope == null ? "" : scope);
  }

  private LifecycleCheckpoint idle(boolean reconciled, boolean moreActions, Set<String> completed) {
    return new LifecycleCheckpoint(
        ControlPhase.IDLE,
        0,
        null,
        TableVersionStamp.empty(),
        observedBase,
        observedChange,
        reconciled ? observedBase : reconciledBase,
        reconciled ? observedChange : reconciledChange,
        null,
        false,
        !reconciled && moreActions,
        reconciled ? Collections.emptySet() : completed);
  }

  String encode() {
    ObjectNode json = JSON.createObjectNode();
    json.put("phase", phase.name());
    json.put("processId", processId);
    json.put("observedBase", observedBase);
    json.put("observedChange", observedChange);
    json.put("reconciledBase", reconciledBase);
    json.put("reconciledChange", reconciledChange);
    json.set("pin", JSON.valueToTree(pin));
    if (cancelRequested) {
      json.put("cancelRequested", true);
    }
    if (commitOnCancel) {
      json.put("commitOnCancel", true);
    }
    if (optimizingType != null) {
      json.put("optimizingType", optimizingType.name());
    }
    if (recoveryReplay) {
      json.put("recoveryReplay", true);
    }
    if (commitStatus != ProcessStatus.SUCCESS) {
      json.put("commitStatus", commitStatus.name());
    }
    if (pendingSiblings) {
      json.put("pendingSiblings", true);
    }
    if (!resolvedActions.isEmpty()) {
      ArrayNode completed = json.putArray("resolvedActions");
      resolvedActions.forEach(completed::add);
    }
    if (action != null) {
      json.put("actionClass", action.getActionClass().name());
      json.put("actionName", action.getActionName());
      json.put("urgency", action.getUrgency().name());
      json.put("capability", action.getRequiredCapability().value());
      json.put("priority", action.getPriorityOrder());
      json.put("scope", action.getScopeKey());
      json.put("createdAt", action.getCreatedAtMillis());
    }
    if (mode != null) {
      json.put("mode", mode.name());
      json.put("requiresCommit", requiresCommit);
    }
    return json.toString();
  }

  static LifecycleCheckpoint decode(TableRuntimeState state) {
    try {
      JsonNode json = JSON.readTree(state.getStateValue());
      ActionDescriptor action =
          !json.has("actionClass")
              ? null
              : ActionDescriptor.builder(
                      TableActionClass.valueOf(json.get("actionClass").asText()),
                      json.get("actionName").asText(),
                      ActionUrgency.valueOf(json.get("urgency").asText()))
                  .requiredCapability(CapabilityTag.of(json.get("capability").asText()))
                  .priorityOrder(json.get("priority").asInt())
                  .scopeKey(json.get("scope").asText(null))
                  .createdAtMillis(json.get("createdAt").asLong())
                  .build();
      Set<String> completed = Collections.emptySet();
      if (json.has("resolvedActions")) {
        completed = new LinkedHashSet<>();
        for (JsonNode key : json.get("resolvedActions")) {
          completed.add(key.asText());
        }
      }
      LifecycleCheckpoint checkpoint =
          new LifecycleCheckpoint(
              ControlPhase.valueOf(json.get("phase").asText()),
              json.get("processId").asLong(),
              action,
              JSON.treeToValue(json.get("pin"), TableVersionStamp.class),
              json.get("observedBase").asLong(),
              json.get("observedChange").asLong(),
              json.get("reconciledBase").asLong(),
              json.get("reconciledChange").asLong(),
              json.has("mode") ? ExecutionMode.valueOf(json.get("mode").asText()) : null,
              json.path("requiresCommit").asBoolean(),
              json.path("pendingSiblings").asBoolean(),
              completed);
      checkpoint.cancelRequested = json.path("cancelRequested").asBoolean(false);
      checkpoint.recoveryReplay = json.path("recoveryReplay").asBoolean(false);
      checkpoint.commitOnCancel = json.path("commitOnCancel").asBoolean(false);
      if (json.has("optimizingType")) {
        checkpoint.optimizingType = OptimizingType.valueOf(json.get("optimizingType").asText());
      }
      if (json.has("commitStatus")) {
        checkpoint.commitStatus = ProcessStatus.valueOf(json.get("commitStatus").asText());
      }
      checkpoint.version = state.getStateVersion();
      checkpoint.persistedEvaluating = checkpoint.phase == ControlPhase.EVALUATING;
      return checkpoint;
    } catch (Exception failure) {
      throw new IllegalStateException(
          "Invalid persisted lifecycle state for table " + state.getTableId(), failure);
    }
  }
}
