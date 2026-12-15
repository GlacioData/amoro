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
import org.apache.amoro.server.controlplane.persistence.ProcessRecoveryEvidence;
import org.apache.amoro.server.persistence.TableRuntimeState;
import org.apache.amoro.shade.guava32.com.google.common.collect.ImmutableMap;
import org.apache.amoro.shade.jackson2.com.fasterxml.jackson.annotation.JsonCreator;
import org.apache.amoro.shade.jackson2.com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import org.apache.amoro.shade.jackson2.com.fasterxml.jackson.annotation.JsonInclude;
import org.apache.amoro.shade.jackson2.com.fasterxml.jackson.annotation.JsonProperty;
import org.apache.amoro.shade.jackson2.com.fasterxml.jackson.core.type.TypeReference;
import org.apache.amoro.shade.jackson2.com.fasterxml.jackson.databind.JsonNode;
import org.apache.amoro.shade.jackson2.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.amoro.shade.jackson2.com.fasterxml.jackson.databind.node.ArrayNode;
import org.apache.amoro.shade.jackson2.com.fasterxml.jackson.databind.node.ObjectNode;

import javax.annotation.Nullable;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/**
 * Durable lifecycle cursor. The reconciler owns the mutable planning state. Other packages read
 * detached checkpoints through {@link #decode} or {@link #snapshot} and derive copies via withers.
 */
public final class LifecycleCheckpoint {
  private static final ObjectMapper JSON =
      new ObjectMapper().setSerializationInclusion(JsonInclude.Include.NON_NULL);
  private static final TypeReference<Map<String, ActionScheduleState>> SCHEDULES_TYPE =
      new TypeReference<Map<String, ActionScheduleState>>() {};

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

  // Shared across attempts. The plugin supplies the bounded set of enabled periodic actions.
  private Map<String, ActionScheduleState> actionSchedules;
  private boolean legacyRecoveryBarrierActive;

  // Evidence for this attempt only. Only same-attempt transitions copy it.
  @Nullable private String submitIntentKey;
  @Nullable private String remoteSubmitState;
  private long nextRetryAtMs;
  private long unknownHoldSinceMs;
  @Nullable private String localOwnerNodeKey;
  @Nullable private String localOwnerIncarnationId;
  private long localStartedAtMs;
  private long localLeaseObservedExpiryMs;
  private boolean localGracefulReleased;

  private LifecycleCheckpoint(
      @Nullable LifecycleCheckpoint previous,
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
    this.actionSchedules = previous == null ? Collections.emptyMap() : previous.actionSchedules;
    this.legacyRecoveryBarrierActive = previous != null && previous.legacyRecoveryBarrierActive;
  }

  public static LifecycleCheckpoint initial(TableControlEnvelope envelope) {
    return new LifecycleCheckpoint(
        null,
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
        this,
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
            this,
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
    nextCheckpoint.submitIntentKey = submitIntentKey;
    nextCheckpoint.remoteSubmitState = remoteSubmitState;
    nextCheckpoint.nextRetryAtMs = nextRetryAtMs;
    nextCheckpoint.unknownHoldSinceMs = unknownHoldSinceMs;
    nextCheckpoint.localOwnerNodeKey = localOwnerNodeKey;
    nextCheckpoint.localOwnerIncarnationId = localOwnerIncarnationId;
    nextCheckpoint.localStartedAtMs = localStartedAtMs;
    nextCheckpoint.localLeaseObservedExpiryMs = localLeaseObservedExpiryMs;
    nextCheckpoint.localGracefulReleased = localGracefulReleased;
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
        this,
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
    return pending(ControlPhase.PLANNING, id, descriptor, pinVersion, moreActions);
  }

  private LifecycleCheckpoint pending(
      ControlPhase phase,
      long id,
      ActionDescriptor descriptor,
      TableVersionStamp pinVersion,
      boolean moreActions) {
    return new LifecycleCheckpoint(
        this,
        phase,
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
        pending(ControlPhase.IDLE, processId, action, TableVersionStamp.empty(), pendingSiblings);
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
            this,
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
      completed.add(resolvedActionKey(action));
    }
    return idle(false, pendingSiblings || !completed.isEmpty(), completed);
  }

  boolean isResolved(ActionDescriptor descriptor) {
    return !resolvedActions.isEmpty() && resolvedActions.contains(resolvedActionKey(descriptor));
  }

  /** Stable periodic schedule identity, independent of scope, urgency and creation time. */
  public static String actionKey(ActionDescriptor descriptor) {
    return descriptor.getActionClass().name() + ":" + descriptor.getActionName();
  }

  // Preserve the scope-sensitive 009 identity for completed actions at one observed version.
  private static String resolvedActionKey(ActionDescriptor descriptor) {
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
        this,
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

  /** Detach the cursor without retaining the planner's potentially large analysis in a reader. */
  public LifecycleCheckpoint snapshot() {
    LifecycleCheckpoint snapshot = copy();
    snapshot.analysis = null;
    return snapshot;
  }

  private LifecycleCheckpoint copy() {
    LifecycleCheckpoint copy = at(phase);
    copy.version = version;
    copy.forceEvaluation = forceEvaluation;
    copy.persistedEvaluating = persistedEvaluating;
    copy.evaluationRequestVersion = evaluationRequestVersion;
    return copy;
  }

  public long getVersion() {
    return version;
  }

  public ControlPhase getPhase() {
    return phase;
  }

  public long getProcessId() {
    return processId;
  }

  @Nullable
  public ActionDescriptor getAction() {
    return action;
  }

  public TableVersionStamp getPin() {
    return pin;
  }

  @Nullable
  public ExecutionMode getMode() {
    return mode;
  }

  public boolean isCancelRequested() {
    return cancelRequested;
  }

  public Map<String, ActionScheduleState> getActionSchedules() {
    return actionSchedules;
  }

  @Nullable
  public String getSubmitIntentKey() {
    return submitIntentKey;
  }

  @Nullable
  public String getRemoteSubmitState() {
    return remoteSubmitState;
  }

  public long getNextRetryAtMs() {
    return nextRetryAtMs;
  }

  public long getUnknownHoldSinceMs() {
    return unknownHoldSinceMs;
  }

  @Nullable
  public String getLocalOwnerNodeKey() {
    return localOwnerNodeKey;
  }

  @Nullable
  public String getLocalOwnerIncarnationId() {
    return localOwnerIncarnationId;
  }

  public long getLocalStartedAtMs() {
    return localStartedAtMs;
  }

  public long getLocalLeaseObservedExpiryMs() {
    return localLeaseObservedExpiryMs;
  }

  public boolean isLocalGracefulReleased() {
    return localGracefulReleased;
  }

  public boolean isLegacyRecoveryBarrierActive() {
    return legacyRecoveryBarrierActive;
  }

  public LifecycleCheckpoint withActionSchedule(String actionKey, ActionScheduleState state) {
    Map<String, ActionScheduleState> schedules = new LinkedHashMap<>(actionSchedules);
    schedules.put(
        Objects.requireNonNull(actionKey, "actionKey"), Objects.requireNonNull(state, "state"));
    LifecycleCheckpoint copy = copy();
    copy.actionSchedules = Collections.unmodifiableMap(schedules);
    return copy;
  }

  /** Replace the complete set, dropping schedules for actions no longer enabled. */
  public LifecycleCheckpoint withActionSchedules(Map<String, ActionScheduleState> schedules) {
    LifecycleCheckpoint copy = copy();
    copy.actionSchedules = ImmutableMap.copyOf(schedules);
    return copy;
  }

  public LifecycleCheckpoint withRemoteSubmission(
      @Nullable String submitIntentKey, @Nullable String remoteSubmitState, long nextRetryAtMs) {
    return withRemoteSubmission(
        submitIntentKey, remoteSubmitState, nextRetryAtMs, unknownHoldSinceMs);
  }

  public LifecycleCheckpoint withRemoteSubmission(
      @Nullable String submitIntentKey,
      @Nullable String remoteSubmitState,
      long nextRetryAtMs,
      long unknownHoldSinceMs) {
    LifecycleCheckpoint copy = copy();
    copy.submitIntentKey = submitIntentKey;
    copy.remoteSubmitState = normalizeRemoteState(remoteSubmitState);
    copy.nextRetryAtMs = nextRetryAtMs;
    copy.unknownHoldSinceMs =
        ProcessRecoveryEvidence.UNKNOWN_SUBMIT_HOLD.equals(copy.remoteSubmitState)
            ? unknownHoldSinceMs
            : 0L;
    return copy;
  }

  @Nullable
  private static String normalizeRemoteState(@Nullable String state) {
    if (state == null || ProcessRecoveryEvidence.NONE.equals(state)) {
      return null;
    }
    switch (state) {
      case ProcessRecoveryEvidence.PREPARED:
      case ProcessRecoveryEvidence.DISPATCHING:
      case ProcessRecoveryEvidence.TRACKING:
      case ProcessRecoveryEvidence.CANCELING:
      case ProcessRecoveryEvidence.UNKNOWN_SUBMIT_HOLD:
        return state;
      default:
        throw new IllegalArgumentException("Unknown remote submit state " + state);
    }
  }

  public ProcessRecoveryEvidence toRecoveryEvidence(int retryNumber) {
    if (submitIntentKey == null && remoteSubmitState == null) {
      return ProcessRecoveryEvidence.none();
    }
    return ProcessRecoveryEvidence.of(processId, retryNumber, submitIntentKey, remoteSubmitState);
  }

  public LifecycleCheckpoint withLocalExecution(
      @Nullable String ownerNodeKey,
      @Nullable String ownerIncarnationId,
      long startedAtMs,
      long leaseObservedExpiryMs,
      boolean gracefulReleased) {
    LifecycleCheckpoint copy = copy();
    copy.localOwnerNodeKey = ownerNodeKey;
    copy.localOwnerIncarnationId = ownerIncarnationId;
    copy.localStartedAtMs = startedAtMs;
    copy.localLeaseObservedExpiryMs = leaseObservedExpiryMs;
    copy.localGracefulReleased = gracefulReleased;
    return copy;
  }

  public LifecycleCheckpoint withLegacyRecoveryBarrierActive(boolean active) {
    LifecycleCheckpoint copy = copy();
    copy.legacyRecoveryBarrierActive = active;
    return copy;
  }

  public LifecycleCheckpoint withCancelRequested(boolean cancelRequested) {
    LifecycleCheckpoint copy = copy();
    copy.cancelRequested = cancelRequested;
    return copy;
  }

  public String encode() {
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
      putString(json, "scope", action.getScopeKey());
      putTimestamp(json, "createdAt", action.getCreatedAtMillis());
    }
    if (mode != null) {
      json.put("mode", mode.name());
      if (requiresCommit) {
        json.put("requiresCommit", true);
      }
    }
    if (!actionSchedules.isEmpty()) {
      json.set("actionSchedules", JSON.valueToTree(actionSchedules));
    }
    putString(json, "submitIntentKey", submitIntentKey);
    putString(json, "remoteSubmitState", remoteSubmitState);
    putTimestamp(json, "nextRetryAtMs", nextRetryAtMs);
    putTimestamp(json, "unknownHoldSinceMs", unknownHoldSinceMs);
    putString(json, "localOwnerNodeKey", localOwnerNodeKey);
    putString(json, "localOwnerIncarnationId", localOwnerIncarnationId);
    putTimestamp(json, "localStartedAtMs", localStartedAtMs);
    putTimestamp(json, "localLeaseObservedExpiryMs", localLeaseObservedExpiryMs);
    if (localGracefulReleased) {
      json.put("localGracefulReleased", true);
    }
    if (legacyRecoveryBarrierActive) {
      json.put("legacyRecoveryBarrierActive", true);
    }
    return json.toString();
  }

  private static void putString(ObjectNode json, String key, @Nullable String value) {
    if (value != null) {
      json.put(key, value);
    }
  }

  private static void putTimestamp(ObjectNode json, String key, long value) {
    if (value != 0L) {
      json.put(key, value);
    }
  }

  public static LifecycleCheckpoint decode(TableRuntimeState state) {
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
                  .scopeKey(json.path("scope").asText(null))
                  .createdAtMillis(json.path("createdAt").asLong())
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
              null,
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
      if (json.hasNonNull("actionSchedules")) {
        checkpoint.actionSchedules =
            ImmutableMap.copyOf(JSON.convertValue(json.get("actionSchedules"), SCHEDULES_TYPE));
      }
      checkpoint.submitIntentKey = json.path("submitIntentKey").asText(null);
      checkpoint.remoteSubmitState =
          normalizeRemoteState(json.path("remoteSubmitState").asText(null));
      checkpoint.nextRetryAtMs = json.path("nextRetryAtMs").asLong();
      if (ProcessRecoveryEvidence.UNKNOWN_SUBMIT_HOLD.equals(checkpoint.remoteSubmitState)) {
        checkpoint.unknownHoldSinceMs = json.path("unknownHoldSinceMs").asLong();
      }
      checkpoint.localOwnerNodeKey = json.path("localOwnerNodeKey").asText(null);
      checkpoint.localOwnerIncarnationId = json.path("localOwnerIncarnationId").asText(null);
      checkpoint.localStartedAtMs = json.path("localStartedAtMs").asLong();
      checkpoint.localLeaseObservedExpiryMs = json.path("localLeaseObservedExpiryMs").asLong();
      checkpoint.localGracefulReleased = json.path("localGracefulReleased").asBoolean();
      checkpoint.legacyRecoveryBarrierActive = json.path("legacyRecoveryBarrierActive").asBoolean();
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

  /** Immutable timing and retry state of one enabled periodic action. Zero means unset. */
  @JsonIgnoreProperties(ignoreUnknown = true)
  @JsonInclude(JsonInclude.Include.NON_DEFAULT)
  public static final class ActionScheduleState {
    private final long nextDueAtMs;
    private final long firstDueAtMs;
    private final long backoffUntilMs;
    private final int consecutiveFailures;
    private final long lastSuccessAtMs;

    private ActionScheduleState(
        long nextDueAtMs,
        long firstDueAtMs,
        long backoffUntilMs,
        int consecutiveFailures,
        long lastSuccessAtMs) {
      this.nextDueAtMs = nextDueAtMs;
      this.firstDueAtMs = firstDueAtMs;
      this.backoffUntilMs = backoffUntilMs;
      this.consecutiveFailures = consecutiveFailures;
      this.lastSuccessAtMs = lastSuccessAtMs;
    }

    @JsonCreator
    public static ActionScheduleState of(
        @JsonProperty("nextDueAtMs") long nextDueAtMs,
        @JsonProperty("firstDueAtMs") long firstDueAtMs,
        @JsonProperty("backoffUntilMs") long backoffUntilMs,
        @JsonProperty("consecutiveFailures") int consecutiveFailures,
        @JsonProperty("lastSuccessAtMs") long lastSuccessAtMs) {
      return new ActionScheduleState(
          nextDueAtMs, firstDueAtMs, backoffUntilMs, consecutiveFailures, lastSuccessAtMs);
    }

    public long getNextDueAtMs() {
      return nextDueAtMs;
    }

    public long getFirstDueAtMs() {
      return firstDueAtMs;
    }

    public long getBackoffUntilMs() {
      return backoffUntilMs;
    }

    public int getConsecutiveFailures() {
      return consecutiveFailures;
    }

    public long getLastSuccessAtMs() {
      return lastSuccessAtMs;
    }

    public ActionScheduleState withNextDueAtMs(long value) {
      return of(value, firstDueAtMs, backoffUntilMs, consecutiveFailures, lastSuccessAtMs);
    }

    public ActionScheduleState withFirstDueAtMs(long value) {
      return of(nextDueAtMs, value, backoffUntilMs, consecutiveFailures, lastSuccessAtMs);
    }

    public ActionScheduleState withBackoffUntilMs(long value) {
      return of(nextDueAtMs, firstDueAtMs, value, consecutiveFailures, lastSuccessAtMs);
    }

    public ActionScheduleState withConsecutiveFailures(int value) {
      return of(nextDueAtMs, firstDueAtMs, backoffUntilMs, value, lastSuccessAtMs);
    }

    public ActionScheduleState withLastSuccessAtMs(long value) {
      return of(nextDueAtMs, firstDueAtMs, backoffUntilMs, consecutiveFailures, value);
    }

    @Override
    public boolean equals(Object other) {
      if (!(other instanceof ActionScheduleState)) {
        return false;
      }
      ActionScheduleState that = (ActionScheduleState) other;
      return nextDueAtMs == that.nextDueAtMs
          && firstDueAtMs == that.firstDueAtMs
          && backoffUntilMs == that.backoffUntilMs
          && consecutiveFailures == that.consecutiveFailures
          && lastSuccessAtMs == that.lastSuccessAtMs;
    }

    @Override
    public int hashCode() {
      return Objects.hash(
          nextDueAtMs, firstDueAtMs, backoffUntilMs, consecutiveFailures, lastSuccessAtMs);
    }
  }
}
