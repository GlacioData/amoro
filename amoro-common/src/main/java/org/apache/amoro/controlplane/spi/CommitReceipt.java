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

import org.apache.amoro.shade.guava32.com.google.common.base.Preconditions;
import org.apache.amoro.shade.jackson2.com.fasterxml.jackson.annotation.JsonAlias;
import org.apache.amoro.shade.jackson2.com.fasterxml.jackson.annotation.JsonCreator;
import org.apache.amoro.shade.jackson2.com.fasterxml.jackson.annotation.JsonFormat;
import org.apache.amoro.shade.jackson2.com.fasterxml.jackson.annotation.JsonIgnore;
import org.apache.amoro.shade.jackson2.com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import org.apache.amoro.shade.jackson2.com.fasterxml.jackson.annotation.JsonProperty;
import org.apache.amoro.shade.jackson2.com.fasterxml.jackson.databind.JsonNode;

import javax.annotation.Nullable;

import java.io.Serializable;
import java.util.Objects;

/**
 * Durable write-ahead commit intent and outcome fence binding a process and shard epoch to a
 * deterministic commit token.
 *
 * <p>Strictly distinguishes the unbound {@link State#EMPTY} sentinel ({@code processId=0,
 * shardEpoch=0, commitToken=null}) from bound receipts ({@code processId > 0, shardEpoch >= 0,
 * non-blank commitToken}). Transitioning an unbound sentinel requires explicitly binding {@code
 * processId > 0}, {@code shardEpoch >= 0}, and a non-blank {@code commitToken}; any transition on a
 * bound receipt validates exact {@code (processId, shardEpoch)} ownership and forbids rebinding.
 *
 * <p>Both {@link State#COMMITTED} and {@link State#SEALED} are immutable terminal states.
 */
@JsonIgnoreProperties(ignoreUnknown = true)
public final class CommitReceipt implements Serializable {

  private static final long serialVersionUID = 1L;

  private static final CommitReceipt UNBOUND = new CommitReceipt(0L, 0L, State.EMPTY, null, 0L);

  /** Lifecycle state of a persisted commit receipt. */
  @JsonFormat(shape = JsonFormat.Shape.STRING)
  public enum State {
    /** No commit attempt has been fenced yet. */
    EMPTY,
    /** Pre-commit intent was persisted; lakehouse commit may or may not have published. */
    IN_FLIGHT,
    /** Lakehouse publication succeeded or was confirmed by {@link CommitPublicationProbe}. */
    COMMITTED,
    /**
     * Process was canceled, drained, or confirmed unpublished; future commits are permanently
     * fenced.
     */
    SEALED
  }

  private final long processId;
  private final long shardEpoch;
  private final State state;
  @Nullable private final String commitToken;
  private final long updatedAt;

  private CommitReceipt(
      long processId, long shardEpoch, State state, @Nullable String commitToken, long updatedAt) {
    this.state = Objects.requireNonNull(state, "state must not be null");
    Preconditions.checkArgument(updatedAt >= 0L, "updatedAt must be >= 0, got %s", updatedAt);
    if (processId == 0L) {
      Preconditions.checkArgument(
          shardEpoch == 0L, "Unbound CommitReceipt requires shardEpoch == 0, got %s", shardEpoch);
      Preconditions.checkArgument(
          state == State.EMPTY, "Unbound CommitReceipt requires state == EMPTY, got %s", state);
      Preconditions.checkArgument(
          commitToken == null, "Unbound CommitReceipt requires commitToken == null");
      this.processId = 0L;
      this.shardEpoch = 0L;
      this.commitToken = null;
    } else {
      Preconditions.checkArgument(processId > 0L, "processId must be >= 0, got %s", processId);
      Preconditions.checkArgument(shardEpoch >= 0L, "shardEpoch must be >= 0, got %s", shardEpoch);
      Preconditions.checkArgument(
          commitToken != null && !commitToken.trim().isEmpty(),
          "Bound CommitReceipt requires a non-blank commitToken");
      this.processId = processId;
      this.shardEpoch = shardEpoch;
      this.commitToken = commitToken;
    }
    this.updatedAt = updatedAt;
  }

  /**
   * Strict JSON creator rejecting missing fields, explicit {@code null}s on required numbers/state,
   * blank tokens on bound receipts, and numeric enum encodings such as {@code "state": 2}.
   */
  @JsonCreator
  public static CommitReceipt fromJson(
      @JsonProperty(value = "processId", required = true) JsonNode processIdNode,
      @JsonProperty(value = "shardEpoch", required = true) JsonNode shardEpochNode,
      @JsonProperty(value = "state", required = true) JsonNode stateNode,
      @JsonProperty(value = "commitToken", required = true) JsonNode commitTokenNode,
      @JsonProperty("updatedAt") @JsonAlias("updatedAtMillis") JsonNode updatedAtNode) {
    long parsedProcessId = VersionPin.parseRequiredLong(processIdNode, "processId");
    long parsedShardEpoch = VersionPin.parseRequiredLong(shardEpochNode, "shardEpoch");
    State parsedState = VersionPin.parseEnumText(stateNode, State.class);
    Objects.requireNonNull(commitTokenNode, "commitToken must not be null");
    String parsedToken;
    if (commitTokenNode.isNull()) {
      parsedToken = null;
    } else if (commitTokenNode.isTextual()) {
      parsedToken = commitTokenNode.asText();
      Preconditions.checkArgument(!parsedToken.trim().isEmpty(), "commitToken must not be blank");
    } else {
      throw new IllegalArgumentException(
          "commitToken must be a JSON string or null for unbound receipt, got " + commitTokenNode);
    }
    long parsedUpdatedAt = VersionPin.parseRequiredLong(updatedAtNode, "updatedAt");
    return new CommitReceipt(
        parsedProcessId, parsedShardEpoch, parsedState, parsedToken, parsedUpdatedAt);
  }

  /** Returns the unbound {@link State#EMPTY} sentinel ({@code processId=0, commitToken=null}). */
  public static CommitReceipt unbound() {
    return UNBOUND;
  }

  /**
   * Creates a bound {@link State#EMPTY} receipt using the canonical token for {@code processId}.
   */
  public static CommitReceipt empty(long processId, long shardEpoch, long updatedAt) {
    return empty(processId, shardEpoch, defaultCommitToken(processId), updatedAt);
  }

  /** Creates a bound {@link State#EMPTY} receipt with an explicit non-blank commit token. */
  public static CommitReceipt empty(
      long processId, long shardEpoch, String commitToken, long updatedAt) {
    Preconditions.checkArgument(processId > 0L, "processId must be > 0, got %s", processId);
    return new CommitReceipt(processId, shardEpoch, State.EMPTY, commitToken, updatedAt);
  }

  /** Creates a {@link CommitReceipt} with explicit state fields. */
  public static CommitReceipt of(
      long processId, long shardEpoch, State state, @Nullable String commitToken, long updatedAt) {
    return new CommitReceipt(processId, shardEpoch, state, commitToken, updatedAt);
  }

  /** Returns the canonical deterministic commit token for a bound process ID. */
  public static String defaultCommitToken(long processId) {
    Preconditions.checkArgument(processId > 0L, "processId must be > 0, got %s", processId);
    return "amoro-" + processId;
  }

  /**
   * Transitions a bound {@link State#EMPTY} receipt to {@link State#IN_FLIGHT}. Rejects unbound
   * sentinels because {@code processId} and {@code shardEpoch} must be bound explicitly.
   */
  public CommitReceipt markInFlight(String commitToken, long updatedAt) {
    Preconditions.checkState(
        isBound(), "Cannot mark unbound CommitReceipt IN_FLIGHT without processId and shardEpoch");
    return markInFlight(processId, shardEpoch, commitToken, updatedAt);
  }

  /**
   * Transitions {@link State#EMPTY} to {@link State#IN_FLIGHT}, binding {@code (processId,
   * shardEpoch, commitToken)} if unbound or enforcing exact ownership match if already bound.
   */
  public CommitReceipt markInFlight(
      long processId, long shardEpoch, String commitToken, long updatedAt) {
    Preconditions.checkState(
        state == State.EMPTY, "Cannot transition CommitReceipt from %s to IN_FLIGHT", state);
    Preconditions.checkArgument(processId > 0L, "processId must be > 0, got %s", processId);
    Preconditions.checkArgument(shardEpoch >= 0L, "shardEpoch must be >= 0, got %s", shardEpoch);
    Preconditions.checkArgument(
        commitToken != null && !commitToken.trim().isEmpty(), "commitToken must not be blank");
    if (isBound()) {
      verifyBoundMatch(processId, shardEpoch, commitToken, "markInFlight");
    }
    return new CommitReceipt(processId, shardEpoch, State.IN_FLIGHT, commitToken, updatedAt);
  }

  /** Transitions {@link State#IN_FLIGHT} to {@link State#COMMITTED}. */
  public CommitReceipt markCommitted(long updatedAt) {
    Preconditions.checkState(
        state == State.IN_FLIGHT, "Cannot transition CommitReceipt from %s to COMMITTED", state);
    return new CommitReceipt(processId, shardEpoch, State.COMMITTED, commitToken, updatedAt);
  }

  /**
   * Transitions {@link State#IN_FLIGHT} to {@link State#COMMITTED} while enforcing exact {@code
   * (processId, shardEpoch)} ownership match.
   */
  public CommitReceipt markCommitted(long processId, long shardEpoch, long updatedAt) {
    Preconditions.checkState(
        state == State.IN_FLIGHT, "Cannot transition CommitReceipt from %s to COMMITTED", state);
    verifyOwnership(processId, shardEpoch, "markCommitted");
    return new CommitReceipt(
        this.processId, this.shardEpoch, State.COMMITTED, commitToken, updatedAt);
  }

  /** Transitions an already-bound {@code EMPTY | IN_FLIGHT} receipt to {@link State#SEALED}. */
  public CommitReceipt markSealed(long updatedAt) {
    Preconditions.checkState(
        isBound(), "Cannot seal unbound CommitReceipt without processId, shardEpoch, and token");
    Preconditions.checkState(
        state == State.EMPTY || state == State.IN_FLIGHT,
        "Cannot transition CommitReceipt from %s to SEALED",
        state);
    return new CommitReceipt(processId, shardEpoch, State.SEALED, commitToken, updatedAt);
  }

  /**
   * Transitions an already-bound {@code EMPTY | IN_FLIGHT} receipt to {@link State#SEALED} while
   * validating exact {@code (processId, shardEpoch)} ownership.
   */
  public CommitReceipt markSealed(long processId, long shardEpoch, long updatedAt) {
    Preconditions.checkState(
        isBound(), "Cannot seal unbound CommitReceipt without explicit commitToken");
    return markSealed(processId, shardEpoch, this.commitToken, updatedAt);
  }

  /**
   * Transitions {@code EMPTY | IN_FLIGHT} to {@link State#SEALED}, binding {@code (processId,
   * shardEpoch, commitToken)} if unbound or verifying exact ownership match if already bound.
   */
  public CommitReceipt markSealed(
      long processId, long shardEpoch, String commitToken, long updatedAt) {
    Preconditions.checkState(
        state == State.EMPTY || state == State.IN_FLIGHT,
        "Cannot transition CommitReceipt from %s to SEALED",
        state);
    Preconditions.checkArgument(processId > 0L, "processId must be > 0, got %s", processId);
    Preconditions.checkArgument(shardEpoch >= 0L, "shardEpoch must be >= 0, got %s", shardEpoch);
    Preconditions.checkArgument(
        commitToken != null && !commitToken.trim().isEmpty(), "commitToken must not be blank");
    if (isBound()) {
      verifyBoundMatch(processId, shardEpoch, commitToken, "markSealed");
    }
    return new CommitReceipt(processId, shardEpoch, State.SEALED, commitToken, updatedAt);
  }

  private void verifyBoundMatch(
      long expectedProcessId, long expectedShardEpoch, String expectedToken, String action) {
    verifyOwnership(expectedProcessId, expectedShardEpoch, action);
    Preconditions.checkState(
        Objects.equals(this.commitToken, expectedToken),
        "Cannot %s bound receipt with mismatched commitToken '%s' (expected '%s')",
        action,
        expectedToken,
        this.commitToken);
  }

  private void verifyOwnership(long expectedProcessId, long expectedShardEpoch, String action) {
    Preconditions.checkState(
        this.processId == expectedProcessId && this.shardEpoch == expectedShardEpoch,
        "Cannot %s receipt owned by (process=%s, epoch=%s) for (process=%s, epoch=%s)",
        action,
        this.processId,
        this.shardEpoch,
        expectedProcessId,
        expectedShardEpoch);
  }

  @JsonProperty("processId")
  public long getProcessId() {
    return processId;
  }

  @JsonProperty("shardEpoch")
  public long getShardEpoch() {
    return shardEpoch;
  }

  @JsonProperty("state")
  public State getState() {
    return state;
  }

  @Nullable
  @JsonProperty("commitToken")
  public String getCommitToken() {
    return commitToken;
  }

  @JsonProperty("updatedAt")
  public long getUpdatedAt() {
    return updatedAt;
  }

  @JsonIgnore
  public boolean isBound() {
    return processId > 0L;
  }

  @JsonIgnore
  public boolean isInFlight() {
    return state == State.IN_FLIGHT;
  }

  @JsonIgnore
  public boolean isTerminal() {
    return state == State.COMMITTED || state == State.SEALED;
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) {
      return true;
    }
    if (!(o instanceof CommitReceipt)) {
      return false;
    }
    CommitReceipt that = (CommitReceipt) o;
    return processId == that.processId
        && shardEpoch == that.shardEpoch
        && updatedAt == that.updatedAt
        && state == that.state
        && Objects.equals(commitToken, that.commitToken);
  }

  @Override
  public int hashCode() {
    return Objects.hash(processId, shardEpoch, state, commitToken, updatedAt);
  }

  @Override
  public String toString() {
    return "CommitReceipt{"
        + "processId="
        + processId
        + ", shardEpoch="
        + shardEpoch
        + ", state="
        + state
        + ", commitToken='"
        + commitToken
        + '\''
        + ", updatedAt="
        + updatedAt
        + '}';
  }
}
