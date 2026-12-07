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

import org.apache.amoro.controlplane.spi.CommitReceipt;
import org.apache.amoro.controlplane.spi.CommitReceipt.State;
import org.apache.amoro.shade.guava32.com.google.common.base.Preconditions;
import org.apache.amoro.shade.jackson2.com.fasterxml.jackson.databind.JsonNode;
import org.apache.amoro.shade.jackson2.com.fasterxml.jackson.databind.node.ObjectNode;

import java.util.Objects;

/** Persists the publication state and the high-water mark for retired process IDs. */
public class CommitReceiptStore
    extends VersionedRuntimeStateStore<CommitReceiptStore.ReceiptState> {
  public static final String STATE_KEY = "commit_receipt";
  private static final String RETIRED_PROCESS_ID = "retiredProcessId";

  public CommitReceiptStore() {
    super(STATE_KEY, new ReceiptState(CommitReceipt.unbound(), 0L));
  }

  public CommitReceipt loadOrGetReceipt(long tableId) {
    return loadOrGet(tableId).receipt;
  }

  public void bindEmpty(long tableId, CommitReceipt receipt) {
    bindEmpty(tableId, receipt, null);
  }

  public void bindEmpty(long tableId, CommitReceipt receipt, Long expectedShardEpoch) {
    Preconditions.checkArgument(
        receipt.isBound() && receipt.getState() == State.EMPTY, "Expected a bound EMPTY receipt");
    mutate(
        tableId,
        expectedShardEpoch,
        current -> {
          current.checkProcess(receipt.getProcessId());
          if (current.receipt.isBound()) {
            Preconditions.checkState(
                current.receipt.getState() == State.EMPTY
                    && current.receipt.getProcessId() == receipt.getProcessId()
                    && current.receipt.getShardEpoch() == receipt.getShardEpoch()
                    && Objects.equals(current.receipt.getCommitToken(), receipt.getCommitToken()),
                "Cannot replace a bound receipt");
            return current;
          }
          return current.withReceipt(receipt);
        });
  }

  public void bindRecoveryIdentity(long tableId, CommitReceipt identity, long epoch) {
    mutate(
        tableId,
        epoch,
        current -> {
          CommitReceipt receipt = current.receipt;
          current.checkProcess(identity.getProcessId());
          Preconditions.checkState(
              !receipt.isBound()
                  || (receipt.getState() == State.EMPTY
                      && receipt.getShardEpoch() == epoch
                      && receipt.getProcessId() == identity.getProcessId()
                      && (receipt.getCommitToken().equals(identity.getCommitToken())
                          || receipt
                              .getCommitToken()
                              .equals(CommitReceipt.defaultCommitToken(receipt.getProcessId())))),
              "Cannot change the identity of an attempted commit");
          return current.withReceipt(identity);
        });
  }

  public void adoptEmpty(long tableId, long processId, long epoch, long now) {
    mutate(
        tableId,
        epoch,
        current -> {
          CommitReceipt receipt = current.receipt;
          if (!receipt.isBound() || receipt.getShardEpoch() == epoch) {
            return current;
          }
          Preconditions.checkState(
              receipt.getState() == State.EMPTY
                  && receipt.getProcessId() == processId
                  && receipt.getShardEpoch() < epoch,
              "Only an unstarted receipt may be adopted");
          return current.withReceipt(
              CommitReceipt.empty(processId, epoch, receipt.getCommitToken(), now));
        });
  }

  public void markInFlight(
      long tableId, long processId, long shardEpoch, String commitToken, long now) {
    markInFlight(tableId, processId, shardEpoch, commitToken, now, null);
  }

  public void markInFlight(
      long tableId,
      long processId,
      long shardEpoch,
      String commitToken,
      long now,
      Long expectedShardEpoch) {
    mutate(
        tableId,
        expectedShardEpoch,
        current -> {
          current.checkProcess(processId);
          return current.withReceipt(
              current.receipt.markInFlight(processId, shardEpoch, commitToken, now));
        });
  }

  public void markCommitted(long tableId, long processId, long shardEpoch, long now) {
    markCommitted(tableId, processId, shardEpoch, now, null);
  }

  public void markCommitted(
      long tableId, long processId, long shardEpoch, long now, Long expectedShardEpoch) {
    mutate(
        tableId,
        expectedShardEpoch,
        current -> current.withReceipt(current.receipt.markCommitted(processId, shardEpoch, now)));
  }

  public void markSealed(
      long tableId, long processId, long shardEpoch, String commitToken, long now) {
    markSealed(tableId, processId, shardEpoch, commitToken, now, null);
  }

  public void markSealed(
      long tableId,
      long processId,
      long shardEpoch,
      String commitToken,
      long now,
      Long expectedShardEpoch) {
    mutate(
        tableId,
        expectedShardEpoch,
        current -> {
          current.checkProcess(processId);
          return current.withReceipt(
              current.receipt.markSealed(processId, shardEpoch, commitToken, now));
        });
  }

  public void clearTerminalReceipt(long tableId, long processId, long shardEpoch) {
    clearTerminalReceipt(tableId, processId, shardEpoch, null);
  }

  public void clearTerminalReceipt(
      long tableId, long processId, long shardEpoch, Long expectedShardEpoch) {
    mutate(
        tableId,
        expectedShardEpoch,
        current -> {
          CommitReceipt receipt = current.receipt;
          Preconditions.checkState(
              receipt.isTerminal()
                  && receipt.getProcessId() == processId
                  && receipt.getShardEpoch() == shardEpoch,
              "Expected a terminal receipt owned by process %s and shard epoch %s",
              processId,
              shardEpoch);
          return new ReceiptState(CommitReceipt.unbound(), processId);
        });
  }

  @Override
  protected ReceiptState decode(JsonNode json) {
    JsonNode retired = json.get(RETIRED_PROCESS_ID);
    Preconditions.checkArgument(
        retired == null || (retired.isIntegralNumber() && retired.canConvertToLong()),
        "Invalid retired process ID");
    return new ReceiptState(
        readValue(json, CommitReceipt.class), retired == null ? 0L : retired.longValue());
  }

  @Override
  protected Object encode(ReceiptState value) {
    ObjectNode json = JSON.valueToTree(value.receipt);
    if (value.retiredProcessId > 0) {
      json.put(RETIRED_PROCESS_ID, value.retiredProcessId);
    }
    return json;
  }

  static final class ReceiptState {
    private final CommitReceipt receipt;
    private final long retiredProcessId;

    private ReceiptState(CommitReceipt receipt, long retiredProcessId) {
      Preconditions.checkArgument(retiredProcessId >= 0, "Invalid retired process ID");
      Preconditions.checkArgument(
          !receipt.isBound() || receipt.getProcessId() > retiredProcessId,
          "Receipt references a retired process");
      this.receipt = receipt;
      this.retiredProcessId = retiredProcessId;
    }

    private void checkProcess(long processId) {
      Preconditions.checkState(processId > retiredProcessId, "Process %s is retired", processId);
    }

    private ReceiptState withReceipt(CommitReceipt updated) {
      return new ReceiptState(updated, retiredProcessId);
    }
  }
}
