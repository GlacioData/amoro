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

import javax.annotation.Nullable;

/** Immutable evidence for one remote submission attempt, independent of checkpoint storage. */
public final class ProcessRecoveryEvidence {
  public static final String NONE = "NONE";
  public static final String PREPARED = "PREPARED";
  public static final String DISPATCHING = "DISPATCHING";
  public static final String TRACKING = "TRACKING";
  public static final String CANCELING = "CANCELING";
  public static final String UNKNOWN_SUBMIT_HOLD = "UNKNOWN_SUBMIT_HOLD";

  private static final ProcessRecoveryEvidence ABSENT =
      new ProcessRecoveryEvidence(-1L, -1, null, NONE);

  private final long processId;
  private final int retryNumber;
  @Nullable private final String submitIntentKey;
  @Nullable private final String remoteSubmitState;

  private ProcessRecoveryEvidence(
      long processId,
      int retryNumber,
      @Nullable String submitIntentKey,
      @Nullable String remoteSubmitState) {
    this.processId = processId;
    this.retryNumber = retryNumber;
    this.submitIntentKey = submitIntentKey;
    this.remoteSubmitState = remoteSubmitState;
  }

  public static String intentKey(long tableId, long processId, int retryNumber) {
    return "amoro-" + tableId + "-" + processId + "-r" + retryNumber;
  }

  public static ProcessRecoveryEvidence of(
      long processId,
      int retryNumber,
      @Nullable String submitIntentKey,
      @Nullable String remoteSubmitState) {
    return new ProcessRecoveryEvidence(processId, retryNumber, submitIntentKey, remoteSubmitState);
  }

  public static ProcessRecoveryEvidence none() {
    return ABSENT;
  }

  public boolean matches(long processId, int retryNumber) {
    return this != ABSENT && this.processId == processId && this.retryNumber == retryNumber;
  }

  public long getProcessId() {
    return processId;
  }

  public int getRetryNumber() {
    return retryNumber;
  }

  @Nullable
  public String getSubmitIntentKey() {
    return submitIntentKey;
  }

  @Nullable
  public String getRemoteSubmitState() {
    return remoteSubmitState;
  }
}
