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

package org.apache.amoro.server.controlplane.envelope;

/** Current lifecycle phase of a controlled table. */
public enum ControlPhase {
  IDLE,
  EVALUATING,
  PLANNING,
  EXECUTING,
  COMMITTING,
  RECONCILING_COMMIT,
  DRAINING;

  public boolean isIdle() {
    return this == IDLE;
  }

  public boolean isBusy() {
    return !isIdle();
  }

  public boolean isCommitPhase() {
    return this == COMMITTING || this == RECONCILING_COMMIT;
  }
}
