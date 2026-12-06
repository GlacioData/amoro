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

package org.apache.amoro.controlplane;

/**
 * Single-step declarative reconcile contract driven inside a single-flight mailbox.
 *
 * <p>Implementations must be idempotent and non-blocking; throwing {@link TerminalState#INSTANCE}
 * permanently detaches the controller from further scheduled invocations.
 */
@FunctionalInterface
public interface Controller {

  /**
   * Executes one idempotent, non-blocking reconcile step.
   *
   * @return outcome guiding whether the scheduler settles, retries, or remains queued
   * @throws TerminalState when the controlled resource has permanently reached a terminal stop
   */
  TransitionResult invoke();
}
