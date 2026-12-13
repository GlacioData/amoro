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

import org.apache.amoro.shade.jackson2.com.fasterxml.jackson.annotation.JsonFormat;

/** Execution strategy for a planned table lifecycle action. */
@JsonFormat(shape = JsonFormat.Shape.STRING)
public enum ExecutionMode {
  /** Fan-out of 1..N staged tasks via the Amoro task ring with optional centralized AMS commit. */
  OPTIMIZER_TASKS,

  /** Non-blocking delegation to an asynchronous external {@code TableProcess} execution engine. */
  EXTERNAL_ASYNC_ENGINE,

  /**
   * Controlled local execution inside AMS's bounded maintenance pool via {@code TableMaintainer} or
   * a lightweight {@link LocalActionTask}.
   */
  LOCAL_AMS_MAINTENANCE
}
