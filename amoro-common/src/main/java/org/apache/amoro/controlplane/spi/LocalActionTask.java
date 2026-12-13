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

import java.util.Map;

/**
 * Lightweight non-{@code TableMaintainer} local work executed inside AMS's bounded local
 * maintenance pool (for example, Hive metadata sync, Paimon metadata sync, or static-table cleanup
 * watermark advancement).
 */
@FunctionalInterface
public interface LocalActionTask {

  /**
   * Executes the local maintenance task using the restricted and fenced {@code context}.
   *
   * @param context read-only and context-bound fenced execution context
   * @return summary entries persisted on the completed process (may be empty)
   * @throws Exception if execution fails
   */
  Map<String, String> execute(LocalActionExecutionContext context) throws Exception;
}
