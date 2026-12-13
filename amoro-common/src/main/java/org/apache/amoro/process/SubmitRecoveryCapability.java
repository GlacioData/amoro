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

package org.apache.amoro.process;

import org.apache.amoro.shade.jackson2.com.fasterxml.jackson.annotation.JsonFormat;

/**
 * Recovery guarantees an engine provides for a single submit intent after an uncertain dispatch.
 */
@JsonFormat(shape = JsonFormat.Shape.STRING)
public enum SubmitRecoveryCapability {
  /** The caller must preserve uncertainty until it obtains independent evidence. */
  NONE,
  /** Repeating the same submit intent cannot launch another process. */
  IDEMPOTENT_SUBMIT,
  /** The engine can probe an intent without submitting work. */
  LOOKUP,
  /** The engine supports both safe resubmission and read-only probing. */
  IDEMPOTENT_SUBMIT_AND_LOOKUP
}
