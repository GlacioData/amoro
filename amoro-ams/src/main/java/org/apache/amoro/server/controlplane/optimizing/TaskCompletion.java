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

package org.apache.amoro.server.controlplane.optimizing;

import org.apache.amoro.api.OptimizingTaskResult;

import java.util.Objects;
import java.util.function.Function;

/** Decoded output and typed metrics, prepared before entering the process transaction. */
public final class TaskCompletion {
  final Object output;
  final Object summary;
  final String reason;

  private TaskCompletion(Object output, Object summary, String reason) {
    this.output = output;
    this.summary = summary;
    this.reason = reason;
  }

  static TaskCompletion decode(
      OptimizingTaskResult result, Function<byte[], TaskCompletion> decoder) {
    if (result.getErrorMessage() != null) {
      return failure(result.getErrorMessage());
    }
    byte[] bytes = result.getTaskOutput();
    if (bytes == null || bytes.length == 0) {
      return failure("Missing task output");
    }
    try {
      return Objects.requireNonNull(decoder.apply(bytes), "decoded output");
    } catch (RuntimeException failure) {
      return failure("Task output could not be decoded");
    }
  }

  public static TaskCompletion success(Object output, Object summary) {
    return new TaskCompletion(Objects.requireNonNull(output, "output"), summary, null);
  }

  public static TaskCompletion failure(String reason) {
    return new TaskCompletion(null, null, Objects.requireNonNull(reason, "reason"));
  }
}
