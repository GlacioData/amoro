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
import org.apache.amoro.process.StagedTaskDescriptor;
import org.apache.amoro.server.persistence.OptimizingPayloadCodec;
import org.apache.amoro.server.persistence.OptimizingPayloadException;

import java.io.InvalidClassException;
import java.util.Objects;
import java.util.function.Function;

/** Decoded output and typed metrics, prepared before entering the process transaction. */
public final class TaskCompletion {
  final Object output;
  final Object summary;
  final String reason;
  final long outputBytes;

  private TaskCompletion(Object output, Object summary, String reason, long outputBytes) {
    this.output = output;
    this.summary = summary;
    this.reason = reason;
    this.outputBytes = Math.max(0L, outputBytes);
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

  static TaskCompletion decodeOutput(byte[] bytes, long maxBytes) {
    try {
      OptimizingPayloadCodec.DecodedValue<Object> decoded =
          OptimizingPayloadCodec.decodeMeasured(bytes, maxBytes);
      return success(decoded.getValue(), null, decoded.getUncompressedBytes());
    } catch (InvalidClassException failure) {
      throw new OptimizingPayloadException(
          OptimizingPayloadException.FailureReason.DESERIALIZATION_FAILED,
          failure.getMessage(),
          failure);
    }
  }

  TaskCompletion summarize(StagedTaskDescriptor<?, ?, ?> descriptor) {
    if (reason != null || summary != null) {
      return this;
    }
    StagedTaskDescriptor<?, ?, ?> completed = descriptor.withDecodedOutput(output);
    return success(completed.getOutput(), completed.getSummary(), outputBytes);
  }

  public static TaskCompletion success(Object output, Object summary) {
    return success(output, summary, 0L);
  }

  public static TaskCompletion success(Object output, Object summary, long outputBytes) {
    return new TaskCompletion(Objects.requireNonNull(output, "output"), summary, null, outputBytes);
  }

  public static TaskCompletion failure(String reason) {
    return new TaskCompletion(null, null, Objects.requireNonNull(reason, "reason"), 0L);
  }
}
