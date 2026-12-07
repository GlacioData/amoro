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

package org.apache.amoro.formats.lance;

import org.apache.amoro.optimizing.CommonTaskMetricsSummary;
import org.apache.amoro.optimizing.TaskMetricsSummary;
import org.apache.amoro.optimizing.TaskProperties;
import org.apache.amoro.process.StagedTaskDescriptor;
import org.apache.amoro.utils.SerializationUtil;

import java.util.HashMap;
import java.util.Map;

/**
 * Staged optimizing/indexing/maintenance task descriptor for {@link LanceTable} actions recovered
 * cleanly through {@link LanceTaskRecoveryCodecProvider}.
 */
public final class LanceCompactionTask
    extends StagedTaskDescriptor<
        LanceCompactionInput, LanceCompactionOutput, CommonTaskMetricsSummary> {

  private static final long serialVersionUID = 1L;

  private String partition = "";

  public LanceCompactionTask() {}

  public LanceCompactionTask(
      long tableId, LanceCompactionInput input, Map<String, String> properties) {
    this(tableId, "", input, properties);
  }

  public LanceCompactionTask(
      long tableId, String partition, LanceCompactionInput input, Map<String, String> properties) {
    super(tableId, input, properties == null ? new HashMap<>() : new HashMap<>(properties));
    String normalized = partition == null ? "" : partition;
    this.partition = normalized;
    if (this.properties != null) {
      if (!normalized.isEmpty()) {
        this.properties.put(TaskProperties.PARTITION_DISPLAY, normalized);
      } else {
        this.properties.putIfAbsent(TaskProperties.PARTITION_DISPLAY, "");
      }
    }
    ensureExecutorFactoryImpl(LanceCompactionExecutorFactory.class.getName());
  }

  public String getPartition() {
    return partition == null ? "" : partition;
  }

  public void setPartition(String partition) {
    this.partition = partition == null ? "" : partition;
    if (this.properties != null) {
      this.properties.put(TaskProperties.PARTITION_DISPLAY, this.partition);
    }
  }

  @Override
  protected void calculateSummary() {
    LanceCompactionInput input = getInput();
    LanceCompactionOutput output = getOutput();
    int inFiles = input == null ? 0 : input.getInputFileCount();
    long inBytes = input == null ? 0L : input.getInputBytes();
    long inRecords = input == null ? 0L : input.getInputRecords();
    int outFiles = output == null ? 0 : output.getOutputFileCount();
    long outBytes = output == null ? 0L : output.getOutputBytes();
    long outRecords = output == null ? 0L : output.getOutputRecords();
    summary =
        CommonTaskMetricsSummary.ofStats(
            inFiles, inBytes, inRecords, outFiles, outBytes, outRecords);
  }

  @Override
  protected LanceCompactionOutput deserializeOutput(byte[] bytes) {
    return SerializationUtil.simpleDeserialize(bytes);
  }

  @Override
  public TaskMetricsSummary toMetricsSummary() {
    if (summary == null) {
      calculateSummary();
    }
    return summary != null ? summary : CommonTaskMetricsSummary.EMPTY;
  }
}
