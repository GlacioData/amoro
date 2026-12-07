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

import org.apache.amoro.controlplane.spi.TableActionClass;
import org.apache.amoro.optimizing.TableOptimizing;
import org.apache.amoro.optimizing.TaskMetricsSummary;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** Serializable output produced by {@link LanceCompactionExecutor}. */
public final class LanceCompactionOutput implements TableOptimizing.OptimizingOutput, Serializable {

  private static final long serialVersionUID = 1L;

  private long baseVersion;
  private TableActionClass actionClass;
  private List<String> outputFragmentPaths;
  private String indexPath;
  private int outputFileCount;
  private long outputBytes;
  private long outputRecords;

  public LanceCompactionOutput() {
    this.outputFragmentPaths = Collections.emptyList();
  }

  public LanceCompactionOutput(
      long baseVersion,
      TableActionClass actionClass,
      List<String> outputFragmentPaths,
      String indexPath,
      int outputFileCount,
      long outputBytes,
      long outputRecords) {
    this.baseVersion = baseVersion;
    this.actionClass = actionClass;
    this.outputFragmentPaths =
        outputFragmentPaths == null
            ? Collections.emptyList()
            : Collections.unmodifiableList(new ArrayList<>(outputFragmentPaths));
    this.indexPath = indexPath;
    this.outputFileCount = Math.max(0, outputFileCount);
    this.outputBytes = Math.max(0L, outputBytes);
    this.outputRecords = Math.max(0L, outputRecords);
  }

  public long getBaseVersion() {
    return baseVersion;
  }

  public TableActionClass getActionClass() {
    return actionClass;
  }

  public List<String> getOutputFragmentPaths() {
    return outputFragmentPaths;
  }

  public String getIndexPath() {
    return indexPath;
  }

  public int getOutputFileCount() {
    return outputFileCount;
  }

  public long getOutputBytes() {
    return outputBytes;
  }

  public long getOutputRecords() {
    return outputRecords;
  }

  @Override
  public Map<String, String> summary() {
    Map<String, String> map = new LinkedHashMap<>();
    map.put(TaskMetricsSummary.OUTPUT_DATA_FILES, Integer.toString(outputFileCount));
    map.put(TaskMetricsSummary.OUTPUT_DATA_SIZE, Long.toString(outputBytes));
    map.put(TaskMetricsSummary.OUTPUT_DATA_RECORDS, Long.toString(outputRecords));
    return Collections.unmodifiableMap(map);
  }
}
