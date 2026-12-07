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
import org.apache.amoro.optimizing.BaseOptimizingInput;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Objects;

/** Serializable optimizer task input describing Lance fragments to compact or index. */
public final class LanceCompactionInput extends BaseOptimizingInput {

  private static final long serialVersionUID = 1L;

  private long version;
  private TableActionClass actionClass;
  private List<String> fragmentPaths;
  private String outputTargetPath;
  private int inputFileCount;
  private long inputBytes;
  private long inputRecords;

  public LanceCompactionInput() {
    this.fragmentPaths = Collections.emptyList();
  }

  public LanceCompactionInput(
      long version,
      TableActionClass actionClass,
      List<String> fragmentPaths,
      String outputTargetPath,
      int inputFileCount,
      long inputBytes,
      long inputRecords) {
    this.version = version;
    this.actionClass = Objects.requireNonNull(actionClass, "actionClass must not be null");
    this.fragmentPaths =
        fragmentPaths == null
            ? Collections.emptyList()
            : Collections.unmodifiableList(new ArrayList<>(fragmentPaths));
    this.outputTargetPath = outputTargetPath;
    this.inputFileCount = Math.max(0, inputFileCount);
    this.inputBytes = Math.max(0L, inputBytes);
    this.inputRecords = Math.max(0L, inputRecords);
  }

  public long getVersion() {
    return version;
  }

  public TableActionClass getActionClass() {
    return actionClass;
  }

  public List<String> getFragmentPaths() {
    return fragmentPaths;
  }

  public String getOutputTargetPath() {
    return outputTargetPath;
  }

  public int getInputFileCount() {
    return inputFileCount;
  }

  public long getInputBytes() {
    return inputBytes;
  }

  public long getInputRecords() {
    return inputRecords;
  }
}
