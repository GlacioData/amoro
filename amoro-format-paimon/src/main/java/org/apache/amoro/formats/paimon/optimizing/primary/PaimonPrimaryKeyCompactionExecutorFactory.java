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

package org.apache.amoro.formats.paimon.optimizing.primary;

import org.apache.amoro.optimizing.OptimizingExecutor;
import org.apache.amoro.optimizing.OptimizingExecutorFactory;
import org.apache.amoro.optimizing.TaskProperties;
import org.apache.paimon.disk.IOManagerImpl;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

public class PaimonPrimaryKeyCompactionExecutorFactory
    implements OptimizingExecutorFactory<PaimonPrimaryKeyCompactionInput> {

  private static final long serialVersionUID = 1L;

  private String[] spillDirs;

  @Override
  public void initialize(Map<String, String> properties) {
    String configuredDiskPath =
        properties == null ? null : properties.get(TaskProperties.DISK_STORAGE_PATH);
    this.spillDirs = parseSpillDirs(configuredDiskPath);
  }

  @Override
  public OptimizingExecutor<PaimonPrimaryKeyCompactionOutput> createExecutor(
      PaimonPrimaryKeyCompactionInput input) {
    return new PaimonPrimaryKeyCompactionExecutor(input, spillDirs);
  }

  /**
   * Splits Optimizer {@link TaskProperties#DISK_STORAGE_PATH} using Paimon's native multi-directory
   * delimiter rule ({@code ","} or {@link java.io.File#pathSeparator}) and trims blank entries so
   * {@link org.apache.paimon.disk.IOManager#create(String[])} distributes local Lookup SST and sort
   * spill channels across configured Optimizer disks instead of {@code /tmp}: <a
   * href="https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/disk/IOManagerImpl.java#L160-L164">
   * IOManagerImpl.java#L160-L164</a>
   */
  static String[] parseSpillDirs(String rawDiskStoragePath) {
    if (rawDiskStoragePath == null) {
      return null;
    }
    String[] candidates = IOManagerImpl.splitPaths(rawDiskStoragePath);
    List<String> normalized = new ArrayList<>(candidates.length);
    for (String candidate : candidates) {
      if (candidate == null) {
        continue;
      }
      String trimmed = candidate.trim();
      if (!trimmed.isEmpty()) {
        normalized.add(trimmed);
      }
    }
    return normalized.isEmpty() ? null : normalized.toArray(new String[0]);
  }
}
