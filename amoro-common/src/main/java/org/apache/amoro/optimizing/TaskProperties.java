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

package org.apache.amoro.optimizing;

import org.apache.amoro.OptimizerProperties;
import org.apache.amoro.controlplane.spi.CapabilityTag;
import org.apache.amoro.controlplane.spi.TableActionClass;

import java.util.Locale;
import java.util.Map;
import java.util.Optional;

public class TaskProperties {

  public static final String TASK_EXECUTOR_FACTORY_IMPL = "task-executor-factory-impl";

  public static final String PROCESS_ID = "process-id";
  public static final String UNKNOWN_PROCESS_ID = "unknown";

  /**
   * Attempt id of a task execution round, stamped by AMS on every schedule and echoed back by the
   * optimizer in the result summary, so AMS can tell a stale completion of a previous attempt apart
   * from the current one.
   */
  public static final String TASK_ATTEMPT_ID = "task-attempt-id";

  /** Capability tag required by an optimizing task for heterogeneous optimizer routing. */
  public static final String CAPABILITY_TAG = "amoro.task.capability";

  /** Lifecycle action class name propagated to executors for metrics and timeout isolation. */
  public static final String ACTION_CLASS = "amoro.task.action-class";

  public static final String EXTEND_DISK_STORAGE =
      OptimizerProperties.OPTIMIZER_EXTEND_DISK_STORAGE;
  public static final boolean EXTEND_DISK_STORAGE_DEFAULT = false;

  public static final String MEMORY_STORAGE_SIZE =
      OptimizerProperties.OPTIMIZER_MEMORY_STORAGE_SIZE;
  public static final long MEMORY_STORAGE_SIZE_DEFAULT = 512 * 1024 * 1024;

  public static final String DISK_STORAGE_PATH = OptimizerProperties.OPTIMIZER_DISK_STORAGE_PATH;

  public static final String OUTPUT_DIR = "output_location";

  public static final String MOVE_FILE_TO_HIVE_LOCATION = "move-files-to-hive-location";

  /** Full partition display string preserved in task properties when the DB label is truncated. */
  public static final String PARTITION_DISPLAY = "paimon.partition-display";

  public static String getProcessId(Map<String, String> properties) {
    String processId = properties.get(PROCESS_ID);
    if (processId == null || processId.trim().isEmpty()) {
      processId = UNKNOWN_PROCESS_ID;
    }
    return processId;
  }

  /**
   * Resolves the required {@link CapabilityTag} from task properties, defaulting to {@link
   * CapabilityTag#CPU_GENERAL} when {@code properties} or the key is absent or blank.
   */
  public static CapabilityTag getCapabilityTag(Map<String, String> properties) {
    if (properties == null) {
      return CapabilityTag.CPU_GENERAL;
    }
    String raw = properties.get(CAPABILITY_TAG);
    if (raw == null || raw.trim().isEmpty()) {
      return CapabilityTag.CPU_GENERAL;
    }
    return CapabilityTag.of(raw);
  }

  /**
   * Resolves the optional {@link TableActionClass} from task properties, returning empty if absent
   * or unrecognized by this node version.
   */
  public static Optional<TableActionClass> getActionClass(Map<String, String> properties) {
    if (properties == null) {
      return Optional.empty();
    }
    String raw = properties.get(ACTION_CLASS);
    if (raw == null || raw.trim().isEmpty()) {
      return Optional.empty();
    }
    try {
      return Optional.of(TableActionClass.valueOf(raw.trim().toUpperCase(Locale.ROOT)));
    } catch (IllegalArgumentException ignored) {
      return Optional.empty();
    }
  }
}
