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

import org.apache.amoro.optimizing.OptimizingType;
import org.apache.amoro.optimizing.TaskMetricsSummary;
import org.apache.amoro.process.ProcessStatus;
import org.apache.amoro.server.optimizing.OptimizingProcess;

import java.util.stream.Collectors;

/** Process read model retained by the table runtime while its managed process is active. */
public final class ManagedOptimizingProcessView implements OptimizingProcess {
  private final ManagedOptimizingProcess process;
  private final long targetSnapshot;
  private final long targetChangeSnapshot;
  private final long planTime;
  private final Runnable wakeup;

  public ManagedOptimizingProcessView(
      ManagedOptimizingProcess process,
      long targetSnapshot,
      long targetChangeSnapshot,
      long planTime,
      Runnable wakeup) {
    this.process = process;
    this.targetSnapshot = targetSnapshot;
    this.targetChangeSnapshot = targetChangeSnapshot;
    this.planTime = planTime;
    this.wakeup = wakeup;
  }

  @Override
  public long getTableId() {
    return process.getEnvelope().getTableId();
  }

  @Override
  public long getProcessId() {
    return process.getProcessId();
  }

  @Override
  public void close(boolean needCommit) {
    if (process.requestCancel(needCommit)) {
      wakeup.run();
    }
  }

  @Override
  public boolean isClosed() {
    return process.isDetached();
  }

  @Override
  public long getTargetSnapshotId() {
    return targetSnapshot;
  }

  @Override
  public long getTargetChangeSnapshotId() {
    return targetChangeSnapshot;
  }

  @Override
  public long getPlanTime() {
    return planTime;
  }

  @Override
  public long getDuration() {
    return Math.max(0, System.currentTimeMillis() - planTime);
  }

  @Override
  public OptimizingType getOptimizingType() {
    return process.getOptimizingType();
  }

  @Override
  public ProcessStatus getStatus() {
    return isClosed() ? ProcessStatus.CLOSED : ProcessStatus.RUNNING;
  }

  @Override
  public long getRunningQuotaTime(long start, long end) {
    return process.taskRuntimes().stream()
        .filter(task -> !task.finished())
        .mapToLong(task -> task.getQuotaTime(start, end))
        .sum();
  }

  @Override
  public void commit() {
    wakeup.run();
  }

  @Override
  public TaskMetricsSummary getSummary() {
    return TaskMetricsSummary.aggregate(
        process.taskRuntimes().stream()
            .map(task -> task.getTaskDescriptor().toMetricsSummary())
            .collect(Collectors.toList()));
  }
}
