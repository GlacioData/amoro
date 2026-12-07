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

import org.apache.amoro.ServerTableIdentifier;
import org.apache.amoro.api.OptimizingTask;
import org.apache.amoro.api.OptimizingTaskId;
import org.apache.amoro.api.OptimizingTaskResult;
import org.apache.amoro.controlplane.spi.CapabilityTag;
import org.apache.amoro.controlplane.spi.TableActionClass;
import org.apache.amoro.optimizing.BaseOptimizingInput;
import org.apache.amoro.optimizing.OptimizingType;
import org.apache.amoro.optimizing.TaskMetricsSummary;
import org.apache.amoro.optimizing.TaskProperties;
import org.apache.amoro.process.StagedTaskDescriptor;
import org.apache.amoro.server.controlplane.ControlPlaneDerbyFixture;
import org.apache.amoro.server.controlplane.envelope.ControlPhase;
import org.apache.amoro.server.controlplane.envelope.TableControlEnvelope;
import org.apache.amoro.server.optimizing.TaskRuntime;
import org.apache.amoro.server.optimizing.TaskRuntime.Status;
import org.apache.amoro.server.persistence.mapper.OptimizingProcessMapper;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Collectors;

final class OptimizingDerbyFixture {
  static final long EPOCH = 8;
  static final String GROUP = "group";
  static final String TOKEN = "worker";
  static final int THREAD = 1;
  static final long NOW = 100_000;
  private static final AtomicLong IDS = new AtomicLong(221_000);
  final ControlPlaneDerbyFixture derby = new ControlPlaneDerbyFixture();
  final long pid = IDS.incrementAndGet();
  final ServerTableIdentifier id = derby.createTable("managed-" + pid, EPOCH);
  final TableControlEnvelope envelope = new TableControlEnvelope(id.getId(), (byte) 0);
  final QuotaLedger quota = new QuotaLedger();
  final PlanningMemoryBudget budget = new PlanningMemoryBudget(128);
  final List<TaskRuntime<Descriptor>> tasks = new ArrayList<>();

  OptimizingDerbyFixture(int taskCount) {
    envelope.setShardEpoch(EPOCH);
    envelope.setGroupName(GROUP);
    derby.createRunningProcess(id.getId(), pid);
    for (int tid = 1; tid <= taskCount; tid++) {
      tasks.add(new TaskRuntime<>(new OptimizingTaskId(pid, tid), new Descriptor(id.getId())));
    }
    if (!tasks.isEmpty()) {
      derby.write(
          OptimizingProcessMapper.class,
          mapper -> mapper.insertTaskRuntimes(new ArrayList<>(tasks)));
    }
  }

  ManagedOptimizingProcess managed(boolean partial, boolean replan) {
    budget.reservePayload(id.getId(), envelope.useManagedSpecGeneration(), 8L * tasks.size());
    return new ManagedOptimizingProcess(
        envelope,
        pid,
        TableActionClass.REWRITE_DATA,
        replan ? OptimizingType.FULL : OptimizingType.MAJOR,
        CapabilityTag.CPU_GENERAL,
        partial,
        replan,
        quota,
        budget,
        tasks.stream().map(t -> new ManagedTask(t, 0, 0, 8)).collect(Collectors.toList()),
        bytes -> TaskCompletion.success("result", null));
  }

  ManagedOptimizingProcess activate(boolean partial, boolean replan) {
    ManagedOptimizingProcess process = managed(partial, replan);
    process.activate(ControlPhase.EXECUTING, false, () -> {});
    return process;
  }

  List<Status> statuses() {
    return derby.read(
        OptimizingProcessMapper.class,
        mapper ->
            mapper.selectOptimizeTaskMetasWithoutFailReasonByProcess(id.getId(), pid).stream()
                .map(task -> task.getStatus())
                .collect(Collectors.toList()));
  }

  static long attempt(OptimizingTask task) {
    return Long.parseLong(task.getProperties().get(TaskProperties.TASK_ATTEMPT_ID));
  }

  static OptimizingTaskResult success(OptimizingTask task) {
    return new OptimizingTaskResult(task.getTaskId(), THREAD)
        .setSummary(task.getProperties())
        .setTaskOutput(new byte[] {1});
  }

  static final class Input extends BaseOptimizingInput {
    private static final long serialVersionUID = 1L;
  }

  static final class Descriptor extends StagedTaskDescriptor<Input, String, TaskMetricsSummary> {
    Descriptor(long tableId) {
      super(tableId, new Input(), Collections.singletonMap("test", "true"));
    }

    public String getPartition() {
      return "test";
    }

    @Override
    protected void calculateSummary() {}

    @Override
    protected String deserializeOutput(byte[] bytes) {
      return "result";
    }

    @Override
    public TaskMetricsSummary toMetricsSummary() {
      return ignored -> Collections.emptyMap();
    }
  }
}
