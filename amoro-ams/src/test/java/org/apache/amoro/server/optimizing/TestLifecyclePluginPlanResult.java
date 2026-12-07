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

package org.apache.amoro.server.optimizing;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyDouble;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import org.apache.amoro.AmoroTable;
import org.apache.amoro.TableFormat;
import org.apache.amoro.controlplane.spi.ActionDescriptor;
import org.apache.amoro.controlplane.spi.ActionPlanContext;
import org.apache.amoro.controlplane.spi.ActionUrgency;
import org.apache.amoro.controlplane.spi.LegacyProcessFactoryBridge;
import org.apache.amoro.controlplane.spi.TableActionClass;
import org.apache.amoro.controlplane.spi.TableActionPlan;
import org.apache.amoro.controlplane.spi.TableVersionStamp;
import org.apache.amoro.optimizing.OptimizingPlanResult;
import org.apache.amoro.optimizing.OptimizingType;
import org.apache.amoro.optimizing.TableOptimizingPlanner;
import org.apache.amoro.process.ProcessFactory;
import org.apache.amoro.process.StagedTaskDescriptor;
import org.apache.amoro.server.table.DefaultTableRuntime;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.Collections;
import java.util.List;

class TestLifecyclePluginPlanResult {
  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  @SuppressWarnings({"rawtypes", "unchecked"})
  void emptyPlanIsNotAdmittedAndNonEmptyPlanKeepsTasks(boolean empty) {
    AmoroTable<?> table = mock(AmoroTable.class);
    DefaultTableRuntime runtime = mock(DefaultTableRuntime.class);
    when(runtime.getFormat()).thenReturn(TableFormat.PAIMON);
    ProcessFactory factory = mock(ProcessFactory.class);
    when(factory.supportedFormats()).thenReturn(Collections.singleton(TableFormat.PAIMON));
    when(factory.isOptimizingEligible(runtime)).thenReturn(true);
    TableOptimizingPlanner planner = mock(TableOptimizingPlanner.class);
    when(planner.isNecessary()).thenReturn(true);
    List<StagedTaskDescriptor<?, ?, ?>> tasks =
        empty
            ? Collections.emptyList()
            : Collections.singletonList(mock(StagedTaskDescriptor.class));
    OptimizingPlanResult<?> result =
        new OptimizingPlanResult(
            7L,
            OptimizingType.MINOR,
            1L,
            2L,
            -1L,
            tasks,
            Collections.emptyMap(),
            Collections.emptyMap());
    when(planner.plan()).thenAnswer(invocation -> result);
    when(factory.createPlanner(any(), any(), anyDouble(), anyLong(), any())).thenReturn(planner);

    ActionDescriptor action =
        ActionDescriptor.builder(
                TableActionClass.REWRITE_DATA, "rewrite-data", ActionUrgency.REWRITE)
            .build();
    TableVersionStamp pinned =
        TableVersionStamp.of(
            Collections.singletonMap(TableVersionStamp.DEFAULT_DOMAIN, 2L),
            TableVersionStamp.UNKNOWN_ORDER,
            null);
    TableActionPlan plan =
        new LegacyProcessFactoryBridge(factory)
            .plan(
                ActionPlanContext.builder(runtime, action)
                    .table(table)
                    .processId(7L)
                    .expectedPinnedVersion(pinned)
                    .build());
    verify(planner).plan();
    assertEquals(!empty, plan.isReady());
    assertEquals(tasks, plan.getTasks());
    if (empty) {
      assertFalse(plan.isReplanRequired());
    } else {
      assertTrue(plan.isRequiresCentralCommit());
    }
  }
}
