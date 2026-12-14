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
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockConstruction;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import org.apache.amoro.TableFormat;
import org.apache.amoro.controlplane.spi.ActionDescriptor;
import org.apache.amoro.controlplane.spi.ActionPlanContext;
import org.apache.amoro.controlplane.spi.ActionUrgency;
import org.apache.amoro.controlplane.spi.TableActionClass;
import org.apache.amoro.controlplane.spi.TableActionPlan;
import org.apache.amoro.controlplane.spi.TableVersionStamp;
import org.apache.amoro.formats.paimon.PaimonTable;
import org.apache.amoro.formats.paimon.controlplane.PaimonFormatLifecyclePlugin;
import org.apache.amoro.formats.paimon.optimizing.PaimonCompactionTask;
import org.apache.amoro.formats.paimon.optimizing.PaimonOptimizingEligibility;
import org.apache.amoro.formats.paimon.optimizing.plan.PaimonOptimizingPlanner;
import org.apache.amoro.optimizing.OptimizingPlanResult;
import org.apache.amoro.optimizing.OptimizingType;
import org.apache.amoro.server.table.DefaultTableRuntime;
import org.apache.paimon.CoreOptions;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.MockedConstruction;

import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

class TestLifecyclePluginPlanResult {
  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void emptyPlanIsNotAdmittedAndNonEmptyPlanKeepsTasks(boolean empty) {
    PaimonTable table = mock(PaimonTable.class);
    DefaultTableRuntime runtime = mock(DefaultTableRuntime.class);
    when(runtime.getFormat()).thenReturn(TableFormat.PAIMON);
    Map<String, String> properties = new HashMap<>();
    properties.put(CoreOptions.WRITE_ONLY.key(), "true");
    properties.put(PaimonOptimizingEligibility.SELF_OPTIMIZING_ENABLED, "true");
    when(runtime.getTableConfig()).thenReturn(properties);
    List<PaimonCompactionTask> tasks =
        empty ? Collections.emptyList() : Collections.singletonList(new PaimonCompactionTask());
    OptimizingPlanResult<PaimonCompactionTask> result =
        new OptimizingPlanResult<>(
            7L,
            OptimizingType.MINOR,
            1L,
            2L,
            -1L,
            tasks,
            Collections.emptyMap(),
            Collections.emptyMap());

    ActionDescriptor action =
        ActionDescriptor.builder(
                TableActionClass.REWRITE_DATA, "rewrite-data", ActionUrgency.REWRITE)
            .build();
    TableVersionStamp pinned =
        TableVersionStamp.of(
            Collections.singletonMap(TableVersionStamp.DEFAULT_DOMAIN, 2L),
            TableVersionStamp.UNKNOWN_ORDER,
            null);
    TableActionPlan plan;
    try (MockedConstruction<PaimonOptimizingPlanner> planners =
        mockConstruction(
            PaimonOptimizingPlanner.class,
            (planner, context) -> {
              when(planner.isNecessary()).thenReturn(true);
              when(planner.plan()).thenReturn(result);
            })) {
      plan =
          new PaimonFormatLifecyclePlugin()
              .plan(
                  ActionPlanContext.builder(runtime, action)
                      .table(table)
                      .processId(7L)
                      .expectedPinnedVersion(pinned)
                      .build());
      assertEquals(1, planners.constructed().size());
      verify(planners.constructed().get(0)).plan();
    }
    assertEquals(pinned, plan.getPinnedVersion());
    assertEquals(!empty, plan.isReady());
    assertEquals(tasks, plan.getTasks());
    if (empty) {
      assertFalse(plan.isReplanRequired());
    } else {
      assertTrue(plan.isRequiresCentralCommit());
    }
  }
}
