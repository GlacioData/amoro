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

package org.apache.amoro.controlplane;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.apache.amoro.Action;
import org.apache.amoro.AmoroTable;
import org.apache.amoro.IcebergActions;
import org.apache.amoro.OptimizerProperties;
import org.apache.amoro.ServerTableIdentifier;
import org.apache.amoro.TableFormat;
import org.apache.amoro.TableRuntime;
import org.apache.amoro.api.OptimizingTask;
import org.apache.amoro.api.OptimizingTaskId;
import org.apache.amoro.config.TableConfiguration;
import org.apache.amoro.controlplane.spi.ActionConflictPolicy;
import org.apache.amoro.controlplane.spi.ActionDescriptor;
import org.apache.amoro.controlplane.spi.ActionEvalContext;
import org.apache.amoro.controlplane.spi.ActionPlanContext;
import org.apache.amoro.controlplane.spi.ActionUrgency;
import org.apache.amoro.controlplane.spi.CapabilityTag;
import org.apache.amoro.controlplane.spi.ExecutionMode;
import org.apache.amoro.controlplane.spi.ExternalAsyncJobSpec;
import org.apache.amoro.controlplane.spi.TableActionClass;
import org.apache.amoro.controlplane.spi.TableActionEvaluation;
import org.apache.amoro.controlplane.spi.TableActionPlan;
import org.apache.amoro.controlplane.spi.TableVersionStamp;
import org.apache.amoro.controlplane.spi.VersionPin;
import org.apache.amoro.metrics.MetricRegistry;
import org.apache.amoro.optimizing.TaskMetricsSummary;
import org.apache.amoro.optimizing.TaskProperties;
import org.apache.amoro.process.ExecuteEngine;
import org.apache.amoro.process.StagedTaskDescriptor;
import org.apache.amoro.process.TableProcess;
import org.apache.amoro.process.TableProcessStore;
import org.apache.amoro.shade.jackson2.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.amoro.table.StateKey;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;

/**
 * Unit tests for {@link CapabilityTag}, {@link ActionConflictPolicy}, {@link ActionUrgency}, {@link
 * ExternalAsyncJobSpec}, and {@link TableActionPlan} invariants.
 */
public class TestActionConflictPolicyAndCapability {

  @Test
  public void testTrailingScopeSeparatorsPreserveOverlap() {
    ActionDescriptor parent =
        ActionDescriptor.builder(TableActionClass.REWRITE_DATA, "rewrite", ActionUrgency.REWRITE)
            .scopeKey(" dt=1// / ")
            .build();
    ActionDescriptor child =
        ActionDescriptor.builder(TableActionClass.REWRITE_DATA, "rewrite", ActionUrgency.REWRITE)
            .scopeKey("dt=1/bucket=2")
            .build();
    assertEquals("dt=1", parent.getScopeKey());
    assertTrue(ActionConflictPolicy.defaultBaseline().conflictsWith(parent, child));
  }

  @Test
  public void testInvalidSequenceMapsLeaveEveryTaskUnchanged() {
    ActionDescriptor descriptor =
        ActionDescriptor.builder(TableActionClass.REWRITE_DATA, "rewrite", ActionUrgency.REWRITE)
            .build();
    for (boolean invalidFrom : Arrays.asList(true, false)) {
      StagedTaskDescriptor<String, String, String> first = new SimpleTask(1L, null);
      StagedTaskDescriptor<String, String, String> second =
          new SimpleTask(1L, Collections.emptyMap());
      Map<String, Long> invalid = Collections.singletonMap("dt=1", null);
      assertThrows(
          NullPointerException.class,
          () ->
              TableActionPlan.optimizerTasks(
                  descriptor,
                  TableVersionStamp.singleDomain(1L, 1L),
                  1L,
                  true,
                  Arrays.asList(first, second),
                  invalidFrom ? invalid : null,
                  invalidFrom ? null : invalid,
                  0));
      assertNull(first.getProperties());
      assertTrue(second.getProperties().isEmpty());
    }
  }

  @Test
  public void testCapabilityTagNormalizationCanonicalFormattingAndLegacyFallbacks() {
    assertSame(CapabilityTag.CPU_GENERAL, CapabilityTag.of("CPU_GENERAL"));
    assertSame(CapabilityTag.CPU_GENERAL, CapabilityTag.of(" cpu-general "));
    assertSame(CapabilityTag.HIGH_MEM, CapabilityTag.of("HIGH_MEM"));
    assertSame(CapabilityTag.ROCKSDB_DISK, CapabilityTag.of("rocksdb_disk"));
    assertSame(CapabilityTag.GPU_VECTOR, CapabilityTag.of("GPU_VECTOR"));
    assertSame(CapabilityTag.SIMD_NATIVE, CapabilityTag.of("SIMD_NATIVE"));

    CapabilityTag custom = CapabilityTag.of("  NVME_Tier1.v2 ");
    assertEquals("nvme-tier1.v2", custom.value());

    // Rolling upgrade fallback: null/empty/comma-only -> {cpu-general}
    assertEquals(Collections.singleton(CapabilityTag.CPU_GENERAL), CapabilityTag.parseSet(null));
    assertEquals(Collections.singleton(CapabilityTag.CPU_GENERAL), CapabilityTag.parseSet(""));
    assertEquals(Collections.singleton(CapabilityTag.CPU_GENERAL), CapabilityTag.parseSet("   "));
    assertEquals(Collections.singleton(CapabilityTag.CPU_GENERAL), CapabilityTag.parseSet(" , , "));

    Set<CapabilityTag> parsed = CapabilityTag.parseSet("GPU_VECTOR, cpu-general, gpu-vector");
    assertEquals(
        new HashSet<>(Arrays.asList(CapabilityTag.GPU_VECTOR, CapabilityTag.CPU_GENERAL)), parsed);
    // Canonical sorted & deduplicated formatting regardless of input order
    assertEquals(
        "cpu-general,gpu-vector",
        CapabilityTag.formatSet(
            Arrays.asList(
                CapabilityTag.GPU_VECTOR, CapabilityTag.CPU_GENERAL, CapabilityTag.GPU_VECTOR)));
    assertEquals("cpu-general", CapabilityTag.formatSet(null));

    // TaskProperties & OptimizerProperties helpers
    assertEquals(CapabilityTag.CPU_GENERAL, TaskProperties.getCapabilityTag(null));
    assertEquals(
        CapabilityTag.CPU_GENERAL, TaskProperties.getCapabilityTag(Collections.emptyMap()));
    assertEquals(
        CapabilityTag.GPU_VECTOR,
        TaskProperties.getCapabilityTag(
            Collections.singletonMap(TaskProperties.CAPABILITY_TAG, "GPU_VECTOR")));
    assertEquals(
        Optional.of(TableActionClass.BUILD_INDEX),
        TaskProperties.getActionClass(
            Collections.singletonMap(TaskProperties.ACTION_CLASS, "build_index")));
    assertEquals(
        Optional.empty(),
        TaskProperties.getActionClass(
            Collections.singletonMap(TaskProperties.ACTION_CLASS, "FUTURE_ACTION")));

    assertEquals(
        Collections.singleton(CapabilityTag.CPU_GENERAL),
        OptimizerProperties.parseCapabilities(null));
    assertEquals(
        new HashSet<>(Arrays.asList(CapabilityTag.CPU_GENERAL, CapabilityTag.GPU_VECTOR)),
        OptimizerProperties.parseCapabilities(
            Collections.singletonMap(
                OptimizerProperties.OPTIMIZER_CAPABILITIES, "cpu-general, GPU_VECTOR")));

    assertThrows(IllegalArgumentException.class, () -> CapabilityTag.of(null));
    assertThrows(IllegalArgumentException.class, () -> CapabilityTag.of("   "));
    assertThrows(IllegalArgumentException.class, () -> CapabilityTag.of("cpu,gpu"));
    assertThrows(IllegalArgumentException.class, () -> CapabilityTag.of("-leading-dash"));
  }

  @Test
  public void testConflictMatrixHierarchicalScopesAndCommutativeComposition() {
    ActionConflictPolicy baseline = ActionConflictPolicy.defaultBaseline();
    ActionConflictPolicy lance = ActionConflictPolicy.lanceVectorIndexSafe();

    for (TableActionClass a : TableActionClass.values()) {
      for (TableActionClass b : TableActionClass.values()) {
        ActionDescriptor active = descriptor(a, ActionUrgency.REWRITE, null, 0, 1L);
        ActionDescriptor candidate = descriptor(b, ActionUrgency.REWRITE, null, 0, 2L);

        boolean expectedBaselineConflict =
            (a == b)
                || isPair(a, b, TableActionClass.EXPIRE_VERSIONS, TableActionClass.RECLAIM_STORAGE);
        assertEquals(
            expectedBaselineConflict,
            baseline.conflictsWith(active, candidate),
            "Baseline mismatch for (" + a + ", " + b + ")");
        assertEquals(
            expectedBaselineConflict,
            baseline.conflictsWith(candidate, active),
            "Baseline symmetry mismatch for (" + a + ", " + b + ")");

        boolean expectedLanceConflict =
            expectedBaselineConflict
                || isPair(a, b, TableActionClass.REWRITE_DATA, TableActionClass.BUILD_INDEX);
        assertEquals(
            expectedLanceConflict,
            lance.conflictsWith(active, candidate),
            "Lance mismatch for (" + a + ", " + b + ")");
        assertEquals(
            expectedLanceConflict,
            lance.conflictsWith(candidate, active),
            "Lance symmetry mismatch for (" + a + ", " + b + ")");
      }
    }

    // Hierarchical segment prefix scopes: "dt=1" overlaps "dt=1/bucket=2", NOT "dt=10"
    ActionDescriptor part1 =
        descriptor(TableActionClass.REWRITE_DATA, ActionUrgency.REWRITE, "dt=1", 0, 1L);
    ActionDescriptor part1Bucket2 =
        descriptor(TableActionClass.REWRITE_DATA, ActionUrgency.REWRITE, "dt=1/bucket=2", 0, 1L);
    ActionDescriptor part10 =
        descriptor(TableActionClass.REWRITE_DATA, ActionUrgency.REWRITE, "dt=10", 0, 1L);
    ActionDescriptor part10Bucket2 =
        descriptor(TableActionClass.REWRITE_DATA, ActionUrgency.REWRITE, "dt=10/bucket=2", 0, 1L);
    ActionDescriptor tableWide =
        descriptor(TableActionClass.REWRITE_DATA, ActionUrgency.REWRITE, null, 0, 1L);

    assertTrue(baseline.conflictsWith(part1, part1));
    assertTrue(baseline.conflictsWith(part1, part1Bucket2));
    assertTrue(baseline.conflictsWith(part1Bucket2, part1));
    assertFalse(baseline.conflictsWith(part1, part10));
    assertFalse(baseline.conflictsWith(part1, part10Bucket2));
    assertTrue(baseline.conflictsWith(part1, tableWide));
    assertTrue(baseline.conflictsWith(tableWide, part10));

    // In Lance, REWRITE_DATA vs BUILD_INDEX remains mutually exclusive even across scopes.
    ActionDescriptor lanceIndexPart10 =
        descriptor(TableActionClass.BUILD_INDEX, ActionUrgency.INDEX, "dt=10", 0, 1L);
    assertFalse(baseline.conflictsWith(part1, lanceIndexPart10));
    assertTrue(lance.conflictsWith(part1, lanceIndexPart10));

    // Commutative symmetric evaluation even when user supplies an asymmetric rule
    AtomicInteger rhsCalls = new AtomicInteger();
    ActionConflictPolicy asymmetricRule =
        (a, c) -> {
          rhsCalls.incrementAndGet();
          return a.getActionClass() == TableActionClass.SYNC_METADATA
              && c.getActionClass() == TableActionClass.REWRITE_DATA;
        };
    ActionConflictPolicy composedAndThen = baseline.andThen(asymmetricRule);
    assertTrue(composedAndThen.conflictsWith(part1, part1));
    assertEquals(0, rhsCalls.get()); // short-circuited on baseline match

    ActionDescriptor sync =
        descriptor(TableActionClass.SYNC_METADATA, ActionUrgency.NORMAL_MAINTENANCE, null, 0, 1L);
    assertTrue(composedAndThen.conflictsWith(sync, part1));
    assertTrue(composedAndThen.conflictsWith(part1, sync)); // commutative!

    ActionConflictPolicy composedOr = baseline.or(asymmetricRule);
    assertTrue(composedOr.conflictsWith(sync, part1));
    assertTrue(composedOr.conflictsWith(part1, sync)); // commutative!

    // Linear O(N) evaluation across 10 nested false rules (no O(2^N) explosion)
    AtomicInteger leafEvaluations = new AtomicInteger();
    ActionConflictPolicy linearChain =
        (a, c) -> {
          leafEvaluations.incrementAndGet();
          return false;
        };
    for (int i = 1; i < 10; i++) {
      ActionConflictPolicy nextFalse =
          (a, c) -> {
            leafEvaluations.incrementAndGet();
            return false;
          };
      linearChain = (i % 2 == 0) ? linearChain.andThen(nextFalse) : linearChain.or(nextFalse);
    }
    assertFalse(linearChain.conflictsWith(part1, part10));
    assertTrue(
        leafEvaluations.get() <= 20,
        "Expected linear O(N) <= 20 leaf calls for 10 rules, got " + leafEvaluations.get());

    // Short-circuit evaluation stops at the first matching leaf rule
    AtomicInteger firstHits = new AtomicInteger();
    AtomicInteger secondHits = new AtomicInteger();
    ActionConflictPolicy shortCircuit =
        baseline
            .andThen(
                (a, c) -> {
                  firstHits.incrementAndGet();
                  return true;
                })
            .or(
                (a, c) -> {
                  secondHits.incrementAndGet();
                  return false;
                });
    assertTrue(shortCircuit.conflictsWith(sync, part1));
    assertEquals(1, firstHits.get());
    assertEquals(0, secondHits.get());
  }

  @Test
  public void testActionUrgencyAndComparatorConsistencyWithEquals() {
    assertTrue(ActionUrgency.EMERGENCY.weight() > ActionUrgency.CRITICAL_BLOCKER.weight());
    assertTrue(ActionUrgency.CRITICAL_BLOCKER.weight() > ActionUrgency.REWRITE.weight());
    assertTrue(ActionUrgency.REWRITE.weight() > ActionUrgency.INDEX.weight());
    assertTrue(ActionUrgency.INDEX.weight() > ActionUrgency.NORMAL_MAINTENANCE.weight());
    assertTrue(ActionUrgency.NORMAL_MAINTENANCE.weight() > ActionUrgency.LOW_GC.weight());

    List<ActionUrgency> shuffled =
        new ArrayList<>(
            Arrays.asList(
                ActionUrgency.LOW_GC,
                ActionUrgency.INDEX,
                ActionUrgency.EMERGENCY,
                ActionUrgency.NORMAL_MAINTENANCE,
                ActionUrgency.CRITICAL_BLOCKER,
                ActionUrgency.REWRITE));
    shuffled.sort(ActionUrgency.comparator());
    assertEquals(
        Arrays.asList(
            ActionUrgency.EMERGENCY,
            ActionUrgency.CRITICAL_BLOCKER,
            ActionUrgency.REWRITE,
            ActionUrgency.INDEX,
            ActionUrgency.NORMAL_MAINTENANCE,
            ActionUrgency.LOW_GC),
        shuffled);

    ActionDescriptor cpuIndex =
        ActionDescriptor.builder(TableActionClass.BUILD_INDEX, "idx", ActionUrgency.INDEX)
            .requiredCapability(CapabilityTag.CPU_GENERAL)
            .priorityOrder(1)
            .createdAtMillis(200L)
            .build();
    ActionDescriptor gpuIndex =
        ActionDescriptor.builder(TableActionClass.BUILD_INDEX, "idx", ActionUrgency.INDEX)
            .requiredCapability(CapabilityTag.GPU_VECTOR)
            .priorityOrder(1)
            .createdAtMillis(200L)
            .build();
    ActionDescriptor gpuIndexCopy =
        ActionDescriptor.builder(TableActionClass.BUILD_INDEX, "idx", ActionUrgency.INDEX)
            .requiredCapability(CapabilityTag.GPU_VECTOR)
            .priorityOrder(1)
            .createdAtMillis(200L)
            .build();

    assertNotEquals(cpuIndex, gpuIndex);
    assertNotEquals(0, ActionDescriptor.admissionComparator().compare(cpuIndex, gpuIndex));
    assertEquals(0, ActionDescriptor.admissionComparator().compare(gpuIndex, gpuIndexCopy));
    assertEquals(gpuIndex, gpuIndexCopy);
  }

  @Test
  public void testCapabilityInheritanceConflictRejectionExternalSpecAndPinContextQueries()
      throws Exception {
    ActionDescriptor gpuIndexDesc =
        ActionDescriptor.builder(TableActionClass.BUILD_INDEX, "ivf_pq", ActionUrgency.INDEX)
            .requiredCapability(CapabilityTag.GPU_VECTOR)
            .createdAtMillis(10L)
            .build();
    TableVersionStamp stamp = TableVersionStamp.singleDomain(12L, 1000L);

    TableActionEvaluation retry = TableActionEvaluation.retryAfter(stamp, 5000L);
    assertFalse(retry.isNecessary());
    assertTrue(retry.isRetryable());
    assertEquals(5000L, retry.getNextCheckDelayMillis());
    assertFalse(retry.hasVersionPin());
    assertThrows(IllegalArgumentException.class, () -> TableActionEvaluation.retryAfter(stamp, 0L));
    assertThrows(
        IllegalArgumentException.class,
        () -> TableActionEvaluation.necessary(gpuIndexDesc, stamp, TableVersionStamp.empty()));

    // Task lacking CAPABILITY_TAG (even with unmodifiable map or null map) inherits GPU_VECTOR
    StagedTaskDescriptor<String, String, String> taskUnsetNullProps = new SimpleTask(1L, null);
    StagedTaskDescriptor<String, String, String> taskUnsetImmutableProps =
        new SimpleTask(1L, Collections.emptyMap());
    TableActionPlan gpuPlan =
        TableActionPlan.optimizerTasks(
            gpuIndexDesc,
            stamp,
            55L,
            true,
            Arrays.asList(taskUnsetNullProps, taskUnsetImmutableProps),
            Collections.singletonMap("p", 1L),
            Collections.singletonMap("p", 2L),
            3);
    assertTrue(gpuPlan.isReady());
    assertEquals(55L, gpuPlan.getPlannedProcessId());
    assertTrue(gpuPlan.isRequiresCentralCommit());
    assertEquals(CapabilityTag.GPU_VECTOR, gpuPlan.effectiveCapability(taskUnsetNullProps));
    assertEquals(
        CapabilityTag.GPU_VECTOR,
        TaskProperties.getCapabilityTag(taskUnsetNullProps.getProperties()));
    OptimizingTask proto1 = taskUnsetNullProps.extractProtocolTask(new OptimizingTaskId(55L, 1));
    OptimizingTask proto2 =
        taskUnsetImmutableProps.extractProtocolTask(new OptimizingTaskId(55L, 2));
    assertEquals(CapabilityTag.GPU_VECTOR, TaskProperties.getCapabilityTag(proto1.getProperties()));
    assertEquals(CapabilityTag.GPU_VECTOR, TaskProperties.getCapabilityTag(proto2.getProperties()));

    // Task carrying conflicting explicit CAPABILITY_TAG or ACTION_CLASS is rejected without
    // mutating
    // earlier tasks in the same batch
    StagedTaskDescriptor<String, String, String> cleanTask =
        new SimpleTask(1L, new java.util.HashMap<>());
    StagedTaskDescriptor<String, String, String> conflictingCapTask =
        new SimpleTask(1L, Collections.singletonMap(TaskProperties.CAPABILITY_TAG, "cpu-general"));
    assertThrows(
        IllegalArgumentException.class,
        () ->
            TableActionPlan.optimizerTasks(
                gpuIndexDesc,
                stamp,
                55L,
                true,
                Arrays.asList(cleanTask, conflictingCapTask),
                null,
                null,
                1));
    assertTrue(
        cleanTask.getProperties().isEmpty(),
        "Earlier valid task properties must remain unmutated when a later task fails validation");

    StagedTaskDescriptor<String, String, String> conflictingActionTask =
        new SimpleTask(
            1L,
            Collections.singletonMap(
                TaskProperties.ACTION_CLASS, TableActionClass.REWRITE_DATA.name()));
    assertThrows(
        IllegalArgumentException.class,
        () ->
            TableActionPlan.optimizerTasks(
                gpuIndexDesc,
                stamp,
                55L,
                true,
                Collections.singletonList(conflictingActionTask),
                null,
                null,
                1));

    // ExternalAsyncJobSpec Jackson round-trip drops transient TableProcess
    TableProcess dummyProcess =
        new TableProcess(dummyRuntime(), dummyEngine()) {
          @Override
          public Action getAction() {
            return IcebergActions.EXPIRE_SNAPSHOTS;
          }

          @Override
          public Map<String, String> getProcessParameters() {
            return Collections.singletonMap("retention", "7d");
          }

          @Override
          public Map<String, String> getSummary() {
            return Collections.emptyMap();
          }
        };
    ExternalAsyncJobSpec spec = ExternalAsyncJobSpec.fromProcess(dummyProcess, 2);
    ObjectMapper mapper = new ObjectMapper();
    String specJson = mapper.writeValueAsString(spec);
    ExternalAsyncJobSpec restored = mapper.readValue(specJson, ExternalAsyncJobSpec.class);
    assertEquals(spec, restored);
    assertNull(restored.getPreparedProcess());

    TableActionPlan externalPlan =
        TableActionPlan.externalAsyncEngine(gpuIndexDesc, stamp, 77L, spec);
    assertTrue(externalPlan.isReady());
    assertFalse(externalPlan.isRequiresCentralCommit());
    assertSame(spec, externalPlan.getExternalJobSpec());

    TableActionPlan replan =
        TableActionPlan.replanRequired(gpuIndexDesc, ExecutionMode.OPTIMIZER_TASKS, stamp, 77L);
    assertTrue(replan.isReplanRequired());
    assertFalse(replan.isReady());
    assertFalse(replan.isRequiresCentralCommit());

    // Context pin domain helpers
    List<VersionPin> pins =
        Arrays.asList(
            VersionPin.of(10L, TableActionClass.REWRITE_DATA, "base", 900L, 5000L, 1L),
            VersionPin.of(11L, TableActionClass.REWRITE_DATA, "base", 100L, 3000L, 2L),
            VersionPin.of(11L, TableActionClass.REWRITE_DATA, "change", 40L, 4000L, 2L));
    ActionEvalContext evalCtx =
        ActionEvalContext.builder(dummyRuntime(), TableActionClass.EXPIRE_VERSIONS)
            .activePins(pins)
            .observedVersion(TableVersionStamp.dualDomain(990L, 50L, 6000L))
            .build();
    assertTrue(evalCtx.hasActivePins());
    assertEquals(new HashSet<>(Arrays.asList(900L, 100L)), evalCtx.pinnedVersionIds("base"));
    assertEquals(Collections.singleton(40L), evalCtx.pinnedVersionIds("change"));
    assertEquals(3000L, evalCtx.minRetentionOrderMillis("base"));
    assertEquals(Long.MAX_VALUE, evalCtx.minRetentionOrderMillis("default"));

    ActionPlanContext planCtx =
        ActionPlanContext.builder(dummyRuntime(), gpuIndexDesc).activePins(pins).build();
    assertEquals(4000L, planCtx.minRetentionOrderMillis("change"));
  }

  private static boolean isPair(
      TableActionClass first,
      TableActionClass second,
      TableActionClass targetA,
      TableActionClass targetB) {
    return (first == targetA && second == targetB) || (first == targetB && second == targetA);
  }

  private static ActionDescriptor descriptor(
      TableActionClass actionClass,
      ActionUrgency urgency,
      String scopeKey,
      int priorityOrder,
      long createdAtMillis) {
    return ActionDescriptor.builder(actionClass, actionClass.name(), urgency)
        .scopeKey(scopeKey)
        .priorityOrder(priorityOrder)
        .createdAtMillis(createdAtMillis)
        .build();
  }

  private static final class SimpleTask extends StagedTaskDescriptor<String, String, String> {
    private SimpleTask(long tableId, Map<String, String> properties) {
      super(tableId, "in", properties);
    }

    @Override
    protected void calculateSummary() {}

    @Override
    protected String deserializeOutput(byte[] outputBytes) {
      return "";
    }

    @Override
    public TaskMetricsSummary toMetricsSummary() {
      return null;
    }
  }

  private static TableRuntime dummyRuntime() {
    ServerTableIdentifier id =
        ServerTableIdentifier.of(1L, "cat", "db", "tbl", TableFormat.ICEBERG);
    return new TableRuntime() {
      @Override
      public List<? extends TableProcessStore> getProcessStates() {
        return Collections.emptyList();
      }

      @Override
      public List<? extends TableProcessStore> getProcessStates(Action action) {
        return Collections.emptyList();
      }

      @Override
      public String getGroupName() {
        return "default";
      }

      @Override
      public ServerTableIdentifier getTableIdentifier() {
        return id;
      }

      @Override
      public AmoroTable<?> loadTable() {
        return null;
      }

      @Override
      public TableConfiguration getTableConfiguration() {
        return new TableConfiguration();
      }

      @Override
      public Map<String, String> getTableConfig() {
        return Collections.emptyMap();
      }

      @Override
      public <T> T getState(StateKey<T> key) {
        return key.getDefaultValue();
      }

      @Override
      public <T> void updateState(StateKey<T> key, Function<T, T> updater) {}

      @Override
      public void registerMetric(MetricRegistry metricRegistry) {}

      @Override
      public void unregisterMetric() {}
    };
  }

  private static ExecuteEngine dummyEngine() {
    return new ExecuteEngine() {
      @Override
      public org.apache.amoro.process.EngineType engineType() {
        return org.apache.amoro.process.EngineType.of("local");
      }

      @Override
      public org.apache.amoro.process.ProcessStatus getStatus(String processIdentifier) {
        return org.apache.amoro.process.ProcessStatus.RUNNING;
      }

      @Override
      public String submitTableProcess(TableProcess tableProcess) {
        return "id";
      }

      @Override
      public org.apache.amoro.process.ProcessStatus tryCancelTableProcess(
          TableProcess tableProcess, String processIdentifier) {
        return org.apache.amoro.process.ProcessStatus.CANCELED;
      }

      @Override
      public void open(Map<String, String> properties) {}

      @Override
      public void close() {}

      @Override
      public String name() {
        return "local";
      }
    };
  }
}
