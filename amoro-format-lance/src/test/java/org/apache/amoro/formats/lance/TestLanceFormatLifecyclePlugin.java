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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import org.apache.amoro.ServerTableIdentifier;
import org.apache.amoro.TableFormat;
import org.apache.amoro.TableRuntime;
import org.apache.amoro.controlplane.spi.ActionCommitContext;
import org.apache.amoro.controlplane.spi.ActionDescriptor;
import org.apache.amoro.controlplane.spi.ActionEvalContext;
import org.apache.amoro.controlplane.spi.ActionPlanContext;
import org.apache.amoro.controlplane.spi.ActionUrgency;
import org.apache.amoro.controlplane.spi.CapabilityTag;
import org.apache.amoro.controlplane.spi.CleanupTimestampField;
import org.apache.amoro.controlplane.spi.CommitPublicationProbe;
import org.apache.amoro.controlplane.spi.CommitReceipt;
import org.apache.amoro.controlplane.spi.ExecutionMode;
import org.apache.amoro.controlplane.spi.ExecutionRequirement;
import org.apache.amoro.controlplane.spi.FormatLifecyclePlugin;
import org.apache.amoro.controlplane.spi.LocalMaintenanceSpec;
import org.apache.amoro.controlplane.spi.PinExclusionCapability;
import org.apache.amoro.controlplane.spi.StandardMaintenanceOp;
import org.apache.amoro.controlplane.spi.TableActionClass;
import org.apache.amoro.controlplane.spi.TableActionEvaluation;
import org.apache.amoro.controlplane.spi.TableActionPlan;
import org.apache.amoro.controlplane.spi.TaskRecoveryCodec;
import org.apache.amoro.controlplane.spi.TaskRecoveryCodecProvider;
import org.apache.amoro.controlplane.spi.VersionPin;
import org.apache.amoro.exception.OptimizingCommitException;
import org.apache.amoro.optimizing.CommonTaskMetricsSummary;
import org.apache.amoro.optimizing.OptimizingExecutor;
import org.apache.amoro.optimizing.TaskMetricsSummary;
import org.apache.amoro.optimizing.TaskProperties;
import org.apache.amoro.table.TableIdentifier;
import org.apache.amoro.utils.SerializationUtil;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InvalidClassException;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.io.ObjectStreamClass;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Arrays;
import java.util.Collections;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.PriorityQueue;
import java.util.ServiceLoader;
import java.util.Set;
import java.util.zip.GZIPInputStream;
import java.util.zip.GZIPOutputStream;

/** End-to-end contract and SPI verification for {@code amoro-format-lance}. */
class TestLanceFormatLifecyclePlugin {

  @TempDir Path directory;

  private LanceFormatLifecyclePlugin plugin;
  private TableRuntime runtime;
  private LanceTable table;

  @BeforeEach
  void setUp() throws IOException {
    plugin = loadPluginViaServiceLoader();
    table = new LanceTable(TableIdentifier.of("catalog", "db", "vectors"), directory, 3, 5);
    runtime = mock(TableRuntime.class);
    when(runtime.getFormat()).thenReturn(table.format());
    when(runtime.getTableIdentifier())
        .thenReturn(ServerTableIdentifier.of(1L, "catalog", "db", "vectors", table.format()));
  }

  @Test
  void serviceLoaderDiscoversPluginAndRecoveryProvider() {
    assertSame(table.format(), TableFormat.valueOf(FormatLifecyclePlugin.LANCE_FORMAT_NAME));
    assertEquals(Collections.singleton(table.format()), plugin.supportedFormats());
    assertTrue(plugin.supportsManagedCommitRecovery(table.format()));
    assertTrue(plugin.isOptimizingEnabled(table.format()));
    assertEquals(
        EnumSet.of(TableActionClass.REWRITE_DATA, TableActionClass.BUILD_INDEX),
        plugin.supportedActionClasses(table.format()));
    assertTrue(
        plugin.supportedActionNames(table.format(), TableActionClass.EXPIRE_VERSIONS).isEmpty());
    assertTrue(
        plugin.supportedActionNames(table.format(), TableActionClass.RECLAIM_STORAGE).isEmpty());

    plugin.open(allMaintenanceEnabledProperties());
    assertEquals(
        Collections.singletonList(LanceFormatLifecyclePlugin.PRUNE_VERSIONS_ACTION_NAME),
        plugin.supportedActionNames(table.format(), TableActionClass.EXPIRE_VERSIONS));
    assertEquals(
        Collections.singletonList(TableActionClass.RECLAIM_STORAGE.defaultActionName()),
        plugin.supportedActionNames(table.format(), TableActionClass.RECLAIM_STORAGE));

    LanceTaskRecoveryCodecProvider recoveryProvider = loadRecoveryProviderViaServiceLoader();
    assertEquals(Collections.singleton(table.format()), recoveryProvider.supportedFormats());
    assertTrue(
        recoveryProvider
            .codecsByExecutorFactory()
            .containsKey(LanceCompactionExecutorFactory.class.getName()));
  }

  @Test
  void validatePropertiesEnforcesStrictKeysAndBooleansWithoutSideEffects() {
    plugin.validateProperties(null);
    plugin.validateProperties(Collections.emptyMap());

    Map<String, String> valid = new HashMap<>();
    valid.put(LanceFormatLifecyclePlugin.OPTIMIZING_ENABLED_KEY, " FALSE ");
    valid.put(LanceFormatLifecyclePlugin.PRUNE_VERSIONS_ENABLED_KEY, "True");
    valid.put(LanceFormatLifecyclePlugin.RECLAIM_STORAGE_ENABLED_KEY, "true");
    valid.put(LanceFormatLifecyclePlugin.MAINTENANCE_ENABLED_KEY, "false");
    // Side-effect-free: validating alternate values must not mutate plugin state.
    plugin.validateProperties(valid);
    assertTrue(plugin.isOptimizingEnabled(table.format()));
    assertEquals(
        EnumSet.of(TableActionClass.REWRITE_DATA, TableActionClass.BUILD_INDEX),
        plugin.supportedActionClasses(table.format()));

    // Unknown keys rejected in both validateProperties and open.
    for (String badKey : Arrays.asList("unknown.key", "expire-snapshots.enabled", "", "   ")) {
      Map<String, String> unknown = Collections.singletonMap(badKey, "true");
      assertThrows(IllegalArgumentException.class, () -> plugin.validateProperties(unknown));
      assertThrows(IllegalArgumentException.class, () -> plugin.open(unknown));
    }
    assertThrows(
        IllegalArgumentException.class,
        () -> plugin.validateProperties(Collections.singletonMap(null, "true")));

    // Invalid boolean values rejected for every known key; prior plugin state stays intact.
    plugin.open(
        Collections.singletonMap(LanceFormatLifecyclePlugin.PRUNE_VERSIONS_ENABLED_KEY, "true"));
    for (String key :
        Arrays.asList(
            LanceFormatLifecyclePlugin.OPTIMIZING_ENABLED_KEY,
            LanceFormatLifecyclePlugin.PRUNE_VERSIONS_ENABLED_KEY,
            LanceFormatLifecyclePlugin.RECLAIM_STORAGE_ENABLED_KEY,
            LanceFormatLifecyclePlugin.MAINTENANCE_ENABLED_KEY)) {
      for (String badVal : Arrays.asList("yes", "1", "0", "", "   ", null)) {
        Map<String, String> invalid = Collections.singletonMap(key, badVal);
        assertThrows(IllegalArgumentException.class, () -> plugin.validateProperties(invalid));
        assertThrows(IllegalArgumentException.class, () -> plugin.open(invalid));
      }
    }
    assertTrue(plugin.isOptimizingEnabled(table.format()));
    assertTrue(
        plugin.supportedActionClasses(table.format()).contains(TableActionClass.EXPIRE_VERSIONS));
  }

  @Test
  void isOptimizingEnabledGatesRewriteAndIndexEvaluationAndPlanning() {
    assertTrue(plugin.isOptimizingEnabled(table.format()));
    assertFalse(plugin.isOptimizingEnabled(TableFormat.ICEBERG));
    assertFalse(plugin.isOptimizingEnabled(TableFormat.PAIMON));
    assertFalse(plugin.isOptimizingEnabled(null));

    Map<String, String> disabledOptimizing = new HashMap<>();
    disabledOptimizing.put(LanceFormatLifecyclePlugin.OPTIMIZING_ENABLED_KEY, "false");
    disabledOptimizing.put(LanceFormatLifecyclePlugin.PRUNE_VERSIONS_ENABLED_KEY, "true");
    plugin.open(disabledOptimizing);

    assertFalse(plugin.isOptimizingEnabled(table.format()));
    assertEquals(
        Collections.singleton(TableActionClass.EXPIRE_VERSIONS),
        plugin.supportedActionClasses(table.format()));
    assertTrue(
        plugin.supportedActionNames(table.format(), TableActionClass.REWRITE_DATA).isEmpty());
    assertTrue(plugin.supportedActionNames(table.format(), TableActionClass.BUILD_INDEX).isEmpty());

    for (TableActionClass actionClass :
        Arrays.asList(TableActionClass.REWRITE_DATA, TableActionClass.BUILD_INDEX)) {
      assertTrue(
          plugin
              .evaluateAll(ActionEvalContext.builder(runtime, actionClass).table(table).build())
              .isEmpty());
      TableActionEvaluation eval =
          plugin.evaluate(ActionEvalContext.builder(runtime, actionClass).table(table).build());
      assertFalse(eval.isNecessary());
      assertFalse(eval.isRetryable());

      ActionDescriptor descriptor =
          ActionDescriptor.builder(
                  actionClass, actionClass.defaultActionName(), ActionUrgency.REWRITE)
              .requiredCapability(
                  actionClass == TableActionClass.BUILD_INDEX
                      ? CapabilityTag.GPU_VECTOR
                      : CapabilityTag.CPU_GENERAL)
              .build();
      TableActionPlan plan =
          plugin.plan(
              ActionPlanContext.builder(runtime, descriptor)
                  .table(table)
                  .processId(11L)
                  .expectedPinnedVersion(table.version())
                  .build());
      assertTrue(plan.isEmpty());
      assertEquals(ExecutionMode.OPTIMIZER_TASKS, plan.getMode());
    }

    plugin.open(
        Collections.singletonMap(LanceFormatLifecyclePlugin.OPTIMIZING_ENABLED_KEY, "true"));
    assertTrue(plugin.isOptimizingEnabled(table.format()));
    assertEquals(
        CapabilityTag.CPU_GENERAL, evaluate(TableActionClass.REWRITE_DATA).getRequiredCapability());
    assertEquals(
        CapabilityTag.GPU_VECTOR, evaluate(TableActionClass.BUILD_INDEX).getRequiredCapability());
  }

  @Test
  void defaultDisabledMaintenanceFlagsAndLocalMaintenanceInterfaceReservations() throws Exception {
    // Advance table to v2 (history exists) and v3 (prune v1 or keep unreferenced after
    // rewrite+prune).
    LanceTable.Manifest v1 = table.manifest();
    executeAndCommit(TableActionClass.REWRITE_DATA, 51L, "amoro-lance-51");
    assertTrue(table.hasHistory());

    // Default open(emptyMap) leaves prune-versions and reclaim-storage disabled.
    plugin.open(Collections.emptyMap());
    assertEquals(
        EnumSet.of(TableActionClass.REWRITE_DATA, TableActionClass.BUILD_INDEX),
        plugin.supportedActionClasses(table.format()));
    assertTrue(
        plugin
            .evaluateAll(
                ActionEvalContext.builder(runtime, TableActionClass.EXPIRE_VERSIONS)
                    .table(table)
                    .build())
            .isEmpty());
    assertFalse(
        plugin
            .evaluate(
                ActionEvalContext.builder(runtime, TableActionClass.EXPIRE_VERSIONS)
                    .table(table)
                    .build())
            .isNecessary());
    ActionDescriptor pruneStub =
        ActionDescriptor.builder(
                TableActionClass.EXPIRE_VERSIONS,
                LanceFormatLifecyclePlugin.PRUNE_VERSIONS_ACTION_NAME,
                ActionUrgency.LOW_GC)
            .build();
    TableActionPlan disabledPrunePlan =
        plugin.plan(
            ActionPlanContext.builder(runtime, pruneStub).table(table).processId(52L).build());
    assertTrue(disabledPrunePlan.isEmpty());
    assertEquals(ExecutionMode.LOCAL_AMS_MAINTENANCE, disabledPrunePlan.getMode());

    // Enable prune-versions -> evaluates & plans LOCAL_AMS_MAINTENANCE interface reservation only.
    plugin.open(
        Collections.singletonMap(LanceFormatLifecyclePlugin.PRUNE_VERSIONS_ENABLED_KEY, "true"));
    assertEquals(
        EnumSet.of(
            TableActionClass.REWRITE_DATA,
            TableActionClass.BUILD_INDEX,
            TableActionClass.EXPIRE_VERSIONS),
        plugin.supportedActionClasses(table.format()));

    List<TableActionEvaluation> pruneEvals =
        plugin.evaluateAll(
            ActionEvalContext.builder(runtime, TableActionClass.EXPIRE_VERSIONS)
                .table(table)
                .build());
    assertEquals(1, pruneEvals.size());
    TableActionEvaluation pruneEval = pruneEvals.get(0);
    assertTrue(pruneEval.isNecessary());
    assertEquals(
        LanceFormatLifecyclePlugin.PRUNE_VERSIONS_ACTION_NAME,
        pruneEval.getDescriptor().getActionName());
    assertEquals(
        ExecutionRequirement.localMaintenance(0, PinExclusionCapability.NONE),
        pruneEval.getExecutionRequirement());

    TableActionPlan prunePlan =
        plugin.plan(
            ActionPlanContext.builder(runtime, pruneEval.getDescriptor())
                .table(table)
                .processId(53L)
                .admittedRequirement(pruneEval.getExecutionRequirement())
                .build());
    assertTrue(prunePlan.isReady());
    assertEquals(ExecutionMode.LOCAL_AMS_MAINTENANCE, prunePlan.getMode());
    assertFalse(prunePlan.isRequiresCentralCommit());
    assertTrue(prunePlan.getTasks().isEmpty());
    assertEquals(
        LocalMaintenanceSpec.standard(
            StandardMaintenanceOp.EXPIRE_SNAPSHOTS,
            CleanupTimestampField.LAST_SNAPSHOTS_EXPIRING_TIME),
        prunePlan.getLocalMaintenanceSpec());
    // Interface reservation only: evaluation & planning never mutate dataset manifests on disk.
    assertTrue(Files.exists(v1.manifestFile()));
    assertTrue(table.hasHistory());

    // Mode drift triggers REPLAN_REQUIRED in LOCAL_AMS_MAINTENANCE.
    TableActionPlan modeDriftPlan =
        plugin.plan(
            ActionPlanContext.builder(runtime, pruneEval.getDescriptor())
                .table(table)
                .processId(54L)
                .admittedRequirement(ExecutionRequirement.optimizerTasks(CapabilityTag.CPU_GENERAL))
                .build());
    assertTrue(modeDriftPlan.isReplanRequired());
    assertEquals(ExecutionMode.LOCAL_AMS_MAINTENANCE, modeDriftPlan.getMode());

    // Pin-capability drift triggers REPLAN_REQUIRED in LOCAL_AMS_MAINTENANCE.
    TableActionPlan pinCapDriftPlan =
        plugin.plan(
            ActionPlanContext.builder(runtime, pruneEval.getDescriptor())
                .table(table)
                .processId(58L)
                .admittedRequirement(
                    ExecutionRequirement.localMaintenance(
                        0, PinExclusionCapability.FINE_GRAINED_LOCAL_MAINTAINER))
                .build());
    assertTrue(pinCapDriftPlan.isReplanRequired());
    assertEquals(ExecutionMode.LOCAL_AMS_MAINTENANCE, pinCapDriftPlan.getMode());

    // Capability drift triggers REPLAN_REQUIRED in OPTIMIZER_TASKS (REWRITE_DATA / BUILD_INDEX).
    LanceTable uncompacted =
        new LanceTable(
            TableIdentifier.of("catalog", "db", "vectors_drift"),
            directory.resolve("rewrite-cap-drift"),
            2,
            4);
    ActionDescriptor rewriteDesc =
        plugin
            .evaluate(
                ActionEvalContext.builder(runtime, TableActionClass.REWRITE_DATA)
                    .table(uncompacted)
                    .build())
            .getDescriptor();
    assertNotNull(rewriteDesc);
    TableActionPlan rewriteCapDrift =
        plugin.plan(
            ActionPlanContext.builder(runtime, rewriteDesc)
                .table(uncompacted)
                .processId(59L)
                .expectedPinnedVersion(uncompacted.version())
                .admittedRequirement(ExecutionRequirement.optimizerTasks(CapabilityTag.GPU_VECTOR))
                .build());
    assertTrue(rewriteCapDrift.isReplanRequired());
    assertEquals(ExecutionMode.OPTIMIZER_TASKS, rewriteCapDrift.getMode());

    ActionDescriptor indexDesc = evaluate(TableActionClass.BUILD_INDEX);
    TableActionPlan indexCapDrift =
        plugin.plan(
            ActionPlanContext.builder(runtime, indexDesc)
                .table(table)
                .processId(60L)
                .expectedPinnedVersion(table.version())
                .admittedRequirement(ExecutionRequirement.optimizerTasks(CapabilityTag.CPU_GENERAL))
                .build());
    assertTrue(indexCapDrift.isReplanRequired());
    assertEquals(ExecutionMode.OPTIMIZER_TASKS, indexCapDrift.getMode());

    // Execute prune on LanceTable to produce unreferenced fragments, then test reclaim-storage.
    table.expireBefore(Long.MAX_VALUE, LanceFormatLifecyclePlugin.transactionId("amoro-lance-55"));
    assertTrue(table.hasUnreferencedFragments());
    assertFalse(
        plugin
            .evaluate(
                ActionEvalContext.builder(runtime, TableActionClass.RECLAIM_STORAGE)
                    .table(table)
                    .build())
            .isNecessary());

    plugin.open(
        Collections.singletonMap(LanceFormatLifecyclePlugin.RECLAIM_STORAGE_ENABLED_KEY, "true"));
    List<TableActionEvaluation> reclaimEvals =
        plugin.evaluateAll(
            ActionEvalContext.builder(runtime, TableActionClass.RECLAIM_STORAGE)
                .table(table)
                .build());
    assertEquals(1, reclaimEvals.size());
    TableActionEvaluation reclaimEval = reclaimEvals.get(0);
    assertTrue(reclaimEval.isNecessary());
    assertEquals(
        ExecutionRequirement.localMaintenance(0, PinExclusionCapability.NONE),
        reclaimEval.getExecutionRequirement());

    TableActionPlan reclaimPlan =
        plugin.plan(
            ActionPlanContext.builder(runtime, reclaimEval.getDescriptor())
                .table(table)
                .processId(56L)
                .admittedRequirement(reclaimEval.getExecutionRequirement())
                .build());
    assertTrue(reclaimPlan.isReady());
    assertEquals(ExecutionMode.LOCAL_AMS_MAINTENANCE, reclaimPlan.getMode());
    assertFalse(reclaimPlan.isRequiresCentralCommit());
    assertTrue(reclaimPlan.getTasks().isEmpty());
    assertEquals(
        LocalMaintenanceSpec.standard(
            StandardMaintenanceOp.CLEAN_ORPHAN_FILES,
            CleanupTimestampField.LAST_ORPHAN_FILES_CLEAN_TIME),
        reclaimPlan.getLocalMaintenanceSpec());
    // Interface reservation only: unreferenced fragments remain intact on disk.
    assertTrue(table.hasUnreferencedFragments());

    // Legacy lance.maintenance.enabled enables both unless explicitly overridden.
    Map<String, String> legacyWithOverride = new HashMap<>();
    legacyWithOverride.put(LanceFormatLifecyclePlugin.MAINTENANCE_ENABLED_KEY, "true");
    legacyWithOverride.put(LanceFormatLifecyclePlugin.RECLAIM_STORAGE_ENABLED_KEY, "false");
    plugin.open(legacyWithOverride);
    assertEquals(
        EnumSet.of(
            TableActionClass.REWRITE_DATA,
            TableActionClass.BUILD_INDEX,
            TableActionClass.EXPIRE_VERSIONS),
        plugin.supportedActionClasses(table.format()));
  }

  @Test
  void rewriteAndIndexConflictAndRouteByCapability() {
    ActionDescriptor rewrite = evaluate(TableActionClass.REWRITE_DATA);
    ActionDescriptor index = evaluate(TableActionClass.BUILD_INDEX);
    assertTrue(plugin.conflictPolicy(table.format()).conflictsWith(rewrite, index));
    assertTrue(plugin.conflictPolicy(table.format()).conflictsWith(index, rewrite));

    ActionDescriptor hnsw =
        ActionDescriptor.builder(TableActionClass.BUILD_INDEX, "HNSW", ActionUrgency.INDEX)
            .scopeKey("vector/hnsw")
            .requiredCapability(CapabilityTag.GPU_VECTOR)
            .build();
    assertTrue(plugin.conflictPolicy(table.format()).conflictsWith(rewrite, hnsw));

    assertEquals(CapabilityTag.CPU_GENERAL, rewrite.getRequiredCapability());
    assertEquals(CapabilityTag.GPU_VECTOR, index.getRequiredCapability());
  }

  @Test
  void executesCompactionAndIndexBuildWithPublicationProbeAndExactCodecAllowlist()
      throws Exception {
    List<String> originalRows = LanceTable.readRows(table.manifest().fragments());
    String rewriteToken = "amoro-lance-21";
    LanceCompactionTask rewriteTask =
        executeAndCommit(TableActionClass.REWRITE_DATA, 21L, rewriteToken);
    assertEquals(2L, table.manifest().version());
    assertEquals(1, table.manifest().fragments().size());
    assertEquals(originalRows, LanceTable.readRows(table.manifest().fragments()));

    TaskMetricsSummary rewriteSummary = rewriteTask.toMetricsSummary();
    assertEquals(2, rewriteSummary.getInputFilesStatistics().getFileCnt());
    assertEquals(1, rewriteSummary.getOutputFilesStatistics().getFileCnt());

    LanceCompactionTask indexTask =
        executeAndCommit(TableActionClass.BUILD_INDEX, 22L, "amoro-lance-22");
    assertEquals(3L, table.manifest().version());
    List<String> indexLines =
        Files.readAllLines(table.manifest().indexPath(), StandardCharsets.UTF_8);
    assertEquals(Arrays.asList("IVF_PQ@2", "0", "1", "2", "3", "4", "5", "6", "7"), indexLines);

    CommitReceipt receipt =
        CommitReceipt.empty(21L, 1L, rewriteToken, 1L).markInFlight(rewriteToken, 2L);
    assertEquals(
        CommitPublicationProbe.ProbeOutcome.PUBLISHED,
        plugin.publicationProbe(table.format()).probe(table, receipt));

    TaskRecoveryCodec codec =
        loadRecoveryProviderViaServiceLoader()
            .codecsByExecutorFactory()
            .get(LanceCompactionExecutorFactory.class.getName());
    verifySerializedClassesAllowed(codec, rewriteTask.getInput());
    verifySerializedClassesAllowed(codec, rewriteTask.getOutput());
    assertEquals("2", rewriteSummary.summaryAsMap(true).get("input-data-files(rewrite)"));
    verifySerializedClassesAllowed(codec, indexTask.getInput());
    verifySerializedClassesAllowed(codec, indexTask.getOutput());
    assertRejectsDisallowedPayload(codec, new PriorityQueue<>(Arrays.asList("a", "b")));

    // Reopen fresh LanceTable instance against persisted directory -> both actions remain PUBLISHED
    LanceTable reopened = LanceTable.open(table.id(), directory);
    assertEquals(3L, reopened.manifest().version());
    assertEquals(
        CommitPublicationProbe.ProbeOutcome.PUBLISHED,
        plugin.publicationProbe(reopened.format()).probe(reopened, receipt));
    CommitReceipt indexReceipt =
        CommitReceipt.empty(22L, 1L, "amoro-lance-22", 2L).markInFlight("amoro-lance-22", 3L);
    assertEquals(
        CommitPublicationProbe.ProbeOutcome.PUBLISHED,
        plugin.publicationProbe(reopened.format()).probe(reopened, indexReceipt));
  }

  @Test
  void taskMetadataSupportsPartitionAndOptimizingProcessMapperContract() {
    LanceCompactionTask defaultTask = new LanceCompactionTask();
    assertEquals("", defaultTask.getPartition());

    LanceCompactionInput input =
        new LanceCompactionInput(
            1L,
            TableActionClass.REWRITE_DATA,
            Collections.singletonList(directory.resolve("f0").toString()),
            directory.resolve("f-out").toString(),
            1,
            64L,
            3L);
    LanceCompactionTask partitioned =
        new LanceCompactionTask(99L, "dt=2026-12-07", input, Collections.emptyMap());
    assertEquals(99L, partitioned.getTableId());
    assertEquals("dt=2026-12-07", partitioned.getPartition());
    assertEquals(
        "dt=2026-12-07", partitioned.getProperties().get(TaskProperties.PARTITION_DISPLAY));
    assertNotNull(partitioned.getSummary());
    assertNotNull(partitioned.toMetricsSummary());
    assertEquals(1, partitioned.toMetricsSummary().getInputFilesStatistics().getFileCnt());

    partitioned.setPartition("dt=2026-12-08");
    assertEquals("dt=2026-12-08", partitioned.getPartition());
    assertEquals(
        "dt=2026-12-08", partitioned.getProperties().get(TaskProperties.PARTITION_DISPLAY));
    partitioned.setOutputBytes(
        SerializationUtil.simpleSerialize(
                new LanceCompactionOutput(
                    1L,
                    TableActionClass.REWRITE_DATA,
                    Collections.singletonList(directory.resolve("f-out").toString()),
                    null,
                    1,
                    128L,
                    3L))
            .array());
    assertNotNull(partitioned.getOutput());
    assertEquals(1, partitioned.getSummary().getNewDataFileCnt());
  }

  @Test
  void allFourLanceActionsPersistCommitTokensAcrossRestartsAndPlanPreventsToctou()
      throws Exception {
    plugin.open(allMaintenanceEnabledProperties());
    // Stale expected pin triggers REPLAN_REQUIRED atomically in plan()
    ActionDescriptor rewriteDesc = evaluate(TableActionClass.REWRITE_DATA);
    TableActionPlan stalePlan =
        plugin.plan(
            ActionPlanContext.builder(runtime, rewriteDesc)
                .table(table)
                .processId(43L)
                .expectedPinnedVersion(
                    org.apache.amoro.controlplane.spi.TableVersionStamp.singleDomain(0L, 0L))
                .build());
    assertTrue(stalePlan.isReplanRequired());

    LanceCompactionTask rewriteTask =
        executeAndCommit(TableActionClass.REWRITE_DATA, 41L, "amoro-lance-41");
    assertNotNull(rewriteTask);
    executeAndCommit(TableActionClass.BUILD_INDEX, 42L, "amoro-lance-42");

    // Before EXPIRE_VERSIONS, both REWRITE_DATA and BUILD_INDEX tokens are durable across open()
    LanceTable prePruneReopened = LanceTable.open(table.id(), directory);
    CommitPublicationProbe prePruneProbe = plugin.publicationProbe(prePruneReopened.format());
    for (long pid : new long[] {41L, 42L}) {
      String token = "amoro-lance-" + pid;
      CommitReceipt receipt = CommitReceipt.empty(pid, 1L, token, 1L).markInFlight(token, 2L);
      assertEquals(
          CommitPublicationProbe.ProbeOutcome.PUBLISHED,
          prePruneProbe.probe(prePruneReopened, receipt));
    }

    ActionDescriptor prune = evaluate(TableActionClass.EXPIRE_VERSIONS);
    commitMaintenanceAction(prune, TableActionClass.EXPIRE_VERSIONS, 44L, "amoro-lance-44");
    ActionDescriptor reclaim = evaluate(TableActionClass.RECLAIM_STORAGE);
    commitMaintenanceAction(reclaim, TableActionClass.RECLAIM_STORAGE, 45L, "amoro-lance-45");

    // Reopen a brand new LanceTable against the same directory (simulating AMS restart)
    // All 4 actions (including pruned REWRITE_DATA manifest) remain durably PUBLISHED.
    LanceTable restarted = LanceTable.open(table.id(), directory);
    CommitPublicationProbe probe = plugin.publicationProbe(restarted.format());
    for (long pid : new long[] {41L, 42L, 44L, 45L}) {
      String token = "amoro-lance-" + pid;
      CommitReceipt receipt = CommitReceipt.empty(pid, 1L, token, 1L).markInFlight(token, 2L);
      assertEquals(
          CommitPublicationProbe.ProbeOutcome.PUBLISHED,
          probe.probe(restarted, receipt),
          "Expected PUBLISHED across restart for token " + token);
    }

    // Corrupting a durable commit marker fails closed -> INDETERMINATE
    Path pruneMarker =
        directory
            .resolve(".commits")
            .resolve(LanceFormatLifecyclePlugin.transactionId("amoro-lance-44").toString());
    Files.write(pruneMarker, Collections.singletonList("corrupt"));
    CommitReceipt pruneReceipt =
        CommitReceipt.empty(44L, 1L, "amoro-lance-44", 1L).markInFlight("amoro-lance-44", 2L);
    assertEquals(
        CommitPublicationProbe.ProbeOutcome.INDETERMINATE, probe.probe(restarted, pruneReceipt));
  }

  @Test
  void relativeOpenAndAbsoluteReopenPreservesLiveFragmentsDuringReclaimStorage() throws Exception {
    Path cwd = Paths.get("").toAbsolutePath().normalize();
    Path datasetRoot = directory.resolve("relative-reclaim-dataset").toAbsolutePath().normalize();
    Path relativeBase = cwd.relativize(directory).resolve("relative-reclaim-dataset");
    Path relativeWithDotDot = relativeBase.resolve("nested").resolve("..");
    assertFalse(
        relativeWithDotDot.isAbsolute(), "Test prerequisite: dataset path must be relative");

    TableIdentifier relId = TableIdentifier.of("catalog", "db", "rel_vectors");
    LanceTable relativeOpened = new LanceTable(relId, relativeWithDotDot, 2, 4);
    ActionDescriptor rewriteDesc = evaluate(TableActionClass.REWRITE_DATA);
    TableActionPlan plan =
        plugin.plan(
            ActionPlanContext.builder(runtime, rewriteDesc)
                .table(relativeOpened)
                .processId(81L)
                .expectedPinnedVersion(relativeOpened.version())
                .build());
    assertTrue(plan.isReady());
    LanceCompactionTask rewriteTask = (LanceCompactionTask) plan.getTasks().get(0);
    LanceCompactionExecutorFactory factory = new LanceCompactionExecutorFactory();
    factory.initialize(Collections.emptyMap());
    LanceCompactionOutput output = factory.createExecutor(rewriteTask.getInput()).execute();
    rewriteTask.setOutputBytes(SerializationUtil.simpleSerialize(output).array());
    plugin
        .createCommitter(
            ActionCommitContext.builder(relativeOpened, rewriteDesc)
                .processId(81L)
                .shardEpoch(1L)
                .targetVersionId(relativeOpened.manifest().version())
                .commitToken("amoro-lance-81")
                .successTasks(plan.getTasks())
                .build())
        .get()
        .commit();

    List<Path> liveFragmentsAfterRewrite = relativeOpened.manifest().fragments();
    assertEquals(1, liveFragmentsAfterRewrite.size());
    assertTrue(Files.exists(liveFragmentsAfterRewrite.get(0)));

    // Reopen using canonical absolute path, prune v1, then reclaim storage.
    LanceTable absoluteReopened = LanceTable.open(relId, datasetRoot);
    assertTrue(Files.exists(datasetRoot.resolve("f0")));
    assertTrue(Files.exists(datasetRoot.resolve("f1")));

    int expired =
        absoluteReopened.expireBefore(
            Long.MAX_VALUE, LanceFormatLifecyclePlugin.transactionId("amoro-lance-82"));
    assertEquals(1, expired);
    int reclaimed =
        absoluteReopened.reclaimUnreferencedFragments(
            LanceFormatLifecyclePlugin.transactionId("amoro-lance-83"));
    assertEquals(2, reclaimed);

    assertFalse(Files.exists(datasetRoot.resolve("f0")));
    assertFalse(Files.exists(datasetRoot.resolve("f1")));
    assertTrue(
        Files.exists(liveFragmentsAfterRewrite.get(0)),
        "Compacted live fragment MUST survive RECLAIM_STORAGE across relative/absolute reopen");
    assertFalse(absoluteReopened.hasUnreferencedFragments());
    CommitPublicationProbe probe = plugin.publicationProbe(absoluteReopened.format());
    for (long pid : new long[] {81L, 82L, 83L}) {
      String token = "amoro-lance-" + pid;
      assertEquals(
          CommitPublicationProbe.ProbeOutcome.PUBLISHED,
          probe.probe(
              absoluteReopened, CommitReceipt.empty(pid, 1L, token, 1L).markInFlight(token, 2L)));
    }
  }

  @Test
  void activeVersionPinBlocksPruneVersionsAndStorageReclaim() throws Exception {
    plugin.open(allMaintenanceEnabledProperties());
    LanceTable.Manifest original = table.manifest();
    executeAndCommit(TableActionClass.REWRITE_DATA, 31L, "amoro-lance-31");

    List<VersionPin> pins =
        Collections.singletonList(
            VersionPin.of(7L, TableActionClass.BUILD_INDEX, 1L, original.commitTime(), 2L));
    // Phase 1: Pin protects old manifest 1 and its referenced fragments from PRUNE_VERSIONS and
    // RECLAIM_STORAGE.
    ActionEvalContext pinnedExpireEval =
        ActionEvalContext.builder(runtime, TableActionClass.EXPIRE_VERSIONS)
            .table(table)
            .activePins(pins)
            .build();
    assertTrue(plugin.evaluate(pinnedExpireEval).isRetryable());
    ActionDescriptor prune = evaluate(TableActionClass.EXPIRE_VERSIONS);
    assertEquals(LanceFormatLifecyclePlugin.PRUNE_VERSIONS_ACTION_NAME, prune.getActionName());
    assertTrue(
        plugin
            .plan(ActionPlanContext.builder(runtime, prune).table(table).activePins(pins).build())
            .isEmpty());
    assertTrue(Files.exists(original.manifestFile()));

    // Release pin and execute PRUNE_VERSIONS -> manifest 1 is pruned while f0/f1 now become
    // unreferenced.
    commitMaintenanceAction(prune, TableActionClass.EXPIRE_VERSIONS, 32L, "amoro-lance-32");
    assertFalse(Files.exists(original.manifestFile()));
    assertTrue(original.fragments().stream().allMatch(Files::exists));

    // Phase 2: Active pin during RECLAIM_STORAGE must still block fragment reclamation.
    ActionEvalContext pinnedReclaimEval =
        ActionEvalContext.builder(runtime, TableActionClass.RECLAIM_STORAGE)
            .table(table)
            .activePins(pins)
            .build();
    assertTrue(plugin.evaluate(pinnedReclaimEval).isRetryable());
    ActionDescriptor reclaim = evaluate(TableActionClass.RECLAIM_STORAGE);
    assertTrue(
        plugin
            .plan(ActionPlanContext.builder(runtime, reclaim).table(table).activePins(pins).build())
            .isEmpty());
    assertTrue(original.fragments().stream().allMatch(Files::exists));

    // Phase 3: Releasing the pin permits RECLAIM_STORAGE to garbage-collect unreferenced f0/f1
    // while keeping compacted fragments intact.
    commitMaintenanceAction(reclaim, TableActionClass.RECLAIM_STORAGE, 33L, "amoro-lance-33");
    assertTrue(original.fragments().stream().noneMatch(Files::exists));
    assertTrue(table.manifest().fragments().stream().allMatch(Files::exists));
  }

  private void commitMaintenanceAction(
      ActionDescriptor descriptor, TableActionClass actionClass, long processId, String commitToken)
      throws Exception {
    plugin
        .createCommitter(
            ActionCommitContext.builder(table, descriptor)
                .processId(processId)
                .commitToken(commitToken)
                .successTasks(
                    Collections.singletonList(
                        new LanceCompactionTask(
                            1L,
                            new LanceCompactionInput(
                                table.manifest().version(),
                                actionClass,
                                Collections.emptyList(),
                                null,
                                0,
                                0L,
                                0L),
                            Collections.emptyMap())))
                .build())
        .get()
        .commit();
  }

  @Test
  void publicationProbeFailsClosedOnMissingOrEmptyManifest() throws IOException {
    CommitPublicationProbe probe = plugin.publicationProbe(table.format());
    String token = "amoro-lance-99";
    CommitReceipt inFlight = CommitReceipt.empty(99L, 1L, token, 1L).markInFlight(token, 2L);
    assertEquals(CommitPublicationProbe.ProbeOutcome.INDETERMINATE, probe.probe(table, inFlight));

    table.publish(
        1L, table.manifest().fragments(), null, LanceFormatLifecyclePlugin.transactionId(token));
    Path publishedManifest = table.manifest().manifestFile();
    assertEquals(CommitPublicationProbe.ProbeOutcome.PUBLISHED, probe.probe(table, inFlight));

    Files.delete(publishedManifest);
    assertEquals(CommitPublicationProbe.ProbeOutcome.INDETERMINATE, probe.probe(table, inFlight));
  }

  @Test
  void classifiesStaleBaseAndKeepsPostManifestIoFailureUncertain() throws Exception {
    String token = "manifest-published-without-receipt";
    ActionDescriptor descriptor = evaluate(TableActionClass.REWRITE_DATA);
    TableActionPlan plan =
        plugin.plan(
            ActionPlanContext.builder(runtime, descriptor)
                .table(table)
                .processId(23L)
                .expectedPinnedVersion(table.version())
                .build());
    LanceCompactionTask task = (LanceCompactionTask) plan.getTasks().get(0);
    LanceCompactionExecutorFactory factory = new LanceCompactionExecutorFactory();
    factory.initialize(Collections.emptyMap());
    task.setOutputBytes(
        SerializationUtil.simpleSerialize(factory.createExecutor(task.getInput()).execute())
            .array());
    ActionCommitContext context =
        ActionCommitContext.builder(table, descriptor)
            .processId(23L)
            .shardEpoch(1L)
            .targetVersionId(table.manifest().version())
            .commitToken(token)
            .successTasks(plan.getTasks())
            .build();
    CommitPublicationProbe probe = plugin.publicationProbe(table.format());

    Files.createFile(directory.resolve(".commits"));
    UncheckedIOException unavailable =
        assertThrows(UncheckedIOException.class, plugin.createCommitter(context).get()::commit);
    assertFalse(probe.isDefinitelyNotPublished(unavailable));
    LanceTable reopened = LanceTable.open(table.id(), directory);
    assertEquals(2L, reopened.manifest().version());
    CommitReceipt receipt = CommitReceipt.empty(23L, 1L, token, 1L).markInFlight(token, 2L);
    assertEquals(CommitPublicationProbe.ProbeOutcome.PUBLISHED, probe.probe(reopened, receipt));

    ActionCommitContext staleContext =
        ActionCommitContext.builder(reopened, descriptor)
            .processId(24L)
            .shardEpoch(1L)
            .targetVersionId(1L)
            .commitToken("stale-rewrite")
            .successTasks(plan.getTasks())
            .build();
    OptimizingCommitException stale =
        assertThrows(
            OptimizingCommitException.class, plugin.createCommitter(staleContext).get()::commit);
    assertTrue(stale.getCause() instanceof IllegalStateException);
    assertTrue(probe.isDefinitelyNotPublished(stale));
    assertEquals(2L, reopened.manifest().version());
  }

  private ActionDescriptor evaluate(TableActionClass actionClass) {
    TableActionEvaluation evaluation =
        plugin.evaluate(ActionEvalContext.builder(runtime, actionClass).table(table).build());
    assertTrue(evaluation.isNecessary(), "Expected necessary evaluation for " + actionClass);
    return evaluation.getDescriptor();
  }

  private LanceCompactionTask executeAndCommit(
      TableActionClass actionClass, long processId, String commitToken) throws Exception {
    ActionDescriptor descriptor = evaluate(actionClass);
    TableActionPlan plan =
        plugin.plan(
            ActionPlanContext.builder(runtime, descriptor)
                .table(table)
                .processId(processId)
                .expectedPinnedVersion(table.version())
                .build());
    assertTrue(plan.isReady());
    LanceCompactionTask task = (LanceCompactionTask) plan.getTasks().get(0);
    assertEquals(
        LanceCompactionExecutorFactory.class.getName(),
        task.getProperties().get(TaskProperties.TASK_EXECUTOR_FACTORY_IMPL));
    assertEquals(descriptor.getRequiredCapability(), plan.effectiveCapability(task));

    LanceCompactionExecutorFactory factory = new LanceCompactionExecutorFactory();
    factory.initialize(Collections.emptyMap());
    OptimizingExecutor<LanceCompactionOutput> executor = factory.createExecutor(task.getInput());
    LanceCompactionOutput output = executor.execute();
    task.setOutputBytes(SerializationUtil.simpleSerialize(output).array());

    plugin
        .createCommitter(
            ActionCommitContext.builder(table, descriptor)
                .processId(processId)
                .shardEpoch(1L)
                .targetVersionId(table.manifest().version())
                .commitToken(commitToken)
                .successTasks(plan.getTasks())
                .build())
        .get()
        .commit();
    return task;
  }

  private static Map<String, String> allMaintenanceEnabledProperties() {
    Map<String, String> props = new HashMap<>();
    props.put(LanceFormatLifecyclePlugin.OPTIMIZING_ENABLED_KEY, "true");
    props.put(LanceFormatLifecyclePlugin.PRUNE_VERSIONS_ENABLED_KEY, "true");
    props.put(LanceFormatLifecyclePlugin.RECLAIM_STORAGE_ENABLED_KEY, "true");
    return props;
  }

  private static LanceFormatLifecyclePlugin loadPluginViaServiceLoader() {
    for (FormatLifecyclePlugin candidate : ServiceLoader.load(FormatLifecyclePlugin.class)) {
      if (candidate instanceof LanceFormatLifecyclePlugin) {
        return (LanceFormatLifecyclePlugin) candidate;
      }
    }
    throw new AssertionError("LanceFormatLifecyclePlugin missing from META-INF/services");
  }

  private static LanceTaskRecoveryCodecProvider loadRecoveryProviderViaServiceLoader() {
    for (TaskRecoveryCodecProvider candidate :
        ServiceLoader.load(TaskRecoveryCodecProvider.class)) {
      if (candidate instanceof LanceTaskRecoveryCodecProvider) {
        return (LanceTaskRecoveryCodecProvider) candidate;
      }
    }
    throw new AssertionError("LanceTaskRecoveryCodecProvider missing from META-INF/services");
  }

  private static void verifySerializedClassesAllowed(TaskRecoveryCodec codec, Object payload)
      throws Exception {
    ByteArrayOutputStream compressed = new ByteArrayOutputStream();
    try (GZIPOutputStream gzip = new GZIPOutputStream(compressed);
        ObjectOutputStream out = new ObjectOutputStream(gzip)) {
      out.writeObject(payload);
    }
    Set<String> resolved = new LinkedHashSet<>();
    try (GZIPInputStream gunzip =
            new GZIPInputStream(new ByteArrayInputStream(compressed.toByteArray()));
        ObjectInputStream in =
            new ObjectInputStream(gunzip) {
              @Override
              protected Class<?> resolveClass(ObjectStreamClass desc)
                  throws IOException, ClassNotFoundException {
                String name = desc.getName();
                resolved.add(name);
                if (!codec.isClassAllowed(name)) {
                  throw new InvalidClassException(
                      name, "Unregistered serialized class in Lance payload");
                }
                return super.resolveClass(desc);
              }
            }) {
      assertNotNull(in.readObject());
    }
    assertFalse(resolved.isEmpty());
    assertEquals(CommonTaskMetricsSummary.class, codec.summaryClass());
  }

  private static void assertRejectsDisallowedPayload(TaskRecoveryCodec codec, Object gadget)
      throws Exception {
    ByteArrayOutputStream compressed = new ByteArrayOutputStream();
    try (GZIPOutputStream gzip = new GZIPOutputStream(compressed);
        ObjectOutputStream out = new ObjectOutputStream(gzip)) {
      out.writeObject(gadget);
    }
    assertThrows(
        InvalidClassException.class,
        () -> {
          try (GZIPInputStream gunzip =
                  new GZIPInputStream(new ByteArrayInputStream(compressed.toByteArray()));
              ObjectInputStream in =
                  new ObjectInputStream(gunzip) {
                    @Override
                    protected Class<?> resolveClass(ObjectStreamClass desc)
                        throws IOException, ClassNotFoundException {
                      if (!codec.isClassAllowed(desc.getName())) {
                        throw new InvalidClassException(desc.getName(), "Denied by allowlist");
                      }
                      return super.resolveClass(desc);
                    }
                  }) {
            in.readObject();
          }
        });
  }
}
